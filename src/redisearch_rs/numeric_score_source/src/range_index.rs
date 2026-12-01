/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`NumericRangeIndex`] — the value-ordered numeric index a
//! [`NumericRangeIterator`](crate::NumericRangeIterator) streams from.

use std::ptr::NonNull;

use inverted_index::NumericFilter;
use numeric_range_tree::{NumericRange, RangeWindow};
use rqe_iterators::RQEIteratorError;
use top_k::ScoreBatch;

#[cfg(doc)]
use numeric_range_tree::NumericRangeTree;

use crate::range_iterator::NumericTreeRef;
use crate::score_batch::NumericScoreBatch;

/// A numeric field's entries, grouped into disjoint value ranges the numeric
/// top-k reads best-score-first.
///
/// Implemented by the in-memory [`NumericRangeTree`] (through
/// [`NumericTreeRef`]) and by the on-disk index (through
/// [`DiskRangeIndex`](crate::disk::DiskRangeIndex)).
pub trait NumericRangeIndex<'index> {
    /// A handle to one range, valid until the next spec lock release.
    type Range: Copy;
    /// The doc-id-ordered reader over a run of ranges.
    type Batch: ScoreBatch;

    /// The ranges matching `filter`, in `filter.ascending` order, restricted to
    /// `window` — the contract of [`NumericRangeTree::find_windowed`].
    fn find_windowed(&mut self, filter: &NumericFilter, window: RangeWindow) -> Vec<Self::Range>;

    /// Number of entries in `range`, an estimate is acceptable.
    fn range_num_docs(&self, range: Self::Range) -> usize;

    /// Whether any document carries more than one value.
    fn has_multivalued_docs(&self) -> bool;

    /// Open the records of `ranges` that `filter` admits, merged in doc-id
    /// order. With `multivalued`, a doc yielded more than once within the batch
    /// must be folded onto its best score.
    fn open_batch(
        &mut self,
        ranges: &[Self::Range],
        filter: NumericFilter,
        multivalued: bool,
    ) -> Result<Self::Batch, RQEIteratorError>;

    /// Changes whenever a previously returned [`Range`](Self::Range) may stop
    /// resolving to the same entries.
    fn revision(&self) -> u64;
}

impl<'index> NumericRangeIndex<'index> for NumericTreeRef<'index> {
    // Held as pointers, like the tree itself, because a cached range can
    // outlive a spec lock release until revalidation discards it.
    type Range = NonNull<NumericRange>;
    type Batch = NumericScoreBatch<'index>;

    fn find_windowed(&mut self, filter: &NumericFilter, window: RangeWindow) -> Vec<Self::Range> {
        self.get()
            .find_windowed(filter, window)
            .into_iter()
            .map(NonNull::from)
            .collect()
    }

    fn range_num_docs(&self, range: Self::Range) -> usize {
        self.resolve(range).num_docs() as usize
    }

    fn has_multivalued_docs(&self) -> bool {
        self.get().has_multivalued_docs()
    }

    fn open_batch(
        &mut self,
        ranges: &[Self::Range],
        filter: NumericFilter,
        multivalued: bool,
    ) -> Result<Self::Batch, RQEIteratorError> {
        Ok(NumericScoreBatch::new(
            ranges.iter().map(|&range| self.resolve(range)),
            filter,
            multivalued,
        ))
    }

    fn revision(&self) -> u64 {
        self.get().revision_id().into()
    }
}

impl<'index> NumericTreeRef<'index> {
    /// Borrow a range [`find_windowed`](NumericRangeIndex::find_windowed)
    /// returned.
    fn resolve(&self, range: NonNull<NumericRange>) -> &'index NumericRange {
        // SAFETY: `range` was resolved from this tree, which
        // `NumericTreeRef::from_raw` (3) keeps unchanged while the iterator is in
        // use. A cache that outlived a lock release is discarded by
        // `NumericRangeIterator::release_index_handles` before the iterator is
        // used again.
        unsafe { range.as_ref() }
    }
}

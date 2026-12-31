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
use rqe_core::DocId;
use rqe_iterators::RQEIteratorError;
use top_k::ScoreBatch;

#[cfg(doc)]
use numeric_range_tree::NumericRangeTree;

use crate::range_iterator::NumericTreeRef;
use crate::score_batch::NumericScoreBatch;

/// A numeric field's entries matching one filter, grouped into disjoint value
/// ranges the numeric top-k reads best-score-first.
///
/// Implemented by the in-memory [`NumericRangeTree`] (through
/// [`FilteredTree`]) and by the on-disk index (through
/// [`DiskRangeIndex`](crate::disk::DiskRangeIndex)).
pub trait NumericRangeIndex<'index> {
    /// A handle to one range, as [`find_windowed`](Self::find_windowed) returns
    /// it.
    type Range: Copy;
    /// The doc-id-ordered reader over a run of ranges.
    type Batch: ScoreBatch;

    /// The filter this index was opened for. Its bounds select the entries, and
    /// its `ascending` flag the sort order.
    fn filter(&self) -> &NumericFilter;

    /// The ranges matching [`filter`](Self::filter), in its sort order,
    /// restricted to `window` — the contract of
    /// [`NumericRangeTree::find_windowed`].
    fn find_windowed(&mut self, window: RangeWindow) -> Vec<Self::Range>;

    /// Number of entries in `range`, an estimate is acceptable.
    ///
    /// # Safety
    ///
    /// `range` was returned by this index's [`find_windowed`](Self::find_windowed)
    /// with no spec lock release since.
    unsafe fn range_num_docs(&self, range: Self::Range) -> usize;

    /// Whether any document carries more than one value.
    fn has_multivalued_docs(&self) -> bool;

    /// Open the records of `ranges` that [`filter`](Self::filter) admits,
    /// merged in doc-id order. With `multivalued`, a doc yielded more than once within the batch
    /// must be folded onto its best score.
    ///
    /// # Safety
    ///
    /// Every range in `ranges` meets the precondition of
    /// [`range_num_docs`](Self::range_num_docs).
    unsafe fn open_batch(
        &mut self,
        ranges: &[Self::Range],
        multivalued: bool,
    ) -> Result<Self::Batch, RQEIteratorError>;

    /// Changes whenever a previously returned [`Range`](Self::Range) may stop
    /// resolving to the same entries.
    fn revision(&self) -> u64;

    /// The contract of
    /// [`DiskNumericRanges::deleted_at_open`](rqe_iterators::disk_numeric_ranges::DiskNumericRanges::deleted_at_open).
    ///
    /// The in-memory tree keeps the default: a RAM deletion is never retired
    /// while the document's ID can still be read.
    fn deleted_at_open(&self, _doc_id: DocId) -> bool {
        false
    }
}

/// An in-memory [`NumericRangeTree`] paired with the filter a query reads it
/// with.
pub struct FilteredTree<'index> {
    tree: NumericTreeRef<'index>,
    filter: NumericFilter,
}

impl<'index> FilteredTree<'index> {
    /// Read `tree` through `filter`.
    pub fn new(tree: impl Into<NumericTreeRef<'index>>, filter: NumericFilter) -> Self {
        Self {
            tree: tree.into(),
            filter,
        }
    }
}

impl<'index> NumericRangeIndex<'index> for FilteredTree<'index> {
    // Held as pointers, like the tree itself, because a cached range can
    // outlive a spec lock release until revalidation discards it.
    type Range = NonNull<NumericRange>;
    type Batch = NumericScoreBatch<'index>;

    fn filter(&self) -> &NumericFilter {
        &self.filter
    }

    fn find_windowed(&mut self, window: RangeWindow) -> Vec<Self::Range> {
        self.tree
            .get()
            .find_windowed(&self.filter, window)
            .into_iter()
            .map(NonNull::from)
            .collect()
    }

    unsafe fn range_num_docs(&self, range: Self::Range) -> usize {
        // SAFETY: guaranteed by the caller.
        unsafe { self.tree.resolve(range) }.num_docs() as usize
    }

    fn has_multivalued_docs(&self) -> bool {
        self.tree.get().has_multivalued_docs()
    }

    unsafe fn open_batch(
        &mut self,
        ranges: &[Self::Range],
        multivalued: bool,
    ) -> Result<Self::Batch, RQEIteratorError> {
        Ok(NumericScoreBatch::new(
            // SAFETY: guaranteed by the caller.
            ranges
                .iter()
                .map(|&range| unsafe { self.tree.resolve(range) }),
            self.filter,
            multivalued,
        ))
    }

    fn revision(&self) -> u64 {
        self.tree.get().revision_id().into()
    }
}

impl<'index> NumericTreeRef<'index> {
    /// Borrow a range [`find_windowed`](NumericRangeIndex::find_windowed)
    /// returned.
    ///
    /// # Safety
    ///
    /// The precondition of [`NumericRangeIndex::range_num_docs`].
    unsafe fn resolve(&self, range: NonNull<NumericRange>) -> &'index NumericRange {
        // SAFETY: `range` was found in this tree with no lock release since
        // (caller), and `NumericTreeRef::from_raw` (3) keeps the tree unchanged
        // until then.
        unsafe { range.as_ref() }
    }
}

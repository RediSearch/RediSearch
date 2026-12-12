/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`DiskRangeIndex`] — a [`NumericRangeIndex`] over an on-disk numeric field.

use inverted_index::NumericFilter;
use numeric_range_tree::{RangeWindow, WindowCursor};
use rqe_core::DocId;
use rqe_iterators::{
    RQEIteratorError,
    disk_numeric_ranges::{DiskNumericBatch, DiskNumericRange, DiskNumericRanges},
};
use top_k::ScoreBatch;

use crate::range_index::NumericRangeIndex;

/// A [`NumericRangeIndex`] backed by the ranges SearchEnterprise exposes for an
/// on-disk numeric field.
pub struct DiskRangeIndex<'index>(Box<dyn DiskNumericRanges<'index> + 'index>);

impl<'index> DiskRangeIndex<'index> {
    /// Wrap the provider returned by
    /// [`SearchEnterpriseIterators::numeric_ranges_on_disk`](rqe_iterators::SearchEnterpriseIterators::numeric_ranges_on_disk).
    pub fn new(ranges: Box<dyn DiskNumericRanges<'index> + 'index>) -> Self {
        Self(ranges)
    }
}

impl<'index> NumericRangeIndex<'index> for DiskRangeIndex<'index> {
    type Range = DiskNumericRange;
    type Batch = DiskScoreBatch<'index>;

    fn filter(&self) -> &NumericFilter {
        self.0.filter()
    }

    fn find_windowed(&mut self, window: RangeWindow) -> Vec<Self::Range> {
        let mut ranges = self.0.find();
        let mut cursor = WindowCursor::new(window);
        // `retain` visits in order, so this walks the ranges as the tree's
        // traversal does, skipping empty ones like it.
        ranges.retain(|range| {
            !cursor.is_covered()
                && range.num_docs > 0
                && cursor.admit(range.num_docs, range.coverage)
        });
        ranges
    }

    unsafe fn range_num_docs(&self, range: Self::Range) -> usize {
        range.num_docs
    }

    fn has_multivalued_docs(&self) -> bool {
        self.0.has_multivalued_docs()
    }

    unsafe fn open_batch(
        &mut self,
        ranges: &[Self::Range],
        // The provider already folds a multivalue doc onto its best value
        // within one reader (`DiskNumericRanges::open`).
        _multivalued: bool,
    ) -> Result<Self::Batch, RQEIteratorError> {
        let reader = self
            .0
            .open(ranges)
            .map_err(|err| RQEIteratorError::IoError(std::io::Error::other(err.to_string())))?;
        Ok(DiskScoreBatch(reader))
    }

    fn revision(&self) -> u64 {
        self.0.revision()
    }
}

/// The [`ScoreBatch`] of a [`DiskRangeIndex`], scoring each document by the
/// value its provider's reader yields for it.
pub struct DiskScoreBatch<'index>(Box<dyn DiskNumericBatch + 'index>);

impl ScoreBatch for DiskScoreBatch<'_> {
    fn next(&mut self) -> Result<Option<(DocId, f64)>, RQEIteratorError> {
        self.0.next()
    }

    fn skip_to(&mut self, target: DocId) -> Result<Option<(DocId, f64)>, RQEIteratorError> {
        self.0.skip_to(target)
    }
}

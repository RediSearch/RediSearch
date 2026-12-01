/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`DiskRangeIndex`] — a [`NumericRangeIndex`] over an on-disk numeric field.

use index_result::RSIndexResult;
use inverted_index::NumericFilter;
use numeric_range_tree::{RangeWindow, WindowCursor};
use rqe_core::DocId;
use rqe_iterators::{
    RQEIteratorError, RQEIteratorPrintable, SkipToOutcome,
    disk_numeric_ranges::{DiskNumericRange, DiskNumericRanges},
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

    fn find_windowed(&mut self, filter: &NumericFilter, window: RangeWindow) -> Vec<Self::Range> {
        let mut ranges = self.0.find(filter);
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
        filter: NumericFilter,
        // The provider already folds a multivalue doc onto its best value
        // within one reader (`DiskNumericRanges::open`).
        _multivalued: bool,
    ) -> Result<Self::Batch, RQEIteratorError> {
        let reader = self
            .0
            .open(ranges, &filter)
            .map_err(|err| RQEIteratorError::IoError(std::io::Error::other(err.to_string())))?;
        Ok(DiskScoreBatch(reader))
    }

    fn revision(&self) -> u64 {
        self.0.revision()
    }
}

/// A [`ScoreBatch`] reading a disk numeric reader, scoring each document by its
/// numeric value.
pub struct DiskScoreBatch<'index>(Box<dyn RQEIteratorPrintable<'index> + 'index>);

impl DiskScoreBatch<'_> {
    fn scored(result: &RSIndexResult<'_>) -> (DocId, f64) {
        let score = result
            .as_numeric()
            .expect("`DiskNumericRanges::open` yields numeric results");
        (result.doc_id, score)
    }
}

impl ScoreBatch for DiskScoreBatch<'_> {
    fn next(&mut self) -> Result<Option<(DocId, f64)>, RQEIteratorError> {
        Ok(self.0.read()?.map(|result| Self::scored(result)))
    }

    fn skip_to(&mut self, target: DocId) -> Result<Option<(DocId, f64)>, RQEIteratorError> {
        // `RQEIterator::skip_to` requires a target past the current position,
        // while a batch answers any target with the next doc at or after it.
        if target <= self.0.last_doc_id() {
            return self.next();
        }
        Ok(self.0.skip_to(target)?.map(|outcome| match outcome {
            SkipToOutcome::Found(result) | SkipToOutcome::NotFound(result) => Self::scored(result),
        }))
    }
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The value-ordered view of an on-disk numeric field that the numeric top-k
//! optimizer reads, provided by SearchEnterprise through
//! [`SearchEnterpriseIterators::numeric_ranges_on_disk`](crate::SearchEnterpriseIterators::numeric_ranges_on_disk).

use inverted_index::NumericFilter;
use numeric_range_tree::RangeCoverage;

#[cfg(doc)]
use numeric_range_tree::{NumericRangeTree, RangeWindow, WindowCursor};

use crate::RQEIteratorPrintable;

/// One value range of an on-disk numeric field, as handed out by
/// [`DiskNumericRanges::find`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskNumericRange {
    /// Opaque identifier the provider resolves back to the range in
    /// [`DiskNumericRanges::open`]. Only meaningful while
    /// [`DiskNumericRanges::revision`] is unchanged.
    pub id: u64,
    /// Number of entries in the range, an estimate is acceptable. Sizes the
    /// optimizer's windows; it is never used as a result count.
    pub num_docs: usize,
    /// Whether the filter the range was found for admits all of its values.
    pub coverage: RangeCoverage,
}

/// Value-ordered access to one numeric field of an on-disk index.
///
/// Mirrors what the numeric top-k optimizer reads from an in-memory
/// [`NumericRangeTree`]: disjoint value ranges in sort order, per-range entry
/// counts, and a doc-id-ordered reader over a run of ranges. Everything the
/// optimizer layers on top (windowing, expand-and-retry, timeouts, multivalue
/// deduplication across batches) stays on the RediSearch side.
///
/// An implementation is created for one query and reads through that query's
/// disk read view, so it may outlive a spec lock release: it must not hold
/// state that a concurrent write invalidates without also changing
/// [`revision`](Self::revision).
pub trait DiskNumericRanges<'index> {
    /// Every range holding values `filter` admits, in `filter.ascending` order —
    /// the contract of [`NumericRangeTree::find`].
    ///
    /// Ranges must be disjoint in value, so that a range sorting later never
    /// holds a value that sorts before one of an earlier range. The optimizer
    /// applies its [`RangeWindow`] to the result with a [`WindowCursor`], as
    /// the tree does.
    fn find(&mut self, filter: &NumericFilter) -> Vec<DiskNumericRange>;

    /// Whether any document of the field carries more than one value.
    ///
    /// When `false`, the optimizer skips tracking which documents already hold
    /// a top-k slot.
    fn has_multivalued_docs(&self) -> bool;

    /// Open a reader over the entries of `ranges` that `filter` admits.
    ///
    /// `ranges` is a consecutive run of one [`find`](Self::find) result, as
    /// windowed by the optimizer. The reader yields each document at most once, in doc-id order,
    /// as a numeric result carrying the document's best value among those
    /// entries in `filter.ascending` order.
    fn open(
        &mut self,
        ranges: &[DiskNumericRange],
        filter: &NumericFilter,
    ) -> Result<Box<dyn RQEIteratorPrintable<'index> + 'index>, Box<dyn std::error::Error>>;

    /// A value that changes whenever previously returned [`DiskNumericRange`]s
    /// stop resolving to the same entries, such as after a range split.
    ///
    /// The optimizer compares it across a spec lock release to decide whether
    /// collection can resume.
    fn revision(&self) -> u64;
}

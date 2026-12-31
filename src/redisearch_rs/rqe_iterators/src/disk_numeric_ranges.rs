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
use rqe_core::DocId;

#[cfg(doc)]
use numeric_range_tree::{NumericRangeTree, RangeWindow, WindowCursor};

use crate::score_batch::ScoreBatch;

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
    ///
    /// Zero only when the range holds no entries: the optimizer skips such a
    /// range without reading it, as it skips an empty tree range.
    pub num_docs: usize,
    /// Whether the filter the range was found for admits all of its values.
    pub coverage: RangeCoverage,
}

/// Value-ordered access to one numeric field of an on-disk index, for the
/// filter it was opened with.
///
/// Mirrors what the numeric top-k optimizer reads from an in-memory
/// [`NumericRangeTree`]: disjoint value ranges in sort order, per-range entry
/// counts, and a doc-id-ordered reader over a run of ranges. Everything the
/// optimizer layers on top (windowing, expand-and-retry, timeouts, multivalue
/// deduplication across batches) stays on the RediSearch side.
///
/// An implementation is created for one query, under the spec read lock, and
/// read after the query releases it. Every reader it hands out must see the
/// field as it was at creation, as the per-bucket readers of an ordinary
/// numeric query do: a split or compaction that runs mid-query must not hide
/// an entry.
pub trait DiskNumericRanges<'index> {
    /// The filter this provider was opened with, from
    /// [`numeric_ranges_on_disk`](crate::SearchEnterpriseIterators::numeric_ranges_on_disk).
    fn filter(&self) -> &NumericFilter;

    /// Every range holding values the filter admits, in the filter's
    /// `ascending` order — the contract of [`NumericRangeTree::find`].
    ///
    /// Ranges must be disjoint in value, so that a range sorting later never
    /// holds a value that sorts before one of an earlier range. The optimizer
    /// applies its [`RangeWindow`] to the result with a [`WindowCursor`], as
    /// the tree does.
    fn find(&mut self) -> Vec<DiskNumericRange>;

    /// Whether any document of the field carries more than one value.
    ///
    /// When `false`, the optimizer skips tracking which documents already hold
    /// a top-k slot.
    fn has_multivalued_docs(&self) -> bool;

    /// Open a [`ScoreBatch`] over the entries of `ranges` that the filter
    /// admits.
    ///
    /// `ranges` is a consecutive run of one [`find`](Self::find) result, as
    /// windowed by the optimizer. The batch yields each document at most
    /// once, in doc-id order, scored by its best value among those entries,
    /// where the filter's `ascending` flag decides which value is best.
    fn open(
        &mut self,
        ranges: &[DiskNumericRange],
    ) -> Result<Box<dyn ScoreBatch + 'index>, Box<dyn std::error::Error>>;

    /// A value that changes whenever previously returned [`DiskNumericRange`]s
    /// stop resolving to the same entries, such as after a range split.
    ///
    /// The optimizer compares it across a spec lock release to decide whether
    /// collection can resume.
    fn revision(&self) -> u64;

    /// Whether `doc_id` was marked deleted before this provider pinned its
    /// first reader's view.
    ///
    /// Readers see the field as of their pin, so once GC retires a deletion
    /// marker they can still yield the deleted entry, which the live deletion
    /// check then accepts. The optimizer also drops a candidate this reports,
    /// so such an entry cannot take a top-k slot. Read the markers no later
    /// than the first pin: a marker GC retires in between is in neither set.
    fn deleted_at_open(&self, doc_id: DocId) -> bool;
}

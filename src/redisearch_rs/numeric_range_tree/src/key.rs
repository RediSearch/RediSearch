/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The keys a [`NumericRangeTree`](crate::NumericRangeTree) orders its entries by.
//!
//! The tree only ever compares, hashes and splits keys, and stores entries in a
//! leaf index the key type names, so every key type gets the same splitting,
//! balancing, querying and garbage collection. [`f64`](prim@f64) is the key of a NUMERIC or
//! GEO field; [`TupleKey`](inverted_index::codec::tuple::TupleKey) packs a list of TAG and
//! NUMERIC slots (see [`crate::tuple`]).

use std::cmp::Ordering;
use std::fmt::Debug;
use std::hash::Hash;

use index_result::RSIndexResult;
use inverted_index::numeric::{PreparedValue, StoredValue};
use inverted_index::{AddRecordOutcome, DocLiveness, GcApplyInfo, GcScanDelta, IndexReader};
use rqe_core::DocId;
use serde::{Serialize, de::DeserializeOwned};

use crate::NumericIndex;
use crate::range::NumericValue;

/// A key type of a [`NumericRangeTree`](crate::NumericRangeTree).
///
/// # Invariants
///
/// 1. `PartialOrd` is a total order on every key a tree is given: a key type that
///    admits NaN-like values must keep them out of the tree.
/// 2. [`RangeKey::stored`] of [`RangeKey::prepare`] is idempotent, and is what the
///    leaf index returns for the entry ([`RangeKey::from_result`]), so routing,
///    bounds, cardinality and split points never disagree with storage.
pub trait RangeKey:
    Copy + PartialOrd + Debug + Serialize + DeserializeOwned + Send + Sync + 'static
{
    /// The leaf index entries keyed by this type are stored in.
    type Index: KeyIndex<Self>;

    /// A key on its way into a leaf, with the encoder's decision on how to store it.
    type Prepared: Copy + Debug;

    /// What the cardinality estimator hashes for a key.
    type HllItem: Hash;

    /// The key nothing sorts below.
    const MIN: Self;

    /// The key nothing sorts above.
    const MAX: Self;

    /// The split point of an empty range, which never splits.
    const ORIGIN: Self;

    /// Decide how `key` will be stored, with float compression when the tree uses it.
    fn prepare(compress_floats: bool, key: Self) -> Self::Prepared;

    /// The key the leaf index will return for `prepared`.
    fn stored(prepared: Self::Prepared) -> Self;

    /// The smallest split threshold above `self`, so that routing `< threshold`
    /// sends `self` to the left.
    fn next_up(self) -> Self;

    /// A total order agreeing with `PartialOrd` on every key in a tree.
    fn total_cmp(&self, other: &Self) -> Ordering;

    /// The value the cardinality estimator hashes for `self`.
    fn hll_item(self) -> Self::HllItem;

    /// Where a leaf holding `keys` splits: keys below the returned threshold go left. `keys`
    /// may be reordered.
    ///
    /// The median, by default. A key type may move the threshold to a key it would rather
    /// keep apart from its neighbours, as long as some of `keys` sorts below it; the split
    /// bumps a threshold equal to the smallest key by [`RangeKey::next_up`].
    ///
    /// # Panics
    ///
    /// When `keys` is empty.
    #[inline]
    fn split_point(keys: &mut [Self]) -> Self {
        let mid = keys.len() / 2;
        keys.select_nth_unstable_by(mid, Self::total_cmp);
        keys[mid]
    }

    /// The key of a record a reader of [`RangeKey::Index`] decoded into `result`.
    ///
    /// # Safety
    ///
    /// 1. `result` was filled by a reader of a [`RangeKey::Index`].
    unsafe fn from_result(result: &RSIndexResult<'_>) -> Self;
}

/// The leaf index of a key type: an inverted index of `(document, key)` entries in
/// document order.
///
/// Mirrors the parts of [`NumericIndex`] the tree uses, so the tree needs no other
/// knowledge of the encoding.
pub trait KeyIndex<K: RangeKey>: Debug + Sized {
    /// The reader [`KeyIndex::reader`] returns.
    type Reader<'a>: IndexReader<'a>
    where
        Self: 'a;

    /// An empty index, with float compression if `compress_floats`.
    fn new(compress_floats: bool) -> Self;

    /// Add an entry whose representation [`RangeKey::prepare`] decided.
    ///
    /// # Panics
    ///
    /// Panics if the in-memory write fails, which indicates a bug.
    fn add_prepared(
        &mut self,
        doc_id: DocId,
        prepared: K::Prepared,
        has_field_expiration: bool,
    ) -> AddRecordOutcome;

    /// A reader over every entry, in document order.
    fn reader(&self) -> Self::Reader<'_>;

    /// A result [`KeyIndex::reader`] can decode into.
    fn base_result<'a>() -> RSIndexResult<'a>;

    /// The number of entries.
    fn number_of_entries(&self) -> usize;

    /// The number of distinct documents.
    fn unique_docs(&self) -> u32;

    /// The number of distinct documents, as the index summary counts them.
    fn num_docs(&self) -> u32;

    /// The number of blocks.
    fn num_blocks(&self) -> usize;

    /// Heap and inline bytes the index uses.
    fn memory_usage(&self) -> usize;

    /// The summary [`debug`](crate::debug) prints.
    fn summary(&self) -> inverted_index::debug::Summary;

    /// The first document ID of block `block_idx`, if there is such a block.
    fn block_first_id(&self, block_idx: usize) -> Option<DocId>;

    /// See [`InvertedIndex::apply_gc_with`](inverted_index::InvertedIndex::apply_gc_with).
    fn apply_gc_with(&mut self, delta: GcScanDelta, live: Option<&dyn DocLiveness>) -> GcApplyInfo;

    /// A full private copy for a GC scan without the lock. See
    /// [`NumericIndex::gc_snapshot`].
    fn gc_snapshot(&self, live: &impl DocLiveness) -> Option<Self>;

    /// See [`InvertedIndex::doc_id_range`](inverted_index::InvertedIndex::doc_id_range).
    fn doc_id_range(&self) -> Option<std::ops::RangeInclusive<DocId>>;

    /// See [`InvertedIndex::last_block_doc_id_range`](inverted_index::InvertedIndex::last_block_doc_id_range).
    fn last_block_doc_id_range(&self) -> Option<std::ops::RangeInclusive<DocId>>;

    /// See [`NumericIndex::scan_gc`].
    fn scan_gc<F>(
        &self,
        doc_exist: impl DocLiveness,
        repair_fn: Option<F>,
    ) -> std::io::Result<Option<GcScanDelta>>
    where
        F: for<'index> FnMut(&RSIndexResult<'index>, &inverted_index::RepairContext<'index>);
}

impl RangeKey for f64 {
    type Index = NumericIndex;
    type Prepared = PreparedValue;
    type HllItem = NumericValue;

    const MIN: Self = f64::NEG_INFINITY;
    const MAX: Self = f64::INFINITY;
    const ORIGIN: Self = 0.0;

    #[inline(always)]
    fn prepare(compress_floats: bool, key: Self) -> Self::Prepared {
        NumericIndex::prepare_for(compress_floats, key)
    }

    #[inline(always)]
    fn stored(prepared: Self::Prepared) -> Self {
        prepared.stored_value().get()
    }

    #[inline(always)]
    fn next_up(self) -> Self {
        f64::next_up(self)
    }

    #[inline(always)]
    fn total_cmp(&self, other: &Self) -> Ordering {
        f64::total_cmp(self, other)
    }

    #[inline(always)]
    fn hll_item(self) -> Self::HllItem {
        // Keys reach the estimator in stored form only.
        StoredValue::from_decoded(self).into()
    }

    #[inline(always)]
    unsafe fn from_result(result: &RSIndexResult<'_>) -> Self {
        // SAFETY: numeric index readers decode into numeric results (1.).
        unsafe { result.as_numeric_unchecked() }
    }
}

impl KeyIndex<f64> for NumericIndex {
    type Reader<'a> = crate::NumericIndexReader<'a>;

    fn new(compress_floats: bool) -> Self {
        NumericIndex::new(compress_floats)
    }

    #[inline(always)]
    fn add_prepared(
        &mut self,
        doc_id: DocId,
        prepared: PreparedValue,
        has_field_expiration: bool,
    ) -> AddRecordOutcome {
        self.add_prepared_record(doc_id, prepared, has_field_expiration)
    }

    #[inline(always)]
    fn reader(&self) -> Self::Reader<'_> {
        NumericIndex::reader(self)
    }

    #[inline(always)]
    fn base_result<'a>() -> RSIndexResult<'a> {
        RSIndexResult::build_numeric(0.0).build()
    }

    #[inline(always)]
    fn number_of_entries(&self) -> usize {
        NumericIndex::number_of_entries(self)
    }

    #[inline(always)]
    fn unique_docs(&self) -> u32 {
        NumericIndex::unique_docs(self)
    }

    #[inline(always)]
    fn num_docs(&self) -> u32 {
        NumericIndex::num_docs(self)
    }

    #[inline(always)]
    fn num_blocks(&self) -> usize {
        NumericIndex::num_blocks(self)
    }

    #[inline(always)]
    fn memory_usage(&self) -> usize {
        NumericIndex::memory_usage(self)
    }

    fn summary(&self) -> inverted_index::debug::Summary {
        NumericIndex::summary(self)
    }

    fn block_first_id(&self, block_idx: usize) -> Option<DocId> {
        NumericIndex::block_first_id(self, block_idx)
    }

    fn apply_gc_with(&mut self, delta: GcScanDelta, live: Option<&dyn DocLiveness>) -> GcApplyInfo {
        NumericIndex::apply_gc_with(self, delta, live)
    }

    fn gc_snapshot(&self, live: &impl DocLiveness) -> Option<Self> {
        NumericIndex::gc_snapshot(self, live)
    }

    fn doc_id_range(&self) -> Option<std::ops::RangeInclusive<DocId>> {
        NumericIndex::doc_id_range(self)
    }

    fn last_block_doc_id_range(&self) -> Option<std::ops::RangeInclusive<DocId>> {
        NumericIndex::last_block_doc_id_range(self)
    }

    fn scan_gc<F>(
        &self,
        doc_exist: impl DocLiveness,
        repair_fn: Option<F>,
    ) -> std::io::Result<Option<GcScanDelta>>
    where
        F: for<'index> FnMut(&RSIndexResult<'index>, &inverted_index::RepairContext<'index>),
    {
        NumericIndex::scan_gc(self, doc_exist, repair_fn)
    }
}

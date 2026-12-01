/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The range tree of a NESTED field: [`RangeTree`] keyed by a packed [`TupleKey`].
//!
//! A NESTED field packs each element into one fixed-width, order-preserving key, one slot
//! per level in `INDEX` order (see [`inverted_index::codec::tuple`]). The tree compares,
//! hashes and splits those keys as opaque integers; only the NUMERIC slot's value is read,
//! to store it with the tree's float compression. The leaves are ordinary inverted indexes
//! in document order, and different label combinations share leaves.

use std::cmp::Ordering;
use std::ptr::NonNull;

use ffi::IndexFlags_Index_StoreNumeric;
use index_result::RSIndexResult;
use inverted_index::codec::tuple::Tuple;
use inverted_index::numeric::{Numeric, NumericEncoder, NumericFloatCompression, PreparedValue};
use inverted_index::{
    AddRecordOutcome, DocLiveness, EntriesTrackingIndex, GcApplyInfo, GcScanDelta, IndexReaderCore,
    RawIndexReaderCore, ReseatIndex,
};
use ref_mode::Ref;
use rqe_core::DocId;

pub use inverted_index::codec::tuple::TupleKey;

use crate::key::{KeyIndex, RangeKey};
use crate::tree::RangeTree;

/// The range tree of a NESTED field.
pub type TupleRangeTree = RangeTree<TupleKey>;

/// A [`TupleKey`] on its way into a leaf, its number's representation decided.
#[derive(Debug, Clone, Copy)]
pub struct PreparedTuple {
    /// The key, its NUMERIC slot holding the number as it will be stored.
    pub key: TupleKey,
    /// How the number will be stored (that of `0` for a key without a NUMERIC slot).
    pub value: PreparedValue,
}

/// What the cardinality estimator hashes for a [`TupleKey`]: its packed bytes.
#[derive(Debug, Clone, Copy)]
pub struct TupleHllItem([u8; index_result::NumericRecord::TUPLE_KEY_BYTES]);

impl std::hash::Hash for TupleHllItem {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl RangeKey for TupleKey {
    type Index = TupleIndex;
    type Prepared = PreparedTuple;
    type HllItem = TupleHllItem;

    const MIN: Self = TupleKey::MIN;
    const MAX: Self = TupleKey::MAX;
    const ORIGIN: Self = TupleKey::MIN;

    #[inline(always)]
    fn prepare(compress_floats: bool, key: Self) -> Self::Prepared {
        let number = key.value().unwrap_or(0.0);
        let value = if compress_floats {
            NumericFloatCompression::prepare(number)
        } else {
            Numeric::prepare(number)
        };
        PreparedTuple {
            key: key.with_value(value.stored_value().get()),
            value,
        }
    }

    #[inline(always)]
    fn stored(prepared: Self::Prepared) -> Self {
        prepared.key
    }

    /// The packed key plus one: one ULP up on the NUMERIC slot, carrying into the slot
    /// before past its largest encoding. See [`TupleKey::next_up`].
    fn next_up(self) -> Self {
        TupleKey::next_up(self)
    }

    #[inline(always)]
    fn total_cmp(&self, other: &Self) -> Ordering {
        self.cmp(other)
    }

    #[inline(always)]
    fn hll_item(self) -> Self::HllItem {
        TupleHllItem(self.to_result_bytes())
    }

    #[inline(always)]
    unsafe fn from_result(result: &RSIndexResult<'_>) -> Self {
        Tuple::key_of(result)
    }
}

/// The leaf index of a [`TupleRangeTree`]: tuple records in document order.
///
/// One encoding serves both float-compression settings, since the decision is
/// made when a key is [prepared](RangeKey::prepare) and the record layout says
/// which representation was used.
#[derive(Debug)]
pub struct TupleIndex(EntriesTrackingIndex<Tuple>);

/// The reader of a [`TupleIndex`], in any [`Ref`] mode.
pub type RawTupleIndexReader<Rf> = RawIndexReaderCore<Rf, Tuple>;

/// The live reader of a [`TupleIndex`].
pub type TupleIndexReader<'index> = IndexReaderCore<'index, Tuple>;

impl TupleIndex {
    /// The underlying inverted index.
    pub const fn inner(&self) -> &EntriesTrackingIndex<Tuple> {
        &self.0
    }

    /// Visit the key of every entry in block `block_idx`.
    pub fn for_each_key_in_block(
        &self,
        block_idx: usize,
        visit: impl FnMut(TupleKey),
    ) -> std::io::Result<()> {
        if let Some(block) = self.0.block_ref(block_idx) {
            Tuple::for_each_in_block(block, visit)?;
        }
        Ok(())
    }
}

impl KeyIndex<TupleKey> for TupleIndex {
    type Reader<'a> = TupleIndexReader<'a>;

    fn new(_compress_floats: bool) -> Self {
        Self(EntriesTrackingIndex::new(IndexFlags_Index_StoreNumeric))
    }

    #[inline]
    fn add_prepared(
        &mut self,
        doc_id: DocId,
        prepared: PreparedTuple,
        has_field_expiration: bool,
    ) -> AddRecordOutcome {
        self.0
            .add_tuple_record(doc_id, prepared.key, prepared.value, has_field_expiration)
            .expect("in-memory inverted index write cannot fail")
    }

    fn reader(&self) -> Self::Reader<'_> {
        self.0.reader()
    }

    fn base_result<'a>() -> RSIndexResult<'a> {
        RSIndexResult::build_numeric(0.0).build()
    }

    fn number_of_entries(&self) -> usize {
        self.0.number_of_entries()
    }

    fn unique_docs(&self) -> u32 {
        self.0.unique_docs()
    }

    fn num_docs(&self) -> u32 {
        self.0.summary().number_of_docs
    }

    fn num_blocks(&self) -> usize {
        self.0.number_of_blocks()
    }

    fn memory_usage(&self) -> usize {
        self.0.memory_usage()
    }

    fn summary(&self) -> inverted_index::debug::Summary {
        self.0.summary()
    }

    fn block_first_id(&self, block_idx: usize) -> Option<DocId> {
        self.0.block_ref(block_idx).map(|b| b.first_block_id())
    }

    fn apply_gc_with(&mut self, delta: GcScanDelta, live: Option<&dyn DocLiveness>) -> GcApplyInfo {
        self.0.apply_gc_with(delta, live)
    }

    fn gc_snapshot(&self, live: &impl DocLiveness) -> Option<Self> {
        self.0
            .gc_snapshot(live, inverted_index::GcSnapshotScope::AllBlocks)
            .map(Self)
    }

    fn doc_id_range(&self) -> Option<std::ops::RangeInclusive<DocId>> {
        self.0.doc_id_range()
    }

    fn last_block_doc_id_range(&self) -> Option<std::ops::RangeInclusive<DocId>> {
        self.0.last_block_doc_id_range()
    }

    fn scan_gc<F>(
        &self,
        doc_exist: impl DocLiveness,
        repair_fn: Option<F>,
    ) -> std::io::Result<Option<GcScanDelta>>
    where
        F: for<'index> FnMut(&RSIndexResult<'index>, &inverted_index::RepairContext<'index>),
    {
        self.0.scan_gc(doc_exist, repair_fn)
    }
}

/// Reseats a tuple reader on the inverted index inside a [`TupleIndex`].
impl<Rf: Ref> ReseatIndex<TupleIndex> for RawIndexReaderCore<Rf, Tuple> {
    unsafe fn reseat(&mut self, index: NonNull<TupleIndex>) {
        // SAFETY: the trait's contract makes `index` valid for reads.
        let idx = unsafe { index.as_ref() };
        // SAFETY: derived from `index`, so it inherits the requirements the caller
        // upholds for it.
        unsafe { self.reseat_index(NonNull::from(idx.0.inner())) }
    }
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! A [`RangeTree`] keyed by a packed [`TupleKey`].
//!
//! A tuple key packs a list of TAG and NUMERIC slots into one order-preserving, fixed-width
//! key (see [`inverted_index::codec::tuple`]). The tree compares, hashes and splits those
//! keys as opaque bytes; only the first NUMERIC slot's value is read, to store it with the
//! tree's float compression. The leaves are ordinary inverted indexes in document order,
//! and keys that differ in any slot share leaves.

use std::cmp::Ordering;
use std::ptr::NonNull;

use ffi::IndexFlags_Index_StoreNumeric;
use index_result::RSIndexResult;
use inverted_index::codec::tuple::Tuple;
use inverted_index::{
    AddRecordOutcome, DocLiveness, EntriesTrackingIndex, GcApplyInfo, GcScanDelta, IndexReaderCore,
    RawIndexReaderCore, ReseatIndex,
};
use ref_mode::Ref;
use rqe_core::DocId;

pub use inverted_index::codec::tuple::{PreparedTuple, TupleKey};

use crate::key::{KeyIndex, RangeKey};
use crate::tree::RangeTree;

/// A range tree keyed by packed tuple keys.
pub type TupleRangeTree = RangeTree<TupleKey>;

/// What the cardinality estimator hashes for a [`TupleKey`]: its packed bytes.
#[derive(Debug, Clone, Copy)]
pub struct TupleHllItem([u8; TupleKey::BYTES]);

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
        PreparedTuple::new(compress_floats, key)
    }

    #[inline(always)]
    fn stored(prepared: Self::Prepared) -> Self {
        prepared.key()
    }

    /// The packed key plus one, carrying across slots. See [`TupleKey::next_up`].
    fn next_up(self) -> Self {
        TupleKey::next_up(self)
    }

    #[inline(always)]
    fn total_cmp(&self, other: &Self) -> Ordering {
        self.cmp(other)
    }

    #[inline(always)]
    fn hll_item(self) -> Self::HllItem {
        TupleHllItem(*self.as_bytes())
    }

    #[inline(always)]
    unsafe fn from_result(result: &RSIndexResult<'_>) -> Self {
        Tuple::key_of(result)
    }

    /// The [series floor](TupleKey::series_floor) nearest the median that leaves at least
    /// one [`SERIES_SPLIT_MIN_SHARE`]th of `keys` on each side, or the median when there is
    /// none.
    ///
    /// A query on one series then reads leaves that hold that series alone, whole, instead
    /// of filtering the neighbours out of a leaf the median cut through. The bound keeps
    /// splits from carving off slivers, so a leaf still splits into children of comparable
    /// size; a series that holds most of a leaf still has to split by number, at the
    /// median.
    fn split_point(keys: &mut [Self]) -> Self {
        let n = keys.len();
        let mid = n / 2;
        keys.select_nth_unstable_by(mid, Self::total_cmp);
        let median = keys[mid];
        let Some(floor) = median.series_floor() else {
            return median;
        };

        // The two series boundaries nearest the median are where the median's series starts
        // and ends; count the keys below each.
        let mut below = 0;
        let mut above = 0;
        let mut next_series: Option<TupleKey> = None;
        for &key in keys.iter() {
            if key < floor {
                below += 1;
            } else if key.series_floor() != Some(floor) {
                above += 1;
                next_series = Some(next_series.map_or(key, |k| k.min(key)));
            }
        }
        let candidates = [
            (below, Some(floor)),
            (n - above, next_series.and_then(TupleKey::series_floor)),
        ];
        let min_side = n / SERIES_SPLIT_MIN_SHARE;
        candidates
            .into_iter()
            .filter_map(|(left, threshold)| Some((left, threshold?)))
            .filter(|&(left, _)| left > 0 && left >= min_side && n - left >= min_side)
            .min_by_key(|&(left, _)| left.abs_diff(mid))
            .map_or(median, |(_, threshold)| threshold)
    }
}

/// The smallest share of a splitting leaf's keys, as `1 / SERIES_SPLIT_MIN_SHARE`, that a
/// [`TupleKey`] split at a series boundary leaves on either side. See
/// [`RangeKey::split_point`].
pub const SERIES_SPLIT_MIN_SHARE: usize = 4;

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

    /// Visit the document and the key of every entry in block `block_idx`.
    pub fn for_each_entry_in_block(
        &self,
        block_idx: usize,
        visit: impl FnMut(DocId, TupleKey),
    ) -> std::io::Result<()> {
        if let Some(block) = self.0.block_ref(block_idx) {
            Tuple::for_each_entry_in_block(block, visit)?;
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
            .add_tuple_record(doc_id, prepared, has_field_expiration)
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

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Numeric range storage for the numeric range tree.
//!
//! A numeric range is the leaf-level storage unit that holds the actual
//! document-value entries in an inverted index format. Ranges track their
//! value bounds and estimate cardinality using HyperLogLog.

use hyperloglog::{HyperLogLog6, WyHasher};
use inverted_index::IndexReader as _;
use inverted_index::numeric::StoredValue;
use rqe_core::DocId;
use serde::{Deserialize, Serialize};

use crate::index::NumericIndexReader;
use crate::key::{KeyIndex, RangeKey};

/// Newtype around [`f64`](prim@f64) that hashes via native-endian bytes.
///
/// Ensures HLL cardinality estimation uses a consistent raw bit representation, so
/// no float comparison is involved.
///
/// Only constructible from a [`StoredValue`], so inputs the encoder maps onto the
/// same stored value count once — including `-0.0` and `+0.0`.
#[derive(Debug, Clone, Copy)]
pub struct NumericValue(f64);

impl From<StoredValue> for NumericValue {
    fn from(value: StoredValue) -> Self {
        Self(value.get())
    }
}

impl std::hash::Hash for NumericValue {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.to_ne_bytes().hash(state);
    }
}

/// The bounds of an [`f64`](prim@f64)-keyed set: [`KeyBounds`] for a NUMERIC field.
pub type ValueBounds = KeyBounds<f64>;

/// The smallest and largest of a set of stored keys.
///
/// [`Self::EMPTY`] describes the empty set; it is also the bounds of a range that
/// has never held an entry or that GC emptied.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct KeyBounds<K: RangeKey> {
    /// Smallest value in the set.
    pub min: K,
    /// Largest value in the set.
    pub max: K,
}

impl<K: RangeKey> KeyBounds<K> {
    /// Bounds of the empty set: any included value replaces both ends.
    pub const EMPTY: Self = Self {
        min: K::MAX,
        max: K::MIN,
    };

    /// Widen the bounds to include `value`.
    #[inline(always)]
    pub fn include(&mut self, value: K) {
        if value < self.min {
            self.min = value;
        }
        if value > self.max {
            self.max = value;
        }
    }

    /// Widen the bounds to include every value in `other`.
    #[inline(always)]
    pub fn merge(&mut self, other: Self) {
        if other.min < self.min {
            self.min = other.min;
        }
        if other.max > self.max {
            self.max = other.max;
        }
    }
}

/// HyperLogLog type used for cardinality estimation of [`f64`](prim@f64) keys.
///
/// See the [crate-level documentation](crate#cardinality-estimation) for details
/// on precision, error rate, and memory usage. [`KeyHll`] is the same estimator
/// for any key type; every instantiation has [`Hll::size`] registers.
pub type Hll = HyperLogLog6<NumericValue, WyHasher>;

/// The cardinality estimator of a range keyed by `K`.
pub type KeyHll<K> = HyperLogLog6<<K as RangeKey>::HllItem, WyHasher>;

/// A numeric range is a leaf-level storage unit in the numeric range tree.
///
/// It stores document IDs and their associated numeric values in an inverted index,
/// along with metadata for range queries and cardinality estimation.
///
/// # Structure
///
/// - **Bounds** (`min_val`, `max_val`): Track the actual value range for overlap
///   and containment tests during queries.
/// - **Cardinality** (`hll`): HyperLogLog estimator for the number of distinct
///   values, used to decide when to split.
/// - **Entries** (`entries`): Inverted index storing (docId, value) pairs.
///
/// # Initialization
///
/// New ranges start with inverted bounds (`min_val = +∞`, `max_val = -∞`) so
/// the first added value correctly sets both bounds.
#[derive(Debug)]
pub struct KeyRange<K: RangeKey> {
    /// The minimum value stored in this range.
    /// Initialized to `f64::INFINITY` so any value will be smaller.
    ///
    /// A lower bound on the stored values, in [`StoredValue`] form. Adds lower it
    /// and GC resets it to the smallest surviving entry, so it is normally exact.
    min_val: K,
    /// The maximum value stored in this range.
    /// Initialized to `f64::NEG_INFINITY` so any value will be larger.
    ///
    /// An upper bound, maintained like [`Self::min_val`].
    max_val: K,
    /// HyperLogLog for estimating the number of distinct values (cardinality).
    /// Used to decide when to split the range.
    hll: KeyHll<K>,
    /// The inverted index storing (docId, value) entries.
    /// Can be either uncompressed (full f64 precision) or compressed (f64→f32).
    entries: K::Index,
}

/// A range of a NUMERIC field's tree: a [`KeyRange`] keyed by [`f64`](prim@f64).
pub type NumericRange = KeyRange<f64>;

impl KeyRange<f64> {
    /// Create a new empty numeric range.
    ///
    /// If `compress_floats` is true, the range will use float compression which
    /// attempts to store f64 values as f32 when precision loss is acceptable (< 0.01).
    pub fn new(compress_floats: bool) -> Self {
        Self::empty(compress_floats)
    }

    /// Get a reader for iterating over the entries.
    ///
    /// Returns an enum that can be either uncompressed or compressed reader.
    pub fn reader(&self) -> NumericIndexReader<'_> {
        self.entries.reader()
    }

    /// Get a reference to the HyperLogLog.
    pub const fn hll(&self) -> &Hll {
        &self.hll
    }
}

impl<K: RangeKey> KeyRange<K> {
    /// Create a new empty range keyed by `K`, with float compression if
    /// `compress_floats`. [`KeyRange::new`] is this for [`f64`](prim@f64) keys.
    pub fn empty(compress_floats: bool) -> Self {
        Self {
            min_val: K::MAX,
            max_val: K::MIN,
            hll: KeyHll::<K>::new(),
            entries: K::Index::new(compress_floats),
        }
    }

    /// Add a (docId, value) entry to this range.
    ///
    /// Updates min/max bounds and cardinality estimation. Returns an [`AddRecordOutcome`]
    /// reporting how many bytes the inverted index grew by and how many new index blocks the
    /// write created.
    ///
    /// Takes the encoder's decision from [`NumericIndex::prepare`](crate::NumericIndex::prepare), so both statistics
    /// describe what the index will return.
    ///
    /// [`AddRecordOutcome`]: inverted_index::AddRecordOutcome
    #[inline]
    pub fn add(
        &mut self,
        doc_id: DocId,
        value: K::Prepared,
        has_field_expiration: bool,
    ) -> inverted_index::AddRecordOutcome {
        self.hll.add(&K::stored(value).hll_item());
        self.add_without_cardinality(doc_id, value, has_field_expiration)
    }

    /// Add a (docId, value) entry without updating cardinality.
    ///
    /// This function DOES NOT update the cardinality of the range.
    /// Use [`add`][Self::add] to add an entry _and_ update cardinality of the range.
    /// Returns `(memory_growth, blocks_added)` — see [`Self::add`].
    ///
    /// # Use Cases
    ///
    /// - **Internal node ranges**: When adding to a retained range in an internal
    ///   node, cardinality is already tracked at the leaf level.
    /// - **Splitting**: When redistributing entries during a split, the caller
    ///   explicitly updates cardinality for each destination range.
    #[inline]
    pub fn add_without_cardinality(
        &mut self,
        doc_id: DocId,
        value: K::Prepared,
        has_field_expiration: bool,
    ) -> inverted_index::AddRecordOutcome {
        let stored = K::stored(value);

        if stored < self.min_val {
            self.min_val = stored;
        }
        if stored > self.max_val {
            self.max_val = stored;
        }

        self.entries
            .add_prepared(doc_id, value, has_field_expiration)
    }

    /// Get the estimated cardinality (number of distinct values).
    pub fn cardinality(&self) -> usize {
        self.hll.count()
    }

    /// Returns true if this range is completely contained within [min, max].
    #[inline(always)]
    pub fn contained_in(&self, min: K, max: K) -> bool {
        self.min_val >= min && self.max_val <= max
    }

    /// Returns true if this range overlaps with [min, max].
    #[inline(always)]
    pub fn overlaps(&self, min: K, max: K) -> bool {
        !(min > self.max_val || max < self.min_val)
    }

    /// Get the minimum value in this range.
    pub const fn min_val(&self) -> K {
        self.min_val
    }

    /// Get the maximum value in this range.
    pub const fn max_val(&self) -> K {
        self.max_val
    }

    /// Get the number of entries in this range.
    #[inline(always)]
    pub fn num_entries(&self) -> usize {
        self.entries.number_of_entries()
    }

    /// Get the number of unique documents in this range.
    #[inline(always)]
    pub fn num_docs(&self) -> u32 {
        self.entries.unique_docs()
    }

    /// Get the memory usage of the inverted index in bytes.
    pub fn memory_usage(&self) -> usize {
        self.entries.memory_usage()
    }

    /// Get a reference to the numeric index entries.
    pub const fn entries(&self) -> &K::Index {
        &self.entries
    }

    /// Get a mutable reference to the numeric index entries.
    pub const fn entries_mut(&mut self) -> &mut K::Index {
        &mut self.entries
    }

    /// Get a reader for iterating over the entries, whatever the key type.
    pub fn key_reader(&self) -> <K::Index as KeyIndex<K>>::Reader<'_> {
        self.entries.reader()
    }

    /// Get a reference to the cardinality estimator.
    pub const fn key_hll(&self) -> &KeyHll<K> {
        &self.hll
    }

    /// Reset the statistics derived from the entries after garbage collection.
    ///
    /// Takes the HLL registers and value bounds that the GC scan computed over the
    /// surviving entries, then folds in every entry the scan did not account for.
    ///
    /// # Arguments
    ///
    /// * `without_last_block` - Whether the scan's statistics are taken without its
    ///   last block, because the apply denied or rescanned it (from
    ///   [`GcApplyInfo`](inverted_index::GcApplyInfo))
    /// * `fold_from` - The first document ID the scan did not account for, if any
    ///   entry may follow it: the scanned last block's first ID when it is left out,
    ///   otherwise the first ID of the first block added since the scan
    /// * `registers` - HLL registers `(with, without)` the last scanned block
    /// * `bounds` - Survivor bounds `(with, without)` the last scanned block
    pub(crate) fn reset_stats_after_gc(
        &mut self,
        without_last_block: bool,
        fold_from: Option<DocId>,
        registers: (&[u8; Hll::size()], &[u8; Hll::size()]),
        bounds: (KeyBounds<K>, KeyBounds<K>),
    ) {
        let (registers, bounds) = if without_last_block {
            (registers.1, bounds.1)
        } else {
            (registers.0, bounds.0)
        };
        self.hll.set_registers(*registers);
        self.fold_entries_from(fold_from, bounds);
    }

    /// Widen the range's bounds to include every value in `bounds`.
    pub(crate) fn cover(&mut self, bounds: KeyBounds<K>) {
        let mut own = KeyBounds {
            min: self.min_val,
            max: self.max_val,
        };
        own.merge(bounds);
        self.min_val = own.min;
        self.max_val = own.max;
    }

    /// Add the entries with an ID of at least `from` to the HLL and to `bounds`,
    /// then make `bounds` the range's bounds.
    ///
    /// Found by ID rather than by block position, because the apply may have
    /// removed the block `from` was taken from, or blocks before it.
    fn fold_entries_from(&mut self, from: Option<DocId>, mut bounds: KeyBounds<K>) {
        if let Some(from) = from {
            let mut reader = self.entries.reader();
            if reader.skip_to(from) {
                let mut result = K::Index::base_result();
                loop {
                    let read = reader.next_record(&mut result);
                    debug_assert!(
                        read.is_ok(),
                        "decoding an in-memory numeric block failed: {read:?}"
                    );
                    match read {
                        Ok(true) => {}
                        Ok(false) => break,
                        // In release builds, keep the current bounds: they cover every
                        // stored entry, where `bounds` would miss the entries left unread.
                        Err(_) => return,
                    }
                    // The skip lands on the start of the block holding `from`.
                    if result.doc_id < from {
                        continue;
                    }
                    // SAFETY: `result` was decoded by a reader of `K::Index`.
                    let value = unsafe { K::from_result(&result) };
                    // Read back out of the index, so already in stored form.
                    self.hll.add(&value.hll_item());
                    bounds.include(value);
                }
            }
        }
        self.min_val = bounds.min;
        self.max_val = bounds.max;
    }
}

impl<K: RangeKey> Default for KeyRange<K> {
    fn default() -> Self {
        Self::empty(false)
    }
}

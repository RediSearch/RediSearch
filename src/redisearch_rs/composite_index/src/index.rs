/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::collections::HashMap;

use ahash::RandomState;

use inverted_index::DocLiveness;
use inverted_index::codec::tuple::{KeyError, KeyShape, SlotKind, encode_f64};
use numeric_range_tree::{
    CompactIfSparseResult, NodeIndex, SingleNodeGcResult, TupleKey, TupleRangeTree,
};
use rqe_core::DocId;

use crate::gc::{NodeGc, Prefix, prefix_of};
use crate::{Dictionary, IndexError};

/// One attribute of a record, as the index stores it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Value<'a> {
    /// A TAG attribute's value, already normalized by the caller (case folding).
    Tag(&'a [u8]),
    /// A NUMERIC attribute's value.
    Numeric(f64),
}

/// One record of a document: one [`Value`] per attribute, in schema order.
pub type Record<'a> = &'a [Value<'a>];

/// What indexing one document changed, in the units a top-level field reports to the
/// spec's statistics, so that the caller folds it in the same way.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexDelta {
    /// The change in the number of records, as a NUMERIC field's tree reports it.
    pub records: i64,
    /// The change in bytes of the tree's inverted indexes.
    pub size_delta: i64,
    /// The change in the number of inverted-index blocks.
    pub block_delta: i64,
}

/// What [`CompositeIndex::stats`] reports.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// The records in the tree, those of deleted documents included until they are
    /// collected.
    pub records: usize,
    /// The distinct combinations of TAG values the records hold (one for a schema without
    /// a TAG attribute).
    pub distinct_prefixes: usize,
    /// Bytes the field uses: the tree, the dictionaries and the combinations.
    pub memory: usize,
}

/// A document [`CompositeIndex::resolve_document`] accepted, not written yet.
struct ResolvedDocument<'a> {
    /// One key per record, in record order.
    keys: Vec<TupleKey>,
    /// Per attribute, the values to intern, in the order of the ordinals `keys` give them.
    new_values: Vec<Vec<&'a [u8]>>,
}

/// The index of a COMPOSITE field: one [`TupleRangeTree`] for the whole field, and one
/// [`Dictionary`] per TAG attribute.
///
/// Each record is indexed under the key of its attributes in schema order, so the records
/// whose leading attributes are equal form one key range.
///
/// Retiring a document leaves its records in the tree, as for every other index: queries
/// skip them through the document table, and garbage collection removes them.
#[derive(Debug)]
pub struct CompositeIndex {
    tree: TupleRangeTree,
    shape: KeyShape,
    /// One per attribute: `Some` for a TAG attribute.
    dictionaries: Vec<Option<Dictionary>>,
    /// The records of each combination of TAG values (see [`Prefix`]) that has any, those of
    /// retired documents included until they are collected.
    prefixes: HashMap<Prefix, u64, RandomState>,
}

impl CompositeIndex {
    /// An empty index of records with one attribute per element of `kinds`, in key order.
    /// The number of a NUMERIC attribute is stored compressed if `compress_floats`.
    ///
    /// # Errors
    ///
    /// When `kinds` is empty, or its attributes take more key bytes than a key holds.
    pub fn new(kinds: &[SlotKind], compress_floats: bool) -> Result<Self, KeyError> {
        let shape = KeyShape::new(kinds)?;
        Ok(Self {
            tree: TupleRangeTree::with_compression(compress_floats),
            shape,
            dictionaries: kinds
                .iter()
                .map(|kind| (*kind == SlotKind::Tag).then(Dictionary::default))
                .collect(),
            prefixes: HashMap::default(),
        })
    }

    /// Like [`CompositeIndex::new`], with dictionaries that hand out ordinals up to
    /// `max_ordinal` only.
    #[cfg(any(test, feature = "unittest"))]
    pub fn with_max_ordinal(
        kinds: &[SlotKind],
        compress_floats: bool,
        max_ordinal: u32,
    ) -> Result<Self, KeyError> {
        let mut index = Self::new(kinds, compress_floats)?;
        for dictionary in index.dictionaries.iter_mut().flatten() {
            *dictionary = Dictionary::with_max_ordinal(max_ordinal);
        }
        Ok(index)
    }

    /// The slots of the field's keys.
    pub const fn shape(&self) -> KeyShape {
        self.shape
    }

    /// The field's tree.
    pub const fn tree(&self) -> &TupleRangeTree {
        &self.tree
    }

    /// The field's tree, as a pointer an iterator can read it through: derived from the
    /// pointer that owns the index, never from a reference to the tree, which a writer's
    /// `&mut` would invalidate.
    ///
    /// # Safety
    ///
    /// `index` must be valid for reads of a [`CompositeIndex`].
    pub const unsafe fn tree_ptr(
        index: std::ptr::NonNull<Self>,
    ) -> std::ptr::NonNull<TupleRangeTree> {
        // SAFETY: the caller guarantees `index` is valid, and the projection of a field
        // creates no reference.
        let tree = unsafe { &raw mut (*index.as_ptr()).tree };
        // SAFETY: a field of a valid object is not null.
        unsafe { std::ptr::NonNull::new_unchecked(tree) }
    }

    /// The dictionary of attribute `attribute`, or `None` if it is NUMERIC or past the
    /// last attribute.
    pub fn dictionary(&self, attribute: usize) -> Option<&Dictionary> {
        self.dictionaries.get(attribute)?.as_ref()
    }

    /// The number of records the tree holds, those of retired documents included until
    /// they are collected.
    pub const fn num_records(&self) -> usize {
        self.tree.num_entries()
    }

    /// The records the counts of [`Stats::distinct_prefixes`] hold: those of every
    /// combination of TAG values. It equals [`num_records`](Self::num_records) except where
    /// a garbage collection removed records it could not count, which it never undercounts.
    pub fn counted_records(&self) -> u64 {
        self.prefixes.values().sum()
    }

    /// The field's statistics.
    pub fn stats(&self) -> Stats {
        let dictionaries: usize = self
            .dictionaries
            .iter()
            .flatten()
            .map(Dictionary::memory_usage)
            .sum();
        let prefixes = self.prefixes.capacity() * std::mem::size_of::<(Prefix, u64)>();
        Stats {
            records: self.tree.num_entries(),
            distinct_prefixes: self.prefixes.len(),
            memory: self.tree.mem_usage() + dictionaries + prefixes,
        }
    }

    /// Check every record of a document against the schema and the dictionaries, without
    /// writing anything.
    ///
    /// # Errors
    ///
    /// The first record of the wrong shape or type, or the first TAG attribute that has
    /// fewer ordinals left than the document has new values for it.
    pub fn check_document(&self, records: &[Record<'_>]) -> Result<(), IndexError> {
        self.resolve_document(records).map(drop)
    }

    /// The keys of a document's records, each TAG value looked up once: a new value gets
    /// the ordinal it will be interned under, so nothing is written until the whole
    /// document is known to fit.
    ///
    /// # Errors
    ///
    /// See [`check_document`](Self::check_document).
    fn resolve_document<'a>(
        &self,
        records: &[Record<'a>],
    ) -> Result<ResolvedDocument<'a>, IndexError> {
        for (r, record) in records.iter().enumerate() {
            if record.len() != self.shape.len() {
                return Err(IndexError::WrongArity {
                    record: r,
                    expected: self.shape.len(),
                    got: record.len(),
                });
            }
            for (attribute, (value, kind)) in record.iter().zip(self.shape.kinds()).enumerate() {
                match (kind, value) {
                    (SlotKind::Tag, Value::Tag(_)) => {}
                    (SlotKind::Numeric, Value::Numeric(n)) if n.is_nan() => {
                        return Err(IndexError::NotANumber {
                            record: r,
                            attribute,
                        });
                    }
                    (SlotKind::Numeric, Value::Numeric(_)) => {}
                    _ => {
                        return Err(IndexError::WrongKind {
                            record: r,
                            attribute,
                        });
                    }
                }
            }
        }

        let len = self.shape.len();
        let mut new_values: Vec<Vec<&'a [u8]>> = vec![Vec::new(); len];
        let mut pending: Vec<HashMap<&'a [u8], u64, RandomState>> = (0..len)
            .map(|_| HashMap::with_hasher(RandomState::new()))
            .collect();
        let mut keys = Vec::with_capacity(records.len());
        for (r, record) in records.iter().enumerate() {
            let mut raw = [0u64; KeyShape::MAX_SLOTS];
            for (attribute, value) in record.iter().enumerate() {
                raw[attribute] = match *value {
                    Value::Tag(tag) => {
                        let dictionary = self.dictionaries[attribute]
                            .as_ref()
                            .expect("a TAG value is checked to sit on a TAG attribute");
                        match dictionary.get(tag) {
                            Some(ordinal) => u64::from(ordinal),
                            None => {
                                let new = &mut new_values[attribute];
                                let next = dictionary.next_ordinal() + new.len() as u64;
                                let ordinal = *pending[attribute].entry(tag).or_insert_with(|| {
                                    new.push(tag);
                                    next
                                });
                                // Past the last ordinal only when the document is rejected
                                // below, which discards its keys.
                                ordinal.min(u64::from(u32::MAX))
                            }
                        }
                    }
                    // `+ 0.0` stores `-0.0` as the `0.0` the numeric encoding makes of it.
                    Value::Numeric(n) => encode_f64(n + 0.0),
                };
            }
            let key = TupleKey::from_raw(self.shape, &raw[..len])
                .map_err(|source| IndexError::InvalidKey { record: r, source })?;
            keys.push(key);
        }

        for (attribute, (dictionary, new)) in self.dictionaries.iter().zip(&new_values).enumerate()
        {
            if let Some(dictionary) = dictionary
                && !dictionary.has_room_for(new.len())
            {
                return Err(IndexError::OrdinalsExhausted { attribute });
            }
        }
        Ok(ResolvedDocument { keys, new_values })
    }

    /// Index every record of the document `doc_id`, or none: a document that
    /// [`check_document`](Self::check_document) rejects leaves the index unchanged.
    ///
    /// A document whose id is below that of the last one indexed is skipped, as the tree
    /// skips it for every other kind of key.
    ///
    /// # Errors
    ///
    /// See [`check_document`](Self::check_document).
    pub fn index_document(
        &mut self,
        doc_id: DocId,
        records: &[Record<'_>],
    ) -> Result<IndexDelta, IndexError> {
        let ResolvedDocument {
            mut keys,
            new_values,
        } = self.resolve_document(records)?;
        // Checked before anything is interned: a skipped document must not use ordinals.
        if doc_id < self.tree.last_doc_id() {
            return Ok(IndexDelta::default());
        }
        for (dictionary, new) in self.dictionaries.iter_mut().zip(new_values) {
            for value in new {
                dictionary
                    .as_mut()
                    .expect("only a TAG attribute has new values")
                    .insert_new(value);
            }
        }

        // One entry per distinct key: a record repeated in a document adds nothing.
        keys.sort_unstable();
        keys.dedup();

        let mut delta = IndexDelta::default();
        // Sorted keys put the records of a combination side by side when its TAG slots
        // lead, so most are counted in one run.
        let mut run: Option<(Prefix, u64)> = None;
        for key in keys {
            // Never retained on internal nodes: that would copy every record once more per
            // level of the tree.
            let added = self.tree.add(doc_id, key, false, true, 0);
            delta.records += i64::from(added.num_records_delta);
            delta.size_delta += added.size_delta;
            delta.block_delta += i64::from(added.block_count_delta);
            // Not skipped: the document id was checked above, and a document may repeat in
            // a tree of multivalued documents.
            let prefix = prefix_of(key);
            match &mut run {
                Some((current, n)) if *current == prefix => *n += 1,
                _ => {
                    if let Some((done, n)) = run.replace((prefix, 1)) {
                        self.count_records(done, n);
                    }
                }
            }
        }
        if let Some((prefix, n)) = run {
            self.count_records(prefix, n);
        }
        Ok(delta)
    }

    /// Count `n` more records under `prefix`, for the combination and for each of its TAG
    /// values.
    fn count_records(&mut self, prefix: Prefix, n: u64) {
        *self.prefixes.entry(prefix).or_insert(0) += n;
        for (attribute, dictionary) in self.dictionaries.iter_mut().enumerate() {
            if let Some(dictionary) = dictionary {
                dictionary.add_records(prefix[attribute], n);
            }
        }
    }

    /// Count `removed` records fewer, as garbage collection took them out of the tree.
    ///
    /// A combination or a value left without records stops being counted, but keeps its
    /// ordinal; see [`Dictionary`]. Never counts a combination below zero: counting too many
    /// records is harmless, as the counts only report, while counting too few would
    /// report a series gone that still has records.
    fn forget_records(&mut self, removed: &[(Prefix, u64)]) {
        for (prefix, n) in removed {
            let Some(count) = self.prefixes.get_mut(prefix) else {
                continue;
            };
            let n = (*n).min(*count);
            *count -= n;
            if *count == 0 {
                self.prefixes.remove(prefix);
            }
            for (attribute, dictionary) in self.dictionaries.iter_mut().enumerate() {
                if let Some(dictionary) = dictionary {
                    dictionary.remove_records(prefix[attribute], n);
                }
            }
        }
        // A table keeps the capacity of its largest size, which the field reports as memory.
        if self.prefixes.len() * 4 < self.prefixes.capacity() {
            self.prefixes.shrink_to_fit();
        }
    }

    /// Apply the delta of the node `node_idx`, a scan of the tree as it was, to the tree and
    /// to the counts of the records.
    ///
    /// Returns what the tree reports, or `None` when the node is no longer in the tree.
    /// `live` is as for [`RangeTree::apply_gc_to_node_with`](numeric_range_tree::RangeTree).
    ///
    /// The counts follow the tree: a record is subtracted only if the tree removed it. The
    /// delta of the last block is dropped when the block grew since the scan, and replaced by
    /// a rescan when `live` is given; neither leaves a count that is certain, so the records
    /// of the last block are subtracted only from a delta that applied whole, and are left
    /// counted otherwise. A record left counted is never a wrong answer, and one a later
    /// scan finds is not subtracted twice, since the tree no longer holds it.
    ///
    /// The delta of an internal node removes no record of its own: the entries of the tree
    /// are in its leaves.
    pub fn apply_node_gc(
        &mut self,
        node_idx: NodeIndex,
        gc: NodeGc,
        live: Option<&dyn DocLiveness>,
    ) -> Option<SingleNodeGcResult> {
        let NodeGc { delta, removed } = gc;
        let counts_records = delta.scanned_leaf && self.tree.try_node(node_idx)?.is_leaf();
        let result = self.tree.apply_gc_to_node_with(node_idx, delta, live)?;
        if !counts_records {
            return Some(result);
        }

        let info = result.index_gc_info;
        let settled = removed.settled_total();
        let whole = settled + removed.last_block_total();
        if info.rescanned_last_block {
            // Its blocks but the last were applied as scanned; the last is what a rescan
            // kept, which the scan did not count.
            self.forget_records(&removed.settled);
        } else if info.ignored_last_block {
            if info.entries_removed as u64 == settled {
                self.forget_records(&removed.settled);
            }
        } else if info.entries_removed as u64 == whole {
            self.forget_records(&removed.settled);
            self.forget_records(&removed.last_block);
        }
        Some(result)
    }

    /// Trim the empty leaves of the tree, and compact it, if enough of them are empty; see
    /// [`RangeTree::compact_if_sparse`](numeric_range_tree::RangeTree::compact_if_sparse).
    pub fn compact_if_sparse(&mut self) -> CompactIfSparseResult {
        self.tree.compact_if_sparse()
    }
}

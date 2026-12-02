/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::collections::{BTreeSet, HashSet};

use inverted_index::codec::tuple::{KeyError, KeyShape, Slot, SlotKind};
use numeric_range_tree::{TupleKey, TupleRangeTree};
use rqe_core::DocId;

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
    /// The ordinals of every TAG attribute of a record, `0` for a NUMERIC one, for each
    /// distinct combination a record has been indexed under.
    prefixes: HashSet<[u32; KeyShape::MAX_SLOTS]>,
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
            prefixes: HashSet::new(),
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

    /// The field's statistics.
    pub fn stats(&self) -> Stats {
        let dictionaries: usize = self
            .dictionaries
            .iter()
            .flatten()
            .map(Dictionary::memory_usage)
            .sum();
        let prefixes = self.prefixes.capacity() * std::mem::size_of::<[u32; KeyShape::MAX_SLOTS]>();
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
        // Every new value takes the next ordinal: a document whose new values would not
        // fit is rejected before anything is written.
        for (attribute, dictionary) in self.dictionaries.iter().enumerate() {
            let Some(dictionary) = dictionary else {
                continue;
            };
            let new: BTreeSet<&[u8]> = records
                .iter()
                .filter_map(|record| match record[attribute] {
                    Value::Tag(value) if dictionary.get(value).is_none() => Some(value),
                    _ => None,
                })
                .collect();
            if !dictionary.has_room_for(new.len()) {
                return Err(IndexError::OrdinalsExhausted { attribute });
            }
        }
        Ok(())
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
        self.check_document(records)?;
        // Checked before anything is interned: a skipped document must not use ordinals.
        if doc_id < self.tree.last_doc_id() {
            return Ok(IndexDelta::default());
        }

        let mut keys = Vec::with_capacity(records.len());
        let mut prefixes = Vec::with_capacity(records.len());
        for (r, record) in records.iter().enumerate() {
            let mut slots = [Slot::Numeric(0.0); KeyShape::MAX_SLOTS];
            let mut prefix = [0; KeyShape::MAX_SLOTS];
            for (attribute, value) in record.iter().enumerate() {
                slots[attribute] = match *value {
                    Value::Tag(tag) => {
                        let dictionary = self.dictionaries[attribute]
                            .as_mut()
                            .expect("a TAG value is checked to sit on a TAG attribute");
                        let ordinal = dictionary
                            .intern(tag)
                            .ok_or(IndexError::OrdinalsExhausted { attribute })?;
                        prefix[attribute] = ordinal;
                        Slot::Tag(ordinal)
                    }
                    // `+ 0.0` stores `-0.0` as the `0.0` the numeric encoding makes of it.
                    Value::Numeric(n) => Slot::Numeric(n + 0.0),
                };
            }
            let key = TupleKey::new(&slots[..self.shape.len()])
                .map_err(|source| IndexError::InvalidKey { record: r, source })?;
            keys.push(key);
            prefixes.push(prefix);
        }
        // One entry per distinct key: a record repeated in a document adds nothing.
        keys.sort_unstable();
        keys.dedup();

        let mut delta = IndexDelta::default();
        for key in keys {
            // Never retained on internal nodes: that would copy every record once more per
            // level of the tree.
            let added = self.tree.add(doc_id, key, false, true, 0);
            delta.records += i64::from(added.num_records_delta);
            delta.size_delta += added.size_delta;
            delta.block_delta += i64::from(added.block_count_delta);
        }
        self.prefixes.extend(prefixes);
        Ok(delta)
    }
}

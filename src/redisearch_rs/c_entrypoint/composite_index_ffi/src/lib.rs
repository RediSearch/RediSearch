/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! C bindings for the index of a COMPOSITE field.
//!
//! The schema crosses the boundary once, as the kind of each attribute given to
//! [`CompositeIndex_New`]. Indexing is split in two, as for sparse vectors, so that reading
//! the JSON document runs before the spec write lock is taken: the loader fills a
//! [`CompositeRows`] value by value, and [`CompositeIndex_IndexDocument`] checks and writes
//! it under the lock.

use std::ffi::c_char;

use composite_index::{CompositeIndex, Record, SlotKind, Value};
use ffi::t_docId;

/// The kind of an attribute of a COMPOSITE field.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cheadergen::config(export, prefix_with_name)]
pub enum CompositeAttributeKind {
    /// A TAG attribute, stored as its value's ordinal.
    Tag = 0,
    /// A NUMERIC attribute, stored as the number.
    Numeric = 1,
}

impl From<CompositeAttributeKind> for SlotKind {
    fn from(kind: CompositeAttributeKind) -> Self {
        match kind {
            CompositeAttributeKind::Tag => Self::Tag,
            CompositeAttributeKind::Numeric => Self::Numeric,
        }
    }
}

/// What indexing one document changed, for the spec's statistics.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[cheadergen::config(export)]
pub struct CompositeIndexOutcome {
    /// The change in the number of records, for `numRecords`.
    pub records: i64,
    /// The change in postings memory, in bytes, for `invertedSize`.
    pub size_delta: i64,
    /// The change in the number of posting-list blocks.
    pub block_delta: i64,
}

/// What `FT.INFO` reports of a COMPOSITE field.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[cheadergen::config(export)]
pub struct CompositeIndexStats {
    /// The records in the index, those of deleted documents included until collected.
    pub records: usize,
    /// The distinct combinations of TAG values the records hold.
    pub distinct_prefixes: usize,
    /// Bytes the field uses.
    pub memory: usize,
}

/// One value of a record, owned until the document is indexed.
enum OwnedValue {
    Tag(Vec<u8>),
    Numeric(f64),
}

/// The records of one document, read from JSON before the spec lock is taken.
///
/// Values are pushed record by record, one per attribute in schema order.
pub struct CompositeRows {
    /// The number of attributes of a record.
    attributes: usize,
    /// Every record's values, back to back.
    values: Vec<OwnedValue>,
}

/// Writes `message` into `err` as a NUL-terminated string, truncated to `err_len` bytes.
///
/// # Safety
///
/// 1. `err` is [valid] for writes of `err_len` bytes, or `err_len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe fn write_error(err: *mut c_char, err_len: usize, message: &str) {
    if err_len == 0 {
        return;
    }
    // SAFETY: guaranteed by 1.
    let buf = unsafe { std::slice::from_raw_parts_mut(err.cast::<u8>(), err_len) };
    let n = message.len().min(err_len - 1);
    buf[..n].copy_from_slice(&message.as_bytes()[..n]);
    buf[n] = 0;
}

/// Build the index of a COMPOSITE field from the kinds of its attributes, in key order.
///
/// `compress_floats` applies to NUMERIC attributes, and is read from the module
/// configuration once, when the index is built. Returns null when the attributes do not make
/// a key (none, or more bytes than a key holds), after writing a NUL-terminated reason into
/// `err`. Free a non-null result with [`CompositeIndex_Free`].
///
/// # Safety
///
/// 1. `kinds` is [valid] for reads of `num_attributes` elements, or `num_attributes` is
///    zero.
/// 2. `err` is [valid] for writes of `err_len` bytes, or `err_len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompositeIndex_New(
    kinds: *const CompositeAttributeKind,
    num_attributes: usize,
    compress_floats: bool,
    err: *mut c_char,
    err_len: usize,
) -> *mut CompositeIndex {
    let kinds = if num_attributes == 0 {
        &[][..]
    } else {
        // SAFETY: guaranteed by 1.
        unsafe { std::slice::from_raw_parts(kinds, num_attributes) }
    };
    let kinds: Vec<SlotKind> = kinds.iter().map(|&kind| kind.into()).collect();
    match CompositeIndex::new(&kinds, compress_floats) {
        Ok(index) => Box::into_raw(Box::new(index)),
        Err(e) => {
            // SAFETY: guaranteed by 2.
            unsafe { write_error(err, err_len, &e.to_string()) };
            std::ptr::null_mut()
        }
    }
}

/// Free an index built by [`CompositeIndex_New`]. A null `index` is a no-op.
///
/// # Safety
///
/// 1. `index` is null, or was returned by [`CompositeIndex_New`] and not freed yet.
/// 2. No query iterator over `index` is alive.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompositeIndex_Free(index: *mut CompositeIndex) {
    if !index.is_null() {
        // SAFETY: guaranteed by 1; 2 makes dropping the tree sound.
        drop(unsafe { Box::from_raw(index) });
    }
}

/// An empty set of records of `num_attributes` values each, for a field with that many
/// attributes. Free it with [`CompositeRows_Free`].
///
/// # Panics
///
/// Panics when `num_attributes` is zero: a record has a value for every attribute, and a
/// schema has at least one.
#[unsafe(no_mangle)]
pub extern "C" fn CompositeRows_New(num_attributes: usize) -> *mut CompositeRows {
    assert!(num_attributes > 0, "a schema has at least one attribute");
    Box::into_raw(Box::new(CompositeRows {
        attributes: num_attributes,
        values: Vec::with_capacity(num_attributes),
    }))
}

/// Free a set of records. A null `rows` is a no-op.
///
/// # Safety
///
/// 1. `rows` is null, or was returned by [`CompositeRows_New`] and not freed yet.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompositeRows_Free(rows: *mut CompositeRows) {
    if !rows.is_null() {
        // SAFETY: guaranteed by 1.
        drop(unsafe { Box::from_raw(rows) });
    }
}

/// Append a TAG value to the current record.
///
/// # Safety
///
/// 1. `rows` is a [valid] pointer returned by [`CompositeRows_New`].
/// 2. `value` is [valid] for reads of `len` bytes, or `len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompositeRows_PushTag(
    rows: *mut CompositeRows,
    value: *const c_char,
    len: usize,
) {
    // SAFETY: guaranteed by 1.
    let rows = unsafe { &mut *rows };
    let bytes = if len == 0 {
        &[]
    } else {
        // SAFETY: guaranteed by 2.
        unsafe { std::slice::from_raw_parts(value.cast::<u8>(), len) }
    };
    rows.values.push(OwnedValue::Tag(bytes.to_vec()));
}

/// Append a NUMERIC value to the current record.
///
/// # Safety
///
/// 1. `rows` is a [valid] pointer returned by [`CompositeRows_New`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompositeRows_PushNumeric(rows: *mut CompositeRows, value: f64) {
    // SAFETY: guaranteed by 1.
    let rows = unsafe { &mut *rows };
    rows.values.push(OwnedValue::Numeric(value));
}

/// Drop the values pushed since the last complete record, for a record the loader skips.
///
/// # Safety
///
/// 1. `rows` is a [valid] pointer returned by [`CompositeRows_New`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompositeRows_DiscardRecord(rows: *mut CompositeRows) {
    // SAFETY: guaranteed by 1.
    let rows = unsafe { &mut *rows };
    let complete = rows.values.len() - rows.values.len() % rows.attributes;
    rows.values.truncate(complete);
}

/// Index every record of `rows` for the document `doc_id`.
///
/// On success, writes what changed into `outcome` and returns `true`. On failure the index
/// is unchanged; returns `false` after writing a NUL-terminated reason into `err`.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompositeIndex_New`], held exclusively
///    (under the spec write lock).
/// 2. `rows` is a [valid] pointer returned by [`CompositeRows_New`].
/// 3. `outcome` is [valid] for writes.
/// 4. `err` is [valid] for writes of `err_len` bytes, or `err_len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompositeIndex_IndexDocument(
    index: *mut CompositeIndex,
    doc_id: t_docId,
    rows: *const CompositeRows,
    outcome: *mut CompositeIndexOutcome,
    err: *mut c_char,
    err_len: usize,
) -> bool {
    // SAFETY: guaranteed by 1.
    let index = unsafe { &mut *index };
    // SAFETY: guaranteed by 2.
    let rows = unsafe { &*rows };
    let result = if rows.values.len() % rows.attributes != 0 {
        Err("a record is missing values".to_owned())
    } else {
        let values: Vec<Value<'_>> = rows
            .values
            .iter()
            .map(|value| match value {
                OwnedValue::Tag(bytes) => Value::Tag(bytes),
                OwnedValue::Numeric(n) => Value::Numeric(*n),
            })
            .collect();
        let records: Vec<Record<'_>> = values.chunks_exact(rows.attributes).collect();
        index
            .index_document(doc_id, &records)
            .map_err(|e| e.to_string())
    };
    match result {
        Ok(delta) => {
            // SAFETY: guaranteed by 3.
            unsafe {
                outcome.write(CompositeIndexOutcome {
                    records: delta.records,
                    size_delta: delta.size_delta,
                    block_delta: delta.block_delta,
                })
            };
            true
        }
        Err(message) => {
            // SAFETY: guaranteed by 4.
            unsafe { write_error(err, err_len, &message) };
            false
        }
    }
}

/// The statistics `FT.INFO` reports of the field.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompositeIndex_New`], not written
///    concurrently.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompositeIndex_Stats(index: *const CompositeIndex) -> CompositeIndexStats {
    // SAFETY: guaranteed by 1.
    let stats = unsafe { &*index }.stats();
    CompositeIndexStats {
        records: stats.records,
        distinct_prefixes: stats.distinct_prefixes,
        memory: stats.memory,
    }
}

/// The number of distinct values of attribute `attribute` that have a record, or `0` for a
/// NUMERIC attribute. A value whose records were all collected is not counted, though it keeps
/// its entry in the dictionary.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompositeIndex_New`], not written
///    concurrently.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompositeIndex_DistinctValues(
    index: *const CompositeIndex,
    attribute: usize,
) -> usize {
    // SAFETY: guaranteed by 1.
    let index = unsafe { &*index };
    index
        .dictionary(attribute)
        .map_or(0, composite_index::Dictionary::live_values)
}

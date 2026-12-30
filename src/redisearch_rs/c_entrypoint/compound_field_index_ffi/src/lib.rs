/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! C bindings for the index of a NESTED field.
//!
//! The schema crosses the boundary once, as the number of routing levels and the terminal kind
//! given to [`CompoundFieldIndex_New`]. Indexing is split in two, as for sparse vectors, so that reading the JSON
//! document runs before the spec write lock is taken: the loader fills a [`NestedRows`] element by
//! element, and [`CompoundFieldIndex_IndexDocument`] checks and writes it under the lock.

use std::ffi::{c_char, c_void};

use compound_field_index::{
    CompoundFieldIndex, Element, FloatCompression, IndexParams, MAX_LEVELS, StagedDocument,
    Storage, TagLevel, TerminalId, TerminalKind, TerminalValue,
};
use ffi::t_docId;
use redis_module::{RedisModuleIO, raw};
use tag_index::{DocIdEncoding, OnDiskMode, Tag, TagIndex};

/// The kind of the last sub-field, which every terminal stores.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cheadergen::config(export, prefix_with_name)]
pub enum NestedTerminalKind {
    /// A NUMERIC attribute, in a numeric range tree.
    Numeric = 0,
    /// A TAG attribute, in a tag index.
    Tag = 1,
}

impl NestedTerminalKind {
    /// The terminal kind, with float compression for a numeric terminal when `compress_floats`.
    const fn to_kind(self, compress_floats: bool) -> TerminalKind {
        match self {
            Self::Numeric => TerminalKind::Numeric(if compress_floats {
                FloatCompression::On
            } else {
                FloatCompression::Off
            }),
            Self::Tag => TerminalKind::Tag,
        }
    }
}

/// What indexing one document changed, for the spec's statistics.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[cheadergen::config(export)]
pub struct CompoundIndexOutcome {
    /// Terminals created.
    pub new_terminals: usize,
    /// The change in the number of records, for `numRecords`.
    pub records: i64,
    /// The change in postings memory, in bytes, for `invertedSize`.
    pub size_delta: i64,
    /// The change in the number of posting-list blocks.
    pub block_delta: i64,
}

/// One element's terminal value, owned until the document is indexed.
enum OwnedValue {
    Tag(Vec<u8>),
    Numeric(f64),
}

/// The elements of one document, read from JSON before the spec lock is taken.
///
/// Each element is its keys, pushed in level order, then its terminal value, which ends it.
pub struct NestedRows {
    /// Every element's routing tag values, back to back.
    keys: Vec<Vec<u8>>,
    /// One `(number of keys, value)` per finished element.
    elements: Vec<(usize, OwnedValue)>,
    /// Keys pushed since the last finished element.
    pending: usize,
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

/// Build the empty index of a NESTED field with `num_levels` routing levels, one per TAG
/// sub-field before the last, and the given terminal kind.
///
/// `compress_floats` applies to numeric terminals, and is read from the module configuration once,
/// when the index is built. `on_disk` keeps the terminals' postings in the disk index: documents
/// then go through [`CompoundFieldIndex_StageDocument`]. Returns null when `num_levels` is
/// rejected (too few or too many), after writing a NUL-terminated reason into `err`. Free a
/// non-null result with [`CompoundFieldIndex_Free`].
///
/// # Safety
///
/// 1. `err` is [valid] for writes of `err_len` bytes, or `err_len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_New(
    num_levels: usize,
    terminal: NestedTerminalKind,
    compress_floats: bool,
    on_disk: bool,
    err: *mut c_char,
    err_len: usize,
) -> *mut CompoundFieldIndex {
    let levels = (0..num_levels).map(|_| TagLevel::new()).collect();
    let storage = if on_disk {
        Storage::Disk
    } else {
        Storage::Memory
    };
    match CompoundFieldIndex::with_storage(levels, terminal.to_kind(compress_floats), storage) {
        Ok(index) => Box::into_raw(Box::new(index)),
        Err(e) => {
            // SAFETY: guaranteed by 1.
            unsafe { write_error(err, err_len, &e.to_string()) };
            std::ptr::null_mut()
        }
    }
}

/// Free an index built by [`CompoundFieldIndex_New`]. A null `index` is a no-op.
///
/// # Safety
///
/// 1. `index` is null, or was returned by [`CompoundFieldIndex_New`] and not freed yet.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_Free(index: *mut CompoundFieldIndex) {
    if !index.is_null() {
        // SAFETY: guaranteed by 1.
        drop(unsafe { Box::from_raw(index) });
    }
}

/// An empty set of elements for a field with `num_levels` sub-fields, the terminal included; it
/// only sizes the first allocation. Free it with [`NestedRows_Free`].
#[unsafe(no_mangle)]
pub extern "C" fn NestedRows_New(num_levels: usize) -> *mut NestedRows {
    Box::into_raw(Box::new(NestedRows {
        keys: Vec::with_capacity(num_levels),
        elements: Vec::new(),
        pending: 0,
    }))
}

/// Free a set of elements. A null `rows` is a no-op.
///
/// # Safety
///
/// 1. `rows` is null, or was returned by [`NestedRows_New`] and not freed yet.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NestedRows_Free(rows: *mut NestedRows) {
    if !rows.is_null() {
        // SAFETY: guaranteed by 1.
        drop(unsafe { Box::from_raw(rows) });
    }
}

/// Append a tag key to the current element.
///
/// # Safety
///
/// 1. `rows` is a [valid] pointer returned by [`NestedRows_New`].
/// 2. `value` is [valid] for reads of `len` bytes, or `len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NestedRows_PushTagKey(
    rows: *mut NestedRows,
    value: *const c_char,
    len: usize,
) {
    // SAFETY: guaranteed by 1.
    let rows = unsafe { &mut *rows };
    // SAFETY: guaranteed by 2.
    let bytes = unsafe { bytes(value, len) };
    rows.keys.push(bytes.to_vec());
    rows.pending += 1;
}

/// End the current element with a tag terminal value.
///
/// # Safety
///
/// 1. `rows` is a [valid] pointer returned by [`NestedRows_New`].
/// 2. `value` is [valid] for reads of `len` bytes, or `len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NestedRows_FinishTag(
    rows: *mut NestedRows,
    value: *const c_char,
    len: usize,
) {
    // SAFETY: guaranteed by 1.
    let rows = unsafe { &mut *rows };
    // SAFETY: guaranteed by 2.
    let bytes = unsafe { bytes(value, len) };
    rows.elements
        .push((rows.pending, OwnedValue::Tag(bytes.to_vec())));
    rows.pending = 0;
}

/// End the current element with a numeric terminal value.
///
/// # Safety
///
/// 1. `rows` is a [valid] pointer returned by [`NestedRows_New`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NestedRows_FinishNumeric(rows: *mut NestedRows, value: f64) {
    // SAFETY: guaranteed by 1.
    let rows = unsafe { &mut *rows };
    rows.elements
        .push((rows.pending, OwnedValue::Numeric(value)));
    rows.pending = 0;
}

/// Drop the keys pushed since the last finished element, for an element the loader skips.
///
/// # Safety
///
/// 1. `rows` is a [valid] pointer returned by [`NestedRows_New`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NestedRows_DiscardElement(rows: *mut NestedRows) {
    // SAFETY: guaranteed by 1.
    let rows = unsafe { &mut *rows };
    let keep = rows.keys.len() - rows.pending;
    rows.keys.truncate(keep);
    rows.pending = 0;
}

/// Calls `f` with the elements of `rows`, borrowed from it. Fails, naming the element, when a tag
/// value contains a NUL byte, or when an element does not have `num_levels` keys, one per routing
/// level: the index panics on such a path, which must not happen inside the server.
fn with_elements<R>(
    num_levels: usize,
    rows: &NestedRows,
    f: impl FnOnce(&[Element<'_>]) -> R,
) -> Result<R, String> {
    debug_assert_eq!(rows.pending, 0, "every element is finished before use");
    let keys: Vec<&[u8]> = rows.keys.iter().map(Vec::as_slice).collect();
    let mut elements = Vec::with_capacity(rows.elements.len());
    let mut start = 0;
    for (position, (num_keys, value)) in rows.elements.iter().enumerate() {
        if *num_keys != num_levels {
            return Err(format!(
                "element {position}: expected {num_levels} routing values, got {num_keys}"
            ));
        }
        let value = match value {
            OwnedValue::Numeric(value) => TerminalValue::Numeric(*value),
            OwnedValue::Tag(bytes) => match Tag::new(bytes) {
                Some(tag) => TerminalValue::Tag(tag),
                None => return Err(format!("element {position}: tag value contains a NUL byte")),
            },
        };
        elements.push(Element {
            path: &keys[start..start + num_keys],
            value,
        });
        start += num_keys;
    }
    Ok(f(&elements))
}

/// Check every element of `rows` for a NESTED field with `num_levels` routing levels and the given
/// terminal kind, without writing anything, as [`CompoundFieldIndex_IndexDocument`] will.
///
/// The check needs only the field's shape, never its index, so it runs before the spec lock is
/// taken while another thread may be writing the index.
///
/// Returns `true` when the document would be indexed. Otherwise returns `false` after writing a
/// NUL-terminated reason into `err`.
///
/// # Safety
///
/// 1. `rows` is a [valid] pointer returned by [`NestedRows_New`], with no unfinished element.
/// 2. `err` is [valid] for writes of `err_len` bytes, or `err_len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NestedRows_Check(
    rows: *const NestedRows,
    num_levels: usize,
    terminal: NestedTerminalKind,
    err: *mut c_char,
    err_len: usize,
) -> bool {
    // SAFETY: guaranteed by 1.
    let rows = unsafe { &*rows };
    // Float compression changes how a value is stored, never whether it is accepted.
    let kind = terminal.to_kind(false);
    let checked = with_elements(num_levels, rows, |elements| {
        kind.check_elements(elements).map_err(|e| e.to_string())
    })
    .and_then(|result| result);
    match checked {
        Ok(()) => true,
        Err(message) => {
            // SAFETY: guaranteed by 2.
            unsafe { write_error(err, err_len, &message) };
            false
        }
    }
}

/// Index every element of `rows` for the document `doc_id`.
///
/// `max_depth_range` and `raw_doc_ids` are the module settings a NUMERIC and a TAG field index
/// with: `NUMERIC_TREE_MAX_DEPTH_RANGE` for numeric terminals, and `RAW_DOCID_ENCODING` for the
/// posting lists tag terminals create. On success, writes what changed into `outcome` and returns `true`. On failure the index is
/// unchanged; returns `false` after writing a NUL-terminated reason into `err`.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`], held exclusively (under the
///    spec write lock).
/// 2. `rows` is a [valid] pointer returned by [`NestedRows_New`], with no unfinished element.
/// 3. `outcome` is [valid] for writes.
/// 4. `err` is [valid] for writes of `err_len` bytes, or `err_len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_IndexDocument(
    index: *mut CompoundFieldIndex,
    doc_id: t_docId,
    rows: *const NestedRows,
    max_depth_range: usize,
    raw_doc_ids: bool,
    outcome: *mut CompoundIndexOutcome,
    err: *mut c_char,
    err_len: usize,
) -> bool {
    // SAFETY: guaranteed by 1.
    let index = unsafe { &mut *index };
    // SAFETY: guaranteed by 2.
    let rows = unsafe { &*rows };
    let indexed = with_elements(index.routing().levels().len(), rows, |elements| {
        index
            .index_document(
                doc_id,
                elements,
                IndexParams {
                    max_depth_range,
                    tag_encoding: if raw_doc_ids {
                        DocIdEncoding::Raw
                    } else {
                        DocIdEncoding::Varint
                    },
                },
            )
            .map_err(|e| e.to_string())
    })
    .and_then(|result| result);
    match indexed {
        Ok(delta) => {
            // SAFETY: guaranteed by 3.
            unsafe {
                outcome.write(CompoundIndexOutcome {
                    new_terminals: delta.new_terminals,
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

/// The number of terminals, one per distinct path indexed.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`], not written concurrently.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub const unsafe extern "C" fn CompoundFieldIndex_NumTerminals(
    index: *const CompoundFieldIndex,
) -> usize {
    // SAFETY: guaranteed by 1.
    unsafe { &*index }.routing().num_terminals()
}

/// The id the next terminal created will get. Save it after the terminals, for
/// [`CompoundFieldIndex_RestoreNextTerminalId`].
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`], not written concurrently.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub const unsafe extern "C" fn CompoundFieldIndex_NextTerminalId(
    index: *const CompoundFieldIndex,
) -> u64 {
    // SAFETY: guaranteed by 1.
    unsafe { &*index }.next_terminal_id().get()
}

/// Called once per terminal by [`CompoundFieldIndex_ForEachTerminalById`] with the terminal's
/// id and path: `num_keys` routing values, the `i`-th `key_lens[i]` bytes at `keys[i]`. The
/// arrays are valid for the call only.
pub type CompoundTerminalVisitor = unsafe extern "C" fn(
    ctx: *mut c_void,
    id: u64,
    keys: *const *const c_char,
    key_lens: *const usize,
    num_keys: usize,
);

/// Calls `visit` with every terminal's id and path, in increasing order of id, the order
/// [`CompoundFieldIndex_RestoreTerminal`] takes them in.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`], not written
///    concurrently, nor by `visit`.
/// 2. `visit` is safe to call with `ctx` and the arguments described on
///    [`CompoundTerminalVisitor`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_ForEachTerminalById(
    index: *const CompoundFieldIndex,
    visit: CompoundTerminalVisitor,
    ctx: *mut c_void,
) {
    // SAFETY: guaranteed by 1.
    let index = unsafe { &*index };
    for (id, path) in index.terminals_by_id() {
        let keys: Vec<*const c_char> = path.iter().map(|key| key.as_ptr().cast()).collect();
        let lens: Vec<usize> = path.iter().map(Vec::len).collect();
        // SAFETY: guaranteed by 2; `keys` and `lens` hold `path.len()` entries, each key valid
        // for its length, and outlive the call.
        unsafe { visit(ctx, id.get(), keys.as_ptr(), lens.as_ptr(), path.len()) };
    }
}

/// Recreates a saved terminal, empty, with `id` at the path of `num_keys` routing values, the
/// `i`-th `key_lens[i]` bytes at `keys[i]`. Terminals come in the order
/// [`CompoundFieldIndex_ForEachTerminalById`] gave them; then
/// [`CompoundFieldIndex_RestoreNextTerminalId`] restores the counter.
///
/// The saved state is checked, not trusted. Returns false when it is rejected, after writing a
/// NUL-terminated reason into `err`; the index is then unchanged.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`], not accessed
///    concurrently.
/// 2. `keys` and `key_lens` are [valid] for reads of `num_keys` entries, or `num_keys` is zero.
/// 3. Each `keys[i]` is [valid] for reads of `key_lens[i]` bytes, or `key_lens[i]` is zero.
/// 4. `err` is [valid] for writes of `err_len` bytes, or `err_len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_RestoreTerminal(
    index: *mut CompoundFieldIndex,
    keys: *const *const c_char,
    key_lens: *const usize,
    num_keys: usize,
    id: u64,
    err: *mut c_char,
    err_len: usize,
) -> bool {
    // SAFETY: guaranteed by 1.
    let index = unsafe { &mut *index };
    // A saved path longer than any index is rejected before reading it, so a corrupt count reads
    // nothing out of bounds of what `restore_terminal` would check anyway.
    if num_keys > MAX_LEVELS {
        let message = format!("a terminal path has {num_keys} values, over {MAX_LEVELS}");
        // SAFETY: guaranteed by 4.
        unsafe { write_error(err, err_len, &message) };
        return false;
    }
    // SAFETY: 1. and 2. of `path` by 2. and 3.; 3. holds, as the path is dropped before return.
    let path = unsafe { path(keys, key_lens, num_keys) };
    match index.restore_terminal(&path, TerminalId::new(id)) {
        Ok(()) => true,
        Err(e) => {
            // SAFETY: guaranteed by 4.
            unsafe { write_error(err, err_len, &e.to_string()) };
            false
        }
    }
}

/// Restores the id the next terminal created gets, after
/// [`CompoundFieldIndex_RestoreTerminal`] restored every terminal. Returns false when `next` is
/// below an id in use, after writing a NUL-terminated reason into `err`; the index is then
/// unchanged.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`], not accessed
///    concurrently.
/// 2. `err` is [valid] for writes of `err_len` bytes, or `err_len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_RestoreNextTerminalId(
    index: *mut CompoundFieldIndex,
    next: u64,
    err: *mut c_char,
    err_len: usize,
) -> bool {
    // SAFETY: guaranteed by 1.
    let index = unsafe { &mut *index };
    match index.restore_next_terminal_id(TerminalId::new(next)) {
        Ok(()) => true,
        Err(e) => {
            // SAFETY: guaranteed by 2.
            unsafe { write_error(err, err_len, &e.to_string()) };
            false
        }
    }
}

/// Whether the index keeps its terminals' postings in the disk index, as
/// [`CompoundFieldIndex_New`] was asked to.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`], not written concurrently.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub const unsafe extern "C" fn CompoundFieldIndex_IsOnDisk(
    index: *const CompoundFieldIndex,
) -> bool {
    // SAFETY: guaranteed by 1.
    matches!(unsafe { &*index }.storage(), Storage::Disk)
}

/// The disk writes of one document of a disk index, from [`CompoundFieldIndex_StageDocument`],
/// with their keys laid out for the disk API.
pub struct NestedStagedDocument {
    staged: StagedDocument,
    /// The tag keys, owned here, and the pointers and lengths
    /// [`NestedStagedDocument_TagKeys`] hands out.
    tag_keys: Vec<Vec<u8>>,
    tag_key_ptrs: Vec<*const c_char>,
    tag_key_lens: Vec<usize>,
}

/// Work out the disk writes that index every element of `rows` for the document `doc_id` in a
/// disk index, creating the terminals they go to.
///
/// The caller stages them into the document's disk batch: each numeric terminal's values
/// through `indexNestedNumerics`, the tag keys through `indexTagsWithLengths`. Once the batch
/// commits, [`CompoundFieldIndex_ApplyStaged`] records them in RAM. Free the result with
/// [`NestedStagedDocument_Free`] either way.
///
/// The checks are those of [`CompoundFieldIndex_IndexDocument`], and a routing value holding a
/// NUL byte is rejected too. On a rejection, returns null after writing a NUL-terminated reason
/// into `err`; the index is then unchanged.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`] with `on_disk`, held
///    exclusively (under the spec write lock).
/// 2. `rows` is a [valid] pointer returned by [`NestedRows_New`], with no unfinished element.
/// 3. `err` is [valid] for writes of `err_len` bytes, or `err_len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_StageDocument(
    index: *mut CompoundFieldIndex,
    doc_id: t_docId,
    rows: *const NestedRows,
    err: *mut c_char,
    err_len: usize,
) -> *mut NestedStagedDocument {
    // SAFETY: guaranteed by 1.
    let index = unsafe { &mut *index };
    // SAFETY: guaranteed by 2.
    let rows = unsafe { &*rows };
    let staged = with_elements(index.routing().levels().len(), rows, |elements| {
        index
            .stage_document(doc_id, elements)
            .map_err(|e| e.to_string())
    })
    .and_then(|result| result);
    match staged {
        Ok(staged) => {
            let tag_keys: Vec<Vec<u8>> = staged.tag_keys().collect();
            let tag_key_ptrs = tag_keys.iter().map(|key| key.as_ptr().cast()).collect();
            let tag_key_lens = tag_keys.iter().map(Vec::len).collect();
            Box::into_raw(Box::new(NestedStagedDocument {
                staged,
                tag_keys,
                tag_key_ptrs,
                tag_key_lens,
            }))
        }
        Err(message) => {
            // SAFETY: guaranteed by 3.
            unsafe { write_error(err, err_len, &message) };
            std::ptr::null_mut()
        }
    }
}

/// The number of numeric terminals the document writes to.
///
/// # Safety
///
/// 1. `staged` is a [valid] pointer returned by [`CompoundFieldIndex_StageDocument`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NestedStagedDocument_NumNumericTerminals(
    staged: *const NestedStagedDocument,
) -> usize {
    // SAFETY: guaranteed by 1.
    unsafe { &*staged }.staged.numeric().len()
}

/// The `i`-th numeric terminal the document writes to, in increasing order of id: writes its id
/// into `terminal_id` and returns its `num_values` values, valid until `staged` is freed.
///
/// # Safety
///
/// 1. `staged` is a [valid] pointer returned by [`CompoundFieldIndex_StageDocument`].
/// 2. `i` is below [`NestedStagedDocument_NumNumericTerminals`].
/// 3. `terminal_id` and `num_values` are [valid] for writes.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NestedStagedDocument_NumericTerminal(
    staged: *const NestedStagedDocument,
    i: usize,
    terminal_id: *mut u64,
    num_values: *mut usize,
) -> *const f64 {
    // SAFETY: guaranteed by 1.
    let (id, values) = &unsafe { &*staged }.staged.numeric()[i];
    // SAFETY: guaranteed by 3.
    unsafe { terminal_id.write(id.get()) };
    // SAFETY: guaranteed by 3.
    unsafe { num_values.write(values.len()) };
    values.as_ptr()
}

/// The disk keys of the document's tag postings, each once: writes the arrays of `count` key
/// pointers and lengths into `keys` and `key_lens`, valid until `staged` is freed, and returns
/// `count`. The arrays are what `indexTagsWithLengths` takes.
///
/// # Safety
///
/// 1. `staged` is a [valid] pointer returned by [`CompoundFieldIndex_StageDocument`].
/// 2. `keys` and `key_lens` are [valid] for writes.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NestedStagedDocument_TagKeys(
    staged: *const NestedStagedDocument,
    keys: *mut *const *const c_char,
    key_lens: *mut *const usize,
) -> usize {
    // SAFETY: guaranteed by 1.
    let staged = unsafe { &*staged };
    debug_assert_eq!(staged.tag_keys.len(), staged.tag_key_ptrs.len());
    // SAFETY: guaranteed by 2.
    unsafe { keys.write(staged.tag_key_ptrs.as_ptr()) };
    // SAFETY: guaranteed by 2.
    unsafe { key_lens.write(staged.tag_key_lens.as_ptr()) };
    staged.tag_key_ptrs.len()
}

/// Record in RAM what `staged` wrote, once the disk batch it was staged into has committed:
/// each tag terminal counts its values. Writes what changed into `outcome`: the terminals
/// created and the tag postings added, for `numRecords`, as a TAG field on disk counts them.
///
/// # Safety
///
/// 1. `index` is the [valid] index `staged` was staged on, held exclusively (under the spec
///    write lock held since staging).
/// 2. `staged` is a [valid] pointer returned by [`CompoundFieldIndex_StageDocument`], applied
///    at most once.
/// 3. `outcome` is [valid] for writes.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_ApplyStaged(
    index: *mut CompoundFieldIndex,
    staged: *const NestedStagedDocument,
    outcome: *mut CompoundIndexOutcome,
) {
    // SAFETY: guaranteed by 1.
    let index = unsafe { &mut *index };
    // SAFETY: guaranteed by 2.
    let delta = index.apply_staged(&unsafe { &*staged }.staged);
    // SAFETY: guaranteed by 3.
    unsafe {
        outcome.write(CompoundIndexOutcome {
            new_terminals: delta.new_terminals,
            records: delta.records,
            size_delta: delta.size_delta,
            block_delta: delta.block_delta,
        })
    };
}

/// Free a staged document. A null `staged` is a no-op.
///
/// # Safety
///
/// 1. `staged` is null, or was returned by [`CompoundFieldIndex_StageDocument`] and not freed
///    yet.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NestedStagedDocument_Free(staged: *mut NestedStagedDocument) {
    if !staged.is_null() {
        // SAFETY: guaranteed by 1.
        drop(unsafe { Box::from_raw(staged) });
    }
}

/// The routing values of a terminal's path: `num_keys` values, the `i`-th `key_lens[i]` bytes at
/// `keys[i]`.
///
/// # Safety
///
/// 1. `keys` and `key_lens` are [valid] for reads of `num_keys` entries, or `num_keys` is zero.
/// 2. Each `keys[i]` is [valid] for reads of `key_lens[i]` bytes, or `key_lens[i]` is zero.
/// 3. The caller chooses `'a`, which nothing here bounds: the bytes `keys` points to stay valid
///    and unwritten for all of `'a`.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe fn path<'a>(
    keys: *const *const c_char,
    key_lens: *const usize,
    num_keys: usize,
) -> Vec<&'a [u8]> {
    if num_keys == 0 {
        return Vec::new();
    }
    // SAFETY: guaranteed by 1.
    let keys = unsafe { std::slice::from_raw_parts(keys, num_keys) };
    // SAFETY: guaranteed by 1.
    let key_lens = unsafe { std::slice::from_raw_parts(key_lens, num_keys) };
    keys.iter()
        .zip(key_lens)
        .map(|(&key, &len)| {
            // SAFETY: guaranteed by 2.
            unsafe { bytes(key, len) }
        })
        .collect()
}

/// Save the value counts of the disk tag terminal at the path of `num_keys` routing values, in
/// the layout a TAG field on disk saves its counts in.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`], not written
///    concurrently.
/// 2. `keys`, `key_lens` and `num_keys` name a terminal of `index` that keeps disk tag counts,
///    as [`path`] requires them.
/// 3. `rdb` is a [valid], exclusively accessible Redis RDB writer.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_RdbSaveTagCounts(
    index: *const CompoundFieldIndex,
    keys: *const *const c_char,
    key_lens: *const usize,
    num_keys: usize,
    rdb: *mut raw::RedisModuleIO,
) {
    // SAFETY: guaranteed by 1.
    let index = unsafe { &*index };
    // SAFETY: 1. and 2. of `path` by 2.; 3. holds, as the path is dropped before return.
    let path = unsafe { path(keys, key_lens, num_keys) };
    let counts = index
        .routing()
        .terminal_at(&path)
        .and_then(|terminal| terminal.disk_tags())
        .expect("the caller names a disk tag terminal");
    let mut io = RedisModuleIO::new(rdb);
    counts.save(&mut io);
}

/// Load the value counts [`CompoundFieldIndex_RdbSaveTagCounts`] saved into the disk tag terminal
/// at the path of `num_keys` routing values, which [`CompoundFieldIndex_RestoreTerminal`]
/// recreated empty.
///
/// The saved state is checked, not trusted. Returns false when it cannot be read or is rejected,
/// after writing a NUL-terminated reason into `err`; the index is then unchanged.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`], not accessed
///    concurrently.
/// 2. `keys`, `key_lens` and `num_keys` are as [`path`] requires them.
/// 3. `rdb` is a [valid], exclusively accessible Redis RDB reader.
/// 4. `err` is [valid] for writes of `err_len` bytes, or `err_len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_RdbLoadTagCounts(
    index: *mut CompoundFieldIndex,
    keys: *const *const c_char,
    key_lens: *const usize,
    num_keys: usize,
    rdb: *mut raw::RedisModuleIO,
    err: *mut c_char,
    err_len: usize,
) -> bool {
    // SAFETY: guaranteed by 1.
    let index = unsafe { &mut *index };
    // SAFETY: 1. and 2. of `path` by 2.; 3. holds, as the path is dropped before return.
    let path = unsafe { path(keys, key_lens, num_keys) };
    let mut io = RedisModuleIO::new(rdb);
    let restored = TagIndex::<OnDiskMode>::load(&mut io, false)
        .map_err(|e| format!("tag counts: {e}"))
        .and_then(|counts| {
            index
                .restore_tag_counts(&path, counts)
                .map_err(|e| e.to_string())
        });
    match restored {
        Ok(()) => true,
        Err(message) => {
            // SAFETY: guaranteed by 4.
            unsafe { write_error(err, err_len, &message) };
            false
        }
    }
}

/// Records that a disk index found the numeric terminal `id` holding no values, so the garbage
/// collector can try to drop it. An id recorded twice, or one no terminal has, is harmless.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`], not accessed
///    concurrently.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_MarkNumericTerminalDrained(
    index: *mut CompoundFieldIndex,
    id: u64,
) {
    debug_assert!(!index.is_null(), "index must not be null");
    // SAFETY: guaranteed by 1.
    unsafe { &mut *index }.mark_numeric_terminal_drained(TerminalId::new(id));
}

/// Undo what [`CompoundFieldIndex_StageDocument`] changed in RAM, once the disk batch it was
/// staged into was aborted: the tag terminals it created without values go, and the numeric
/// terminals it wrote to become candidates for the disk GC to drop. Free `staged` afterwards.
///
/// # Safety
///
/// 1. `index` is the [valid] index `staged` was staged on, held exclusively (under the spec
///    write lock held since staging).
/// 2. `staged` is a [valid] pointer returned by [`CompoundFieldIndex_StageDocument`], not
///    applied.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_DiscardStaged(
    index: *mut CompoundFieldIndex,
    staged: *const NestedStagedDocument,
) {
    // SAFETY: guaranteed by 1.
    let index = unsafe { &mut *index };
    // SAFETY: guaranteed by 2.
    index.discard_staged(&unsafe { &*staged }.staged);
}

/// Take `count` postings that compaction removed off the disk tag key of `len` bytes at `key`,
/// a terminal's routing values and the value, as [`NestedStagedDocument_TagKeys`] laid it out.
/// A terminal left without values is dropped. Returns whether the value is left without
/// postings.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`] with `on_disk` and a
///    tag terminal, held exclusively (under the spec write lock).
/// 2. `key` is [valid] for reads of `len` bytes, or `len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_DecrementDiskTag(
    index: *mut CompoundFieldIndex,
    key: *const c_char,
    len: usize,
    count: usize,
) -> bool {
    // SAFETY: guaranteed by 1.
    let index = unsafe { &mut *index };
    // SAFETY: guaranteed by 2.
    index.decrement_disk_tag(unsafe { bytes(key, len) }, count)
}

/// The numeric terminals a disk GC is dropping, from [`CompoundFieldIndex_BeginNumericDrop`].
pub struct NestedNumericDrop {
    ids: Vec<TerminalId>,
    dropped: Vec<TerminalId>,
}

/// Start dropping the numeric terminals the disk index reported drained. For each of the
/// [`NestedNumericDrop_Len`] ids, the disk GC calls `dropNestedNumericTerminal` without the spec
/// lock and reports a drop with [`NestedNumericDrop_MarkDropped`]; then, under the spec write
/// lock again, [`CompoundFieldIndex_FinishNumericDrop`] removes the dropped terminals from RAM.
///
/// # Safety
///
/// 1. `index` is a [valid] pointer returned by [`CompoundFieldIndex_New`], held exclusively
///    (under the spec write lock).
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_BeginNumericDrop(
    index: *mut CompoundFieldIndex,
) -> *mut NestedNumericDrop {
    // SAFETY: guaranteed by 1.
    let ids = unsafe { &mut *index }.begin_numeric_drop();
    Box::into_raw(Box::new(NestedNumericDrop {
        ids,
        dropped: Vec::new(),
    }))
}

/// The number of terminals the drop tries.
///
/// # Safety
///
/// 1. `drop` is a [valid] pointer returned by [`CompoundFieldIndex_BeginNumericDrop`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub const unsafe extern "C" fn NestedNumericDrop_Len(drop: *const NestedNumericDrop) -> usize {
    // SAFETY: guaranteed by 1.
    unsafe { &*drop }.ids.len()
}

/// The id of the `i`-th terminal the drop tries, in increasing order.
///
/// # Safety
///
/// 1. `drop` is a [valid] pointer returned by [`CompoundFieldIndex_BeginNumericDrop`].
/// 2. `i` is below [`NestedNumericDrop_Len`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NestedNumericDrop_Id(drop: *const NestedNumericDrop, i: usize) -> u64 {
    // SAFETY: guaranteed by 1.
    unsafe { &*drop }.ids[i].get()
}

/// Record that the disk index freed the storage of the `i`-th terminal the drop tries.
///
/// # Safety
///
/// 1. `drop` is a [valid] pointer returned by [`CompoundFieldIndex_BeginNumericDrop`], not
///    accessed concurrently.
/// 2. `i` is below [`NestedNumericDrop_Len`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NestedNumericDrop_MarkDropped(drop: *mut NestedNumericDrop, i: usize) {
    // SAFETY: guaranteed by 1.
    let drop = unsafe { &mut *drop };
    let id = drop.ids[i];
    drop.dropped.push(id);
}

/// End the drop and free it: removes from RAM each terminal marked dropped, unless a document
/// was staged to it since the drop began. Returns the number removed.
///
/// # Safety
///
/// 1. `index` is the [valid] index the drop began on, held exclusively (under the spec write
///    lock).
/// 2. `drop` was returned by [`CompoundFieldIndex_BeginNumericDrop`] on `index` and not
///    finished yet.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn CompoundFieldIndex_FinishNumericDrop(
    index: *mut CompoundFieldIndex,
    drop: *mut NestedNumericDrop,
) -> usize {
    // SAFETY: guaranteed by 2.
    let drop = unsafe { Box::from_raw(drop) };
    // SAFETY: guaranteed by 1.
    unsafe { &mut *index }.finish_numeric_drop(&drop.dropped)
}

/// The bytes at `ptr`, or an empty slice when `len` is zero.
///
/// # Safety
///
/// 1. `ptr` is [valid] for reads of `len` bytes, or `len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
const unsafe fn bytes<'a>(ptr: *const c_char, len: usize) -> &'a [u8] {
    if len == 0 {
        &[]
    } else {
        // SAFETY: guaranteed by 1.
        unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) }
    }
}

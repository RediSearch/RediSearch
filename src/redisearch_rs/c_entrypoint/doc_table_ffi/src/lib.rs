/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! C entry points for an index's [`doc_table::DocTable`] of C-layout document
//! metadata records, under the names and signatures of the former C table.
//!
//! Every function documents the spec lock its caller holds: the read lock for a
//! `const DocTable *`, the write lock for a `DocTable *`.

#![warn(
    clippy::unwrap_used,
    clippy::dbg_macro,
    clippy::todo,
    clippy::unimplemented,
    clippy::print_stdout,
    clippy::panic,
    clippy::unnecessary_safety_comment,
    clippy::ptr_as_ptr,
    clippy::borrow_as_ptr,
    clippy::ref_as_ptr,
    clippy::indexing_slicing
)]

use std::{
    ffi::{CString, c_char, c_int, c_void},
    num::NonZeroUsize,
    ptr::{self, NonNull},
    slice,
};

use deleted_docs::DeletedDocs;
use doc_table::{KeyMapCursor, MapActivation, PendingDeletion, RecordFlags};
use document::DocumentType;
use document_metadata::OwnedDocumentMetadata;
use ffi::{RSDocumentFlags, RSDocumentMetadata, t_expirationTimePoint};
use redis_module::raw::{self, RedisModuleIO};
use rqe_core::DocId;
use slots_tracker::{SlotRange, SlotRangeArray};
use sorting_vector::RSSortingVector;
use ttl_table::FieldExpirations;
use ttl_table_ffi::FieldExpirationSlice;

/// The first legacy encoding that saves the bucket limit in the header.
#[cfg(feature = "test_utils")]
const LEGACY_COMPACTED_ENCODING: c_int = 12;

/// The production table of C-layout document metadata records.
pub type RecordTable = doc_table::DocTable;

/// The table a [`DocTable`] handle owns.
pub struct DocTableState(RecordTable);

/// A by-value handle to a document table, embedded in each index spec.
///
/// A zeroed handle owns no table: it reads as an empty table and frees as a no-op.
#[repr(C)]
pub struct DocTable {
    /// Null, or the table created with this handle.
    state: *mut DocTableState,
}

const _: () = assert!(
    size_of::<DocTable>() == size_of::<ffi::DocTable>()
        && align_of::<DocTable>() == align_of::<ffi::DocTable>()
);

impl DocTable {
    /// Wraps `table` in a handle, to be released with [`DocTable_Free`].
    pub fn new(table: RecordTable) -> Self {
        Self {
            state: Box::into_raw(Box::new(DocTableState(table))),
        }
    }

    /// The table, or `None` for a zeroed handle.
    pub const fn table(&self) -> Option<&RecordTable> {
        // SAFETY: A non-null state is the live box created by `new` (type invariant).
        match unsafe { self.state.as_ref() } {
            Some(state) => Some(&state.0),
            None => None,
        }
    }

    /// The table for mutation, or `None` for a zeroed handle.
    pub const fn table_mut(&mut self) -> Option<&mut RecordTable> {
        // SAFETY: A non-null state is the live box created by `new`, and `&mut self`
        // makes this borrow exclusive.
        match unsafe { self.state.as_mut() } {
            Some(state) => Some(&mut state.0),
            None => None,
        }
    }

    /// A handle to a table without records whose greatest assigned ID is `max_id`, for
    /// tests that cannot create C records.
    ///
    /// Only the legacy load sets the greatest ID without assigning it, so this feeds it a
    /// header with no records.
    #[cfg(feature = "test_utils")]
    pub fn with_max_id(max_id: DocId) -> Self {
        let mut bytes = Vec::new();
        let mut cursor = std::io::Cursor::new(&mut bytes);
        let mut io = &mut cursor;
        // The count includes the unused ID zero, then the greatest ID and the bucket limit.
        for value in [1, max_id, max_id.max(1)] {
            rdb_io::RdbIO::write_u64(&mut io, value);
        }
        cursor.set_position(0);
        let mut table = RecordTable::new(0, NonZeroUsize::MIN, false);
        table
            .load_legacy(&mut &mut cursor, LEGACY_COMPACTED_ENCODING, 0)
            .expect("a header without records loads");
        Self::new(table)
    }

    /// Converts the handle into the representation bindgen generates for C structs.
    pub const fn into_ffi(self) -> ffi::DocTable {
        ffi::DocTable {
            state: self.state.cast(),
        }
    }

    /// Views a handle embedded in a C struct.
    ///
    /// # Safety
    /// 1. `handle` is zeroed or was created by [`NewDocTable`] or [`DocTable::new`], and has
    ///    not been freed.
    /// 2. The caller holds the spec read lock for the borrow, so no writer changes the table.
    pub const unsafe fn from_ffi(handle: &ffi::DocTable) -> &Self {
        // SAFETY: (1) Both types are the same C struct with one pointer field.
        unsafe { ptr::from_ref(handle).cast::<Self>().as_ref() }
            .expect("a pointer made from a reference is non-null")
    }

    /// Views a handle embedded in a C struct for mutation.
    ///
    /// # Safety
    /// 1. `handle` is zeroed or was created by [`NewDocTable`] or [`DocTable::new`], and has
    ///    not been freed.
    /// 2. The caller holds the spec write lock for the borrow, so no reader observes the table.
    pub const unsafe fn from_ffi_mut(handle: &mut ffi::DocTable) -> &mut Self {
        // SAFETY: (1) Both types are the same C struct with one pointer field.
        unsafe { ptr::from_mut(handle).cast::<Self>().as_mut() }
            .expect("a pointer made from a reference is non-null")
    }
}

/// The opaque position of a key-map backfill, owned by a [`DocTableKeyMapIterator`].
pub struct DocTableKeyMapCursor(KeyMapCursor);

/// A backfill task's position across key-map batches. Zero-initialized by its task.
#[cheadergen::config(export)]
#[repr(C)]
pub struct DocTableKeyMapIterator {
    /// Null before the first batch and after the last; otherwise the boxed position.
    cursor: *mut DocTableKeyMapCursor,
}

/// Whether starting the key map requires a backfill task.
#[cheadergen::config(prefix_with_name)]
#[repr(C)]
pub enum DocKeyMapActivation {
    /// A task is already building the map, or the map is ready.
    Unchanged,
    /// The table was empty, so the map is ready.
    Ready,
    /// A background task must add the existing documents.
    NeedsBackfill,
}

/// A slot deletion announced to readers, whose documents are hidden until it is removed.
pub type PendingSlotDeletion = PendingDeletion;

/// Receives each record a traversal visits; the record is pinned only during the call.
pub type DocTableRecordCallback =
    unsafe extern "C" fn(ctx: *mut c_void, dmd: *const RSDocumentMetadata);

#[track_caller]
fn debug_assert_non_null<T>(pointer: *const T) {
    debug_assert!(!pointer.is_null(), "FFI pointer is null");
}

/// The table behind `t`, or `None` for a zeroed handle.
///
/// # Safety
/// 1. `t` is [valid] for reads of a handle that is zeroed or live, and the caller
///    holds the spec read lock (or write lock) for `'a`.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe fn table<'a>(t: *const DocTable) -> Option<&'a RecordTable> {
    debug_assert_non_null(t);
    // SAFETY: (1) The handle is readable and its table unchanged while the lock is held.
    unsafe { t.as_ref() }?.table()
}

/// The table behind `t` for mutation.
///
/// # Safety
/// 1. `t` is [valid] for writes of a live handle, and the caller holds the spec write
///    lock for `'a`.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe fn table_mut<'a>(t: *mut DocTable) -> &'a mut RecordTable {
    debug_assert_non_null(t);
    // SAFETY: (1) The write lock makes this the only access to the handle and its table.
    unsafe { t.as_mut() }
        .and_then(DocTable::table_mut)
        .expect("document table was created")
}

/// The binary bytes at `data`.
///
/// # Safety
/// 1. `data` is [valid] for reads of `len` bytes that stay unchanged for `'a`, or `len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe fn bytes<'a>(data: *const c_char, len: usize) -> &'a [u8] {
    if len == 0 {
        return &[];
    }
    debug_assert_non_null(data);
    // SAFETY: (1) The caller supplies `len` readable bytes.
    unsafe { slice::from_raw_parts(data.cast(), len) }
}

/// The record behind a non-null metadata pointer.
const fn record(dmd: *const RSDocumentMetadata) -> NonNull<RSDocumentMetadata> {
    NonNull::new(dmd.cast_mut()).expect("document metadata is non-null")
}

/// The ID of a record pinned by the caller.
///
/// # Safety
/// 1. `dmd` is [valid] for an initialized record pinned throughout the call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe fn record_id(dmd: *const RSDocumentMetadata) -> DocId {
    // SAFETY: (1) The ID is in the initialized prefix and never changes.
    unsafe { OwnedDocumentMetadata::header(record(dmd)) }.id
}

/// Nanoseconds since the epoch, keeping `{0, 0}` as zero ("no expiration").
const fn timestamp_ns(time: &t_expirationTimePoint) -> i64 {
    time.tv_sec
        .wrapping_mul(1_000_000_000)
        .wrapping_add(time.tv_nsec)
}

/// The ranges following a slot range array's header.
///
/// # Safety
/// 1. `slots` points to an aligned array with a nonnegative count, [valid] for reads of
///    its header and ranges for `'a`.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe fn slot_ranges<'a>(slots: *const SlotRangeArray) -> &'a [SlotRange] {
    // SAFETY: (1) The header is readable.
    let header = unsafe { slots.as_ref() }.expect("slot ranges are non-null");
    let len = usize::try_from(header.num_ranges).expect("range count is nonnegative");
    // SAFETY: (1) The ranges follow the header in the same allocation.
    let ranges = unsafe { slots.add(1) }.cast::<SlotRange>();
    // SAFETY: (1) `len` initialized ranges are readable there.
    unsafe { slice::from_raw_parts(ranges, len) }
}

/// Creates a table with `cap` initial buckets that grows to at most `max_size` buckets.
/// `track_deleted` records removed IDs for the in-process GC.
#[unsafe(no_mangle)]
pub extern "C" fn NewDocTable(cap: usize, max_size: usize, track_deleted: bool) -> DocTable {
    let max_size = NonZeroUsize::new(max_size).expect("document table needs a bucket limit");
    DocTable::new(RecordTable::new(cap, max_size, track_deleted))
}

/// Frees the table and releases its reference to each document. A zeroed handle is a no-op.
///
/// # Safety
/// 1. `t` is [valid] for writes of a zeroed or live handle, which nothing else accesses.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_Free(t: *mut DocTable) {
    debug_assert_non_null(t);
    // SAFETY: (1) The handle is exclusively accessible.
    let handle = unsafe { t.as_mut() }.expect("document table handle is non-null");
    let state = std::mem::replace(&mut handle.state, ptr::null_mut());
    if !state.is_null() {
        // SAFETY: (1) A non-null state is the live box created with the handle.
        drop(unsafe { Box::from_raw(state) });
    }
}

/// Stops recording removed IDs and frees those recorded.
///
/// # Safety
/// 1. As for [`table_mut`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_StopTrackingDeleted(t: *mut DocTable) {
    // SAFETY: (1)
    unsafe { table_mut(t) }.stop_tracking_deleted();
}

/// The IDs removed from the table that the in-process GC has not collected, or null
/// when the table does not track them.
///
/// # Safety
/// 1. As for [`table`]; the set lives until the next write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_DeletedDocs(t: *const DocTable) -> *const DeletedDocs {
    // SAFETY: (1)
    unsafe { table(t) }
        .and_then(RecordTable::deleted_ids)
        .map_or(ptr::null(), ptr::from_ref)
}

/// The reported size of the removed-ID set; zero when the table tracks no deletions.
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_DeletedDocsMemoryUsage(t: *const DocTable) -> usize {
    // SAFETY: (1)
    unsafe { table(t) }
        .and_then(RecordTable::deleted_ids)
        .map_or(0, DeletedDocs::memory_usage)
}

/// Enables key lookup. The caller has checked that the index is in memory.
///
/// # Safety
/// 1. As for [`table_mut`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_StartKeyMap(t: *mut DocTable) -> DocKeyMapActivation {
    // SAFETY: (1)
    match unsafe { table_mut(t) }.start_key_map() {
        MapActivation::Unchanged => DocKeyMapActivation::Unchanged,
        MapActivation::Ready => DocKeyMapActivation::Ready,
        MapActivation::NeedsBackfill => DocKeyMapActivation::NeedsBackfill,
    }
}

/// Adds at most `budget` documents (or empty buckets) to a key map being built.
/// Returns whether the map is ready. Use one iterator for the whole backfill.
///
/// # Safety
/// 1. As for [`table_mut`].
/// 2. `iter` is [valid] for writes, zero-initialized before the first batch, and used
///    only with this table.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_BuildKeyMapBatch(
    t: *mut DocTable,
    iter: *mut DocTableKeyMapIterator,
    budget: usize,
) -> bool {
    debug_assert_non_null(iter);
    // SAFETY: (2) The iterator is writable and exclusively owned by the task.
    let iter = unsafe { iter.as_mut() }.expect("key map iterator is non-null");
    let mut cursor = if iter.cursor.is_null() {
        KeyMapCursor::default()
    } else {
        // SAFETY: (2) A non-null cursor is the box this function left for the next batch.
        unsafe { Box::from_raw(iter.cursor) }.0
    };
    iter.cursor = ptr::null_mut();
    // SAFETY: (1)
    let table = unsafe { table_mut(t) };
    // SAFETY: (2) The cursor started empty and has only been used with this table.
    let ready = unsafe { table.build_key_map_batch(&mut cursor, budget) };
    if !ready {
        iter.cursor = Box::into_raw(Box::new(DocTableKeyMapCursor(cursor)));
    }
    ready
}

/// Releases a backfill's position on completion or cancellation, even after the table
/// was freed. A later batch would restart the backfill.
///
/// # Safety
/// 1. `iter` is [valid] for writes and was only passed to [`DocTable_BuildKeyMapBatch`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_KeyMapIteratorReleaseNext(iter: *mut DocTableKeyMapIterator) {
    debug_assert_non_null(iter);
    // SAFETY: (1) The iterator is writable and exclusively owned by the task.
    let iter = unsafe { iter.as_mut() }.expect("key map iterator is non-null");
    let cursor = std::mem::replace(&mut iter.cursor, ptr::null_mut());
    if !cursor.is_null() {
        // SAFETY: (1) A non-null cursor is the box a batch left; it is released once.
        drop(unsafe { Box::from_raw(cursor) });
    }
}

/// Whether the key map holds every document, so that [`DocTable_GetIdByKey`] may be used.
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_KeyMapReady(t: *const DocTable) -> bool {
    // SAFETY: (1)
    unsafe { table(t) }.is_some_and(RecordTable::key_map_ready)
}

/// The visible document with this binary key, or 0. The key map is ready.
///
/// # Safety
/// 1. As for [`table`].
/// 2. `key` is [valid] for reads of `len` bytes, or `len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_GetIdByKey(
    t: *const DocTable,
    key: *const c_char,
    len: usize,
) -> DocId {
    // SAFETY: (1)
    let table = unsafe { table(t) };
    // SAFETY: (2)
    let key = unsafe { bytes(key, len) };
    table
        .and_then(|table| {
            table
                .id_by_key(key)
                .expect("key lookups require a ready key map")
        })
        .unwrap_or(0)
}

/// The key map's allocation, including unused capacity; zero when it is disabled.
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_KeyMapMemoryUsage(t: *const DocTable) -> usize {
    // SAFETY: (1)
    unsafe { table(t) }.map_or(0, RecordTable::key_map_memory_usage)
}

/// The reported size of the table, its buckets, records, keys, payloads and pending
/// slot deletions. Sort values are reported by [`DocTable_SortablesMemoryUsage`].
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_MemoryUsage(t: *const DocTable) -> usize {
    // SAFETY: (1)
    unsafe { table(t) }.map_or(0, RecordTable::memory_usage)
}

/// The reported size of the documents' sort values.
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_SortablesMemoryUsage(t: *const DocTable) -> usize {
    // SAFETY: (1)
    unsafe { table(t) }.map_or(0, RecordTable::sortables_memory_usage)
}

/// The number of documents, including those hidden by pending slot deletions.
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_Size(t: *const DocTable) -> usize {
    // SAFETY: (1)
    unsafe { table(t) }.map_or(0, RecordTable::len)
}

/// The number of addressable buckets. IDs from the bucket limit on share buckets.
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_Capacity(t: *const DocTable) -> usize {
    // SAFETY: (1)
    unsafe { table(t) }.map_or(0, RecordTable::capacity)
}

/// Whether the table holds no documents.
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_IsEmpty(t: *const DocTable) -> bool {
    // SAFETY: (1)
    unsafe { table(t) }.is_none_or(RecordTable::is_empty)
}

/// The greatest ID assigned so far, including deleted documents.
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_GetMaxDocId(t: *const DocTable) -> DocId {
    // SAFETY: (1)
    unsafe { table(t) }.map_or(0, RecordTable::max_id)
}

/// A new reference to the document's metadata, or null if it is absent or hidden by a
/// pending slot deletion. Release it with `DMD_Return`.
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_Borrow(
    t: *const DocTable,
    doc_id: DocId,
) -> *const RSDocumentMetadata {
    // SAFETY: (1)
    unsafe { table(t) }
        .and_then(|table| table.borrow(doc_id))
        .map_or(ptr::null(), |record| record.into_pointer().as_ptr())
}

/// Whether the document is in the table. Unlike [`DocTable_Borrow`] it ignores pending
/// slot deletions: GC and the indexer treat those documents as present until deleted.
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_Exists(t: *const DocTable, doc_id: DocId) -> bool {
    // SAFETY: (1)
    unsafe { table(t) }.is_some_and(|table| table.exists(doc_id))
}

/// The head of the bucket `doc_id` would be found in, without a reference, or null.
/// Only for prefetching: the record may not be `doc_id`'s.
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_GetBucketHead(
    t: *const DocTable,
    doc_id: DocId,
) -> *const RSDocumentMetadata {
    // SAFETY: (1)
    unsafe { table(t) }
        .and_then(|table| table.bucket_head(table.bucket_index(doc_id)))
        .map_or(ptr::null(), |head| head.as_ptr())
}

/// Calls `cb` for every record in the complete buckets from `begin` up to `end`, or up to
/// the table's capacity if that is smaller. Returns how many records it visited.
///
/// # Safety
/// 1. As for [`table`]; `cb` must not change the table.
/// 2. `cb` may be called with `ctx` any number of times.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_VisitBuckets(
    t: *const DocTable,
    begin: usize,
    end: usize,
    cb: DocTableRecordCallback,
    ctx: *mut c_void,
) -> usize {
    // SAFETY: (1)
    let Some(table) = (unsafe { table(t) }) else {
        return 0;
    };
    let mut visited = 0;
    for (dmd, _) in table.records_in_buckets(begin..end) {
        // SAFETY: (1, 2) The table pins the record while the callback runs.
        unsafe { cb(ctx, dmd.as_ptr()) };
        visited += 1;
    }
    visited
}

/// Assigns the next ID to a new document and returns its metadata with a reference for
/// the caller, besides the table's own. Callers detect existing documents beforehand.
///
/// # Safety
/// 1. As for [`table_mut`].
/// 2. `key` is [valid] for reads of `key_len` bytes, and `payload` is null or [valid] for
///    reads of `payload_size` bytes.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_Put(
    t: *mut DocTable,
    key: *const c_char,
    key_len: usize,
    score: f64,
    flags: RSDocumentFlags,
    payload: *const c_char,
    payload_size: usize,
    type_: DocumentType,
) -> *mut RSDocumentMetadata {
    // SAFETY: (2)
    let key = unsafe { bytes(key, key_len) };
    // SAFETY: (2)
    let payload = (!payload.is_null()).then(|| unsafe { bytes(payload, payload_size) });
    let flags = RecordFlags::from_bits_retain(flags as u8);
    // SAFETY: (1)
    let table = unsafe { table_mut(t) };
    table
        .put(key, score as f32, flags, payload, type_)
        .into_pointer()
        .as_ptr()
}

/// Removes the document and passes the table's reference to the caller, or returns null.
///
/// # Safety
/// 1. As for [`table_mut`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_DeleteById(
    t: *mut DocTable,
    doc_id: DocId,
) -> *mut RSDocumentMetadata {
    // SAFETY: (1)
    unsafe { table_mut(t) }
        .delete(doc_id)
        .map_or(ptr::null_mut(), |record| record.into_pointer().as_ptr())
}

/// Replaces the stored key of a document after a rename. No-op if it is absent.
///
/// # Safety
/// 1. As for [`table_mut`].
/// 2. `key` is [valid] for reads of `len` bytes, or `len` is zero.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_SetKeyById(
    t: *mut DocTable,
    doc_id: DocId,
    key: *const c_char,
    len: usize,
) {
    // SAFETY: (2)
    let key = unsafe { bytes(key, len) };
    // SAFETY: (1)
    unsafe { table_mut(t) }.rename(doc_id, key);
}

/// Copies a payload into a document. Returns 0 for null metadata or data, or for a
/// document without a payload slot; otherwise 1.
///
/// # Safety
/// 1. As for [`table_mut`].
/// 2. `dmd` is null or a document of this table, pinned by the caller.
/// 3. `data` is null or [valid] for reads of `len` bytes.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_SetPayload(
    t: *mut DocTable,
    dmd: *mut RSDocumentMetadata,
    data: *const c_char,
    len: usize,
) -> c_int {
    if dmd.is_null() || data.is_null() {
        return 0;
    }
    // SAFETY: (2)
    let id = unsafe { record_id(dmd) };
    // SAFETY: (3)
    let data = unsafe { bytes(data, len) };
    // SAFETY: (1)
    unsafe { table_mut(t) }.set_payload(id, Some(data)).into()
}

/// Removes a document's payload while keeping its slot. Null metadata is a no-op.
///
/// # Safety
/// 1. As for [`table_mut`].
/// 2. `dmd` is null or a document of this table, pinned by the caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_ClearPayload(t: *mut DocTable, dmd: *mut RSDocumentMetadata) {
    if dmd.is_null() {
        return;
    }
    // SAFETY: (2)
    let id = unsafe { record_id(dmd) };
    // SAFETY: (1)
    unsafe { table_mut(t) }.set_payload(id, None);
}

/// Gives a document its sort values. Returns 0 for null metadata, otherwise 1.
///
/// # Safety
/// 1. As for [`table_mut`].
/// 2. `dmd` is null or a document of this table, pinned by the caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_SetSortingVector(
    t: *mut DocTable,
    dmd: *mut RSDocumentMetadata,
    v: RSSortingVector,
) -> c_int {
    if dmd.is_null() {
        return 0;
    }
    // SAFETY: (2)
    let id = unsafe { record_id(dmd) };
    // SAFETY: (1)
    unsafe { table_mut(t) }.set_sorting_vector(id, v).into()
}

/// Gives a document the byte offsets of its tokens, for highlighting.
///
/// # Safety
/// 1. `dmd` is null or a record pinned by the caller, who holds the spec write lock or
///    has not published the record.
/// 2. `offsets` is null or owned by the caller, who transfers it to the record.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_SetByteOffsets(
    dmd: *mut RSDocumentMetadata,
    offsets: *mut ffi::RSByteOffsets,
) {
    if let Some(dmd) = NonNull::new(dmd) {
        // SAFETY: (1, 2)
        unsafe { document_metadata::set_byte_offsets(dmd, offsets) };
    }
}

/// Sets only the document-level expiration, leaving field expirations untouched.
/// Safe under the spec read lock: the store is atomic.
///
/// # Safety
/// 1. `dmd` is [valid] for a record pinned by the caller.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_SetDocExpiration(
    dmd: *mut RSDocumentMetadata,
    ttl: t_expirationTimePoint,
) {
    // SAFETY: (1)
    unsafe { OwnedDocumentMetadata::set_expiration(record(dmd), timestamp_ns(&ttl)) };
}

/// Replaces the field expirations of a document, taking ownership of `fields`. An empty
/// list removes the entry.
///
/// # Safety
/// 1. As for [`table_mut`].
/// 2. `dmd` is [valid] for a document pinned by the caller.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_UpdateFieldExpiration(
    t: *mut DocTable,
    dmd: *mut RSDocumentMetadata,
    fields: FieldExpirations,
) {
    // SAFETY: (2)
    let id = unsafe { record_id(dmd) };
    // SAFETY: (1)
    unsafe { table_mut(t) }.update_fields(id, fields);
}

/// Sets the document-level expiration and replaces the field expirations, taking
/// ownership of `fields`.
///
/// # Safety
/// 1. As for [`table_mut`].
/// 2. `dmd` is [valid] for a document pinned by the caller.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_UpdateExpiration(
    t: *mut DocTable,
    dmd: *mut RSDocumentMetadata,
    ttl: t_expirationTimePoint,
    fields: FieldExpirations,
) {
    // SAFETY: (2) The pinned document is the record `DocTable_SetDocExpiration` needs.
    unsafe { DocTable_SetDocExpiration(dmd, ttl) };
    // SAFETY: (1, 2)
    unsafe { DocTable_UpdateFieldExpiration(t, dmd, fields) };
}

/// Whether the document-level expiration has passed at `expiration_point`.
///
/// # Safety
/// 1. `dmd` is [valid] for a record pinned by the caller.
/// 2. `expiration_point` is [valid] for reads.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_IsDocExpired(
    _t: *mut DocTable,
    dmd: *const RSDocumentMetadata,
    expiration_point: *mut t_expirationTimePoint,
) -> bool {
    // SAFETY: (2)
    let now = timestamp_ns(
        unsafe { expiration_point.as_ref() }.expect("expiration_point must not be NULL"),
    );
    // SAFETY: (1)
    unsafe { OwnedDocumentMetadata::is_expired(record(dmd), now) }
}

/// Clears every document-level and field-level expiration.
///
/// # Safety
/// 1. As for [`table_mut`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_ClearExpirationData(t: *mut DocTable) {
    // SAFETY: (1)
    unsafe { table_mut(t) }.clear_expirations();
}

/// The field expirations of a document; empty when it has none. The slice is borrowed
/// from the table until its next write.
///
/// # Safety
/// 1. As for [`table`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_GetFieldExpirations<'a>(
    t: *const DocTable,
    doc_id: DocId,
) -> FieldExpirationSlice<'a> {
    // SAFETY: (1)
    match unsafe { table(t) }.and_then(RecordTable::field_ttls) {
        // SAFETY: (1) The table is live and unchanged while the lock is held.
        Some(ttls) => unsafe { ttl_table_ffi::TimeToLiveTable_GetFieldExpirations(ttls, doc_id) },
        None => ttl_table_ffi::FieldExpirationsSlice_Empty(),
    }
}

/// Hides every document in `slots` with an ID up to the current maximum, until the
/// returned request is removed. `slots` is copied.
///
/// # Safety
/// 1. As for [`table_mut`].
/// 2. `slots` is a valid range array, as for [`slot_ranges`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_AddPendingDeletion(
    t: *mut DocTable,
    slots: *const SlotRangeArray,
) -> *mut PendingSlotDeletion {
    // SAFETY: (2)
    let ranges = unsafe { slot_ranges(slots) };
    // SAFETY: (1)
    unsafe { table_mut(t) }.add_pending(ranges).as_ptr()
}

/// Removes and frees a request returned by [`DocTable_AddPendingDeletion`].
///
/// # Safety
/// 1. As for [`table_mut`].
/// 2. `pending` was added to this table and not yet removed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_RemovePendingDeletion(
    t: *mut DocTable,
    pending: *mut PendingSlotDeletion,
) {
    let pending = NonNull::new(pending).expect("pending slot deletion is non-null");
    // SAFETY: (1)
    let removed = unsafe { table_mut(t) }.remove_pending(pending);
    assert!(removed, "pending slot deletion is not in this table");
}

/// Whether a pending slot deletion hides this document.
///
/// # Safety
/// 1. As for [`table`].
/// 2. `dmd` is [valid] for a record pinned by the caller.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_IsDocPendingDeletion(
    t: *const DocTable,
    dmd: *const RSDocumentMetadata,
) -> bool {
    // SAFETY: (1)
    let Some(table) = (unsafe { table(t) }) else {
        return false;
    };
    // SAFETY: (2)
    let header = unsafe { OwnedDocumentMetadata::header(record(dmd)) };
    table.has_pending() && table.is_pending(header.id, header.slot)
}

/// Whether the request covers the document: its slot is in the request's ranges and its
/// ID is not after the request's cutoff.
///
/// # Safety
/// 1. `pending` is a live request; the caller holds the spec read or write lock.
/// 2. `dmd` is [valid] for a record pinned by the caller.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn PendingSlotDeletion_Covers(
    pending: *const PendingSlotDeletion,
    dmd: *const RSDocumentMetadata,
) -> bool {
    // SAFETY: (1)
    let pending = unsafe { pending.as_ref() }.expect("pending slot deletion is non-null");
    // SAFETY: (2)
    let header = unsafe { OwnedDocumentMetadata::header(record(dmd)) };
    pending.covers(header.id, header.slot)
}

/// Frees a record after its last reference was released. Use `DMD_Return` instead.
///
/// # Safety
/// 1. `dmd` is a record whose last reference was released, with the ownership
///    [`document_metadata::free_record`] requires.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DMD_Free(dmd: *const RSDocumentMetadata) {
    // SAFETY: (1)
    unsafe { document_metadata::free_record(record(dmd)) };
}

/// Loads a pre-2.0 table into an empty one, for the legacy index upgrade. Encodings that
/// did not save a bucket limit use the configured maximum table size. Returns `REDISMODULE_ERR`, after
/// logging the reason, if the RDB is malformed or a read fails.
///
/// # Safety
/// 1. As for [`table_mut`].
/// 2. `rdb` is the [valid] I/O handle of the RDB load in progress.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocTable_LegacyRdbLoad(
    t: *mut DocTable,
    rdb: *mut RedisModuleIO,
    encver: c_int,
) -> c_int {
    debug_assert_non_null(rdb);
    // SAFETY: RDB loading runs on the main thread, which owns the global configuration.
    let max_configured = unsafe { ffi::RSGlobalConfig.maxDocTableSize };
    let mut io = redis_module::RedisModuleIO::new(rdb);
    // SAFETY: (1)
    let Err(err) = unsafe { table_mut(t) }.load_legacy(&mut io, encver, max_configured) else {
        return raw::REDISMODULE_OK as c_int;
    };
    let message =
        CString::new(format!("DocTable_LegacyRdbLoad: {err}")).expect("messages have no NUL");
    // SAFETY: The module API entry point is published before any RDB load.
    let log = unsafe { raw::RedisModule_LogIOError }.expect("Redis logger is installed");
    // SAFETY: (2) The handle is live, and the one variadic argument matches `%s`.
    unsafe { log(rdb, c"warning".as_ptr(), c"%s".as_ptr(), message.as_ptr()) };
    raw::REDISMODULE_ERR as c_int
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_expose_their_table_and_zeroed_handles_do_not() {
        let mut handle = DocTable::with_max_id(7);
        assert_eq!(handle.table().map(RecordTable::max_id), Some(7));
        assert!(handle.table_mut().is_some());
        let zeroed = DocTable {
            state: ptr::null_mut(),
        };
        assert!(zeroed.table().is_none());
        // SAFETY: `handle` is live and freed once.
        unsafe { DocTable_Free(&raw mut handle) };
    }

    #[test]
    #[should_panic(expected = "FFI pointer is null")]
    fn null_ffi_pointers_are_rejected() {
        debug_assert_non_null(ptr::null::<DocTable>());
    }

    #[test]
    fn timestamps_are_nanoseconds_since_the_epoch() {
        let time = t_expirationTimePoint {
            tv_sec: 2,
            tv_nsec: 5,
        };
        assert_eq!(timestamp_ns(&time), 2_000_000_005);
    }
}

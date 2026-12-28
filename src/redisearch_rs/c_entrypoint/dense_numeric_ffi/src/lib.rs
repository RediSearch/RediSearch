/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The document table owns a direct-addressed store. A GC worker can take
//! exclusive ownership of detached empty chunks before dropping the spec lock.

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

use dense_numeric::{DenseStore, Detached};

/// Number of document IDs covered by one chunk.
#[cheadergen::config(export)]
pub const DENSE_NUMERIC_BLOCK_SIZE: usize = dense_numeric::BLOCK_SIZE;

/// The index's live bits and numeric columns.
#[derive(Default)]
#[repr(transparent)]
pub struct DenseNumericColumns(DenseStore);

/// Detached chunks owned exclusively by the GC worker.
pub struct DenseNumericBatch(Detached);

#[track_caller]
fn check_handle<T>(p: *const T) {
    debug_assert!(!p.is_null() && p.is_aligned());
}

/// Create an empty store. Release it with [`DenseNumericColumns_Free`].
#[unsafe(no_mangle)]
pub extern "C" fn DenseNumericColumns_New() -> *mut DenseNumericColumns {
    Box::into_raw(Box::default())
}

/// Release every attached chunk and the directory.
///
/// # Safety
/// 1. `store` is a live result of [`DenseNumericColumns_New`], exclusively owned
///    by the caller. No further access through it or its columns is permitted.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_Free(store: *mut DenseNumericColumns) {
    check_handle(store);
    // SAFETY: (1) returns the unique allocation from Box::into_raw exactly once.
    drop(unsafe { Box::from_raw(store) });
}

/// Add a schema field once. All existing rows start missing in that column.
///
/// # Safety
/// 1. `store` is a live, exclusively accessible result of [`DenseNumericColumns_New`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_Register(
    store: *mut DenseNumericColumns,
    field: usize,
    field_count: usize,
) {
    check_handle(store);
    // SAFETY: (1) the schema writer holds exclusive access to the store.
    let store = unsafe { store.as_mut() }.expect("live store");
    store.0.register(field, field_count);
}

/// Mark a new ID live with all values missing. IDs may be seeded out of order
/// at registration. Subsequent insertions must use fresh, increasing IDs.
///
/// # Safety
/// 1. `store` is live and exclusively accessible.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_Insert(store: *mut DenseNumericColumns, id: u64) {
    check_handle(store);
    // SAFETY: (1) the document writer has exclusive access to the store.
    unsafe { &mut *store }.0.insert(id);
}

/// Erase a previously inserted live document. No other ID moves.
///
/// # Safety
/// 1. `store` is live and exclusively accessible.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_Erase(store: *mut DenseNumericColumns, id: u64) {
    check_handle(store);
    // SAFETY: (1) erasure is serialized with readers and GC by the spec lock.
    unsafe { &mut *store }.0.erase(id);
}

/// Write a numeric value. Return false for an absent field or row.
///
/// # Safety
/// 1. `store` is live and exclusively accessible.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_Write(
    store: *mut DenseNumericColumns,
    field: usize,
    id: u64,
    value: f64,
) -> bool {
    check_handle(store);
    // SAFETY: (1) the writer holds exclusive access to the row and directory.
    let store = unsafe { store.as_mut() }.expect("live store");
    store.0.write(field, id, value)
}

/// Return false for an absent document or unregistered field. For a live ID
/// write the stored number, or NaN if the document has no value in this field.
///
/// # Safety
/// 1. `store` is live and unmodified for this call.
/// 2. `value` is an aligned, exclusively writable double outside the store.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_Read(
    store: *const DenseNumericColumns,
    field: usize,
    id: u64,
    value: *mut f64,
) -> bool {
    check_handle(store);
    check_handle(value);
    // SAFETY: (1) the read lock pins every attached chunk.
    let store = unsafe { store.as_ref() }.expect("live store");
    let Some(column) = store.0.column(field) else {
        return false;
    };
    let Some(row) = store.0.row(id) else {
        return false;
    };
    // SAFETY: (2) the caller provided independent output storage.
    unsafe { value.write(row.get(column)) };
    true
}

/// Allocated bytes, including directories and attached empty chunks.
///
/// # Safety
/// 1. `store` is live and unmodified during this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_MemoryUsage(
    store: *const DenseNumericColumns,
) -> usize {
    check_handle(store);
    // SAFETY: (1) the caller protects the store while inspecting allocations.
    let store = unsafe { store.as_ref() }.expect("live store");
    store.0.memory_usage()
}

/// Count empty chunks before the newest chunk.
///
/// # Safety
/// 1. `store` is live and unmodified during this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_PendingCount(
    store: *const DenseNumericColumns,
) -> usize {
    check_handle(store);
    // SAFETY: (1) the reader observes a stable row count and allocation state.
    let store = unsafe { store.as_ref() }.expect("live store");
    store.0.pending()
}

/// Reserve a reusable batch before acquiring the write lock.
#[unsafe(no_mangle)]
pub extern "C" fn DenseNumericBatch_New(limit: usize) -> *mut DenseNumericBatch {
    Box::into_raw(Box::new(DenseNumericBatch(Detached::new(limit))))
}

/// Transfer at most `limit` empty chunks to the batch and return their count.
/// The limit must fit the capacity requested from [`DenseNumericBatch_New`].
///
/// # Safety
/// 1. `store` is live and exclusively accessible.
/// 2. `batch` is a separate live batch owned exclusively by this worker.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_DetachEmptyBlocks(
    store: *mut DenseNumericColumns,
    batch: *mut DenseNumericBatch,
    limit: usize,
) -> usize {
    check_handle(store);
    check_handle(batch);
    // SAFETY: (1) the spec writer excludes all other store access.
    let store = unsafe { store.as_mut() }.expect("live store");
    // SAFETY: (2) the private worker allocation cannot alias the store.
    let batch = unsafe { batch.as_mut() }.expect("live batch");
    store.0.detach(&mut batch.0, limit)
}

/// Bytes transferred out of the store in this batch.
///
/// # Safety
/// 1. `batch` is live and unmodified during this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericBatch_Bytes(batch: *const DenseNumericBatch) -> usize {
    check_handle(batch);
    // SAFETY: (1) only the GC worker observes its batch.
    let batch = unsafe { batch.as_ref() }.expect("live batch");
    batch.0.bytes()
}

/// Free detached chunks after unlocking. The worker may reuse the empty batch.
///
/// # Safety
/// 1. `batch` is live and exclusively accessible.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericBatch_Clear(batch: *mut DenseNumericBatch) {
    check_handle(batch);
    // SAFETY: (1) the worker is the sole owner of all detached chunks.
    let batch = unsafe { batch.as_mut() }.expect("live batch");
    batch.0.clear();
}

/// Release the batch and any remaining detached chunks.
///
/// # Safety
/// 1. `batch` is a unique, live result of [`DenseNumericBatch_New`] and
///    will never be accessed again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericBatch_Free(batch: *mut DenseNumericBatch) {
    check_handle(batch);
    // SAFETY: (1) this consumes the worker's unique Box::into_raw allocation.
    drop(unsafe { Box::from_raw(batch) });
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The document table owns the store and all document metadata. Rust borrows
//! owner pointers as identities and transfers empty blocks to GC in batches.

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

use dense_numeric::{DenseNumericColumn, DenseStore, Detached};
use std::ffi::c_void;
use std::ptr::{self, NonNull};

/// Number of owners or numeric values per block.
#[cheadergen::config(export)]
pub const DENSE_NUMERIC_BLOCK_SIZE: usize = dense_numeric::BLOCK_SIZE;

/// An index's numeric values and borrowed document pointers.
#[derive(Default)]
pub struct DenseNumericColumns(DenseStore<NonNull<c_void>>);

/// Blocks owned exclusively by the GC worker, independent of the store.
pub struct DenseNumericBatch(Detached<NonNull<c_void>>);

#[track_caller]
fn check_handle<T>(p: *const T) {
    debug_assert!(!p.is_null() && p.is_aligned());
}

/// Create an empty store. Release it with [`DenseNumericColumns_Free`].
#[unsafe(no_mangle)]
pub extern "C" fn DenseNumericColumns_New() -> *mut DenseNumericColumns {
    Box::into_raw(Box::default())
}

/// Release all attached blocks. Document metadata remains owned by the caller.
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

const fn owner_id(owner: *mut c_void) -> NonNull<c_void> {
    NonNull::new(owner).expect("a live row needs a document owner")
}

/// Append missing values and return the compact row for a non-null owner.
/// The document table keeps the owner alive until erasure or teardown.
///
/// # Safety
/// 1. `store` is live and exclusively accessible.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_AppendMissing(
    store: *mut DenseNumericColumns,
    owner: *mut c_void,
) -> usize {
    check_handle(store);
    // SAFETY: (1) the writer has exclusive access while appending.
    let store = unsafe { store.as_mut() }.expect("live store");
    store.0.append(owner_id(owner))
}

/// Remove the row belonging to `owner`. Return the moved document pointer
/// for row repair, or null if the row was already last.
///
/// # Safety
/// 1. `store` is live and exclusively accessible.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_Erase(
    store: *mut DenseNumericColumns,
    row: usize,
    owner: *mut c_void,
) -> *mut c_void {
    check_handle(store);
    // SAFETY: (1) no reader can observe the row moving during deletion.
    let store = unsafe { store.as_mut() }.expect("live store");
    store
        .0
        .erase(row, owner_id(owner))
        .map_or(ptr::null_mut(), NonNull::as_ptr)
}

/// Write a numeric value. Return false for an absent field or row.
///
/// # Safety
/// 1. `store` is live and exclusively accessible.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_Write(
    store: *mut DenseNumericColumns,
    field: usize,
    row: usize,
    value: f64,
) -> bool {
    check_handle(store);
    // SAFETY: (1) the writer holds exclusive access to the row and directory.
    let store = unsafe { store.as_mut() }.expect("live store");
    store.0.write(field, row, value)
}

/// Borrow a registered field, or return null. Discard the result before
/// mutation or releasing the spec lock.
///
/// # Safety
/// 1. `store` is live and shared access is protected for the whole borrow.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_Find(
    store: *const DenseNumericColumns,
    field: usize,
) -> *const DenseNumericColumn {
    check_handle(store);
    // SAFETY: (1) the spec lock protects the store and its column directory.
    let store = unsafe { store.as_ref() }.expect("live store");
    store.0.column(field).map_or(ptr::null(), ptr::from_ref)
}

/// Read a live row. SIZE_MAX represents a document without a row.
///
/// # Safety
/// 1. `column` is a non-null result of [`DenseNumericColumns_Find`] under
///    the same spec lock with no intervening mutation.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumn_Get(
    column: *const DenseNumericColumn,
    row: usize,
) -> f64 {
    if row == usize::MAX {
        return f64::NAN;
    }
    check_handle(column);
    // SAFETY: (1) the column is still borrowed from the unmodified store.
    let column = unsafe { column.as_ref() }.expect("registered column");
    column.get(row)
}

/// Allocated bytes, including directories and attached empty blocks.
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

/// Count whole unused blocks across values and owners.
///
/// # Safety
/// 1. `store` is live and unmodified during this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericColumns_EmptyBlockCount(
    store: *const DenseNumericColumns,
) -> usize {
    check_handle(store);
    // SAFETY: (1) the reader observes a stable row count and allocation state.
    let store = unsafe { store.as_ref() }.expect("live store");
    store.0.empty_blocks()
}

/// Reserve a reusable batch before acquiring the write lock.
#[unsafe(no_mangle)]
pub extern "C" fn DenseNumericBatch_New(limit: usize) -> *mut DenseNumericBatch {
    Box::into_raw(Box::new(DenseNumericBatch(Detached::new(limit))))
}

/// Transfer at most `limit` unused blocks into an empty batch. The limit
/// must fit the capacity requested from [`DenseNumericBatch_New`].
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

/// Free detached blocks after unlocking. The worker may reuse the empty batch.
///
/// # Safety
/// 1. `batch` is live and exclusively accessible.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DenseNumericBatch_Clear(batch: *mut DenseNumericBatch) {
    check_handle(batch);
    // SAFETY: (1) the worker is the sole owner of all detached blocks.
    let batch = unsafe { batch.as_mut() }.expect("live batch");
    batch.0.clear();
}

/// Release the batch and any remaining detached blocks.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[should_panic(expected = "a live row needs a document owner")]
    fn null_is_reserved_for_no_moved_document() {
        owner_id(ptr::null_mut());
    }

    #[test]
    fn moved_pointer_retains_identity_and_detached_blocks_outlive_the_store() {
        let store = DenseNumericColumns_New();
        let batch = DenseNumericBatch_New(2);
        let mut docs = [1_u32, 2];
        let first = ptr::from_mut(&mut docs[0]).cast();
        let last = ptr::from_mut(&mut docs[1]).cast();
        // SAFETY: (1) this test owns the new store exclusively.
        unsafe { DenseNumericColumns_Register(store, 0, 1) };
        // SAFETY: (1) the test keeps both documents alive and has the only store handle.
        let row = unsafe { DenseNumericColumns_AppendMissing(store, first) };
        // SAFETY: (1) no other access to the store occurs during append.
        unsafe { DenseNumericColumns_AppendMissing(store, last) };
        // SAFETY: (1) the first owner still occupies its row in the live store.
        let moved = unsafe { DenseNumericColumns_Erase(store, row, first) };
        assert_eq!(moved, last);
        // SAFETY: (1) the remaining owner has moved into the same row.
        assert!(unsafe { DenseNumericColumns_Erase(store, row, moved) }.is_null());
        // SAFETY: (1, 2) both allocations are private, live and disjoint.
        let count = unsafe { DenseNumericColumns_DetachEmptyBlocks(store, batch, 2) };
        assert_eq!(count, 2);
        // SAFETY: (1) no references to the store survive detachment.
        unsafe { DenseNumericColumns_Free(store) };
        // SAFETY: (1) the worker still owns its independent allocation.
        let bytes = unsafe { DenseNumericBatch_Bytes(batch) };
        assert_eq!(
            bytes,
            DENSE_NUMERIC_BLOCK_SIZE * (size_of::<f64>() + size_of::<usize>())
        );
        // SAFETY: (1) sole and final use of the detached batch.
        unsafe { DenseNumericBatch_Free(batch) };
        assert_eq!(docs, [1, 2]);
    }
}

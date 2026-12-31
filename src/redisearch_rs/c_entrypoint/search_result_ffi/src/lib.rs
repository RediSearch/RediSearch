/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use search_result::RowDmdState;
use std::{mem, ptr};

pub type SearchResult = search_result::SearchResult<'static>;

/// Returns a newly created [`SearchResult`].
//
// The `SearchResult` type is technically not FFI-safe due to the `RLookupRow` type of its `_row_data` field.
// However that type is in practice only exposed as an `OpaqueRLookupRow`, which _is_ FFI-safe.
// The `expect` attribute must go on the method itself, not the return type, because Rust does not
// support attributes on return types.
#[expect(improper_ctypes_definitions)]
#[unsafe(no_mangle)]
pub const extern "C" fn SearchResult_New() -> SearchResult {
    SearchResult::new()
}

/// Overrides the contents of `dst` with those from `src` taking ownership of `src`.
/// Ensures proper cleanup of any existing data in `dst`.
///
/// # Safety
///
/// 1. `dst` must be a [valid], non-null pointer to a [`SearchResult`].
/// 2. `src` must be a [valid], non-null pointer to a [`SearchResult`].
/// 3. `src` must not be used again.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn SearchResult_Override(dst: *mut SearchResult, src: *mut SearchResult) {
    // Safety: ensured by caller (1.)
    let dst = unsafe { dst.as_mut() }.expect("dst must not be NULL");

    assert!(!src.is_null(), "src must not be NULL");

    // Safety: ensured by caller (2.,3.)
    let _ = mem::replace(dst, unsafe { src.read() });
}

/// Takes a reference to the unowned metadata of the [`SearchResult`] pointed to by `res`, so the
/// row owns it and may outlive the spec lock. Does nothing if the row owns its metadata or has
/// none.
///
/// # Safety
///
/// 1. `res` must be a [valid], non-null pointer to a [`SearchResult`].
/// 2. If the metadata of `res` is unowned, the spec read lock that produced it must still be held.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn SearchResult_AdmitUnownedDocumentMetadata(res: *mut SearchResult) {
    // Safety: ensured by caller (1.)
    let res = unsafe { res.as_mut() }.expect("res must not be NULL");

    // SAFETY: ensured by caller (2.)
    unsafe { res.admit_document_metadata() };
}

/// Clears the [`SearchResult`] pointed to by `res`, removing all values from its [`RLookupRow`][ffi::RLookupRow].
/// This has no effect on the allocated capacity of the lookup row.
///
/// # Safety
///
/// 1. `res` must be a [valid], non-null pointer to a [`SearchResult`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn SearchResult_Clear(res: *mut SearchResult) {
    // Safety: ensured by caller (1.)
    let res = unsafe { res.as_mut() }.expect("res must not be NULL");

    res.clear();
}

/// Destroys the [`SearchResult`] pointed to by `res` releasing any resources owned by it.
/// This method takes ownership of the search result, therefore the pointer must **must not** be used again after this function is called.
///
/// # Safety
///
/// 1. `res` must be a [valid], non-null pointer to a [`SearchResult`].
/// 2. `res` **must not** be used again after this function is called.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn SearchResult_Destroy(res: *mut SearchResult) {
    assert!(!res.is_null(), "res must not be NULL");
    // Safety: ensured by caller (1.,2.)
    unsafe { ptr::drop_in_place(res) };
}

/// Moves the contents the [`SearchResult`] pointed to by `res` into a new heap allocation.
/// This method takes ownership of the search result, therefore the pointer must **must not** be used again after this function is called.
///
/// # Safety
///
/// 1. `res` must be a [valid], non-null pointer to a [`SearchResult`].
/// 2. `res` **must not** be used again after this function is called.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn SearchResult_AllocateMove(res: *mut SearchResult) -> *mut SearchResult {
    assert!(!res.is_null(), "res must not be NULL");
    // Safety: ensured by caller (1.)
    let res = unsafe { res.read() };
    // A row moved to the heap is kept past the current read, and possibly past the spec lock.
    debug_assert!(
        !matches!(
            // SAFETY: a row is moved to the heap under the spec lock that produced it, and the
            // state is only matched on, never dereferenced.
            unsafe { res.document_metadata_state() },
            RowDmdState::Unowned(_) | RowDmdState::IdOnly
        ),
        "a row must be admitted before it is moved to the heap"
    );

    let res = Box::new(res);
    Box::into_raw(res)
}

/// Destroys the [`SearchResult`] pointed to by `res` releasing any resources owned by it.
/// This method takes ownership of the search result, therefore the pointer must **must not** be used again after this function is called.
///
/// # Safety
///
/// 1. `res` must be a [valid], non-null pointer to a [`SearchResult`].
/// 2. `res` **must not** be used again after this function is called.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn SearchResult_DeallocateDestroy(res: *mut SearchResult) {
    assert!(!res.is_null(), "res must not be NULL");
    // Safety: ensured by caller (1.,2.)
    let res = unsafe { Box::from_raw(res) };
    drop(res);
}

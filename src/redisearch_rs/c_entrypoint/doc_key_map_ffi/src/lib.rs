/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Key-to-document-ID lookup without owning another copy of document keys.

pub use doc_table::DocKeyMap;
use rqe_core::DocId;
use std::{ffi::c_void, slice};

/// Allocate a table. Production uses the Redis global allocator.
#[unsafe(no_mangle)]
pub extern "C" fn DocKeyMap_New() -> *mut DocKeyMap {
    Box::into_raw(Box::new(DocKeyMap::default()))
}

/// Reserve room for at least `total_capacity` entries without changing membership.
///
/// # Safety
/// `map` must be [valid] for exclusive access and allocated by [`DocKeyMap_New`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocKeyMap_EnsureCapacity(map: *mut DocKeyMap, total_capacity: usize) {
    debug_assert!(!map.is_null());
    // SAFETY: The caller provides exclusive access to a live map.
    unsafe { &mut *map }.ensure_capacity(total_capacity);
}

/// Populate a backfilled ID without duplicating a candidate maintained by a writer.
///
/// # Safety
/// `map` must be [valid] for exclusive access and allocated by [`DocKeyMap_New`].
/// `key` must be [valid] for `len` readable bytes, or null when `len` is zero.
/// The caller must remove an ID before changing its key.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocKeyMap_InsertIfAbsent(
    map: *mut DocKeyMap,
    key: *const u8,
    len: usize,
    id: DocId,
) {
    debug_assert!(!map.is_null());
    // SAFETY: The caller provides exclusive map access and readable key bytes.
    unsafe { &mut *map }.insert_if_absent(unsafe { key_bytes(key, len) }, id);
}

/// Destroy a table; a null pointer is accepted.
///
/// # Safety
/// A non-null `map` must be a [valid], exclusively owned allocation from
/// [`DocKeyMap_New`] that has not already been destroyed.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocKeyMap_Free(map: *mut DocKeyMap) {
    if !map.is_null() {
        // SAFETY: The caller transfers ownership of this live allocation.
        drop(unsafe { Box::from_raw(map) });
    }
}

/// Borrow key bytes, accepting a null pointer for an empty key.
///
/// # Safety
/// A nonempty key must be [valid] for reads for the returned lifetime.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe fn key_bytes<'a>(key: *const u8, len: usize) -> &'a [u8] {
    debug_assert!(len == 0 || !key.is_null());
    if len == 0 {
        &[]
    } else {
        // SAFETY: The caller guarantees the bytes are readable for the borrow.
        unsafe { slice::from_raw_parts(key, len) }
    }
}

/// Insert a document ID using borrowed key bytes.
///
/// # Safety
/// `key` must be [valid] for `len` readable bytes, or null when `len` is zero.
/// `map` must be [valid] for exclusive access. The ID must be nonzero and absent.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocKeyMap_Insert(
    map: *mut DocKeyMap,
    key: *const u8,
    len: usize,
    id: DocId,
) {
    debug_assert!(!map.is_null());
    // SAFETY: The caller guarantees exclusive table access and readable key bytes.
    unsafe { &mut *map }.insert(unsafe { key_bytes(key, len) }, id);
}

/// Remove a document ID using borrowed key bytes, returning whether it was present.
///
/// # Safety
/// `key` must be [valid] for `len` readable bytes, or null when `len` is zero.
/// `map` must be [valid] for exclusive access.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocKeyMap_Remove(
    map: *mut DocKeyMap,
    key: *const u8,
    len: usize,
    id: DocId,
) -> bool {
    debug_assert!(!map.is_null());
    // SAFETY: The caller guarantees exclusive table access and readable key bytes.
    unsafe { &mut *map }.remove(unsafe { key_bytes(key, len) }, id)
}

/// Compare a candidate's document key with the query key borrowed through `ctx`.
pub type DocKeyMatches = unsafe extern "C" fn(ctx: *const c_void, id: DocId) -> bool;

/// Resolve a borrowed key with full-key comparison through the document table.
///
/// # Safety
/// `map` must be [valid] for shared access throughout the call. `key` must be
/// [valid] for `len` readable bytes, or may be null when `len` is zero. `matches` must
/// be [ABI-compatible] with [`DocKeyMatches`] and callable with `ctx` for
/// each candidate ID. The callback must not mutate the table or its candidates.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
/// [ABI-compatible]: https://doc.rust-lang.org/std/primitive.fn.html#abi-compatibility
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocKeyMap_GetId(
    map: *const DocKeyMap,
    key: *const u8,
    len: usize,
    ctx: *const c_void,
    matches: DocKeyMatches,
) -> DocId {
    debug_assert!(!map.is_null());
    // SAFETY: The caller guarantees a shared table borrow.
    let map = unsafe { &*map };
    // SAFETY: The caller guarantees readable key bytes for this call.
    let key = unsafe { key_bytes(key, len) };
    map.get_id(key, |id| {
        // SAFETY: The caller guarantees the callback and context remain usable.
        unsafe { matches(ctx, id) }
    })
}

/// Report allocated table storage; null denotes disabled acceleration and returns zero.
///
/// # Safety
/// A non-null `map` must be [valid] for shared access.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn DocKeyMap_MemoryUsage(map: *const DocKeyMap) -> usize {
    if map.is_null() {
        0
    } else {
        // SAFETY: The caller guarantees a shared table borrow.
        unsafe { &*map }.memory_usage()
    }
}

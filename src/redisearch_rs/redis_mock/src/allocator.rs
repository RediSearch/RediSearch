/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Redis allocation mocks backed by libc and the matching Rust global allocator.

use std::{ffi::c_void, ptr};

#[cfg(miri)]
use MiriRedisAlloc as RedisAlloc;
// Miri cannot read RedisAlloc's extern static variables; use direct callbacks below.
#[cfg(not(miri))]
use redis_module::alloc::RedisAlloc;

/// The production allocator composition, using mocked Redis callbacks in tests.
///
/// [`mock_or_stub_missing_redis_c_symbols!`](crate::mock_or_stub_missing_redis_c_symbols)
/// installs this alongside the C allocation callbacks. Buffers whose alignment
/// exceeds [`over_aligned_alloc::MAX_INNER_ALIGN`] must be returned to Rust for
/// deallocation; other buffers can be freed by [`free_shim`].
pub type MockAllocator = over_aligned_alloc::OverAligned<RedisAlloc>;

/// The shared [`MockAllocator`] used by ordinary and failure-injecting test binaries.
pub const MOCK_ALLOCATOR: MockAllocator = over_aligned_alloc::OverAligned(RedisAlloc);

// Miri cannot read the extern RedisModule_* static variables used by RedisAlloc. Call the
// same mock callbacks directly, retaining production's OverAligned adapter.
#[cfg(miri)]
/// The Redis callbacks accessed without extern static variables under Miri.
pub struct MiriRedisAlloc;

#[cfg(miri)]
// SAFETY: the callbacks supply malloc-aligned storage and free it with libc;
// OverAligned handles layouts exceeding that alignment, just as in production.
unsafe impl std::alloc::GlobalAlloc for MiriRedisAlloc {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        alloc_shim(layout.size()).cast()
    }

    unsafe fn dealloc(&self, pointer: *mut u8, _layout: std::alloc::Layout) {
        // SAFETY: 1. The caller returns a live, exclusively owned allocation from the mock callbacks.
        unsafe { free_shim(pointer.cast()) };
    }
}

/// Frees a system allocation, including null pointers.
///
/// # Safety
///
/// 1. `pointer` must be null or a live, exclusively owned allocation from this mock's
///    system allocation family that is not used afterwards.
pub unsafe extern "C" fn free_shim(pointer: *mut c_void) {
    // SAFETY: 1. The caller transfers a live system allocation or null.
    unsafe { libc::free(pointer) };
}

/// Allocates system memory, returning null for zero size or allocation failure.
pub extern "C" fn alloc_shim(size: usize) -> *mut c_void {
    if size == 0 {
        return ptr::null_mut();
    }
    // SAFETY: malloc accepts every size and returns null on allocation failure.
    unsafe { libc::malloc(size) }
}

/// Allocates zeroed system memory, returning null for zero size or allocation failure.
pub extern "C" fn calloc_shim(count: usize, size: usize) -> *mut c_void {
    if count == 0 || size == 0 {
        return ptr::null_mut();
    }
    // SAFETY: calloc checks multiplication overflow and returns null on failure.
    unsafe { libc::calloc(count, size) }
}

/// Resizes a system allocation, freeing it and returning null for zero size.
///
/// # Safety
///
/// 1. `pointer` must be null or a live, exclusively owned system allocation
///    compatible with `realloc`. A non-null pointer must not be used after success.
pub unsafe extern "C" fn realloc_shim(pointer: *mut c_void, size: usize) -> *mut c_void {
    if size == 0 {
        // SAFETY: 1. The caller transfers a live system allocation or null.
        unsafe { free_shim(pointer) };
        return ptr::null_mut();
    }
    // SAFETY: 1. The caller supplies a live system allocation or null; size is nonzero.
    unsafe { libc::realloc(pointer, size) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normal_allocs() {
        let pointer = alloc_shim(100);
        assert!(!pointer.is_null());
        // SAFETY: 1. The allocation is live and exclusively owned here.
        unsafe { free_shim(pointer) };

        let pointer = calloc_shim(10, 100);
        assert!(!pointer.is_null());
        // SAFETY: calloc returned 1000 initialized bytes, owned until the free below.
        assert!(
            unsafe { std::slice::from_raw_parts(pointer.cast::<u8>(), 1000) }
                .iter()
                .all(|&byte| byte == 0)
        );
        // SAFETY: 1. The allocation is live and exclusively owned here.
        unsafe { free_shim(pointer) };
    }

    #[test]
    fn test_realloc() {
        let pointer = alloc_shim(128);
        assert!(!pointer.is_null());
        // SAFETY: 1. The allocation is live and exclusively owned here.
        let pointer = unsafe { realloc_shim(pointer, 64) };
        assert!(!pointer.is_null());
        // SAFETY: 1. The reallocated buffer is live and exclusively owned here.
        unsafe { free_shim(pointer) };

        // SAFETY: 1. Null requests a new allocation.
        let pointer = unsafe { realloc_shim(ptr::null_mut(), 100) };
        assert!(!pointer.is_null());
        // SAFETY: 1. The allocation is live and exclusively owned here.
        unsafe { free_shim(pointer) };
    }

    #[test]
    fn test_zero_sizes() {
        assert!(alloc_shim(0).is_null());
        assert!(calloc_shim(0, 100).is_null());
        assert!(calloc_shim(10, 0).is_null());
        let pointer = alloc_shim(32);
        assert!(!pointer.is_null());
        // SAFETY: 1. The allocation is live and exclusively owned here.
        assert!(unsafe { realloc_shim(pointer, 0) }.is_null());
        // SAFETY: 1. Null is permitted.
        unsafe { free_shim(ptr::null_mut()) };
    }
}

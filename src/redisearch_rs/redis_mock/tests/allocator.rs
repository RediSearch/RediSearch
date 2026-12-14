/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use redis_mock::allocator::{calloc_shim, free_shim, realloc_shim};

redis_mock::mock_or_stub_missing_redis_c_symbols!();

#[test]
fn rust_buffers_can_be_resized_and_freed_by_redis() {
    let pointer = Box::into_raw(Box::new([3_u32, 17, 41])).cast();
    // SAFETY: 1. The box used MockAllocator, and ownership transfers here.
    let pointer = unsafe { realloc_shim(pointer, 5 * size_of::<u32>()) }.cast::<u32>();
    assert!(!pointer.is_null());
    // SAFETY: realloc preserved the three initialized u32 values and their alignment.
    assert_eq!(
        unsafe { std::slice::from_raw_parts(pointer, 3) },
        [3, 17, 41]
    );
    // SAFETY: 1. realloc returned this live libc allocation, exclusively owned here.
    unsafe { free_shim(pointer.cast()) };
}

#[test]
fn redis_buffers_can_be_dropped_by_rust() {
    let pointer = calloc_shim(3, size_of::<u32>()).cast::<[u32; 3]>();
    assert!(!pointer.is_null());
    // SAFETY: calloc supplied the layout and initialized all u32s. MockAllocator
    // uses the same libc allocation family, so Box owns and can free this buffer.
    let buffer = unsafe { Box::from_raw(pointer) };
    assert_eq!(*buffer, [0; 3]);
}

#[test]
fn rust_buffers_honor_large_alignments() {
    #[repr(align(256))]
    struct Aligned([u8; 257]);

    let buffer = Box::new(Aligned([19; 257]));
    assert_eq!(
        (&*buffer as *const Aligned).addr() % align_of::<Aligned>(),
        0
    );
    assert_eq!(buffer.0, [19; 257]);
}

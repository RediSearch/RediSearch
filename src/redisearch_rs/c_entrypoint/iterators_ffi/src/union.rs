/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! FFI bridge for the Rust union iterators.

use std::{
    ffi::{CStr, c_char},
    ptr::NonNull,
};

use ffi::QueryIterator;
use query_types::QueryNodeType;

use rqe_iterators::{
    IteratorsConfig,
    c2rust::CRQEIterator,
    union_opaque::{build_union, build_union_with_q_str},
};

// ============================================================================
// FFI: Constructor
// ============================================================================

/// Free the C-allocated `its` array using the Redis allocator.
///
/// # Safety
///
/// `its` must have been allocated with `rm_malloc` / `RedisModule_Alloc`.
unsafe fn free_iterators_array(its: *mut *mut QueryIterator) {
    // SAFETY: Redis allocator must be initialized before this is called.
    let free_fn =
        unsafe { redis_module::RedisModule_Free.expect("Redis allocator not initialized") };
    // SAFETY: `its` was allocated via the Redis allocator; the caller guarantees this.
    unsafe { free_fn(its.cast::<std::ffi::c_void>()) };
}

/// Creates a new union iterator, applying reduction rules and choosing between
/// flat and heap variants based on the number of children.
///
/// Takes ownership of both the `its` array and all child iterators it contains.
///
/// # Safety
///
/// 1. `its` must be a valid non-null pointer to an array of `num`
///    `QueryIterator*` values, allocated with the Redis allocator (`rm_malloc`).
///    Ownership is transferred to this function.
/// 2. Every non-null pointer in `its` must be a valid `QueryIterator` whose
///    callbacks are set.
/// 3. Null entries in `its` are treated as empty iterators.
/// 4. `config` must be a valid non-null pointer to an [`IteratorsConfig`].
/// 5. `q_str` must be null or a valid, NUL-terminated C string that outlives
///    the returned iterator — the requirement of [`build_union`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NewUnionIterator(
    its: *mut *mut QueryIterator,
    num: i32,
    quick_exit: bool,
    weight: f64,
    type_: QueryNodeType,
    q_str: *const c_char,
    config: *const IteratorsConfig,
) -> *mut QueryIterator {
    debug_assert!(num >= 0, "NewUnionIterator called with negative num: {num}");
    let num = num.max(0) as usize;
    // SAFETY: caller guarantees config is valid (4).
    let min_union_iter_heap = unsafe { (*config).min_union_iter_heap } as usize;

    // Build Vec<CRQEIterator> from the C array.
    let children: Vec<CRQEIterator> = (0..num)
        .filter_map(|i| {
            // SAFETY: caller guarantees `its` points to an array of `num` elements (1).
            let element_ptr = unsafe { its.add(i) };
            // SAFETY: the pointer is within bounds of the allocated array (1).
            let ptr = unsafe { *element_ptr };
            NonNull::new(ptr).map(|ptr| {
                // SAFETY: each pointer is valid, non-null, and uniquely owned (2).
                unsafe { CRQEIterator::new(ptr) }
            })
        })
        .collect();

    // Free the C-allocated array now that we've moved everything into the Vec.
    // SAFETY: its was allocated via rm_malloc per the function's safety contract (1).
    unsafe { free_iterators_array(its) };

    let union = if q_str.is_null() {
        build_union(
            children,
            quick_exit,
            min_union_iter_heap,
            type_,
            weight,
            rqe_iterators::score_bound::BoundComposition::Conservative,
        )
    } else {
        // SAFETY: by contract (5), a non-null `q_str` is a valid, NUL-terminated
        // C string that outlives the returned iterator.
        let q_str = unsafe { CStr::from_ptr(q_str) };
        // SAFETY: by contract (5), `q_str` outlives the returned iterator.
        unsafe {
            build_union_with_q_str(
                children,
                quick_exit,
                min_union_iter_heap,
                type_,
                q_str,
                weight,
                rqe_iterators::score_bound::BoundComposition::Conservative,
            )
        }
    };

    union.as_ptr()
}

// ============================================================================
// FFI: Profile accessors
// ============================================================================

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`QueryIteratorTree::optimize`] failing to reserve the numeric top-k's
//! heap, in a test binary of its own because it installs a global allocator
//! that fails large allocations on demand.
//!
//! Disabled under Miri: [`TestContext`] calls into the C library, which Miri
//! cannot execute.
#![cfg(not(miri))]
#![expect(
    dead_code,
    reason = "only part of the shared optimizer fixture is used here"
)]

use std::{
    alloc::{GlobalAlloc, Layout},
    cell::Cell,
    ptr,
};

use query_eval::DocIdCoverage;
use rqe_iterators::IteratorType;

redis_mock::mock_or_stub_missing_redis_c_symbols!(with_allocator FailingAllocator = FailingAllocator);
extern crate redisearch_rs;

include!("integration/optimizer_fixture.rs");

/// Allocations at least this large fail on a thread that armed
/// [`FailLargeAllocations`]: the top-k heap a `LIMIT` of [`LIMIT`] reserves is
/// larger, and the other allocations the optimizer makes are far smaller.
const LARGE_ALLOCATION: usize = 64 * 1024;

/// A `LIMIT` whose top-k heap reserves at least [`LARGE_ALLOCATION`] bytes.
const LIMIT: usize = 1024;

thread_local! {
    /// Whether this thread's allocations of [`LARGE_ALLOCATION`] bytes or
    /// more fail.
    static FAIL_LARGE_ALLOCATIONS: Cell<bool> = const { Cell::new(false) };
}

/// The mock allocator, failing large allocations on the threads that ask
/// for it.
struct FailingAllocator;

// SAFETY: every call is forwarded to the mock allocator, except for
// allocations it refuses by returning null, which `GlobalAlloc` allows.
unsafe impl GlobalAlloc for FailingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if layout.size() >= LARGE_ALLOCATION && FAIL_LARGE_ALLOCATIONS.get() {
            return ptr::null_mut();
        }
        // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract.
        unsafe { redis_mock::allocator::MOCK_ALLOCATOR.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` was allocated by `MockAllocator`, as every allocation this
        // allocator hands out is, with `layout`.
        unsafe { redis_mock::allocator::MOCK_ALLOCATOR.dealloc(ptr, layout) }
    }
}

/// Makes this thread's large allocations fail until dropped.
struct FailLargeAllocations;

impl FailLargeAllocations {
    fn arm() -> Self {
        FAIL_LARGE_ALLOCATIONS.set(true);
        Self
    }
}

impl Drop for FailLargeAllocations {
    fn drop(&mut self) {
        FAIL_LARGE_ALLOCATIONS.set(false);
    }
}

#[test]
fn a_failed_heap_reservation_leaves_the_tree_unchanged() {
    let mut fixture = OptimizerFixture::new(3, QueryNodeType::Wildcard);
    let (settled, tree) = {
        let _failing = FailLargeAllocations::arm();
        fixture.try_optimize(Strategy::PartialRange(ascending(None)), LIMIT)
    };

    assert!(matches!(settled, Err(OptimizeError::HeapReserve)));
    assert_eq!(tree.doc_id_coverage(), DocIdCoverage::Dense);
    // SAFETY: the tree owns its root, which is live.
    let root_type = unsafe { tree.root_ptr().as_ref() }.type_;
    assert_eq!(root_type, IteratorType::Wildcard);
    assert_eq!(read_all(tree), [1, 2, 3]);
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [Store::bytes] against the bytes the allocator was actually asked for.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use doc_pages::Store;

thread_local! {
    /// Net bytes this thread has requested and not yet freed.
    static LIVE: Cell<isize> = const { Cell::new(0) };
}

/// Counts the requested bytes of every allocation, per thread, so that tests
/// running in parallel do not see each other's.
struct Counting;

fn add(delta: isize) {
    // `try_with`: a thread's allocations during its teardown are not counted.
    let _ = LIVE.try_with(|live| live.set(live.get() + delta));
}

// SAFETY: every method forwards to `System` with the arguments it received and
// only counts on the side.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        add(layout.size() as isize);
        // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        add(-(layout.size() as isize));
        // SAFETY: the caller upholds `GlobalAlloc::dealloc`'s contract.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        add(layout.size() as isize);
        // SAFETY: the caller upholds `GlobalAlloc::alloc_zeroed`'s contract.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        add(new_size as isize - layout.size() as isize);
        // SAFETY: the caller upholds `GlobalAlloc::realloc`'s contract.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Net bytes this thread has requested since it started. A thread can free
/// what another allocated, so the value is signed; only differences mean
/// anything.
pub fn live() -> isize {
    LIVE.with(Cell::get)
}

/// Boxing the store counts its own bytes, which [Store::bytes] includes, so
/// the allocator's total must equal [Store::bytes] exactly.
fn assert_exact(label: &str, make: impl FnOnce(&mut Store<[u64; 2]>)) {
    let before = live();
    let mut store = Box::new(Store::new());
    make(&mut store);
    let allocated = usize::try_from(live() - before).expect("the store allocated");
    assert_eq!(store.bytes(), allocated, "{label}");
    assert_eq!(store.stats().bytes, allocated, "{label}");
    drop(store);
    assert_eq!(live(), before, "{label}: everything is freed");
}

#[test]
fn an_empty_store_counts_only_itself() {
    assert_exact("empty", |_| {});
}

#[test]
fn bytes_match_the_allocator_through_growth_sealing_and_removal() {
    assert_exact("one row", |store| {
        store.insert(1, [1; 2]);
    });
    assert_exact("a growing tail", |store| {
        for id in 1..=100 {
            store.insert(id, [id; 2]);
        }
    });
    assert_exact("sealed packed and direct pages", |store| {
        for id in 1..=1000 {
            store.insert(id, [id; 2]);
        }
        for id in (1..=1000).filter(|id| id % 3 == 0) {
            store.remove(id);
        }
    });
    assert_exact("several leaves with a gap", |store| {
        for id in [1, 70_000, 400_000, 400_001] {
            store.insert(id, [id; 2]);
        }
        store.remove(70_000);
    });
    assert_exact("emptied pages and leaves", |store| {
        for id in 1..=600 {
            store.insert(id, [id; 2]);
        }
        for id in 1..=600 {
            store.remove(id);
        }
    });
}

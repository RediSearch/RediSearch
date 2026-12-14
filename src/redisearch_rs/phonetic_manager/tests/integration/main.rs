/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

extern crate redisearch_rs;
use std::{cell::Cell, ffi::c_void};

redis_mock::mock_or_stub_missing_redis_c_symbols!(
    with_allocator redis_mock::allocator::MockAllocator = redis_mock::allocator::MOCK_ALLOCATOR,
    alloc = track_allocate,
    free = track_free
);

thread_local! {
    static ALLOCATED: Cell<usize> = const { Cell::new(0) };
    static LIVE: Cell<isize> = const { Cell::new(0) };
}

/// Counts Rust and C allocations on the calling thread from process startup.
extern "C" fn track_allocate(size: usize) -> *mut c_void {
    let pointer = redis_mock::allocator::alloc_shim(size);
    if !pointer.is_null() {
        ALLOCATED.with(|n| n.set(n.get() + 1));
        LIVE.with(|n| n.set(n.get() + 1));
    }
    pointer
}

/// Counts deallocations; the backend's non-null, nonempty reallocations preserve the count.
extern "C" fn track_free(pointer: *mut c_void) {
    if !pointer.is_null() {
        LIVE.with(|n| n.set(n.get() - 1));
    }
    // SAFETY: 1. Rust and C return an owned allocation from the mock allocation family, or null.
    unsafe { redis_mock::allocator::free_shim(pointer) };
}

// These tests execute the vendored C DoubleMetaphone, which Miri cannot interpret.
#[cfg(not(miri))]
mod native {
    use super::{ALLOCATED, LIVE};
    use phonetic_manager::{expand_both, expand_primary};
    use std::cell::Cell;

    #[test]
    fn backend_buffers_are_released() {
        type Expansion = fn(&[u8]);
        let expansions: [(&str, Expansion); 2] = [
            ("primary", |input| drop(expand_primary(input))),
            ("both", |input| drop(expand_both(input))),
        ];
        for input in [b"Smith".as_slice(), b"04", b""] {
            for (name, expand) in expansions {
                let live = LIVE.with(Cell::get);
                expand(input);
                assert_eq!(LIVE.with(Cell::get), live, "{name}: leaked");
            }
        }
    }

    #[test]
    fn backend_allocations_are_tracked_without_rust_results() {
        // These short inputs stay inline and produce no codes, so only the C backend allocates.
        for input in [b"".as_slice(), b"04"] {
            let allocated = ALLOCATED.with(Cell::get);
            let primary = expand_primary(input);
            assert!(ALLOCATED.with(Cell::get) > allocated, "primary: untracked");
            assert!(primary.is_none());

            let allocated = ALLOCATED.with(Cell::get);
            let codes = expand_both(input);
            assert!(ALLOCATED.with(Cell::get) > allocated, "both: untracked");
            assert!(codes.primary.is_none());
            assert!(codes.secondary.is_none());
        }
    }

    #[test]
    fn expansions_match_double_metaphone() {
        for (name, input, expected) in [
            ("equal", b"test".as_slice(), (Some(c"<TST"), Some(c"<TST"))),
            ("distinct", b"Smith", (Some(c"<SM0"), Some(c"<XMT"))),
            ("empty", b"", (None, None)),
            ("digits", b"04", (None, None)),
            (
                "embedded NUL",
                b"test\0Smith",
                (Some(c"<TST"), Some(c"<TST")),
            ),
            ("invalid UTF-8", b"\xfftest", (Some(c"<TST"), Some(c"<TST"))),
        ] {
            let codes = expand_both(input);
            assert_eq!(
                (codes.primary.as_deref(), codes.secondary.as_deref()),
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn input_lengths_preserve_the_code() {
        for len in [1, 127, 128, 8192] {
            let codes = expand_both(&vec![b'a'; len]);
            assert_eq!(
                (codes.primary.as_deref(), codes.secondary.as_deref()),
                (Some(c"<A"), Some(c"<A")),
                "{len} bytes"
            );
        }
    }

    proptest::proptest! {
        #[test]
        fn primary_expansion_is_the_primary_of_both(
            input in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..64),
        ) {
            proptest::prop_assert_eq!(expand_primary(&input), expand_both(&input).primary);
        }

        #[test]
        fn expansions_ignore_bytes_outside_input_and_after_nul(
            bytes in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..300),
            tail in proptest::collection::vec(b'a'..=b'z', 1..32),
        ) {
            let len = bytes.len();
            let mut bounded = bytes.clone();
            bounded.extend(&tail);
            bounded.push(0);
            let mut terminated = bytes;
            terminated.push(0);
            terminated.extend(tail);
            proptest::prop_assert_eq!(expand_both(&bounded[..len]), expand_both(&terminated));
        }
    }
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Integration tests for the `ttl_table_ffi` C-callable surface. Exercise
//! every exported symbol from the Rust side using raw pointers, mirroring
//! how the C code will eventually call the FFI.

#![expect(
    clippy::undocumented_unsafe_blocks,
    reason = "raw-pointer FFI integration tests intentionally elide per-call SAFETY comments"
)]

use std::num::NonZeroUsize;

use redis_mock::mock_or_stub_missing_redis_c_symbols;
use ttl_table::test_utils::{FUTURE, PAST, fe};
use ttl_table::{FieldExpiration, FieldExpirations};
use ttl_table_ffi::*;

mock_or_stub_missing_redis_c_symbols!();

const MAX_SIZE: usize = 1024;

/// Run `f` against a fresh table.
fn with_table<F>(f: F)
where
    F: FnOnce(&mut TimeToLiveTable),
{
    f(&mut TimeToLiveTable::new(
        NonZeroUsize::new(MAX_SIZE).unwrap(),
    ));
}

/// Build a [`FieldExpirations`] from a `[FieldExpiration; N]` literal whose
/// entries are sorted ascending by `index`. Mirrors what the C side produces
/// by calling `FieldExpirations_Empty` followed by repeated `_Push`.
fn into_ffi<const N: usize>(entries: [FieldExpiration; N]) -> FieldExpirations {
    let mut v = FieldExpirations_Empty();
    for fe in entries {
        // SAFETY: callers in this test file always pass entries in strictly
        // ascending `index` order.
        unsafe { FieldExpirations_Push(&mut v, fe) };
    }
    v
}

#[test]
fn get_field_expirations_round_trip() {
    with_table(|t| {
        let v = into_ffi([fe(2, FUTURE), fe(5, PAST)]);
        t.add(7, v);

        let hit = unsafe { TimeToLiveTable_GetFieldExpirations(&*t, 7) };
        assert!(!hit.ptr.is_null());
        assert_eq!(hit.len, 2);
        let slice = unsafe { std::slice::from_raw_parts(hit.ptr, hit.len) };
        assert_eq!(slice[0].index, 2);
        assert_eq!(slice[1].index, 5);

        // Miss
        let miss = unsafe { TimeToLiveTable_GetFieldExpirations(&*t, 999) };
        assert!(miss.ptr.is_null());
        assert_eq!(miss.len, 0);
    });
}

#[test]
fn field_expirations_helpers_handoff_to_add_after_push() {
    with_table(|t| {
        let mut v = FieldExpirations_Empty();
        unsafe { FieldExpirations_Push(&mut v, fe(1, FUTURE)) };
        unsafe { FieldExpirations_Push(&mut v, fe(3, PAST)) };
        // The table takes ownership of `v`.
        t.add(42, v);

        let read = unsafe { TimeToLiveTable_GetFieldExpirations(&*t, 42) };
        assert!(!read.ptr.is_null());
        assert_eq!(read.len, 2);
        let slice = unsafe { std::slice::from_raw_parts(read.ptr, read.len) };
        assert_eq!(slice[0].index, 1);
        assert_eq!(slice[1].index, 3);
    });
}

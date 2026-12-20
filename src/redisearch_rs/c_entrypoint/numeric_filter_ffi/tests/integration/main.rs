/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use numeric_filter_ffi::{NewNumericFilter, NumericFilter_Free, parseDoubleRange};
use query_error::{QueryError, QueryErrorCode};
use redis_module::REDISMODULE_ERR;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

#[test]
fn bad_range_keeps_original_private_bytes() {
    let mut status = QueryError::default();
    let (mut inclusive, mut value) = (true, 2.0);
    // SAFETY: 1–3. The literal is terminated; all three outputs are independent, live locals.
    let rc = unsafe {
        parseDoubleRange(
            c"(\xff".as_ptr(),
            &mut inclusive,
            &mut value,
            1,
            1,
            status.as_opaque_mut_ptr(),
        )
    };
    assert_eq!(rc, REDISMODULE_ERR as i32);
    assert_eq!(status.code(), QueryErrorCode::ParseArgs);
    assert_eq!(status.public_message(), Some(c"Bad lower range"));
    assert_eq!(
        status.private_message(),
        Some(c"SEARCH_PARSE_ARGS Bad lower range: \xff")
    );
}

#[test]
fn bad_range_leaves_output_unchanged() {
    let mut status = QueryError::default();
    let (mut inclusive, mut value) = (true, 2.0);
    // SAFETY: 1–3. The literal is terminated; all three outputs are independent, live locals.
    let rc = unsafe {
        parseDoubleRange(
            c"(bad".as_ptr(),
            &mut inclusive,
            &mut value,
            0,
            1,
            status.as_opaque_mut_ptr(),
        )
    };
    assert_eq!(rc, REDISMODULE_ERR as i32);
    assert_eq!((inclusive, value), (true, 2.0));
}

#[test]
fn constructed_filter_keeps_bound_flags_and_geo_borrow() {
    let geo = 1u8;
    let geo_filter = (&raw const geo).cast();
    let raw = NewNumericFilter(-3.5, 4.25, false, true, false, 12, geo_filter);
    // SAFETY: The constructor returned an initialized live filter that is still owned here.
    let filter = unsafe { raw.read() };
    assert_eq!((filter.min, filter.max), (-3.5, 4.25));
    assert_eq!((filter.min_inclusive, filter.max_inclusive), (false, true));
    assert_eq!(filter.field_index, 12);
    assert!(!filter.ascending);
    assert_eq!(filter.geo_filter, geo_filter);
    // SAFETY: 1. This is the original Box pointer, and the read only copied a Copy value.
    unsafe { NumericFilter_Free(raw) };
}

// Miri cannot call native AC_GetStringNC or the C hidden-string allocator.
#[cfg(not(miri))]
#[test]
fn detached_filter_outlives_legacy_wrapper() {
    use numeric_filter_ffi::{
        LegacyNumericFilter_Free, LegacyNumericFilter_TakeNumeric, NumericFilter_LegacyParse,
    };
    use redis_module::REDISMODULE_OK;
    use std::mem::MaybeUninit;

    redis_mock::init_redis_module_mock();
    let mut argv = [c"field", c"(-2.5", c"4"].map(|arg| arg.as_ptr().cast_mut().cast());
    let mut cursor = ffi::ArgsCursor {
        objs: argv.as_mut_ptr(),
        type_: ffi::ACType_AC_TYPE_CHAR as i32,
        argc: argv.len(),
        offset: 0,
    };
    let mut empty = false;
    let mut status = QueryError::default();
    let mut entry = MaybeUninit::uninit();
    // SAFETY: 1–3. The exclusive cursor borrows terminated literals; outputs are disjoint locals.
    let rc = unsafe {
        NumericFilter_LegacyParse(
            &mut cursor,
            &mut empty,
            status.as_opaque_mut_ptr(),
            entry.as_mut_ptr(),
        )
    };
    assert_eq!(rc, REDISMODULE_OK as i32);
    // SAFETY: Success initializes the entry.
    let mut entry = unsafe { entry.assume_init() };
    // SAFETY: 1. The exclusive entry still owns both handles and the name literal is live.
    let raw = unsafe { LegacyNumericFilter_TakeNumeric(&mut entry, 17) };
    // SAFETY: 1. Taking leaves an initialized empty entry which the request can free.
    unsafe { LegacyNumericFilter_Free(&mut entry) };
    // SAFETY: The returned Box is still owned by this test, not the entry.
    let filter = unsafe { raw.read() };
    assert_eq!(
        (filter.min, filter.max, filter.field_index),
        (-2.5, 4.0, 17)
    );
    assert!(!filter.min_inclusive);
    // SAFETY: 1. This is the original Box pointer, and the read only copied a Copy value.
    unsafe { NumericFilter_Free(raw) };
    assert!(status.is_ok());
}

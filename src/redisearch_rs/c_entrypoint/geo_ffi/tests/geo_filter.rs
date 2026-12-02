/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{ffi::CStr, ptr};

use geo_ffi::{
    GeoDistance, GeoDistance_ToString, GeoFilter_Free, INVALID_GEOHASH, NewGeoFilter, encodeGeo,
};
use redisearch_rs as _;

redis_mock::mock_or_stub_missing_redis_c_symbols!();

// The legacy cursor calls compiled C through the Redis module API, which Miri cannot execute.
#[cfg(not(miri))]
mod legacy {
    use std::{
        cell::Cell,
        ffi::{CStr, c_void},
        ptr,
        sync::Once,
    };

    use geo_ffi::{
        GeoDistance, GeoFilter_Free, GeoFilter_LegacyParse, LegacyGeoFilter, NewGeoFilter,
    };
    use query_error::{QueryError, QueryErrorCode};
    use redis_module::RedisString;

    thread_local! { static FREES: Cell<usize> = const { Cell::new(0) }; }

    unsafe extern "C" fn count_free(allocation: *mut c_void) {
        FREES.with(|count| count.set(count.get() + 1));
        redis_mock::allocator::free_shim(allocation);
    }

    fn init() {
        static INIT: Once = Once::new();
        INIT.call_once(|| {
            redis_mock::init_redis_module_mock();
            // SAFETY: every test using the C allocator has called this Once before C can read it.
            unsafe { super::RedisModule_Free = count_free };
        });
    }

    fn with_cursor(args: &[&[u8]], test: impl FnOnce(&mut ffi::ArgsCursor)) {
        init();
        let strings: Vec<_> = args
            .iter()
            .map(|arg| RedisString::create_from_slice(ptr::null_mut(), arg))
            .collect();
        let mut argv: Vec<_> = strings.iter().map(|arg| arg.inner.cast()).collect();
        test(&mut ffi::ArgsCursor {
            objs: argv.as_mut_ptr(),
            type_: ffi::ACType_AC_TYPE_RSTRING as _,
            argc: argv.len(),
            offset: 0,
        });
    }

    #[test]
    fn freeing_a_geo_filter_releases_its_numeric_ranges() {
        init();
        // SAFETY: null uses the default unit, with no bytes to read (1).
        let filter = unsafe { NewGeoFilter(12.0, 24.0, 2.0, ptr::null(), 0) };
        // SAFETY: the exact C layout is shared with the owning filter; it is live and exclusive.
        let view = unsafe { filter.cast::<ffi::GeoFilter>().as_mut() }.unwrap();
        // SAFETY: the freshly allocated filter has no attached ranges and remains alive.
        let count = unsafe { rqe_iterators::build_geo_numeric_filters(view, 0) }
            .unwrap()
            .len();
        assert!(count > 0);
        FREES.with(|frees| frees.set(0));
        // SAFETY: this is the original owned allocation, and the ranges are no longer borrowed (1).
        unsafe { GeoFilter_Free(filter) };
        assert_eq!(FREES.with(Cell::get), count);
    }

    #[test]
    fn legacy_parse_errors_keep_cursor_position_and_private_details() {
        for (case, args, offset, public, private) in [
            (
                "too_few_arguments",
                &[b"point", b"bad" as &[u8], b"2", b"mi"][..],
                0,
                c"GEOFILTER requires 5 arguments",
                b"SEARCH_PARSE_ARGS GEOFILTER requires 5 arguments" as &[u8],
            ),
            (
                "malformed_lat_is_not_consumed",
                &[b"point", b"1.5" as &[u8], b"bad", b"2", b"mi"][..],
                2,
                c"Bad arguments",
                b"SEARCH_PARSE_ARGS Bad arguments for <lat>: Could not convert argument to expected type",
            ),
            (
                "unknown_unit_is_consumed",
                &[b"point", b"1.5" as &[u8], b"3", b"2", b"\xff\0prefix-only"][..],
                5,
                c"Unknown distance unit",
                b"SEARCH_PARSE_ARGS Unknown distance unit \xff",
            ),
        ] {
            with_cursor(args, |cursor| {
                let mut out = LegacyGeoFilter { base: ptr::null_mut(), field: c"untouched".as_ptr() };
                let mut empty = false;
                let mut status = QueryError::default();
                // SAFETY: the initialized arguments and writable out slot live through this call.
                let code = unsafe { GeoFilter_LegacyParse(&mut out, cursor, &mut empty, status.as_opaque_mut_ptr()) };
                assert_eq!(code, redis_module::REDISMODULE_ERR as i32, "{case}");
                assert_eq!(status.code(), QueryErrorCode::ParseArgs, "{case}");
                assert_eq!(status.public_message(), Some(public), "{case}");
                assert_eq!(status.private_message().map(CStr::to_bytes), Some(private), "{case}");
                assert_eq!(cursor.offset, offset, "{case}");
                assert!(!empty, "{case}");
                assert!(out.base.is_null(), "{case}");
                assert_eq!(out.field, c"untouched".as_ptr(), "{case}");
            });
        }
    }

    #[test]
    fn legacy_empty_numeric_arguments_preserve_the_sticky_flag() {
        with_cursor(
            &[
                b"point", b"", b"-2.5", b"", b"FT", b"point", b"1", b"2", b"3", b"m",
            ],
            |cursor| {
                let mut empty = false;
                let mut status = QueryError::default();
                for expected in [(0.0, -2.5, 0.0), (1.0, 2.0, 3.0)] {
                    let mut out = std::mem::MaybeUninit::<LegacyGeoFilter>::uninit();
                    // SAFETY: cursor and initialized outputs live through the call and out is writable.
                    let code = unsafe {
                        GeoFilter_LegacyParse(
                            out.as_mut_ptr(),
                            cursor,
                            &mut empty,
                            status.as_opaque_mut_ptr(),
                        )
                    };
                    assert_eq!(code, redis_module::REDISMODULE_OK as i32);
                    // SAFETY: a successful parse initializes out and transfers a live filter to it.
                    let out = unsafe { out.assume_init() };
                    // SAFETY: the descriptor owns this filter until it is freed below.
                    let filter = unsafe { out.base.as_ref() }.unwrap();
                    assert_eq!((filter.lon, filter.lat, filter.radius), expected);
                    assert!(empty);
                    // SAFETY: the descriptor still owns the filter and it is no longer borrowed.
                    unsafe { GeoFilter_Free(out.base) };
                }
                assert_eq!(cursor.offset, 10);
                assert!(status.is_ok());
            },
        );
    }

    #[test]
    fn legacy_parse_transfers_the_filter_allocation() {
        let base = {
            let mut base = ptr::null_mut();
            with_cursor(
                &[b"point\0suffix", b"12", b"-34", b"0.5", b"Mi\0suffix"],
                |cursor| {
                    let mut empty = false;
                    let mut status = QueryError::default();
                    let mut out = std::mem::MaybeUninit::<LegacyGeoFilter>::uninit();
                    // SAFETY: cursor and output pointers satisfy the contract for this call.
                    let code = unsafe {
                        GeoFilter_LegacyParse(
                            out.as_mut_ptr(),
                            cursor,
                            &mut empty,
                            status.as_opaque_mut_ptr(),
                        )
                    };
                    assert_eq!(code, redis_module::REDISMODULE_OK as i32);
                    // SAFETY: success initialized the descriptor; its borrowed field is still live.
                    let out = unsafe { out.assume_init() };
                    // SAFETY: the cursor's Redis string backing this NUL-terminated name is live.
                    assert_eq!(unsafe { CStr::from_ptr(out.field) }, c"point");
                    base = out.base;
                },
            );
            base
        };
        // SAFETY: the allocation lives independently of the descriptor and its borrowed strings.
        let filter = unsafe { base.as_ref() }.unwrap();
        assert_eq!((filter.lon, filter.lat, filter.radius), (12.0, -34.0, 0.5));
        assert!(matches!(filter.unit_type, GeoDistance::GeoDistanceMi));
        // SAFETY: base is the allocation transferred from out and is no longer borrowed.
        unsafe { GeoFilter_Free(base) };
    }
}

#[test]
fn inline_construction_defaults_to_kilometres() {
    // SAFETY: null requests the default unit without reading any bytes.
    let filter = unsafe { NewGeoFilter(-17.0, 35.0, 2.0, ptr::null(), 0) };
    // SAFETY: NewGeoFilter returned an initialized, owned allocation.
    let borrowed = unsafe { filter.as_ref() }.unwrap();
    assert_eq!(
        (borrowed.lon, borrowed.lat, borrowed.radius),
        (-17.0, 35.0, 2.0)
    );
    assert!(matches!(borrowed.unit_type, GeoDistance::GeoDistanceKm));
    assert_eq!(borrowed.field_index, rqe_core::RS_INVALID_FIELD_INDEX);
    // SAFETY: the inline filter is owned here and no longer borrowed.
    unsafe { GeoFilter_Free(filter) };
}

#[test]
fn formatted_units_are_lowercase() {
    for (unit, name) in [
        (GeoDistance::GeoDistanceKm, c"km"),
        (GeoDistance::GeoDistanceM, c"m"),
        (GeoDistance::GeoDistanceFt, c"ft"),
        (GeoDistance::GeoDistanceMi, c"mi"),
    ] {
        let actual = GeoDistance_ToString(unit);
        assert!(!actual.is_null());
        // SAFETY: the formatter returns a static NUL-terminated string.
        assert_eq!(unsafe { CStr::from_ptr(actual) }, name);
    }
}

#[test]
fn encoding_unindexable_coordinates_returns_the_invalid_sentinel() {
    assert_eq!(encodeGeo(0.0, 89.0), INVALID_GEOHASH);
    assert!(encodeGeo(0.0, 89.0) < 0.0, "must not be an indexable score");
}

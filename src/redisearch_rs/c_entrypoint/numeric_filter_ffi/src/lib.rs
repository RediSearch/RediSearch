/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! C entry points for numeric query filters.

#![warn(
    clippy::unwrap_used,
    clippy::dbg_macro,
    clippy::todo,
    clippy::unimplemented,
    clippy::print_stdout,
    clippy::panic,
    clippy::unnecessary_safety_comment,
    clippy::ptr_as_ptr,
    clippy::borrow_as_ptr,
    clippy::ref_as_ptr,
    clippy::indexing_slicing
)]

use std::{
    ffi::{CStr, CString, c_char, c_int, c_void},
    ptr::{self, NonNull},
};

use ffi::{ArgsCursor, HiddenString};
use hidden_string::OwnedHiddenString;
use inverted_index::NumericFilter;
use numeric_filter::{Inclusivity, Side, Sign, parse_bound};
use query_error::{QueryError, QueryErrorCode, opaque::OpaqueQueryError};
use redis_module::{REDISMODULE_ERR, REDISMODULE_OK};
use rqe_core::{FieldIndex, RS_INVALID_FIELD_INDEX};

/// A numeric filter awaiting field lookup. C owns the storage, not its two handles.
#[repr(C)]
#[cheadergen::config(export)]
pub struct LegacyNumericFilter {
    /// Rust-owned filter, null after it has been transferred or freed.
    base: *mut NumericFilter,
    /// Name for schema lookup, borrowing the request's argument buffer.
    field: *mut HiddenString,
}

#[track_caller]
fn debug_assert_non_null<T>(pointer: *const T) {
    debug_assert!(!pointer.is_null());
}

/// Allocate a filter with no pagination state. The GEO pointer is borrowed, not owned.
#[unsafe(no_mangle)]
pub extern "C" fn NewNumericFilter(
    min: f64,
    max: f64,
    min_inclusive: bool,
    max_inclusive: bool,
    ascending: bool,
    field_index: FieldIndex,
    geo_filter: *const c_void,
) -> *mut NumericFilter {
    Box::into_raw(Box::new(NumericFilter {
        min,
        max,
        min_inclusive,
        max_inclusive,
        ascending,
        field_index,
        geo_filter,
        ..NumericFilter::default()
    }))
}

/// Release a filter returned by [`NewNumericFilter`] or [`LegacyNumericFilter_TakeNumeric`].
///
/// # Safety
/// 1. A non-null `filter` must be an owned, [valid] allocation from either constructor; it must
///    not be borrowed, freed, or used after this call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NumericFilter_Free(filter: *mut NumericFilter) {
    if !filter.is_null() {
        // SAFETY: 1. Both sources return ownership of the original Box allocation.
        drop(unsafe { Box::from_raw(filter) });
    }
}

/// Resolve and transfer the numeric filter to the query AST, consuming the field handle.
///
/// # Safety
/// 1. `entry` must be [valid] and exclusively accessible, initialized by
///    [`NumericFilter_LegacyParse`] and not previously taken or freed. Its borrowed name is live.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn LegacyNumericFilter_TakeNumeric(
    entry: *mut LegacyNumericFilter,
    field_index: FieldIndex,
) -> *mut NumericFilter {
    debug_assert_non_null(entry);
    // SAFETY: 1. The caller exclusively owns an initialized entry.
    let entry = unsafe { entry.as_mut() }.expect("non-null legacy filter");
    let base = std::mem::replace(&mut entry.base, ptr::null_mut());
    debug_assert_non_null(base);
    // SAFETY: 1. The live entry owned this initialized filter; the output is not yet shared.
    unsafe { base.as_mut() }
        .expect("live numeric filter")
        .field_index = field_index;
    // SAFETY: 1. The entry is exclusive, and its only remaining handle is the borrowed name wrapper.
    unsafe { LegacyNumericFilter_Free(entry) };
    base
}

/// Release the handles still present in a legacy filter entry, leaving it empty.
///
/// # Safety
/// 1. `entry` must be [valid], exclusive and initialized by [`NumericFilter_LegacyParse`].
///    If the name is still present, its borrowed buffer must still be live.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn LegacyNumericFilter_Free(entry: *mut LegacyNumericFilter) {
    debug_assert_non_null(entry);
    // SAFETY: 1. The caller exclusively owns the initialized entry.
    let entry = unsafe { entry.as_mut() }.expect("non-null legacy filter");
    let field = std::mem::replace(&mut entry.field, ptr::null_mut());
    if let Some(field) = NonNull::new(field) {
        // SAFETY: 1, 2 of reclaim_raw follow from the live entry's exclusive field handle and name.
        drop(unsafe { OwnedHiddenString::reclaim_raw(field) });
    }
    let base = std::mem::replace(&mut entry.base, ptr::null_mut());
    // SAFETY: 1 of NumericFilter_Free. A present handle is the entry's sole Box pointer.
    unsafe { NumericFilter_Free(base) };
}

fn set_range_error(status: &mut QueryError, side: Side, text: &[u8]) {
    let code = QueryErrorCode::ParseArgs;
    let message = match side {
        Side::Lower => c"Bad lower range",
        Side::Upper => c"Bad upper range",
    };
    // Input is C-string bytes, but need not be UTF-8.
    let detail = [
        code.prefix_c_str().to_bytes(),
        message.to_bytes(),
        b": ",
        text,
    ]
    .concat();
    status.set_code_and_messages(code, Some(message.to_owned()), CString::new(detail).ok());
}

/// Parse a query endpoint. On error the outputs are unchanged.
///
/// # Safety
/// 1. `text` must be a [valid], readable C string.
/// 2. `inclusive` and `target` must be non-null, aligned, [valid] writes to disjoint storage.
/// 3. `status` must be [valid], initialized and exclusively accessible. These four slots must
///    not overlap.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn parseDoubleRange(
    text: *const c_char,
    inclusive: *mut bool,
    target: *mut f64,
    is_min: c_int,
    sign: c_int,
    status: *mut OpaqueQueryError,
) -> c_int {
    debug_assert_non_null(text);
    // SAFETY: 1. Input is terminated and readable.
    let text = unsafe { CStr::from_ptr(text) };
    let side = if is_min == 0 {
        Side::Upper
    } else {
        Side::Lower
    };
    let sign = if sign == -1 { Sign::Negate } else { Sign::Keep };
    match parse_bound(text.to_bytes(), side, sign) {
        Ok(bound) => {
            if bound.inclusivity == Inclusivity::Exclusive {
                debug_assert_non_null(inclusive);
                // SAFETY: 2. Write without reading the C output slot.
                unsafe { inclusive.write(false) };
            }
            debug_assert_non_null(target);
            // SAFETY: 2. Write without reading the C output slot.
            unsafe { target.write(bound.value) };
            REDISMODULE_OK as c_int
        }
        Err(text) => {
            debug_assert_non_null(status);
            // SAFETY: 3. The caller exclusively owns an initialized error.
            let status =
                unsafe { QueryError::from_opaque_mut_ptr(status) }.expect("non-null status");
            set_range_error(status, side, text);
            REDISMODULE_ERR as c_int
        }
    }
}

/// Parse the legacy field and bounds. Initializes `out` only on success.
///
/// # Safety
/// 1. `cursor` must be [valid], initialized and exclusive, with `offset <= argc` and readable
///    NUL-terminated arguments. The field argument must outlive the resulting entry.
/// 2. `out` and `has_empty_filter_value` must be aligned, non-null and [valid] to write.
///    `out` must not already own an entry.
/// 3. `status` must be [valid], initialized and exclusive. None of the output storage may
///    overlap the cursor or its arguments, or another output.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NumericFilter_LegacyParse(
    cursor: *mut ArgsCursor,
    has_empty_filter_value: *mut bool,
    status: *mut OpaqueQueryError,
    out: *mut LegacyNumericFilter,
) -> c_int {
    debug_assert_non_null(cursor);
    // SAFETY: 1. Cursor is initialized and exclusively owned.
    let cursor = unsafe { cursor.as_mut() }.expect("non-null cursor");
    debug_assert_non_null(status);
    // SAFETY: 3. Error is initialized and exclusively owned.
    let status = unsafe { QueryError::from_opaque_mut_ptr(status) }.expect("non-null status");
    if cursor.argc - cursor.offset < 3 {
        status.set_error(QueryErrorCode::ParseArgs, "FILTER requires 3 arguments");
        return REDISMODULE_ERR as c_int;
    }
    let mut next = || {
        // SAFETY: 1. There are at least three arguments and the closure is called at most thrice.
        let arg = unsafe { ffi::AC_GetStringNC(cursor, ptr::null_mut()) };
        debug_assert_non_null(arg);
        // SAFETY: 1. The returned argument buffer is live and terminated.
        unsafe { CStr::from_ptr(arg) }
    };
    let field = next();
    let mut bound = |side| {
        let text = next().to_bytes();
        if text.is_empty() {
            debug_assert_non_null(has_empty_filter_value);
            // SAFETY: 2, 3. This is a disjoint output; only set the sticky flag.
            unsafe { has_empty_filter_value.write(true) };
        }
        parse_bound(text, side, Sign::Keep).inspect_err(|bad| set_range_error(status, side, bad))
    };
    let Ok(lower) = bound(Side::Lower) else {
        return REDISMODULE_ERR as c_int;
    };
    let Ok(upper) = bound(Side::Upper) else {
        return REDISMODULE_ERR as c_int;
    };
    let base = NewNumericFilter(
        lower.value,
        upper.value,
        lower.inclusivity == Inclusivity::Inclusive,
        upper.inclusivity == Inclusivity::Inclusive,
        false,
        RS_INVALID_FIELD_INDEX,
        ptr::null(),
    );
    debug_assert_non_null(out);
    // SAFETY: 2, 3. C supplies a disjoint, possibly uninitialized output slot.
    unsafe {
        out.write(LegacyNumericFilter {
            base,
            field: OwnedHiddenString::new(field).into_raw(),
        })
    };
    REDISMODULE_OK as c_int
}

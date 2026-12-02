/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{
    ffi::{CStr, CString, c_char, c_int},
    ptr::{self, NonNull},
};

use geo::{DistanceUnit, RadiusFilter};
use query_error::{QueryError, QueryErrorCode, opaque::OpaqueQueryError};
use rqe_core::{FieldIndex, RS_INVALID_FIELD_INDEX};

/// The query parser's unit slot, including its invalid sentinel.
#[repr(C)]
#[cheadergen::config(export, rename_all = "SCREAMING_SNAKE_CASE")]
#[derive(Clone, Copy)]
pub enum GeoDistance {
    /// Unrecognized unit.
    GeoDistanceInvalid = -1,
    /// Kilometres.
    GeoDistanceKm = 0,
    /// Metres.
    GeoDistanceM = 1,
    /// Feet.
    GeoDistanceFt = 2,
    /// Miles.
    GeoDistanceMi = 3,
}

impl From<DistanceUnit> for GeoDistance {
    fn from(unit: DistanceUnit) -> Self {
        match unit {
            DistanceUnit::Kilometres => Self::GeoDistanceKm,
            DistanceUnit::Metres => Self::GeoDistanceM,
            DistanceUnit::Feet => Self::GeoDistanceFt,
            DistanceUnit::Miles => Self::GeoDistanceMi,
        }
    }
}

/// A stationary GEO filter; the query parser binds parameters into its fields.
#[repr(C)]
#[cheadergen::config(export, rename_all = "camelCase")]
pub struct GeoFilter {
    /// Resolve through the current spec instead of storing a stale field pointer.
    pub field_index: FieldIndex,
    /// Center latitude in degrees.
    pub lat: f64,
    /// Center longitude in degrees.
    pub lon: f64,
    /// Radius in the requested unit.
    pub radius: f64,
    /// Radius unit.
    pub unit_type: GeoDistance,
    /// Range filters attached by the evaluator; null until built.
    numeric_filters: *mut *mut ffi::NumericFilter,
}

impl GeoFilter {
    fn new_raw(lon: f64, lat: f64, radius: f64, unit_type: GeoDistance) -> *mut Self {
        Box::into_raw(Box::new(Self {
            field_index: RS_INVALID_FIELD_INDEX,
            lat,
            lon,
            radius,
            unit_type,
            numeric_filters: ptr::null_mut(),
        }))
    }
}

impl Drop for GeoFilter {
    fn drop(&mut self) {
        // SAFETY: ownership transfers here from build_geo_numeric_filters, and Drop runs once.
        unsafe {
            rqe_iterators::free_geo_numeric_filters(NonNull::new(self.numeric_filters.cast()))
        };
    }
}

/// A legacy filter that has not been resolved against an index spec.
#[repr(C)]
#[cheadergen::config(export)]
pub struct LegacyGeoFilter {
    /// Owned filter, transferred to the AST after field resolution.
    pub base: *mut GeoFilter,
    /// NUL-terminated field name borrowed from the request arguments.
    pub field: *const c_char,
}

#[track_caller]
const fn non_null<T>(pointer: *mut T) -> NonNull<T> {
    NonNull::new(pointer).expect("required GEO argument is null")
}

/// Parse a C-string unit name into a query parser unit slot.
///
/// # Safety
/// 1. `unit` must point to a readable NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn GeoDistance_Parse(unit: *const c_char) -> GeoDistance {
    let unit = non_null(unit.cast_mut());
    // SAFETY: 1 supplies the readable NUL-terminated argument.
    let unit = unsafe { CStr::from_ptr(unit.as_ptr()) };
    DistanceUnit::parse(unit.to_bytes()).map_or(GeoDistance::GeoDistanceInvalid, Into::into)
}

/// Parse a bounded query token into a query parser unit slot.
///
/// # Safety
/// 1. `unit` must be [valid] for reads of `len` initialized bytes, even for an empty token.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn GeoDistance_Parse_Buffer(unit: *const c_char, len: usize) -> GeoDistance {
    let unit = non_null(unit.cast_mut());
    // SAFETY: 1 provides the complete token, without requiring a NUL terminator.
    let unit = unsafe { std::slice::from_raw_parts(unit.cast().as_ptr(), len) };
    DistanceUnit::parse_literal(unit).map_or(GeoDistance::GeoDistanceInvalid, Into::into)
}

/// Return the canonical NUL-terminated unit name for query explanations.
#[unsafe(no_mangle)]
pub const extern "C" fn GeoDistance_ToString(unit: GeoDistance) -> *const c_char {
    match unit {
        GeoDistance::GeoDistanceKm => c"km",
        GeoDistance::GeoDistanceM => c"m",
        GeoDistance::GeoDistanceFt => c"ft",
        GeoDistance::GeoDistanceMi => c"mi",
        GeoDistance::GeoDistanceInvalid => c"<badunit>",
    }
    .as_ptr()
}

/// Allocate a query filter before resolving its field and parameters.
///
/// # Safety
/// 1. `unit` must be null or [valid] for reads of `len` initialized bytes.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NewGeoFilter(
    lon: f64,
    lat: f64,
    radius: f64,
    unit: *const c_char,
    len: usize,
) -> *mut GeoFilter {
    let unit_type = if unit.is_null() {
        GeoDistance::GeoDistanceKm
    } else {
        // SAFETY: 1 guarantees the non-null pointer covers the required token.
        unsafe { GeoDistance_Parse_Buffer(unit, len) }
    };
    GeoFilter::new_raw(lon, lat, radius, unit_type)
}

/// Save the field's stable index, or mark the filter as unresolved.
///
/// # Safety
/// 1. `filter` must be an initialized, exclusively borrowed [`GeoFilter`], [valid] for writes.
/// 2. `field` must be null or an initialized [`ffi::FieldSpec`] [valid] for reads and not aliasing `filter`.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn GeoFilter_SetField(filter: *mut GeoFilter, field: *const ffi::FieldSpec) {
    let mut filter = non_null(filter);
    // SAFETY: 1 provides the exclusive initialized filter.
    let filter = unsafe { filter.as_mut() };
    // SAFETY: 2 allows a shared FieldSpec reference only for a non-null pointer.
    filter.field_index =
        unsafe { field.as_ref() }.map_or(RS_INVALID_FIELD_INDEX, |field| field.index);
}

/// Check the filter's syntax, reporting the first invalid component.
///
/// # Safety
/// 1. `filter` must be a [valid] shared pointer to an initialized filter.
/// 2. `status` must be a [valid] exclusive pointer to an initialized query error, disjoint from `filter`.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn GeoFilter_Validate(
    filter: *const GeoFilter,
    status: *mut OpaqueQueryError,
) -> c_int {
    let filter = non_null(filter.cast_mut());
    // SAFETY: 1 provides an initialized filter for the duration of the read.
    let filter = unsafe { filter.as_ref() };
    let unit = inverted_index::geo_distance_unit(filter.unit_type as c_int);
    match RadiusFilter::new(filter.lon, filter.lat, filter.radius, unit) {
        Ok(_) => 1,
        Err(error) => {
            // SAFETY: 2 provides exclusive access to the initialized query error.
            let status = unsafe { QueryError::from_opaque_mut_ptr(status) }
                .expect("validation requires query status");
            status.set_error(QueryErrorCode::Syntax, &error.to_string());
            0
        }
    }
}

/// Drop a filter and any attached ranges.
///
/// # Safety
/// 1. `filter` must be the [valid] owning pointer returned by [`NewGeoFilter`] or
///    [`GeoFilter_LegacyParse`], with no other live references and not yet freed.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn GeoFilter_Free(filter: *mut GeoFilter) {
    let filter = non_null(filter);
    // SAFETY: 1 transfers the only owner of this exact Box allocation.
    drop(unsafe { Box::from_raw(filter.as_ptr()) });
}

/// Parse the five arguments after `GEOFILTER`, writing `out` only on success.
///
/// # Safety
/// 1. `out` must be [valid] for a write and not already own a filter.
/// 2. `cursor` must point to an initialized, exclusively borrowed [`ffi::ArgsCursor`] with
///    a valid offset and readable, NUL-terminated arguments. Argument storage
///    must outlive the returned descriptor's use of the field name.
/// 3. `has_empty` and `status` must be initialized, [valid] for exclusive access,
///    and disjoint from each other, `cursor`, its arguments, and `out`.
/// 4. `out` must not alias `cursor` or its arguments.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn GeoFilter_LegacyParse(
    out: *mut LegacyGeoFilter,
    cursor: *mut ffi::ArgsCursor,
    has_empty: *mut bool,
    status: *mut OpaqueQueryError,
) -> c_int {
    let mut cursor = non_null(cursor);
    // SAFETY: 2 and 4 uphold the exclusive initialized cursor borrow.
    let cursor = unsafe { cursor.as_mut() };
    // SAFETY: 3 guarantees the initialized query error is exclusively accessible.
    let status = unsafe { QueryError::from_opaque_mut_ptr(status) }
        .expect("legacy parsing requires query status");
    let code = QueryErrorCode::ParseArgs;
    let err = redis_module::REDISMODULE_ERR as c_int;
    if cursor.argc - cursor.offset < 5 {
        status.set_error(code, "GEOFILTER requires 5 arguments");
        return err;
    }
    // SAFETY: 2 and the arity check guarantee a readable field argument.
    let field = unsafe { ffi::AC_GetStringNC(cursor, ptr::null_mut()) };
    let [mut lon, mut lat, mut radius] = [0.0; 3];
    for (label, target) in [
        ("lon", &mut lon),
        ("lat", &mut lat),
        ("radius", &mut radius),
    ] {
        // SAFETY: 2 and the arity check guarantee a numeric argument to try; target is writable.
        if unsafe { ffi::AC_GetDouble(cursor, target, 0) } == ffi::ACStatus_AC_OK as c_int {
            continue;
        }
        let mut len = 0;
        let mut arg = ptr::null();
        // SAFETY: 2 and a failed conversion guarantee the current token is still available.
        unsafe { ffi::AC_GetString(cursor, &mut arg, &mut len, ffi::AC_F_NOADVANCE as c_int) };
        if len != 0 {
            status.set_with_user_data(
                code,
                "Bad arguments",
                &format!(" for <{label}>: Could not convert argument to expected type"),
            );
            return err;
        }
        let has_empty = non_null(has_empty);
        // SAFETY: 3 guarantees the flag is initialized, writable and disjoint from other arguments.
        unsafe { has_empty.as_ptr().write(true) };
        // SAFETY: 2 and the arity check guarantee an empty token to consume.
        unsafe { ffi::AC_Advance(cursor) };
    }
    // SAFETY: 2 and the arity check guarantee a readable unit argument.
    let unit = unsafe { ffi::AC_GetStringNC(cursor, ptr::null_mut()) };
    // SAFETY: 2 provides the NUL-terminated string required by GeoDistance_Parse (1).
    let unit_type = unsafe { GeoDistance_Parse(unit) };
    if matches!(unit_type, GeoDistance::GeoDistanceInvalid) {
        // SAFETY: 2 guarantees the argument's NUL terminator and its lifetime.
        let unit = unsafe { CStr::from_ptr(unit) };
        let public = c"Unknown distance unit";
        let detail = [
            code.prefix_c_str().to_bytes(),
            public.to_bytes(),
            b" ",
            unit.to_bytes(),
        ]
        .concat();
        status.set_code_and_messages(code, Some(public.to_owned()), CString::new(detail).ok());
        return err;
    }
    let base = GeoFilter::new_raw(lon, lat, radius, unit_type);
    let out = non_null(out);
    // SAFETY: 1 and 4 permit writing the descriptor without reading or dropping the old slot.
    unsafe { out.as_ptr().write(LegacyGeoFilter { base, field }) };
    redis_module::REDISMODULE_OK as c_int
}

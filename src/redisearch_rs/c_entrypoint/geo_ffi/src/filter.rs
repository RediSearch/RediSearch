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

use geo::DistanceUnit;
use query_error::{QueryError, QueryErrorCode, opaque::OpaqueQueryError};
use rqe_core::{FieldIndex, RS_INVALID_FIELD_INDEX};

/// The query parser's unit slot, including its invalid sentinel.
#[repr(C)]
#[cheadergen::config(export, rename_all = "SCREAMING_SNAKE_CASE")]
#[derive(Clone, Copy)]
pub enum GeoDistance {
    GeoDistanceInvalid = -1,
    GeoDistanceKm = 0,
    GeoDistanceM = 1,
    GeoDistanceFt = 2,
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

/// Owns the stationary parser bindings, spec-relative field index and attached numeric ranges.
#[repr(C)]
#[cheadergen::config(export, rename_all = "camelCase")]
pub struct GeoFilter {
    pub field_index: FieldIndex,
    pub lat: f64,
    pub lon: f64,
    pub radius: f64,
    pub unit_type: GeoDistance,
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

/// A legacy filter pending field resolution. `base` transfers to the AST;
/// `field` is a NUL-terminated name borrowed from the request arguments.
#[repr(C)]
#[cheadergen::config(export)]
pub struct LegacyGeoFilter {
    pub base: *mut GeoFilter,
    pub field: *const c_char,
}

/// Parse a C-string unit name into a query parser unit slot.
///
/// # Safety
/// 1. `unit` must point to a readable NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn GeoDistance_Parse(unit: *const c_char) -> GeoDistance {
    // SAFETY: the caller supplies the readable NUL-terminated argument.
    let unit = unsafe { CStr::from_ptr(unit) };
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
    // SAFETY: 1 provides the complete token, without requiring a NUL terminator.
    let unit = unsafe { std::slice::from_raw_parts(unit.cast(), len) };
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
    // SAFETY: 1 provides the exclusive initialized filter.
    let filter = unsafe { filter.as_mut() }.expect("field assignment requires a GEO filter");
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
    // SAFETY: 1 provides an initialized filter for the duration of the read.
    let filter = unsafe { filter.as_ref() }.expect("validation requires a GEO filter");
    let unit = match filter.unit_type {
        GeoDistance::GeoDistanceKm => Some(DistanceUnit::Kilometres),
        GeoDistance::GeoDistanceM => Some(DistanceUnit::Metres),
        GeoDistance::GeoDistanceFt => Some(DistanceUnit::Feet),
        GeoDistance::GeoDistanceMi => Some(DistanceUnit::Miles),
        GeoDistance::GeoDistanceInvalid => None,
    };
    // SAFETY: 2 provides exclusive access to the initialized query error.
    let status = unsafe { QueryError::from_opaque_mut_ptr(status) }
        .expect("validation requires query status");
    rqe_iterators::validate_geo_radius(filter.lon, filter.lat, filter.radius, unit, status)
        .is_some() as c_int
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
    // SAFETY: 1 transfers the only owner of this exact Box allocation.
    drop(unsafe { Box::from_raw(filter) });
}

/// Parse the five arguments after `GEOFILTER`, writing `out` only on success.
///
/// # Safety
/// 1. `out` must be [valid] for a write and not already own a filter.
/// 2. `cursor` must exclusively reference an initialized [`ffi::ArgsCursor`] with a valid
///    offset and NUL-terminated arguments that outlive use of the returned field name.
/// 3. `has_empty` and `status` must be initialized and [valid] for exclusive access.
/// 4. The pointer arguments and the cursor's argument storage must not overlap.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn GeoFilter_LegacyParse(
    out: *mut LegacyGeoFilter,
    cursor: *mut ffi::ArgsCursor,
    has_empty: *mut bool,
    status: *mut OpaqueQueryError,
) -> c_int {
    // SAFETY: 2 and 4 uphold the exclusive initialized cursor borrow.
    let cursor = unsafe { cursor.as_mut() }.expect("legacy parsing requires an argument cursor");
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
        // SAFETY: 3 guarantees the flag is initialized, writable and disjoint from other arguments.
        unsafe { has_empty.write(true) };
        // SAFETY: 2 and the arity check guarantee an empty token to consume.
        unsafe { ffi::AC_Advance(cursor) };
    }
    // SAFETY: 2 and the arity check guarantee a readable unit argument.
    let unit = unsafe { ffi::AC_GetStringNC(cursor, ptr::null_mut()) };
    // SAFETY: 2 guarantees a readable NUL-terminated string.
    let unit_type = unsafe { GeoDistance_Parse(unit) };
    if matches!(unit_type, GeoDistance::GeoDistanceInvalid) {
        // SAFETY: the same token is still live.
        let unit = unsafe { CStr::from_ptr(unit) };
        let public = c"Unknown distance unit";
        let mut detail = code.prefix_c_str().to_bytes().to_vec();
        detail.extend_from_slice(public.to_bytes());
        detail.push(b' ');
        detail.extend_from_slice(unit.to_bytes());
        status.set_code_and_messages(code, Some(public.to_owned()), CString::new(detail).ok());
        return err;
    }
    let base = GeoFilter::new_raw(lon, lat, radius, unit_type);
    // SAFETY: 1 and 4 permit writing the descriptor without reading or dropping the old slot.
    unsafe { out.write(LegacyGeoFilter { base, field }) };
    redis_module::REDISMODULE_OK as c_int
}

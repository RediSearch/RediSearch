/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::ptr::NonNull;

use ffi::{GeoDistance, GeoFilter, QueryIterator, RedisSearchCtx};
use field::{FieldExpirationPredicate, FieldFilterContext, FieldMaskOrIndex};
use geo::hash::InvalidWGS84Coordinates;
use geo::{DistanceUnit, RadiusFilter};
use inverted_index::NumericFilter;
use numeric_range_tree::NumericRangeTree;
use query_error::{QueryError, QueryErrorCode};
use query_types::QueryNodeType;

use crate::{NumericIteratorVariant, c2rust::CRQEIterator, union_opaque::build_union};

/// Construct the exact radius predicate, recording any syntax error in `status`.
pub fn validate_geo_radius(filter: &GeoFilter, status: &mut QueryError) -> Option<RadiusFilter> {
    RadiusFilter::new(
        filter.lon,
        filter.lat,
        filter.radius,
        geo_distance_unit(filter.unitType),
    )
    .inspect_err(|error| status.set_error(QueryErrorCode::Syntax, &error.to_string()))
    .ok()
}

const fn geo_distance_unit(unit: GeoDistance) -> Option<DistanceUnit> {
    match unit {
        ffi::GeoDistance_GEO_DISTANCE_KM => Some(DistanceUnit::Kilometres),
        ffi::GeoDistance_GEO_DISTANCE_M => Some(DistanceUnit::Metres),
        ffi::GeoDistance_GEO_DISTANCE_FT => Some(DistanceUnit::Feet),
        ffi::GeoDistance_GEO_DISTANCE_MI => Some(DistanceUnit::Miles),
        _ => None,
    }
}

/// Error returned by [`build_geo_numeric_filters`] when the caller supplies
/// invalid geo parameters.
#[derive(Debug, thiserror::Error)]
pub enum InvalidGeoInput {
    /// The radius is non-positive.
    #[error("non-positive geo radius: {0}")]
    InvalidRadius(f64),
    /// The coordinates are outside WGS-84 bounds.
    #[error(transparent)]
    InvalidCoordinates(#[from] InvalidWGS84Coordinates),
}

/// Errors returned by [`new_geo_range_iterator`].
#[derive(Debug, thiserror::Error)]
pub enum GeoRangeError {
    /// The caller supplied out-of-range coordinates or a non-positive radius.
    #[error(transparent)]
    InvalidInput(#[from] InvalidGeoInput),
    /// The geo field index has not been created yet.
    #[error("geo field index not found")]
    IndexNotFound,
    /// The query matched no entries in the index.
    #[error("no matching entries in geo index")]
    NoMatchingEntries,
}

/// Validates `gf`'s parameters, computes the geohash ranges covering the requested circle,
/// allocates a per-range [`NumericFilter`] for each non-trivial range, stores all of them in
/// `gf.numericFilters`, and returns references to the non-trivial filters.
///
/// Returns `Err(`[`InvalidGeoInput`]`)` if `gf`'s parameters are invalid (non-positive
/// radius or out-of-bounds coordinates).
///
/// The returned references are valid for `'index` because the filters are owned by
/// `gf.numericFilters`, which lives as long as `gf`.
///
/// # Safety
///
/// `gf.numericFilters` must be NULL on entry; ownership of the allocated array is transferred
/// to `*gf` and must be released by `GeoFilter_Free` (which frees it through
/// [`free_geo_numeric_filters`]).
pub unsafe fn build_geo_numeric_filters<'index>(
    gf: &'index mut GeoFilter,
    field_index: ffi::t_fieldIndex,
) -> Result<Vec<&'index NumericFilter>, InvalidGeoInput> {
    if gf.radius <= 0.0 {
        return Err(InvalidGeoInput::InvalidRadius(gf.radius));
    }

    let radius_meters = gf.radius * extract_geo_unit_factor(gf.unitType);
    let center = geo::hash::WGS84Coordinates::from_f64(gf.lon, gf.lat)?;
    let ranges = geo::calc_ranges(center, radius_meters);

    let numeric_filters = Box::into_raw(Box::new(
        [std::ptr::null_mut::<NumericFilter>(); geo::GEO_RANGE_COUNT],
    ));
    // SAFETY: per this function's safety contract, gf.numericFilters is NULL and writable.
    gf.numericFilters = numeric_filters.cast();

    let mut filters: Vec<&'index NumericFilter> = Vec::new();
    for (ii, range) in ranges.iter().enumerate() {
        if range.min == range.max {
            continue;
        }
        // SAFETY: FFI call; `gf` is a valid `GeoFilter` for the duration of this call.
        let filt_ptr = unsafe {
            ffi::NewNumericFilter(
                range.min as f64,
                range.max as f64,
                true, // inclusiveMin
                true, // inclusiveMax
                true, // ascending
                field_index,
                (gf as *const GeoFilter).cast(),
            )
        } as *mut NumericFilter;
        // SAFETY: numeric_filters is a valid array of [`geo::GEO_RANGE_COUNT`] elements;
        // `ii` is bounded by `ranges.iter()`, which has the same length.
        unsafe { (*numeric_filters)[ii] = filt_ptr };
        // SAFETY: filt_ptr is exclusively owned and lives for 'index (stored in gf).
        filters.push(unsafe { &*filt_ptr });
    }
    Ok(filters)
}

/// Frees the per-range `numericFilters` array that [`build_geo_numeric_filters`]
/// stored on a [`GeoFilter`], together with every non-null [`NumericFilter`] it
/// owns.
///
/// This is the deallocation counterpart of [`build_geo_numeric_filters`] and
/// must stay in lockstep with it. Each piece is reclaimed with the allocator
/// that produced it: the array container with the Rust allocator (`Box::from_raw`
/// undoing the `Box::into_raw`) and each entry with `NumericFilter_Free` (the C
/// allocator `NewNumericFilter` used).
///
/// Does nothing when `filters` is [`None`].
///
/// # Safety
///
/// `filters` must be [`None`], or the exact pointer [`build_geo_numeric_filters`]
/// wrote into `gf.numericFilters` (a `Box::into_raw` of
/// `[*mut NumericFilter; GEO_RANGE_COUNT]`), not yet freed. After this call that
/// pointer is dangling and must not be used again.
pub unsafe fn free_geo_numeric_filters(filters: Option<NonNull<*mut NumericFilter>>) {
    let Some(filters) = filters else {
        return;
    };
    // SAFETY: per the contract, `filters` is the `Box::into_raw` of a
    // `[*mut NumericFilter; GEO_RANGE_COUNT]`, so reclaiming it with
    // `Box::from_raw` matches the original allocation exactly.
    let array = unsafe {
        Box::from_raw(
            filters
                .cast::<[*mut NumericFilter; geo::GEO_RANGE_COUNT]>()
                .as_ptr(),
        )
    };
    for &filt_ptr in array.iter() {
        if !filt_ptr.is_null() {
            // SAFETY: each non-null entry is a live `NumericFilter` from
            // `NewNumericFilter`, owned by `gf` and freed here exactly once.
            unsafe { ffi::NumericFilter_Free(filt_ptr.cast()) };
        }
    }
    // Dropping `array` releases the container via the Rust allocator.
}

/// Mapping to retrieve a [`NumericFilter`] for a vec of [`NumericIteratorVariant`]
type GeoFilterAndRangeIterator<'index> =
    Vec<(NonNull<NumericFilter>, Vec<NumericIteratorVariant<'index>>)>;

/// Creates per-range iterators for all geo-encoded index entries within the radius in `gf`.
///
/// Geo fields are stored as sorted numeric geohash values. The radius maps to up to
/// [`geo::GEO_RANGE_COUNT`] contiguous geohash ranges; each range is queried via the numeric range
/// tree. Returns one `(filter, variants)` pair per non-trivial range so that callers can
/// associate each [`NumericIteratorVariant`] with its [`NumericFilter`] (needed by profiling).
///
/// Returns:
/// - `Err(`[`GeoRangeError::InvalidInput`]`)` if `gf`'s parameters are invalid.
/// - `Err(`[`GeoRangeError::IndexNotFound`]`)` if the geo field index hasn't been created yet.
/// - `Err(`[`GeoRangeError::NoMatchingEntries`]`)` if no entries matched the query.
/// - `Ok(_)` on success.
///
/// # Safety
///
/// 1. `sctx` must point to a valid [`ffi::RedisSearchCtx`] whose `spec` field is also valid,
///    both remaining so for `'index`.
/// 2. `gf.fieldIndex` must be within `sctx.spec`'s current field count, for a geo field.
/// 3. `gf.numericFilters` must be NULL on entry; it is populated here and must be freed by
///    `GeoFilter_Free`.
/// 4. `field_ctx` must contain a field index (not a field mask).
pub unsafe fn new_geo_range_iterator<'index>(
    sctx: NonNull<ffi::RedisSearchCtx>,
    gf: &'index mut GeoFilter,
    field_ctx: &FieldFilterContext,
    radius: RadiusFilter,
) -> Result<GeoFilterAndRangeIterator<'index>, GeoRangeError> {
    // SAFETY: 1. guarantees sctx is valid and non-null.
    let sctx_ref = unsafe { sctx.as_ref() };
    // SAFETY: 1. guarantees sctx.spec is valid and non-null.
    let spec = unsafe { &mut *sctx_ref.spec };
    let field_index = gf.fieldIndex;
    debug_assert!(
        field_index < spec.numFields,
        "field_index must be within the spec's current field count"
    );
    // SAFETY: 3. is forwarded from this function's safety contract.
    let filters = unsafe { build_geo_numeric_filters(gf, field_index)? };

    // Re-derive the field's current pointer from the spec's field array via the stable
    // index captured at parse time, to open the numeric/geo index below.
    // SAFETY: `field_index` is within `spec.numFields` (checked above), so this stays
    // within the bounds of the `numFields`-sized array `spec.fields` points to.
    let fs_ptr = unsafe { spec.fields.add(field_index as usize) };
    // SAFETY: `fs_ptr` is valid per the derivation above.
    let fs = unsafe { &*fs_ptr };
    // The field is a geo field, so its tree is a `NumericRangeTree`. Copy the
    // owner's pointer rather than open the tree through a `&mut`, as
    // `RangeSource::new` requires.
    let Some(tree) = NonNull::new(fs.tree.cast::<NumericRangeTree>()) else {
        return Err(GeoRangeError::IndexNotFound);
    };

    let mut groups: Vec<(NonNull<NumericFilter>, Vec<NumericIteratorVariant<'index>>)> = Vec::new();
    for filter in filters {
        // SAFETY: 1. and 4.
        let variants = unsafe {
            NumericIteratorVariant::from_tree(tree, sctx, filter, field_ctx, Some(radius))
        };
        if !variants.is_empty() {
            // SAFETY: filter is a shared reference stored inside gf, valid for 'index.
            groups.push((NonNull::from(filter), variants));
        }
    }
    if groups.is_empty() {
        Err(GeoRangeError::NoMatchingEntries)
    } else {
        Ok(groups)
    }
}

/// Convert a [`GeoDistance`] unit to metres.
pub fn extract_geo_unit_factor(unit: GeoDistance) -> f64 {
    geo_distance_unit(unit)
        .expect("invalid GeoDistance unit")
        .to_metres(1.0)
}

/// Build a geo-radius iterator over all geohash sub-ranges matching `gf`.
///
/// A radius query maps to up to [`geo::GEO_RANGE_COUNT`] contiguous geohash ranges;
/// each is queried via the field's numeric range tree (with per-record distance
/// filtering) and the results are combined with [`build_union`].
///
/// Returns [`None`] — an empty (matchless) result, not an error — when `gf`'s
/// parameters are invalid, the geo index has not been created yet, or no entries
/// match.
///
/// # Safety
///
/// 1. `sctx` must be a valid non-null [`RedisSearchCtx`] whose `spec` is valid
///    and non-null; both must remain valid for the lifetime of the returned
///    iterator.
/// 2. `gf.fieldIndex` must be within `sctx.spec`'s current field count, for a
///    geo field.
/// 3. `gf.numericFilters` must be NULL on entry; it is populated here and must
///    be freed by `GeoFilter_Free`.
pub unsafe fn build_geo_range_iterator(
    sctx: NonNull<RedisSearchCtx>,
    gf: &mut GeoFilter,
    radius: RadiusFilter,
    min_union_iter_heap: usize,
) -> Option<NonNull<QueryIterator>> {
    let field_index = gf.fieldIndex;
    let field_ctx = FieldFilterContext {
        field: FieldMaskOrIndex::Index(field_index),
        predicate: FieldExpirationPredicate::Default,
    };

    // SAFETY: preconditions (1)–(3) map directly to those of
    // `new_geo_range_iterator`.
    let groups = unsafe { new_geo_range_iterator(sctx, gf, &field_ctx, radius) }.ok()?;

    let children: Vec<CRQEIterator> = groups
        .into_iter()
        .flat_map(|(_, variants)| variants.into_iter().map(CRQEIterator::from_rust_leaf))
        .collect();

    let iter = build_union(
        children,
        true,
        min_union_iter_heap,
        QueryNodeType::Geo,
        1.0,
        crate::score_bound::BoundComposition::Conservative,
    );
    Some(iter)
}

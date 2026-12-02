/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use super::{
    IndexReader, IndexReaderCore, NumericFilter, NumericReader, RefreshOutcome, ReseatIndex,
    ResumableReader, SuspendableReader,
};
use crate::{DecodedBy, Decoder, InvertedIndex};
use ffi::{GeoFilter, IndexFlags};
use geo::{DistanceUnit, RadiusFilter};
use index_result::RSIndexResult;
use rqe_core::DocId;

/// Interpret the query filter's C unit discriminant as a supported [`DistanceUnit`].
pub const fn geo_distance_unit(unit: ffi::GeoDistance) -> Option<DistanceUnit> {
    match unit {
        ffi::GeoDistance_GEO_DISTANCE_KM => Some(DistanceUnit::Kilometres),
        ffi::GeoDistance_GEO_DISTANCE_M => Some(DistanceUnit::Metres),
        ffi::GeoDistance_GEO_DISTANCE_FT => Some(DistanceUnit::Feet),
        ffi::GeoDistance_GEO_DISTANCE_MI => Some(DistanceUnit::Miles),
        _ => None,
    }
}

/// A reader that filters out records that do not match a given geo filter. It is used to
/// filter records in an index based on their geo location, allowing only those that match the
/// specified geo filter to be returned.
///
/// This should only be wrapped around readers that return numeric records.
///
/// # Invariants
///
/// 1. **Layout compatibility across modes.** When the inner reader `IR` is
///    layout-compatible with its suspended form (invariant 1 on
///    [`RawIndexReaderCore`](crate::RawIndexReaderCore)), so is
///    `FilterGeoReader<IR>`: it is `#[repr(C)]` and `IR` is its only
///    mode-dependent field (`filter`/`geo_filter` carry no `Rf`). This is the
///    layout compatibility the [`SuspendableReader`]/[`ResumableReader`] contract
///    requires. Enforced by the `const _` proof below.
#[repr(C)]
pub struct FilterGeoReader<IR> {
    /// Numeric filter with a geo filter set to which a record needs to match to be valid.
    /// `filter.geo_filter` is rebound at construction to point at our owned
    /// [`geo_filter`](Self::geo_filter), so consumers of [`filter`](Self::filter)
    /// never observe the caller's (potentially short-lived) `GeoFilter`.
    filter: NumericFilter,

    /// Owned heap-allocated copy of the geo filter. Boxed so its address is
    /// stable across moves of `Self`, which lets `filter.geo_filter` safely
    /// alias it for the reader's lifetime.
    geo_filter: Box<GeoFilter>,

    radius_filter: RadiusFilter,

    /// The inner reader that will be used to read the records from the index.
    inner: IR,
}

// Compile-time proof of invariant 1 on `FilterGeoReader`, for a representative
// concrete numeric-encoded inner reader. The inner reader's own layout
// compatibility is invariant 1 on `RawIndexReaderCore`.
const _: () = {
    use crate::RawIndexReaderCore;
    use crate::codec::numeric::Numeric;
    use ref_mode::{Active, Suspended};
    use std::mem::{align_of, offset_of, size_of};
    type A = FilterGeoReader<RawIndexReaderCore<Active<'static>, Numeric>>;
    type S = FilterGeoReader<RawIndexReaderCore<Suspended, Numeric>>;
    assert!(offset_of!(A, filter) == offset_of!(S, filter));
    assert!(offset_of!(A, geo_filter) == offset_of!(S, geo_filter));
    assert!(offset_of!(A, radius_filter) == offset_of!(S, radius_filter));
    assert!(offset_of!(A, inner) == offset_of!(S, inner));
    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

impl<'index, IR: NumericReader<'index>> FilterGeoReader<IR> {
    /// Create a new filter geo reader with the given numeric filter and inner iterator
    ///
    /// # Safety
    /// The caller should ensure the `geo_filter` pointer in the numeric filter is set and a valid
    /// pointer to a `GeoFilter` struct at the time of construction; the
    /// reader copies the geo filter onto the heap, so the original need only
    /// outlive this call.
    pub fn new(mut filter: NumericFilter, inner: IR) -> Self {
        debug_assert!(
            !filter.geo_filter.is_null(),
            "FilterGeoReader needs the geo filter to be set on the numeric filter"
        );

        // SAFETY: the caller supplies a live GeoFilter for construction.
        let source = unsafe { filter.geo_filter.cast::<GeoFilter>().as_ref() }
            .expect("a GEO reader requires a GEO filter");
        let radius_filter = RadiusFilter::new(
            source.lon,
            source.lat,
            source.radius,
            geo_distance_unit(source.unitType),
        )
        .expect("GEO readers are built from validated radius filters");
        // Numeric ranges belong to the query, never this stable reader view.
        let geo_filter = Box::new(GeoFilter {
            numericFilters: std::ptr::null_mut(),
            ..*source
        });

        // Rebind `filter.geo_filter` to our owned heap copy. The box's address is stable across
        // moves of `Self`, so this pointer stays valid for as long as the reader is alive.
        filter.geo_filter = std::ptr::from_ref::<GeoFilter>(&geo_filter).cast();

        Self {
            filter,
            geo_filter,
            radius_filter,
            inner,
        }
    }

    fn matches(&self, value: &mut f64) -> bool {
        self.radius_filter
            .measure(*value)
            .is_some_and(|(distance, inside)| {
                *value = distance;
                inside
            })
    }
}

/// `FilterGeoReader<IR>` suspends to `FilterGeoReader<IR::Suspended>` —
/// only the inner reader switches modes.
///
/// SAFETY: layout compatibility is invariant 1 on [`FilterGeoReader`] (const
/// proof there), given `IR`'s own layout compatibility.
unsafe impl<IR: SuspendableReader> SuspendableReader for FilterGeoReader<IR> {
    type Suspended = FilterGeoReader<IR::Suspended>;
}

/// Forwards the reseat to the inner reader, in either reader form.
impl<I: ?Sized, IR: ReseatIndex<I>> ReseatIndex<I> for FilterGeoReader<IR> {
    unsafe fn reseat(&mut self, index: std::ptr::NonNull<I>) {
        // SAFETY: the caller upholds the trait's contract, which forwards as is.
        unsafe { self.inner.reseat(index) }
    }
}

/// Inverse of the above: `FilterGeoReader<RS>` resumes to
/// `FilterGeoReader<RS::Resumed<'a>>` for any `RS: ResumableReader`. The
/// `IndexReader<'a>` bound requires `RS::Resumed<'a>: NumericReader<'a>`, which
/// the resumed core reader provides.
///
/// SAFETY: layout compatibility is invariant 1 on [`FilterGeoReader`] (const
/// proof there).
unsafe impl<RS: ResumableReader> ResumableReader for FilterGeoReader<RS>
where
    for<'a> FilterGeoReader<RS::Resumed<'a>>: IndexReader<'a>,
{
    type Resumed<'a> = FilterGeoReader<RS::Resumed<'a>>;

    unsafe fn refresh_pointers(&mut self) -> RefreshOutcome {
        // SAFETY: our caller upholds `ResumableReader::refresh_pointers`'s
        // read-lock obligation, which we forward unchanged to the inner reader.
        unsafe { self.inner.refresh_pointers() }
    }
}

impl<'index, E> FilterGeoReader<IndexReaderCore<'index, E>> {
    /// Get the numeric filter used by this reader.
    pub const fn filter(&self) -> &NumericFilter {
        &self.filter
    }
}

impl<'index, IR: NumericReader<'index>> IndexReader<'index> for FilterGeoReader<IR> {
    /// Get the next record from the inner reader that matches the geo filter.
    ///
    /// # Safety
    ///
    /// 1. `result.is_numeric()` must be true when this function is called.
    #[inline(always)]
    fn next_record(&mut self, result: &mut RSIndexResult<'index>) -> std::io::Result<bool> {
        loop {
            let success = self.inner.next_record(result)?;

            if !success {
                return Ok(false);
            }

            // SAFETY: the caller must ensure the result is numeric
            let value = unsafe { result.as_numeric_unchecked_mut() };

            if self.matches(value) {
                return Ok(true);
            }
        }
    }

    /// Seek to the record with the given document ID in the inner reader that matches the geo filter.
    ///
    /// # Safety
    ///
    /// 1. `result.is_numeric()` must be true when this function is called.
    #[inline(always)]
    fn seek_record(
        &mut self,
        doc_id: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<bool> {
        let success = self.inner.seek_record(doc_id, result)?;

        if !success {
            return Ok(false);
        }

        // SAFETY: the caller must ensure the result is numeric
        let value = unsafe { result.as_numeric_unchecked_mut() };

        if self.matches(value) {
            Ok(true)
        } else {
            self.next_record(result)
        }
    }

    fn skip_to(&mut self, doc_id: DocId) -> bool {
        self.inner.skip_to(doc_id)
    }

    fn reset(&mut self) {
        self.inner.reset();
    }

    fn unique_docs(&self) -> u64 {
        self.inner.unique_docs()
    }

    fn has_duplicates(&self) -> bool {
        self.inner.has_duplicates()
    }

    fn flags(&self) -> IndexFlags {
        self.inner.flags()
    }

    fn needs_revalidation(&self) -> bool {
        self.inner.needs_revalidation()
    }
}

impl<'index, E: DecodedBy<Decoder = D>, D: Decoder> FilterGeoReader<IndexReaderCore<'index, E>> {
    /// Check if the underlying index has been modified since the last time this reader read from it.
    /// If it has, then the reader should be reset before reading from it again.
    pub fn needs_revalidation(&self) -> bool {
        self.inner.needs_revalidation()
    }

    /// Check if this reader is reading from the given index
    pub fn is_index(&self, index: &InvertedIndex<E>) -> bool {
        self.inner.points_to_ii(index)
    }

    /// Swap the inverted index of the reader with the supplied index. This is only used by the C
    /// tests to trigger a revalidation.
    pub const fn swap_index(&mut self, index: &mut &'index InvertedIndex<E>) {
        self.inner.swap_index(index);
    }

    /// Get the internal index of the reader. This is only used by some C tests.
    pub const fn internal_index(&self) -> &InvertedIndex<E> {
        self.inner.internal_index()
    }
}

/// A [`FilterGeoReader`] wrapping a [`NumericReader`] is also a [`NumericReader`].
impl<'index, IR: NumericReader<'index>> NumericReader<'index> for FilterGeoReader<IR> {}

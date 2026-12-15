/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Build a [`NumericTopKIterator`] for a query, over an in-memory or an on-disk
//! index, and lower it to an owning [`CRQEIterator`] handle.

use std::ptr::NonNull;

use ffi::RedisSearchCtx;
use field::FieldFilterContext;
use index_spec::IndexSpecReadGuard;
use inverted_index::NumericFilter;
use rqe_core::FieldIndex;
use rqe_iterators::{
    Empty, FieldExpirationChecker,
    c2rust::CRQEIterator,
    interop::RQEIteratorWrapper,
    interop::patch_vtable,
    utils::{AnyTimeoutContext, CANDIDATE_TIMEOUT_CHECK_GRANULARITY},
};

use search_disk::SearchDiskHandle;

use crate::{
    DiskRangeIndex, DocValidity, HeapReserveError, NumericOptimizerMode, NumericRangeIndex,
    NumericTopKIterator, new_numeric_top_k, new_numeric_top_k_over, range_iterator::NumericTreeRef,
};

/// Build the numeric top-k iterator for a query on `sctx`'s index, and lower it
/// to an owning [`CRQEIterator`] handle.
///
/// Wraps [`new_numeric_top_k`], skipping documents the doc table hides,
/// checking `field_filter` for expired values and reading the query deadline
/// from `sctx`. Reduces to [`Empty`] when `k == 0` or `child` can never match.
/// The returned iterator has no `SkipTo` callback.
///
/// # Errors
///
/// Returns [`HeapReserveError`], holding `child`, when the heap's initial
/// reservation fails.
///
/// # Safety
///
/// 1. `sctx` is [valid] for a [`RedisSearchCtx`] with a [valid] `spec`, both
///    outliving the returned iterator at a stable address. The request timeout
///    reached through `sctx.limits` must also remain valid at a stable address
///    until the iterator is dropped. Timeout source changes and deadline writes
///    may happen only between probes; only the blocked-client flag may change
///    concurrently. The iterator is only read under the spec read lock.
/// 2. `tree` outlives the returned iterator.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[expect(clippy::too_many_arguments, reason = "one parameter per query input")]
pub unsafe fn new_numeric_top_k_query_iterator<'index>(
    sctx: NonNull<RedisSearchCtx>,
    tree: NumericTreeRef<'index>,
    filter: NumericFilter,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    child: Option<CRQEIterator>,
    field_filter: FieldFilterContext,
) -> Result<CRQEIterator, HeapReserveError> {
    // The sort field is a single index, never a mask: no wide-schema flag.
    // SAFETY: guaranteed by 1.
    let expiration = unsafe { FieldExpirationChecker::new(sctx, field_filter, 0) };
    // SAFETY: guaranteed by 1.
    let timeout =
        unsafe { AnyTimeoutContext::from_sctx(sctx, CANDIDATE_TIMEOUT_CHECK_GRANULARITY) };

    // SAFETY: guaranteed by 1.
    let spec = unsafe { sctx.as_ref() }.spec;
    debug_assert!(!spec.is_null(), "sctx.spec must be non-null");
    let validity = move |doc_id| {
        // SAFETY: (1) 1 keeps the spec valid for the iterator's lifetime;
        // (2, 3) the iterator reads under the spec read lock, which C releases;
        // (4, 5) that lock pauses keys-dict rehashing and the indexer finishes
        // missing-docs rehashing before releasing its write lock.
        let spec = unsafe { IndexSpecReadGuard::from_locked(&*spec) };
        spec.is_doc_visible(doc_id)
    };

    let reduced = new_numeric_top_k(
        tree, filter, k, num_docs, mode, validity, expiration, timeout, child,
    )?;
    Ok(box_reduced(reduced))
}

/// Error of [`new_disk_numeric_top_k_query_iterator`].
pub enum DiskNumericTopKError {
    /// The disk backend could not provide the sort field's ranges.
    Ranges {
        /// Why the backend failed.
        message: String,
        /// The filter child, handed back untouched.
        child: Option<CRQEIterator>,
    },
    /// The heap's initial reservation failed.
    HeapReserve(HeapReserveError),
}

impl DiskNumericTopKError {
    /// The filter child, handed back untouched.
    pub fn into_child(self) -> Option<CRQEIterator> {
        match self {
            Self::Ranges { child, .. } => child,
            Self::HeapReserve(err) => err.child,
        }
    }
}

/// [`new_numeric_top_k_query_iterator`] for an index backed by search-on-disk,
/// reading the sort field through
/// [`SearchEnterpriseIterators::numeric_ranges_on_disk`](rqe_iterators::SearchEnterpriseIterators::numeric_ranges_on_disk).
///
/// The sort field is `filter.field_index`. Deletions are checked against the
/// disk index's deletion set rather than the doc table, which a disk index does
/// not fill: the disk readers still yield deleted documents until GC reclaims
/// them.
///
/// # Errors
///
/// Returns [`DiskNumericTopKError`], holding `child`, when the disk backend
/// cannot provide the field's ranges or the heap's initial reservation fails.
///
/// # Safety
///
/// 1. `sctx` satisfies precondition 1 of [`new_numeric_top_k_query_iterator`],
///    with a non-null `spec.diskSpec` and `diskQueryView` that stay valid for
///    the returned iterator's lifetime, and no other live Rust reference to the
///    disk spec.
pub unsafe fn new_disk_numeric_top_k_query_iterator(
    sctx: NonNull<RedisSearchCtx>,
    filter: NumericFilter,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    child: Option<CRQEIterator>,
    field_filter: FieldFilterContext,
) -> Result<CRQEIterator, DiskNumericTopKError> {
    // SAFETY: guaranteed by 1.
    let sctx_ref = unsafe { sctx.as_ref() };
    debug_assert!(!sctx_ref.spec.is_null(), "sctx.spec must be non-null");
    // SAFETY: guaranteed by 1.
    let disk_spec = unsafe { (*sctx_ref.spec).diskSpec };
    let view = NonNull::new(sctx_ref.diskQueryView).expect("sctx.diskQueryView must be non-null");
    let field_index: FieldIndex = filter.field_index;

    // SAFETY: guaranteed by 1.
    let disk = unsafe { SearchDiskHandle::new(disk_spec) }.expect("sctx.spec.diskSpec is non-null");
    // SAFETY: guaranteed by 1; a disk-backed spec always has the enterprise
    // iterators registered.
    let ranges = match unsafe { disk.numeric_ranges(field_index, &filter, view) } {
        Ok(ranges) => DiskRangeIndex::new(ranges),
        Err(err) => {
            return Err(DiskNumericTopKError::Ranges {
                message: err.to_string(),
                child,
            });
        }
    };

    // The sort field is a single index, never a mask: no wide-schema flag.
    // SAFETY: guaranteed by 1.
    let expiration = unsafe { FieldExpirationChecker::new(sctx, field_filter, 0) };
    // SAFETY: guaranteed by 1.
    let timeout =
        unsafe { AnyTimeoutContext::from_sctx(sctx, CANDIDATE_TIMEOUT_CHECK_GRANULARITY) };
    // SAFETY: valid for the iterator's lifetime by 1. This handle aliases the
    // `&mut` the provider holds, as every disk iterator of one query aliases the
    // others' over the same spec: it is an opaque C handle that Rust never reads
    // or writes through, and only C dereferences it.
    let deletions =
        unsafe { SearchDiskHandle::new(disk_spec) }.expect("sctx.spec.diskSpec is non-null");
    let validity = move |doc_id| !deletions.doc_id_deleted(doc_id);

    let reduced = new_numeric_top_k_over(
        ranges, k, num_docs, mode, validity, expiration, timeout, child,
    )
    .map_err(DiskNumericTopKError::HeapReserve)?;
    Ok(box_reduced(reduced))
}

/// Box a reduced numeric top-k into an owning [`CRQEIterator`] handle with its
/// `SkipTo` callback unset.
fn box_reduced<'index, V: DocValidity, R: NumericRangeIndex<'index>>(
    reduced: Option<
        NumericTopKIterator<'index, V, FieldExpirationChecker, AnyTimeoutContext, CRQEIterator, R>,
    >,
) -> CRQEIterator {
    let Some(it) = reduced else {
        return CRQEIterator::from_rust_leaf(Empty);
    };
    let ptr = if it.child().is_some() {
        // `ProfileChildren` lets `FT.PROFILE` recurse into the filter subtree.
        RQEIteratorWrapper::boxed_new_compound(it)
    } else {
        RQEIteratorWrapper::boxed_new(it)
    };
    // Top-k yields in score order, so it cannot seek by doc id.
    // SAFETY: 1. `ptr` comes from an `RQEIteratorWrapper` constructor.
    // 2. It has no other alias.
    unsafe { patch_vtable(ptr, |h| h.SkipTo = None) };
    // SAFETY: 1. and 2. `ptr` comes from an `RQEIteratorWrapper` constructor
    // and nothing else owns it. 3. and 4. The constructor installed every
    // required callback; `SkipTo` is optional.
    unsafe { CRQEIterator::new(ptr) }
}

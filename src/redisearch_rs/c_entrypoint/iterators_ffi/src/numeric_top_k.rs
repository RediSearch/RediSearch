/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Rust implementation of the numeric top-k (optimizer) iterator and its C
//! accessor functions.
//!
//! This module provides [`NewNumericTopKIterator`] for in-memory indexes and
//! [`NewDiskNumericTopKIterator`] for on-disk ones.

use std::ptr::NonNull;

use ffi::{DocTable_IsVisible, QueryIterator, RedisSearchCtx};
use field::FieldFilterContext;
use inverted_index::NumericFilter;
use numeric_range_tree::NumericRangeTree;
use numeric_score_source::{
    DiskRangeIndex, DocValidity, NumericOptimizerMode, NumericRangeIndex, NumericTopKIterator,
    new_numeric_top_k, new_numeric_top_k_over, range_iterator::NumericTreeRef,
};
use query_error::{QueryError, QueryErrorCode, opaque::OpaqueQueryError};
use rqe_iterators::{
    FieldExpirationChecker, c2rust::CRQEIterator, interop::RQEIteratorWrapper,
    utils::AnyTimeoutContext,
};
use search_disk::SearchDiskHandle;

use crate::{TIMEOUT_CHECK_GRANULARITY, without_skip_to};

/// Construct a numeric top-k iterator and expose it as a C [`QueryIterator`].
///
/// This call can reduce to an `Empty` iterator (`k == 0`, or a child that can
/// never match). It returns `NULL` when `k` is too large to allocate the top-k
/// heap for, leaving `child` owned by the caller.
///
/// Pass `child = NULL` for a plain `SORTBY numeric` range scan; pass a valid
/// owning child iterator for a filtered query, whose selectivity sizes the
/// initial value-window and drives the expand-and-retry path.
///
/// `filter` is read once to copy the numeric range parameters, including the
/// sort direction; it is not retained after this call. `mode` is the
/// [`NumericOptimizerMode`] the query plan chose.
///
/// Documents the doc table no longer shows (deleted, or hidden by a pending slot
/// deletion) are dropped before they can take a top-k slot.
///
/// # Safety
///
/// 1. `tree` is non-null and satisfies [`NumericTreeRef::from_raw`]'s safety
///    requirements for the returned iterator's lifetime, including owner-derived
///    provenance if the tree may be mutated.
/// 2. `filter` is non-null and [valid] for a [`NumericFilter`] for the duration
///    of this call.
/// 3. `child`, when non-null, is a [valid], owning `QueryIterator *` with every
///    callback populated.
/// 4. `sctx` is non-null and [valid] for a [`RedisSearchCtx`] with a [valid]
///    `spec`, both outliving the returned iterator at a stable address. The request
///    timeout reached through `sctx.limits` must also remain valid at a stable address
///    until the iterator is dropped. Timeout source changes and deadline writes may
///    happen only between probes; only the blocked-client flag may change concurrently.
/// 5. `filter_ctx` is non-null and [valid] for a [`FieldFilterContext`] for the
///    duration of this call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NewNumericTopKIterator(
    tree: *const NumericRangeTree,
    filter: *const NumericFilter,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    child: *mut QueryIterator,
    sctx: *const RedisSearchCtx,
    filter_ctx: *const FieldFilterContext,
) -> *mut QueryIterator {
    let sctx_nn = NonNull::new(sctx.cast_mut()).expect("sctx must be non-null");
    debug_assert!(!filter_ctx.is_null(), "filter_ctx must be non-null");
    // SAFETY: guaranteed by 5. `FieldFilterContext` is `Copy`.
    let field_filter = unsafe { *filter_ctx };

    // The sort field is a single field index (never a mask), so the wide-schema
    // flag is irrelevant; pass empty reader flags.
    // SAFETY: guaranteed by 4.
    let expiration = unsafe { FieldExpirationChecker::new(sctx_nn, field_filter, 0) };
    // SAFETY: guaranteed by 4.
    let timeout = unsafe { AnyTimeoutContext::from_sctx(sctx_nn, TIMEOUT_CHECK_GRANULARITY) };

    // SAFETY: guaranteed by 4.
    let spec = unsafe { sctx_nn.as_ref() }.spec;
    debug_assert!(!spec.is_null(), "sctx.spec must be non-null");
    // SAFETY: guaranteed by 4.
    let docs = unsafe { &raw const (*spec).docs };
    // SAFETY: 4 keeps the inline doc table valid for the iterator's lifetime.
    let validity = move |doc_id| unsafe { DocTable_IsVisible(docs, doc_id) };

    let tree = NonNull::new(tree.cast_mut()).expect("tree must be non-null");
    // SAFETY: clause 1 supplies all of `from_raw`'s preconditions.
    let tree = unsafe { NumericTreeRef::from_raw(tree) };
    debug_assert!(!filter.is_null(), "filter must be non-null");
    // SAFETY: guaranteed by 2. `NumericFilter` is `Copy`.
    let filter = unsafe { *filter };

    // Adopt the filter child as an owning Rust iterator. A null child means a
    // plain range scan.
    // SAFETY: guaranteed by 3.
    let child = NonNull::new(child).map(|c| unsafe { CRQEIterator::new(c) });

    let reduced = new_numeric_top_k(
        tree, filter, k, num_docs, mode, validity, expiration, timeout, child,
    );
    match reduced {
        Ok(reduced) => box_reduced(reduced),
        Err(err) => {
            let _ = err.child.map(CRQEIterator::into_raw);
            std::ptr::null_mut()
        }
    }
}

/// [`NewNumericTopKIterator`] for an index backed by search-on-disk, reading
/// the sort field through
/// [`SearchEnterpriseIterators::numeric_ranges_on_disk`](rqe_iterators::SearchEnterpriseIterators::numeric_ranges_on_disk).
///
/// The sort field is `filter.fieldIndex`. `num_docs` is the index's document
/// count. Returns `NULL`, leaving `child` owned by the caller, when `k` is too
/// large to allocate the heap for, or with `status` set when the disk backend
/// cannot provide the field's ranges.
///
/// Deletions are checked against the disk index's deletion set rather than the
/// doc table, which a disk index does not fill: the disk readers still yield
/// deleted documents until GC reclaims them.
///
/// # Safety
///
/// 1. `filter`, `child` and `filter_ctx` as for [`NewNumericTopKIterator`].
/// 2. `sctx` as for [`NewNumericTopKIterator`], with a non-null
///    `spec.diskSpec` and `diskQueryView` that stay valid for the returned
///    iterator's lifetime, and no other live Rust reference to the disk spec.
/// 3. `status` is non-null and [valid] for a `QueryError` created by
///    `QueryError_Default`.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NewDiskNumericTopKIterator(
    filter: *const NumericFilter,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    child: *mut QueryIterator,
    sctx: *const RedisSearchCtx,
    filter_ctx: *const FieldFilterContext,
    status: *mut OpaqueQueryError,
) -> *mut QueryIterator {
    let sctx_nn = NonNull::new(sctx.cast_mut()).expect("sctx must be non-null");
    debug_assert!(!filter_ctx.is_null(), "filter_ctx must be non-null");
    // SAFETY: guaranteed by 1. `FieldFilterContext` is `Copy`.
    let field_filter = unsafe { *filter_ctx };
    debug_assert!(!filter.is_null(), "filter must be non-null");
    // SAFETY: guaranteed by 1. `NumericFilter` is `Copy`.
    let filter = unsafe { *filter };

    // SAFETY: guaranteed by 2.
    let sctx_ref = unsafe { sctx_nn.as_ref() };
    // SAFETY: guaranteed by 2.
    let disk_spec = unsafe { (*sctx_ref.spec).diskSpec };
    // SAFETY: guaranteed by 2.
    let disk =
        unsafe { SearchDiskHandle::new(disk_spec) }.expect("sctx.spec.diskSpec must be non-null");
    let view = NonNull::new(sctx_ref.diskQueryView).expect("sctx.diskQueryView must be non-null");

    // SAFETY: guaranteed by 2; a disk-backed spec always has the enterprise
    // iterators registered.
    let ranges = match unsafe { disk.numeric_ranges(filter.field_index, &filter, view) } {
        Ok(ranges) => DiskRangeIndex::new(ranges),
        Err(err) => {
            // SAFETY: guaranteed by 3.
            let status = unsafe { QueryError::from_opaque_mut_ptr(status) }
                .expect("status must be non-null");
            status.set_error(QueryErrorCode::DiskIteratorCreation, &err.to_string());
            return std::ptr::null_mut();
        }
    };

    // SAFETY: guaranteed by 2.
    let expiration = unsafe { FieldExpirationChecker::new(sctx_nn, field_filter, 0) };
    // SAFETY: guaranteed by 2.
    let timeout = unsafe { AnyTimeoutContext::from_sctx(sctx_nn, TIMEOUT_CHECK_GRANULARITY) };
    // SAFETY: guaranteed by 2.
    let deletions =
        unsafe { SearchDiskHandle::new(disk_spec) }.expect("sctx.spec.diskSpec must be non-null");
    let validity = move |doc_id| !deletions.doc_id_deleted(doc_id);
    // SAFETY: guaranteed by 1.
    let child = NonNull::new(child).map(|c| unsafe { CRQEIterator::new(c) });

    let reduced = new_numeric_top_k_over(
        ranges, filter, k, num_docs, mode, validity, expiration, timeout, child,
    );
    match reduced {
        Ok(reduced) => box_reduced(reduced),
        Err(err) => {
            let _ = err.child.map(CRQEIterator::into_raw);
            std::ptr::null_mut()
        }
    }
}

/// Box a reduced numeric top-k into the C [`QueryIterator`] handle.
fn box_reduced<'index, V: DocValidity, R: NumericRangeIndex<'index>>(
    reduced: Option<
        NumericTopKIterator<'index, V, FieldExpirationChecker, AnyTimeoutContext, CRQEIterator, R>,
    >,
) -> *mut QueryIterator {
    let Some(it) = reduced else {
        return RQEIteratorWrapper::boxed_new(rqe_iterators::Empty).as_ptr();
    };
    let ptr = if it.child().is_some() {
        // `boxed_new_compound` registers the `ProfileChildren` callback so
        // `FT.PROFILE` recurses into and counts the filter subtree.
        RQEIteratorWrapper::boxed_new_compound(it)
    } else {
        RQEIteratorWrapper::boxed_new(it)
    };
    // SAFETY: `ptr` was just boxed above and has no other alias.
    unsafe { without_skip_to(ptr) }
}

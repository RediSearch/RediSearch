/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Build a [`NumericTopKIterator`] for a query and lower it to an owning
//! [`CRQEIterator`] handle.

use std::ptr::NonNull;

use ffi::{DocTable_IsVisible, RedisSearchCtx};
use field::FieldFilterContext;
use inverted_index::NumericFilter;
use rqe_iterators::{
    Empty, FieldExpirationChecker,
    c2rust::CRQEIterator,
    interop::RQEIteratorWrapper,
    interop::patch_vtable,
    utils::{AnyTimeoutContext, CANDIDATE_TIMEOUT_CHECK_GRANULARITY},
};

use crate::{
    DocValidity, HeapReserveError, NumericOptimizerMode, NumericTopKIterator, new_numeric_top_k,
    range_iterator::NumericTreeRef,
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
///    concurrently.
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
    // SAFETY: guaranteed by 1.
    let docs = unsafe { &raw const (*spec).docs };
    // SAFETY: 1 keeps the doc table valid for the iterator's lifetime.
    let validity = move |doc_id| unsafe { DocTable_IsVisible(docs, doc_id) };

    let reduced = new_numeric_top_k(
        tree, filter, k, num_docs, mode, validity, expiration, timeout, child,
    )?;
    Ok(box_reduced(reduced))
}

/// Box a reduced numeric top-k into an owning [`CRQEIterator`] handle with its
/// `SkipTo` callback unset.
fn box_reduced<V: DocValidity>(
    reduced: Option<NumericTopKIterator<'_, V, FieldExpirationChecker, AnyTimeoutContext>>,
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

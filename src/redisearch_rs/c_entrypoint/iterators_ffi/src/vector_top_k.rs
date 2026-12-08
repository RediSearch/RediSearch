/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Rust implementation of the vector top-k iterator, exposed to C.

use std::{ffi::c_void, ptr::NonNull};

use ffi::{QueryIterator, QueryRequestLimits, RedisSearchCtx, VecSimIndex, VecSimQueryParams};
use field::FieldFilterContext;
use rqe_core::DocId;
use rqe_iterators::{
    ExpirationChecker, FieldExpirationChecker, c2rust::CRQEIterator, interop::RQEIteratorWrapper,
};
use vector_score_source::{HybridHeuristic, NewVectorTopK, new_vector_top_k};

use crate::without_skip_to;

/// Construct a vector top-k iterator and expose it as a C [`QueryIterator`].
///
/// This call can reduce to an `Empty` iterator, whose `type_` is
/// [`IteratorType::Empty`] rather than [`IteratorType::Hybrid`]. Only a
/// [`IteratorType::Hybrid`] handle may be downcast to a [`VectorTopKIterator`].
///
/// Pass `child = NULL` for a pure KNN query; pass a valid owning child iterator
/// for a hybrid (filtered) query.
///
/// The `query_params` pointer is read once to copy the parameters into the
/// iterator; it is not retained after this call.
///
/// `can_trim_deep_results` applies only to filtered queries: when `true`, the
/// pipeline needs no rich results, so each match yields a metric-only result
/// carrying just the vector score instead of a deep copy of the child's scoring
/// subtree. It has no effect on a pure KNN query, which is metric-only anyway.
///
/// A set `sctx->maxVisibleDocId` keeps later documents out of the k results.
///
/// `disk_hybrid_auto` is the query's [`IteratorsConfig::disk_hybrid_auto`]. When
/// `true`, a filtered query on a disk index that pins no `HYBRID_POLICY` has its
/// mode chosen by [`HybridHeuristic::DiskTree`] instead of by the index.
///
/// # Safety
///
/// 1. `index` is non-null and [valid], and outlives the returned iterator.
/// 2. `query_vector` is a non-null pointer to the raw query blob for `index`, and
///    `vector_byte_len` is its validated length. The bytes must remain [valid]
///    for reads and unmodified at the same address until the returned iterator
///    is freed, including across cursor reads.
/// 3. `query_params` is non-null and [valid] for a [`VecSimQueryParams`].
/// 4. `child`, when non-null, is a [valid], owning `QueryIterator *` with every
///    callback populated.
/// 5. `filter_ctx` is non-null and [valid] for a [`FieldFilterContext`] for the
///    duration of this call.
/// 6. `sctx` is non-null and [valid] for a [`RedisSearchCtx`] with a [valid]
///    `spec`, both outliving the returned iterator.
/// 7. `timeout` is non-null and remains valid for the returned iterator's lifetime.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
/// [`IteratorType::Empty`]: rqe_iterators::IteratorType::Empty
/// [`IteratorType::Hybrid`]: rqe_iterators::IteratorType::Hybrid
/// [`VectorTopKIterator`]: vector_score_source::VectorTopKIterator
/// [`IteratorsConfig::disk_hybrid_auto`]: rqe_iterators::IteratorsConfig::disk_hybrid_auto
/// [`HybridHeuristic::DiskTree`]: vector_score_source::HybridHeuristic::DiskTree
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NewVectorTopKIterator(
    index: *mut VecSimIndex,
    query_vector: *const c_void,
    vector_byte_len: usize,
    query_params: *const VecSimQueryParams,
    k: usize,
    can_trim_deep_results: bool,
    child: *mut QueryIterator,
    timeout: *mut QueryRequestLimits,
    sctx: *mut RedisSearchCtx,
    filter_ctx: *const FieldFilterContext,
    disk_hybrid_auto: bool,
) -> *mut QueryIterator {
    // SAFETY: guaranteed by 2.
    let query_vector =
        unsafe { std::slice::from_raw_parts(query_vector.cast::<u8>(), vector_byte_len) };
    // SAFETY: guaranteed by 3.
    let query_params = unsafe { *query_params };

    // Adopt the filter child as an owning Rust iterator. A null child means a pure KNN query.
    // SAFETY: guaranteed by 4.
    let child = NonNull::new(child).map(|c| unsafe { CRQEIterator::new(c) });

    // SAFETY: guaranteed by 1.
    let index = unsafe { NonNull::new_unchecked(index) };

    // The query evaluator downcasts the returned handle to the
    // `FieldExpirationChecker` monomorphization, so this is the only checker the
    // iterator may carry; a differently-typed checker would give that cast an
    // incompatible layout. Requirements 5 and 6 guarantee both inputs are present.
    debug_assert!(!sctx.is_null(), "sctx must be non-null");
    debug_assert!(!filter_ctx.is_null(), "filter_ctx must be non-null");

    // SAFETY: guaranteed by 6.
    let sctx_nn = unsafe { NonNull::new_unchecked(sctx) };
    // SAFETY: guaranteed by 5.
    let filter_ctx_val = unsafe { *filter_ctx };
    // Wide-schema flag is irrelevant here: the vector field expiration
    // check uses `FieldMaskOrIndex::Index`, not the mask path.
    // SAFETY: guaranteed by 6.
    let checker = unsafe { FieldExpirationChecker::new(sctx_nn, filter_ctx_val, 0) };
    // SAFETY: guaranteed by 6.
    let max_doc_id = match unsafe { sctx_nn.as_ref() }.maxVisibleDocId {
        0 => DocId::MAX,
        bound => bound,
    };
    let heuristic = if disk_hybrid_auto {
        HybridHeuristic::DiskTree
    } else {
        HybridHeuristic::Index
    };
    // SAFETY: `index`, `query_vector`, and `timeout` are guaranteed by 1, 2, and 7.
    let reduced = unsafe {
        new_vector_top_k(
            index,
            query_vector,
            query_params,
            k,
            timeout,
            can_trim_deep_results,
            checker,
            child,
            max_doc_id,
            heuristic,
        )
    };
    box_reduced(reduced)
}

/// Box a [`NewVectorTopK`] into the C [`QueryIterator`] handle. Generic over the
/// expiration checker to keep the boxing path independent of the checker
/// strategy.
fn box_reduced<'index, E: ExpirationChecker + 'index>(
    reduced: NewVectorTopK<'index, E>,
) -> *mut QueryIterator {
    let ptr = match reduced {
        NewVectorTopK::ReducedEmpty => {
            return RQEIteratorWrapper::boxed_new(rqe_iterators::Empty).as_ptr();
        }
        NewVectorTopK::Unfiltered(it) => RQEIteratorWrapper::boxed_new(it),
        // `boxed_new_compound` registers the `ProfileChildren` callback so
        // `FT.PROFILE` recurses into and counts the filter subtree.
        NewVectorTopK::Filtered(it) => RQEIteratorWrapper::boxed_new_compound(it),
    };
    // SAFETY: `ptr` was just boxed above and has no other alias.
    unsafe { without_skip_to(ptr) }
}

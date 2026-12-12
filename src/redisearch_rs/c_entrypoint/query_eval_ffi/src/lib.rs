/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! C-callable bindings for the Rust query-evaluation dispatcher
//! ([`query_eval`]).

use std::{ffi::CStr, ptr::NonNull};

use ffi::{
    QOptimizer, QueryAST, QueryError, QueryEvalCtx, RSQueryNode, RSSearchOptions, RedisSearchCtx,
    ResultProcessor,
};
use inverted_index::NumericFilter;
use query_error::{QueryErrorCode, opaque::OpaqueQueryError};
use query_eval::{
    Config, DocIdCoverage, IteratorOptimization, NumericSortBy, OptimizeError, QueryEvalContext,
    QueryIteratorTree, QueryNodeMut, QueryNodeRef, SortFieldBounds, Strategy,
    scorers::BuiltInScorer,
};
use rqe_iterators::IteratorsConfig;
use slots_tracker::SlotRangeArray;

/// Snapshot the evaluator's configuration.
///
/// Fields that have no per-query snapshot are read from the process-wide config, each
/// through its [`global_config`] accessor. Anything covered by [`IteratorsConfig`] is
/// instead taken from `iterators` rather than the live global.
///
/// The resulting [`Config`] is threaded through evaluation as a parameter, so evaluation
/// itself never re-reads the global.
fn eval_config(iterators: &IteratorsConfig) -> Config {
    // The default scorer is resolved (not retained) here, so `Config` carries no pointer
    // into config memory that a later `CONFIG SET` can free.
    let default_scorer = global_config::default_scorer().and_then(|ptr| {
        // SAFETY: `ptr` points to the configured default scorer name, a valid
        // NUL-terminated C string owned by the process-wide config.
        let name = unsafe { CStr::from_ptr(ptr.as_ptr()) };
        // A non-UTF-8 or custom (non-built-in) default resolves to `None`, which
        // the evaluator treats the same as an unset default.
        BuiltInScorer::from_c_str(name)
    });

    Config {
        prioritize_intersect_union_children: global_config::prioritize_intersect_union_children(),
        default_scorer,
        min_term_prefix: iterators.min_term_prefix,
        max_prefix_expansions: iterators.max_prefix_expansions as usize,
        min_union_iter_heap: iterators.min_union_iter_heap as usize,
        max_nested_branches: Config::default().max_nested_branches,
    }
}

/// Build the executable [`QueryIteratorTree`] for a parsed query AST.
///
/// Assembles the [`QueryEvalCtx`] from the request pieces, then evaluates
/// `qast`'s root node with [`QueryIteratorTree::new`]. The caller owns the
/// returned tree and releases it with [`QueryIteratorTree_Free`] or
/// [`QueryIteratorTree_IntoResultProcessor`].
///
/// # Safety
///
/// 1. `qast` must be a non-null pointer to a valid [`QueryAST`] whose `root` is
///    a valid [`RSQueryNode`]; it (and its
///    `yieldRequests`/`config` fields) must stay valid and exclusively borrowed
///    for the duration of the call. The root's subtree must also satisfy
///    invariants (4), (5), and (6) of [`QueryNodeMut::new`], since evaluation
///    rewrites tokens in place and reads deferred INKEYS arguments.
/// 2. `opts` must be a non-null pointer to a valid [`RSSearchOptions`].
/// 3. `sctx` must be a non-null pointer to a valid [`RedisSearchCtx`] whose
///    `spec` is a valid, non-null [`IndexSpec`](ffi::IndexSpec). `sctx` and the
///    request timeout reached through `sctx.limits` must stay valid at stable
///    addresses for the lifetime of the returned tree. Timeout source
///    changes and deadline writes may occur only between iterator probes;
///    only the blocked-client marker and the memory stop flag may change concurrently.
///    The caller must hold the spec read lock throughout deferred INKEYS
///    evaluation, as required by [`QueryEvalContext::new`]. Until the document
///    key map is ready, the caller must also hold the GIL for metadata lookup.
/// 4. `status` must be a non-null pointer to a valid [`QueryError`].
/// 5. The raw blobs of KNN nodes must meet the lifetime requirement of
///    [`QueryEvalContext::new`].
///
/// Together these are exactly the invariants documented on
/// [`QueryEvalContext::new`] for the assembled context, which remains valid for
/// the lifetime of the returned tree.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QAST_Iterate(
    qast: *mut QueryAST,
    opts: *const RSSearchOptions,
    sctx: *mut RedisSearchCtx,
    reqflags: u32,
    status: *mut QueryError,
) -> NonNull<QueryIteratorTree<'static>> {
    // SAFETY: `qast` is a valid, non-null pointer (precondition 1), held
    // exclusively for the duration of the call.
    let qast = unsafe { &mut *qast };
    // SAFETY: `sctx` is a valid, non-null pointer (precondition 3).
    let spec = unsafe { (*sctx).spec };

    // Assemble the evaluation context for this query. `tokenId` starts at 0 and
    // is bumped as token iterators are created during evaluation.
    let mut qectx = QueryEvalCtx {
        sctx,
        opts,
        status,
        yieldRequestsP: &raw mut qast.yieldRequests,
        tokenId: 0,
        // SAFETY: `spec` is a valid, non-null `IndexSpec` (precondition 3).
        docTable: unsafe { &raw mut (*spec).docs },
        reqFlags: reqflags,
        config: &raw mut qast.config,
        inNotSubTree: false,
    };

    let root = NonNull::new(qast.root).expect("QAST_Iterate: qast root is null");
    let q = NonNull::from(&mut qectx);

    // SAFETY: `q` points to the freshly built, valid `QueryEvalCtx` above; its
    // pointer fields satisfy the `QueryEvalContext::new` invariants per the
    // preconditions, and it is borrowed exclusively for the call.
    let mut ctx = unsafe { QueryEvalContext::new(q) };
    // SAFETY: `root` is a valid `RSQueryNode` and the whole AST is borrowed
    // exclusively for the duration of this call (precondition 1), so evaluation
    // owns the tree: no other wrapper or reference into it, or into any token
    // string it points at, is live. Precondition 1 also carries invariants (4),
    // (5), and (6).
    let node = unsafe { QueryNodeMut::new(root) };

    let config = eval_config(ctx.config());
    let tree = QueryIteratorTree::new(&mut ctx, node, config);
    // SAFETY: the index data, request timeout, and KNN blobs outlive the tree
    // (preconditions 3 and 5). No other tree can be built from `ctx`, which is dropped on return.
    let tree = unsafe { tree.erase_lifetime() };
    // SAFETY: `Box::into_raw` never returns NULL.
    unsafe { NonNull::new_unchecked(Box::into_raw(Box::new(tree))) }
}

/// Free a [`QueryIteratorTree`] and every iterator it owns. NULL is a no-op.
///
/// # Safety
///
/// 1. `tree` must be NULL, or a tree returned by [`QAST_Iterate`] that has not
///    been freed yet.
/// 2. The tree's root must not have been freed or handed to another owner.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryIteratorTree_Free(tree: Option<NonNull<QueryIteratorTree<'static>>>) {
    if let Some(tree) = tree {
        // SAFETY: `tree` came from `Box::into_raw` and has not been released yet
        // (precondition 1). Dropping it frees its root, which the tree still
        // exclusively owns (precondition 2).
        drop(unsafe { Box::from_raw(tree.as_ptr()) });
    }
}

/// Replace `tree`'s iterators with one that matches nothing, via
/// [`QueryIteratorTree::replace_with_empty`]. The handle stays valid.
///
/// # Safety
///
/// 1. `tree` must be a tree returned by [`QAST_Iterate`] that has not been
///    released yet.
/// 2. `tree` must not be accessed through any other pointer, from this or
///    another thread, for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryIteratorTree_ReplaceWithEmpty(
    tree: NonNull<QueryIteratorTree<'static>>,
) {
    // SAFETY: `tree` is a live tree (precondition 1), not aliased for the call
    // (precondition 2).
    unsafe { &mut *tree.as_ptr() }.replace_with_empty();
}

/// Profile `tree` in place, via [`QueryIteratorTree::into_profiled`].
///
/// # Safety
///
/// 1. `tree` must be a tree returned by [`QAST_Iterate`] that has not been
///    released yet.
/// 2. `tree` must not be accessed through any other pointer, from this or
///    another thread, for the duration of the call.
///
/// # Panics
///
/// Aborts the process if `tree` has already been profiled.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryIteratorTree_Profile(tree: NonNull<QueryIteratorTree<'static>>) {
    // SAFETY: `tree` came from `Box::into_raw` and has not been released yet
    // (precondition 1), and is not aliased for the call (precondition 2).
    let mut tree = unsafe { Box::from_raw(tree.as_ptr()) };
    *tree = (*tree).into_profiled();
    // Reuse the allocation so the caller's handle stays valid.
    let _ = Box::into_raw(tree);
}

/// Consume `tree` into the result processor that reads its documents.
///
/// The caller owns the returned processor, whose `Free` callback also frees the
/// tree's root and `query_slots`.
///
/// # Safety
///
/// 1. `tree` must be a tree returned by [`QAST_Iterate`] that has not been
///    released yet.
/// 2. `query_slots` must be NULL, or a [`SlotRangeArray`] allocated with the
///    Redis allocator and not owned by anything else.
/// 3. `sctx` must be a valid [`RedisSearchCtx`] with a non-NULL `timeout` and
///    whose `spec` is a valid, non-null [`IndexSpec`](ffi::IndexSpec), and
///    must outlive the returned processor.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryIteratorTree_IntoResultProcessor(
    tree: NonNull<QueryIteratorTree<'static>>,
    query_slots: *const SlotRangeArray,
    key_space_version: u32,
    sctx: NonNull<RedisSearchCtx>,
    is_profiled: bool,
    fail_on_revalidate_abort: bool,
) -> NonNull<ResultProcessor> {
    // SAFETY: `tree` came from `Box::into_raw` and has not been released yet
    // (precondition 1).
    let tree = unsafe { Box::from_raw(tree.as_ptr()) };
    let dense_ascending_scan = tree.doc_id_coverage() == DocIdCoverage::Dense;
    let root = tree.into_raw_root();
    // SAFETY: `root` is a valid, owning iterator handed over with the tree
    // (precondition 1); `query_slots` and `sctx` satisfy preconditions 2 and 3.
    let rp = unsafe {
        ffi::RPQueryIterator_New(
            root.as_ptr(),
            query_slots.cast(),
            key_space_version,
            sctx.as_ptr(),
            is_profiled,
            dense_ascending_scan,
            fail_on_revalidate_abort,
        )
    };
    NonNull::new(rp).expect("the query iterator result processor must not be NULL")
}

/// Check precondition 2 of [`QueryIteratorTree_Optimize`]: a non-zero
/// `numUnconditionalRanges` must pair with a non-null `unconditionalRanges`.
#[track_caller]
fn debug_assert_unconditional_ranges_non_null(optimizer: &QOptimizer) {
    debug_assert!(
        !optimizer.unconditionalRanges.is_null(),
        "QOptimizer.unconditionalRanges must be non-null when numUnconditionalRanges > 0"
    );
}

/// Rewrite `tree` for the strategy `optimizer` picked from the parsed query,
/// via [`QueryIteratorTree::optimize_with_boundary`].
///
/// Records the strategy it settles on in `optimizer`. Returns `false`, with
/// `status` set and the tree unchanged, when the rewrite fails.
///
/// # Safety
///
/// 1. `tree` must be a tree returned by [`QAST_Iterate`], not released or
///    profiled yet, built from the query tree under `ast_root`, and not
///    accessed through any other pointer for the duration of the call.
/// 2. `optimizer` must point to a [valid] [`QOptimizer`] filled in from the
///    parsed query, not accessed through any other pointer for the duration of
///    the call. With a sort field, its `fieldName` is a valid NUL-terminated
///    string, its `nf` is null or [valid], and when `numUnconditionalRanges > 0`
///    its `unconditionalRanges` is valid for `numUnconditionalRanges` elements.
/// 3. `ast_root` must point to a [valid] query node.
/// 4. `boundary_tree`, when non-null, must be a tree returned by
///    [`QAST_Iterate`] against `sctx`, not released or profiled yet, whose
///    ownership transfers unconditionally to this call (it is freed even if
///    optimization fails).
/// 5. `sctx` must be the search context `tree` was built with, satisfying
///    preconditions 1, 2 and 4 of [`QueryIteratorTree::optimize`].
/// 6. `status` must point to a [valid] [`QueryError`](query_error::QueryError),
///    not accessed through any other pointer for the duration of the call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryIteratorTree_Optimize(
    mut tree: NonNull<QueryIteratorTree<'static>>,
    mut optimizer: NonNull<QOptimizer>,
    ast_root: NonNull<RSQueryNode>,
    boundary_tree: *mut QueryIteratorTree<'static>,
    sctx: NonNull<RedisSearchCtx>,
    status: NonNull<OpaqueQueryError>,
) -> bool {
    // Adopt `boundary_tree` up front so every return path drops it cleanly.
    // SAFETY: precondition 4 guarantees `boundary_tree`, when non-null, is a
    // uniquely-owned box returned by `QAST_Iterate`.
    let boundary_tree =
        NonNull::new(boundary_tree).map(|ptr| unsafe { *Box::from_raw(ptr.as_ptr()) });

    // SAFETY: `tree` points to a live tree, not aliased for the call (precondition 1).
    let tree = unsafe { tree.as_mut() };
    // SAFETY: `optimizer` is valid and not aliased for the call (precondition 2).
    let optimizer = unsafe { optimizer.as_mut() };
    // SAFETY: `ast_root` points to a valid query node (precondition 3).
    let ast_root = unsafe { QueryNodeRef::new(ast_root) };

    let unconditional_ranges: Vec<SortFieldBounds> = if optimizer.numUnconditionalRanges > 0 {
        debug_assert_unconditional_ranges_non_null(optimizer);
        // SAFETY: precondition 2 guarantees `unconditionalRanges` is valid for
        // `numUnconditionalRanges` elements when `numUnconditionalRanges > 0`.
        let slice = unsafe {
            std::slice::from_raw_parts(
                optimizer.unconditionalRanges,
                optimizer.numUnconditionalRanges,
            )
        };
        slice
            .iter()
            .map(|b| SortFieldBounds {
                min: b.min,
                max: b.max,
                min_inclusive: b.minInclusive,
                max_inclusive: b.maxInclusive,
            })
            .collect()
    } else {
        Vec::new()
    };

    // SAFETY: precondition 2.
    let strategy = unsafe { strategy_from_c(optimizer, &unconditional_ranges) };
    let optimization = IteratorOptimization {
        strategy,
        limit: optimizer.limit,
    };

    // SAFETY: 1., 2. and 4. by precondition 5. 3. by precondition 1.
    // 5. by precondition 4 (`boundary_tree` was built against `sctx` and is unprofiled).
    match unsafe { tree.optimize_with_boundary(&optimization, &ast_root, boundary_tree, sctx) } {
        Ok(strategy) => {
            optimizer.type_ = strategy_to_c(strategy);
            true
        }
        Err(err) => {
            // SAFETY: precondition 6.
            let status = unsafe { query_error::QueryError::from_opaque_mut_ptr(status.as_ptr()) }
                .expect("status is non-null");
            let code = match err {
                OptimizeError::HeapReserve => QueryErrorCode::Limit,
                OptimizeError::DiskRanges(_) => QueryErrorCode::DiskIteratorCreation,
            };
            status.set_error(code, &err.to_string());
            false
        }
    }
}

/// The [`Strategy`] `optimizer` picked, borrowing its sort field.
///
/// # Panics
///
/// Panics on an optimization type no parsed query is given, and on a numeric
/// sort strategy without a sort field.
///
/// # Safety
///
/// 1. When `optimizer` has a sort field, its `fieldName` is a valid
///    NUL-terminated string and its `nf`, if non-null, a valid numeric filter,
///    both outliving `'query`.
unsafe fn strategy_from_c<'query>(
    optimizer: &'query QOptimizer,
    unconditional_ranges: &'query [SortFieldBounds],
) -> Strategy<'query> {
    let sort_by = || {
        assert!(
            !optimizer.field.is_null(),
            "a numeric sort strategy has a numeric sort field"
        );
        // SAFETY: with a sort field, `fieldName` is a valid NUL-terminated
        // string outliving `'query` (1.).
        let field_name = unsafe { CStr::from_ptr(optimizer.fieldName) };
        // SAFETY: `nf` is null or a valid numeric filter outliving `'query`
        // (1.), and `ffi::NumericFilter` is generated from `NumericFilter`.
        let range = unsafe { optimizer.nf.cast::<NumericFilter>().as_ref() };
        let implied_bounds = optimizer.hasImpliedBounds.then_some(SortFieldBounds {
            min: optimizer.impliedBounds.min,
            max: optimizer.impliedBounds.max,
            min_inclusive: optimizer.impliedBounds.minInclusive,
            max_inclusive: optimizer.impliedBounds.maxInclusive,
        });
        let tie_break_sort_idx = &optimizer.tieBreakSortIdx[..optimizer.numTieBreakKeys];
        NumericSortBy {
            field_name: field_name.to_bytes(),
            ascending: optimizer.asc,
            range,
            implied_bounds,
            sort_asc_map: optimizer.sortAscMap,
            tie_break_sort_idx,
            unconditional_ranges,
        }
    };
    match optimizer.type_ {
        ffi::Q_Optimize_Type_Q_OPT_NONE => Strategy::None,
        ffi::Q_Optimize_Type_Q_OPT_UNDECIDED => Strategy::Undecided(sort_by()),
        ffi::Q_Optimize_Type_Q_OPT_PARTIAL_RANGE => Strategy::PartialRange(sort_by()),
        ffi::Q_Optimize_Type_Q_OPT_NO_SORTER => Strategy::NoSorter,
        ffi::Q_Optimize_Type_Q_OPT_HYBRID => Strategy::Hybrid(sort_by()),
        other => panic!("unexpected optimization type {other}"),
    }
}

/// The C optimization type for a [`Strategy`].
const fn strategy_to_c(strategy: Strategy) -> ffi::Q_Optimize_Type {
    match strategy {
        Strategy::None => ffi::Q_Optimize_Type_Q_OPT_NONE,
        Strategy::Undecided(_) => ffi::Q_Optimize_Type_Q_OPT_UNDECIDED,
        Strategy::PartialRange(_) => ffi::Q_Optimize_Type_Q_OPT_PARTIAL_RANGE,
        Strategy::NoSorter => ffi::Q_Optimize_Type_Q_OPT_NO_SORTER,
        Strategy::Hybrid(_) => ffi::Q_Optimize_Type_Q_OPT_HYBRID,
    }
}

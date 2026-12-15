/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use query::{QueryEvalContext, mock::MockQueryEvalCtx};
use query_flags::QEFlag;
use query_types::scorers::{BuiltInScorer, RequestedScorer};
use rqe_iterators::utils::TimeoutContext;

#[test]
fn sctx_returns_inner_ref() {
    let mut mock = MockQueryEvalCtx::new();
    let ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };
    let sctx = ctx.sctx();
    assert!(std::ptr::eq(sctx, mock.sctx_ptr()));
}

#[test]
fn opts_returns_search_options() {
    let mut mock = MockQueryEvalCtx::new();
    let ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };
    let opts = ctx.opts();
    assert_eq!(opts.slop, 42);
}

#[test]
fn status_returns_default_query_error() {
    let mut mock = MockQueryEvalCtx::new();
    let mut ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };
    let status = ctx.status();
    assert!(status.is_ok());
}

#[test]
fn status_mutations_are_visible() {
    let mut mock = MockQueryEvalCtx::new();
    let mut ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };
    ctx.status().set_code(query_error::QueryErrorCode::Syntax);
    assert!(!ctx.status().is_ok());
    assert_eq!(ctx.status().code(), query_error::QueryErrorCode::Syntax);
}

/// Run `f` against a context, releasing the yield-request array the appends
/// grow.
///
/// The mock owns the head *slot* but not the array behind it — it hands out an
/// empty (null) head and never grows one — so whatever the appends allocate is
/// this function's to free rather than its teardown's.
fn with_yield_requests(f: impl FnOnce(&mut QueryEvalContext)) {
    /// Releases the array on the way out, whether `f` returns or panics: an
    /// assertion failure that skipped the release would leave a non-empty head
    /// for the mock's teardown to assert on mid-unwind, aborting the process
    /// instead of reporting which assertion failed.
    struct FreeOnDrop(*mut *mut rlookup::YieldRequest<'static>);

    impl Drop for FreeOnDrop {
        fn drop(&mut self) {
            // SAFETY: the head slot outlives this guard (the mock owning it is
            // dropped later), and whatever the appends left on it is either
            // null or a tracked array owned by nothing else.
            unsafe {
                let head = *self.0;
                if head.is_null() {
                    return;
                }
                for request in
                    std::slice::from_raw_parts(head, ffi::array_len_func(head.cast()) as _)
                {
                    if !request.key_handle.is_null() {
                        // Through the same allocator `bind_yield_request_key`
                        // took the handle from, rather than the shim that
                        // happens to back it in this build.
                        let free = redis_module::RedisModule_Free.expect("RedisModule_Free unset");
                        free(request.key_handle.cast());
                    }
                }
                ffi::array_free(head.cast());
                // Back to the empty state the mock handed out, so its teardown
                // does not outlive the array through a dangling head.
                *self.0 = std::ptr::null_mut();
            }
        }
    }

    let mut mock = MockQueryEvalCtx::new();
    // Declared after `mock` so it runs first, while the head slot is still live.
    let _free = FreeOnDrop(mock.yield_requests_p());

    // SAFETY: the mock is a valid, exclusively-owned `QueryEvalCtx`.
    let mut ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };
    f(&mut ctx);
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (array_ensure_append_n_func)")]
fn add_yield_request_appends_and_returns_its_index() {
    let first = c"__v_score";
    let second = c"__w_score";

    with_yield_requests(|ctx| {
        // SAFETY: both are static C string literals — non-null,
        // NUL-terminated, and outliving the array.
        let (a, b) = unsafe {
            (
                ctx.add_yield_request(first.as_ptr(), false),
                ctx.add_yield_request(second.as_ptr(), true),
            )
        };
        // Indices are handed out in append order and stay valid as the array
        // grows — a later request never displaces an earlier one.
        assert_eq!((a.index(), b.index()), (0, 1));

        let requests = ctx.yield_requests();
        assert_eq!(requests.len(), 2);
        assert!(std::ptr::eq(requests[0].key_name, first.as_ptr()));
        assert!(!requests[0].is_internal);
        assert!(std::ptr::eq(requests[1].key_name, second.as_ptr()));
        assert!(requests[1].is_internal);
        assert!(
            requests.iter().all(|r| r.key_handle.is_null()),
            "a freshly reserved request carries no key handle"
        );
    });
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (array_ensure_append_n_func)")]
fn bind_yield_request_key_fills_in_a_valid_handle() {
    with_yield_requests(|ctx| {
        // SAFETY: a static C string literal — non-null, NUL-terminated,
        // and outliving the array.
        let id = unsafe { ctx.add_yield_request(c"__v_score".as_ptr(), false) };
        // Kept because binding spends the id, and the entry is read back below.
        let idx = id.index();

        // Stands in for the key slot inside an iterator; it outlives the
        // handle, which this test frees before it goes out of scope.
        let mut key: *mut rlookup::RLookupKey<'_> = std::ptr::null_mut();
        // SAFETY: `id` was just reserved on this context and `key` outlives
        // the handle.
        let handle = unsafe { ctx.bind_yield_request_key(id, &mut key) }.as_ptr();

        // SAFETY: `handle` is the freshly allocated, fully initialised handle.
        let handle_ref = unsafe { &*handle };
        assert!(std::ptr::eq(handle_ref.key_ptr, &mut key));
        assert!(
            handle_ref.is_valid,
            "the pipeline gates the key write on this flag, so it must be set \
             explicitly — the module allocator does not zero"
        );
        // The two pointers carry unrelated key lifetimes, so compare them by
        // address rather than making the types line up.
        assert_eq!(ctx.yield_requests()[idx].key_handle.addr(), handle.addr());
    });
}

/// The order a vector node actually produces: reserve, evaluate the child
/// subtree — which reserves and binds requests of its own, reallocating the
/// array — and only then bind the outer request. So binds arrive out of order,
/// at a non-zero index, and across a move of the whole array.
///
/// The third reservation is the one that matters: it lands with no spare
/// capacity, so the array is reallocated between the two binds and the head may
/// move. That makes this the test that would catch a wrong element stride, an
/// off-by-one in the index, or a head cached across the append — none of which
/// a bind at index 0 on a one-element array can distinguish.
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (array_ensure_append_n_func)")]
fn binds_survive_the_array_moving_under_them() {
    with_yield_requests(|ctx| {
        let mut outer_key: *mut rlookup::RLookupKey<'_> = std::ptr::null_mut();
        let mut inner_key: *mut rlookup::RLookupKey<'_> = std::ptr::null_mut();

        // SAFETY: static C string literals — non-null, NUL-terminated, and
        // outliving the array.
        let (outer_id, inner_id) = unsafe {
            (
                ctx.add_yield_request(c"__v_score".as_ptr(), false),
                ctx.add_yield_request(c"__w_score".as_ptr(), false),
            )
        };
        // Kept because binding spends the ids, and both entries are read back
        // below.
        let (outer, inner) = (outer_id.index(), inner_id.index());

        // The inner request binds first, as the child subtree finishes first.
        // SAFETY: `inner_id` was just reserved on this context, and `inner_key`
        // outlives the handle.
        let inner_handle = unsafe { ctx.bind_yield_request_key(inner_id, &mut inner_key) }.as_ptr();

        // A third reservation moves the array out from under the handle just
        // stored, which is what the bind below has to tolerate.
        // SAFETY: as for the reservations above.
        let third = unsafe { ctx.add_yield_request(c"__x_score".as_ptr(), false) }.index();
        assert_eq!((outer, inner, third), (0, 1, 2));

        // SAFETY: `outer_id` was reserved on this context, and `outer_key`
        // outlives the handle.
        let outer_handle = unsafe { ctx.bind_yield_request_key(outer_id, &mut outer_key) }.as_ptr();

        let requests = ctx.yield_requests();
        assert_eq!(requests.len(), 3);
        // The move did not disturb the earlier binding, and the later one
        // landed on its own entry rather than overwriting a neighbour.
        assert_eq!(requests[inner].key_handle.addr(), inner_handle.addr());
        assert_eq!(requests[outer].key_handle.addr(), outer_handle.addr());
        assert_ne!(inner_handle.addr(), outer_handle.addr());
        assert!(
            requests[third].key_handle.is_null(),
            "a request reserved but never bound keeps a null handle"
        );

        // Each handle still points at its own key slot: a wrong stride would
        // have crossed them over while leaving the assertions above intact.
        // SAFETY: both handles are freshly allocated and fully initialised.
        unsafe {
            assert!(std::ptr::eq((*inner_handle).key_ptr, &mut inner_key));
            assert!(std::ptr::eq((*outer_handle).key_ptr, &mut outer_key));
        }
    });
}

/// A [`YieldRequestId`](query::YieldRequestId) records no context, so binding one against a context
/// that never reserved it is the half of precondition (1) the type cannot
/// discharge — and the reason the bounds check outlived the pair of assertions
/// that taking the id by value replaced.
///
/// The empty case, which the bounds check covers on its own because a null head
/// reads back as length zero.
#[test]
#[cfg(debug_assertions)] // the assertion only exists in debug builds
#[cfg_attr(miri, ignore = "requires C FFI (array_ensure_append_n_func)")]
#[should_panic(expected = "must come from `add_yield_request`")]
fn binding_an_id_against_a_context_that_reserved_nothing_panics() {
    with_yield_requests(|reserved| {
        // SAFETY: a static C string literal — non-null, NUL-terminated,
        // and outliving the array.
        let id = unsafe { reserved.add_yield_request(c"__v_score".as_ptr(), false) };

        with_yield_requests(|empty| {
            let mut key: *mut rlookup::RLookupKey<'_> = std::ptr::null_mut();
            // SAFETY: none — `id` was reserved on the other context, which
            // violates precondition (1) on purpose. The assertion fires before
            // the offset onto this context's null head is ever formed.
            unsafe { empty.bind_yield_request_key(id, &mut key) };
        });
    });
}

/// The non-empty case: a context that *has* reserved, but fewer times than the
/// id's index. Unguarded, the bind would write its handle past the end of the
/// array — which is what makes this the pair's other half rather than a
/// restatement of it.
#[test]
#[cfg(debug_assertions)] // the assertion only exists in debug builds
#[cfg_attr(miri, ignore = "requires C FFI (array_ensure_append_n_func)")]
#[should_panic(expected = "must come from `add_yield_request`")]
fn binding_an_id_past_the_end_of_another_context_panics() {
    with_yield_requests(|longer| {
        // SAFETY: static C string literals — non-null, NUL-terminated, and
        // outliving the array.
        let id = unsafe {
            let _ = longer.add_yield_request(c"__v_score".as_ptr(), false);
            longer.add_yield_request(c"__w_score".as_ptr(), false)
        };

        with_yield_requests(|shorter| {
            // One reservation against the other context's two, so the id's
            // index is one past this array's only element.
            // SAFETY: as above.
            let _ = unsafe { shorter.add_yield_request(c"__x_score".as_ptr(), false) };
            assert_eq!(id.index(), shorter.yield_requests().len());

            let mut key: *mut rlookup::RLookupKey<'_> = std::ptr::null_mut();
            // SAFETY: none — as above, except that here the head is real and
            // it is the length that rules the index out.
            unsafe { shorter.bind_yield_request_key(id, &mut key) };
        });
    });
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (array_ensure_append_n_func)")]
fn next_tag_reader_idx_counts_on_its_own_request() {
    with_yield_requests(|ctx| {
        // SAFETY: static C string literals — non-null, NUL-terminated, and
        // outliving the array.
        let _ = unsafe {
            (
                ctx.add_yield_request(c"v".as_ptr(), false),
                ctx.add_yield_request(c"w".as_ptr(), false),
            )
        };
        assert_eq!(ctx.next_tag_reader_idx(1), 0);
        assert_eq!(ctx.next_tag_reader_idx(1), 1);

        let requests = ctx.yield_requests();
        assert_eq!(requests[0].num_tag_readers, 0, "a fresh request has none");
        assert_eq!(requests[1].num_tag_readers, 2);
    });
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (array_ensure_append_n_func)")]
#[should_panic(expected = "must index a reserved request")]
fn next_tag_reader_idx_past_the_requests_panics() {
    with_yield_requests(|ctx| {
        ctx.next_tag_reader_idx(0);
    });
}

#[test]
fn yield_requests_is_empty_before_any_are_reserved() {
    // A tracked array reads as a null head until its first append, which is not
    // a length of zero to read but the absence of a length header altogether.
    let mut mock = MockQueryEvalCtx::new();
    let ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };
    assert!(ctx.yield_requests().is_empty());
}

#[test]
fn doc_table_returns_inner_ref() {
    let mut mock = MockQueryEvalCtx::new();
    mock.set_max_doc_id(7);
    let ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };
    let dt = ctx.doc_table().expect("the mock owns a table");
    // SAFETY: the mock owns this live handle and nothing changes it during the test.
    let expected = unsafe { doc_table_ffi::DocTable::from_ffi(&*mock.doc_table_ptr()) }.table();
    assert!(std::ptr::eq(dt, expected.expect("the mock owns a table")));
    // Without a disk index, the greatest ID comes from the RAM table.
    assert_eq!(ctx.max_doc_id(), 7);
}

#[test]
fn req_flags_empty_by_default() {
    let mut mock = MockQueryEvalCtx::new();
    let ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };
    assert!(ctx.req_flags().is_empty());
}

#[test]
fn req_flags_round_trips() {
    let flags = QEFlag::IsSearch | QEFlag::IsHybridSearchSubquery;
    let mut mock = MockQueryEvalCtx::with_req_flags(flags);
    let ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };
    assert_eq!(ctx.req_flags(), flags);
    assert!(ctx.req_flags().contains(QEFlag::IsSearch));
    assert!(ctx.req_flags().contains(QEFlag::IsHybridSearchSubquery));
    assert!(!ctx.req_flags().contains(QEFlag::IsAggregate));
}

#[test]
fn config_returns_iterators_config() {
    let mut mock = MockQueryEvalCtx::new();
    let ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };
    let config = ctx.config();
    assert_eq!(config.max_prefix_expansions, 200);
    assert_eq!(config.min_term_prefix, 2);
    assert_eq!(config.min_stem_length, 4);
    assert_eq!(config.min_union_iter_heap, 20);
}

#[test]
fn in_not_sub_tree_default_false() {
    let mut mock = MockQueryEvalCtx::new();
    let ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };
    assert!(!ctx.in_not_sub_tree());
}

#[test]
fn set_in_not_sub_tree_returns_previous_and_updates() {
    let mut mock = MockQueryEvalCtx::new();
    let mut ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };

    let prev = ctx.set_in_not_sub_tree(true);
    assert!(!prev);
    assert!(ctx.in_not_sub_tree());

    let prev = ctx.set_in_not_sub_tree(false);
    assert!(prev);
    assert!(!ctx.in_not_sub_tree());
}

#[test]
fn next_token_id_post_increments() {
    let mut mock = MockQueryEvalCtx::new();
    let mut ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };

    assert_eq!(ctx.next_token_id(), 0);
    assert_eq!(ctx.next_token_id(), 1);
    assert_eq!(ctx.next_token_id(), 2);
}

#[test]
#[cfg_attr(
    miri,
    ignore = "clock-based path calls libc::clock_gettime(CLOCK_MONOTONIC_RAW), unsupported by Miri"
)]
fn build_timeout_context_uses_clock_source_from_sctx() {
    // The mock's request timeout is a past clock deadline.
    let mut mock = MockQueryEvalCtx::new();
    let ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };

    // SAFETY: `mock` outlives the returned context.
    let mut timeout = unsafe { ctx.build_timeout_context() };
    for _ in 0..rqe_iterators::not_reducer::TIMEOUT_CHECK_GRANULARITY - 1 {
        assert!(timeout.check_timeout().is_ok());
    }
    assert!(timeout.check_timeout().is_err());
}

#[cfg_attr(miri, ignore = "miri cannot call the C blocked-client timeout helper")]
#[test]
fn build_timeout_context_uses_blocked_client_source_from_sctx() {
    let mut mock = MockQueryEvalCtx::new();
    mock.enable_blocked_client_timeout();
    let ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };

    // SAFETY: `mock` outlives the returned context.
    let mut timeout = unsafe { ctx.build_timeout_context() };
    assert!(timeout.check_timeout().is_ok());
}

/// Build a context whose query scorer name is `name`, keeping the backing
/// [`CString`] alive for the returned context.
fn ctx_with_scorer_name(mock: &mut MockQueryEvalCtx, name: &std::ffi::CStr) -> QueryEvalContext {
    // SAFETY: `mock.opts_ptr()` is a valid, exclusively-owned `RSSearchOptions`;
    // `name` outlives the returned context.
    unsafe { (*mock.opts_ptr()).scorerName = name.as_ptr() };
    unsafe { QueryEvalContext::new(mock.as_non_null()) }
}

#[test]
fn scorer_unset_query_is_unset() {
    // The mock zero-inits `opts`, so `scorerName` is null: the query requested
    // no scorer, so `scorer()` reports `Unset` and leaves the fallback to the
    // caller.
    let mut mock = MockQueryEvalCtx::new();
    // SAFETY: the mock is a valid, exclusively-owned `QueryEvalCtx`.
    let ctx = unsafe { QueryEvalContext::new(mock.as_non_null()) };
    assert_eq!(ctx.scorer(), RequestedScorer::Unset);
}

#[test]
fn scorer_builtin_query_resolves_to_that_scorer() {
    let name = std::ffi::CString::new("BM25STD").unwrap();
    let mut mock = MockQueryEvalCtx::new();
    let ctx = ctx_with_scorer_name(&mut mock, &name);
    assert_eq!(
        ctx.scorer(),
        RequestedScorer::BuiltIn(BuiltInScorer::Bm25Std)
    );
}

#[test]
fn scorer_custom_query_is_custom() {
    // A set-but-custom query scorer is not one of the built-ins, so it resolves
    // to `Custom` (distinct from an unset scorer).
    let name = std::ffi::CString::new("MY_CUSTOM_SCORER").unwrap();
    let mut mock = MockQueryEvalCtx::new();
    let ctx = ctx_with_scorer_name(&mut mock, &name);
    assert_eq!(ctx.scorer(), RequestedScorer::Custom(name.as_c_str()));
}

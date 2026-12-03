/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Tests for [`ProfilePrint`] implementations.

use redis_mock::reply::{ReplyValue, capture_replies};
use redis_reply::{RedisModuleCtx, Replier};
use rqe_iterators::{
    RQEIterator, UnionFullFlat,
    profile::ProfileCounters,
    profile_print::{ProfilePrint, ProfilePrintCtx},
    union_opaque::UnionVariant,
};
use rqe_iterators_test_utils::assert_suspended_prints_as_active;

/// Initialize mock and return a [`Replier`] ready for use.
fn init() -> Replier {
    redis_mock::init_redis_module_mock();
    // SAFETY: `init_redis_module_mock` replaces all `RedisModule_Reply*`
    // function pointers with mock implementations that record replies
    // without ever dereferencing the `RedisModuleCtx` pointer, so a
    // dangling non-null address is safe here.
    unsafe { Replier::new(std::ptr::NonNull::<RedisModuleCtx>::dangling()) }
}

/// Capture a single reply from a closure.
fn capture_single_reply(f: impl FnOnce()) -> ReplyValue {
    let mut replies = capture_replies(f);
    assert_eq!(
        replies.len(),
        1,
        "expected single reply, got {}",
        replies.len()
    );
    replies.pop().unwrap()
}

/// Print an iterator's profile and return the captured [`ReplyValue`].
fn print<I: ProfilePrint>(
    replier: &mut Replier,
    iter: &I,
    print_profile_clock: bool,
) -> ReplyValue {
    capture_single_reply(|| {
        let mut ctx = ProfilePrintCtx::new(false, print_profile_clock);
        let mut map = replier.map();
        iter.print_profile(&mut map, &mut ctx);
    })
}

/// Print an iterator's profile with counters and a captured estimate injected.
fn print_with_counters<I: ProfilePrint>(
    replier: &mut Replier,
    iter: &I,
    counters: &ProfileCounters,
    wall_time_ns: u64,
) -> ReplyValue {
    capture_single_reply(|| {
        let base_ctx = ProfilePrintCtx::new(false, false);
        let mut ctx = base_ctx.with_counters(counters, wall_time_ns, 0);
        let mut map = replier.map();
        iter.print_profile(&mut map, &mut ctx);
    })
}

// ── Leaf iterators ──────────────────────────────────────────────

#[test]
fn empty() {
    let mut replier = init();
    let reply = print(&mut replier, &rqe_iterators::Empty, false);
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn wildcard() {
    let mut replier = init();
    let iter = rqe_iterators::Wildcard::new(100, 1.0);
    let reply = print(&mut replier, &iter, false);
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn id_list_sorted() {
    let mut replier = init();
    let iter = rqe_iterators::IdList::<true>::new(vec![1u64, 2, 3]);
    let reply = print(&mut replier, &iter, false);
    insta::assert_debug_snapshot!(reply);
}

/// A C-wrapped Rust iterator prints exactly as the iterator it wraps: printing
/// dispatches through the header's `PrintProfile` callback, which reads the
/// wrapper's `inner` through the pointer [`CRQEIterator`] hands it.
///
/// [`CRQEIterator`]: rqe_iterators::c2rust::CRQEIterator
#[test]
fn c_wrapped_rust_iterator() {
    let mut replier = init();
    let direct = rqe_iterators::IdList::<true>::new(vec![1u64, 2, 3]);
    let wrapped = rqe_iterators::c2rust::CRQEIterator::from_rust_leaf(
        rqe_iterators::IdList::<true>::new(vec![1u64, 2, 3]),
    );
    assert_eq!(
        print(&mut replier, &wrapped, false),
        print(&mut replier, &direct, false)
    );
}

#[test]
fn id_list_unsorted() {
    let mut replier = init();
    let iter = rqe_iterators::IdList::<false>::new(vec![3u64, 1, 2]);
    let reply = print(&mut replier, &iter, false);
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn leaf_with_counters() {
    let mut replier = init();
    let counters = ProfileCounters {
        read: 10,
        skip_to: 5,
        eof: true,
    };
    let reply = print_with_counters(&mut replier, &rqe_iterators::Empty, &counters, 0);
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn leaf_with_clock() {
    let mut replier = init();
    let reply = capture_single_reply(|| {
        let base_ctx = ProfilePrintCtx::new(false, true);
        let counters = ProfileCounters {
            read: 3,
            skip_to: 0,
            eof: false,
        };
        let mut ctx = base_ctx.with_counters(&counters, 1_500_000, 0);
        let mut map = replier.map();
        rqe_iterators::Empty.print_profile(&mut map, &mut ctx);
    });
    insta::assert_debug_snapshot!(reply);
}

// ── Metric ──────────────────────────────────────────────────────

#[test]
fn metric_sorted_by_id() {
    let iter = rqe_iterators::metric::Metric::<true>::new(vec![1u64, 2, 3], vec![0.1, 0.2, 0.3]);
    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn metric_sorted_by_score() {
    let iter = rqe_iterators::metric::Metric::<false>::new(vec![1u64, 2, 3], vec![0.1, 0.2, 0.3]);
    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(reply);
}

// ── Lazy (deferred) ─────────────────────────────────────────────

/// A [`Producer`](rqe_iterators::deferred::Producer) yielding `ids` with one metric each.
fn lazy_producer(ids: Vec<u64>) -> rqe_iterators::deferred::Producer<'static> {
    let mut ids = Some(ids);
    Box::new(move || {
        let ids = ids.take().expect("the producer runs once");
        let metrics: Vec<f64> = ids.iter().map(|&id| id as f64).collect();
        Ok(rqe_iterators::deferred::ProducedResults {
            ids: ids.into(),
            metrics: Some(metrics.into()),
        })
    })
}

#[test]
fn id_list_lazy_after_read() {
    let mut iter = rqe_iterators::id_list_lazy::IdListLazy::<true>::new(
        lazy_producer(vec![1, 2, 3]),
        3,
        index_result::RSIndexResult::build_virt().build(),
    );
    assert_eq!(
        iter.read().expect("read succeeds").map(|r| r.doc_id),
        Some(1)
    );
    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(reply, @r#"{"Type": "ID-LIST-SORTED"}"#);
}

#[test]
fn metric_lazy_after_read() {
    let mut iter = rqe_iterators::metric_lazy::MetricLazySortedById::new(
        lazy_producer(vec![1, 2, 3]),
        3,
        rqe_iterators::metric::MetricType::VectorDistance,
    );
    assert_eq!(
        iter.read().expect("read succeeds").map(|r| r.doc_id),
        Some(1)
    );
    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(reply, @r#"
    {
      "Type": "METRIC SORTED BY ID - VECTOR DISTANCE",
      "Vector search mode": "RANGE_QUERY"
    }
    "#);
}

// ── Profile wrapper ─────────────────────────────────────────────

#[test]
fn profile_wrapping_empty() {
    let mut replier = init();
    let child = rqe_iterators::Empty;
    let iter = rqe_iterators::profile::Profile::new(child);
    let reply = print(&mut replier, &iter, false);
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn profile_wrapping_empty_after_reads() {
    let mut replier = init();
    let child = rqe_iterators::Empty;
    let mut iter = rqe_iterators::profile::Profile::new(child);
    // Read once to bump counters.
    let _ = iter.read();
    let reply = print(&mut replier, &iter, false);
    insta::assert_debug_snapshot!("after_one_read", reply);

    // Second read: read=2, skip_to=0, eof=true → (2 + 0) - 1 = 1
    let _ = iter.read();
    let reply = print(&mut replier, &iter, false);
    insta::assert_debug_snapshot!("after_two_reads", reply);
}

/// Every node of an `FT.PROFILE` tree is wrapped in a [`Profile`](rqe_iterators::profile::Profile),
/// so its counters must survive suspending it.
#[test]
fn profile_wrapper_suspended_after_reads() {
    let child = rqe_iterators::IdList::<true>::new(vec![1u64, 2, 3]);
    let mut iter = rqe_iterators::profile::Profile::new(child);
    assert_eq!(
        iter.read().expect("read succeeds").map(|r| r.doc_id),
        Some(1)
    );
    assert!(iter.skip_to(3).expect("skip_to succeeds").is_some());
    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(
        reply,
        @r#"{"Type": "ID-LIST-SORTED", "Number of reading operations": 2}"#
    );
}

// ── Not ─────────────────────────────────────────────────────────

#[test]
fn not_with_child() {
    let mut replier = init();
    let child = rqe_iterators::Empty;
    let iter =
        rqe_iterators::not::Not::new(child, 100, 1.0, rqe_iterators::utils::NoTimeoutChecker);
    let reply = print(&mut replier, &iter, false);
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn not_optimized_with_child() {
    let mut replier = init();
    let wcii = rqe_iterators::Wildcard::new(100, 1.0);
    let child = rqe_iterators::Empty;
    let iter = rqe_iterators::not_optimized::NotOptimized::new(
        wcii,
        child,
        100,
        1.0,
        rqe_iterators::utils::NoTimeoutChecker,
    );
    let reply = print(&mut replier, &iter, false);
    insta::assert_debug_snapshot!(reply);
}

// ── Optional ────────────────────────────────────────────────────

#[test]
fn optional_with_child() {
    let child = rqe_iterators::Empty;
    let iter = rqe_iterators::optional::Optional::new(100, 1.0, child);
    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn optional_optimized_with_child() {
    let wcii = rqe_iterators::Wildcard::new(100, 1.0);
    let child = rqe_iterators::Empty;
    let iter = rqe_iterators::optional_optimized::OptionalOptimized::new(wcii, child, 100, 1.0);
    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(reply);
}

// ── Intersection ────────────────────────────────────────────────

#[test]
fn intersection_two_children() {
    let mut replier = init();
    let children = vec![rqe_iterators::Empty, rqe_iterators::Empty];
    let iter = rqe_iterators::intersection::Intersection::new(children, 1.0, false);
    let reply = print(&mut replier, &iter, false);
    insta::assert_debug_snapshot!(reply);
}

// ── Union ───────────────────────────────────────────────────────

#[test]
fn union_full_print() {
    use query_types::QueryNodeType;
    use rqe_iterators::union_opaque::UnionOpaque;

    let children = vec![rqe_iterators::Empty, rqe_iterators::Empty];
    let flat = UnionFullFlat::new(children);
    let iter = UnionOpaque {
        variant: UnionVariant::FlatFull(flat),
        query_node_type: QueryNodeType::Union,
        query_string: None,
    };
    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(reply);
}

/// A suspended union reaches its children through whichever variant it holds, so each variant
/// must enumerate them as its active form does.
#[rstest::rstest]
#[case::flat_quick(|c| UnionVariant::FlatQuick(rqe_iterators::UnionQuickFlat::new(c)))]
#[case::heap_full(|c| UnionVariant::HeapFull(rqe_iterators::UnionFullHeap::new(c)))]
#[case::heap_quick(|c| UnionVariant::HeapQuick(rqe_iterators::UnionQuickHeap::new(c)))]
#[case::trimmed(|c| UnionVariant::Trimmed(rqe_iterators::UnionTrimmed::new(c, 10, true)))]
fn union_variant_print(
    #[case] variant: fn(Vec<rqe_iterators::Empty>) -> UnionVariant<'static, rqe_iterators::Empty>,
) {
    use query_types::QueryNodeType;
    use rqe_iterators::union_opaque::UnionOpaque;

    let children = vec![
        rqe_iterators::Empty,
        rqe_iterators::Empty,
        rqe_iterators::Empty,
    ];
    let iter = UnionOpaque {
        variant: variant(children),
        query_node_type: QueryNodeType::Union,
        query_string: None,
    };
    let reply = assert_suspended_prints_as_active(Box::new(iter));
    // Every case checks the same inline snapshot, which insta rejects when the cases share a
    // process, as they do under `cargo test`.
    insta::allow_duplicates! {
        insta::assert_debug_snapshot!(reply, @r#"
        {
          "Type": "UNION",
          "Query type": "UNION",
          "Child iterators": [{"Type": "EMPTY"}, {"Type": "EMPTY"}, {"Type": "EMPTY"}]
        }
        "#);
    }
}

/// After a resume removes a union's first child, `FT.PROFILE` still lists every
/// survivor, in insertion order.
#[test]
fn union_prints_children_surviving_a_removed_sibling() {
    use crate::utils::{Mock, MockRevalidateResult};
    use query_types::QueryNodeType;
    use rqe_iterators::union_opaque::UnionOpaque;
    use rqe_iterators::{RQEIteratorBoxed, RQESuspendedIterator, ResumeOutcome};

    let mock_ctx = rqe_iterators_test_utils::MockContext::new(0, 0);
    let first: Mock<'_, 2> = Mock::new([10, 20]);
    first
        .data()
        .set_profile_label(c"FIRST")
        .set_revalidate_result(MockRevalidateResult::Abort);
    let second: Mock<'_, 2> = Mock::new([15, 25]);
    second.data().set_profile_label(c"SECOND");
    let third: Mock<'_, 2> = Mock::new([17, 27]);
    third.data().set_profile_label(c"THIRD");
    let mut union = Box::new(UnionOpaque {
        variant: UnionVariant::FlatFull(UnionFullFlat::new(vec![first, second, third])),
        query_node_type: QueryNodeType::Union,
        query_string: None,
    });
    assert_eq!(union.read().unwrap().unwrap().doc_id, 10);

    let guard = mock_ctx.spec_read();
    let ResumeOutcome::Moved(union) = union.suspend().resume(&guard).unwrap() else {
        panic!("two children survive, so the union moves to the lowest of them");
    };

    let mut replier = init();
    let reply = print(&mut replier, &*union, false);
    insta::assert_debug_snapshot!(reply, @r#"
    {
      "Type": "UNION",
      "Query type": "UNION",
      "Child iterators": [{"Type": "SECOND"}, {"Type": "THIRD"}]
    }
    "#);
}

/// A flat union moves a child that runs out to the back of its storage; its
/// profile still lists the children in insertion order.
#[test]
fn union_prints_children_in_insertion_order_after_one_runs_out() {
    use crate::utils::Mock;
    use query_types::QueryNodeType;
    use rqe_iterators::union_opaque::UnionOpaque;

    let first: Mock<'_, 1> = Mock::new([10]);
    first.data().set_profile_label(c"FIRST");
    let second: Mock<'_, 1> = Mock::new([20]);
    second.data().set_profile_label(c"SECOND");
    let third: Mock<'_, 1> = Mock::new([30]);
    third.data().set_profile_label(c"THIRD");
    let mut union = UnionOpaque {
        variant: UnionVariant::FlatFull(UnionFullFlat::new(vec![first, second, third])),
        query_node_type: QueryNodeType::Union,
        query_string: None,
    };
    assert_eq!(union.read().unwrap().unwrap().doc_id, 10);
    assert_eq!(union.read().unwrap().unwrap().doc_id, 20);

    let mut replier = init();
    let reply = print(&mut replier, &union, false);
    insta::assert_debug_snapshot!(reply, @r#"
    {
      "Type": "UNION",
      "Query type": "UNION",
      "Child iterators": [{"Type": "FIRST"}, {"Type": "SECOND"}, {"Type": "THIRD"}]
    }
    "#);
}

/// A union variant printed outside a `UnionOpaque` still lists its children, active or
/// suspended, rather than posing as a childless leaf.
#[test]
fn bare_union_variant_print() {
    fn profile<I>(it: I) -> ReplyValue
    where
        I: rqe_iterators::RQEIteratorBoxed<'static> + ProfilePrint,
    {
        assert_suspended_prints_as_active(Box::new(it))
    }
    let children = || {
        vec![
            rqe_iterators::Empty,
            rqe_iterators::Empty,
            rqe_iterators::Empty,
        ]
    };

    let flat_full = profile(UnionFullFlat::new(children()));
    for other in [
        profile(rqe_iterators::UnionQuickFlat::new(children())),
        profile(rqe_iterators::UnionFullHeap::new(children())),
        profile(rqe_iterators::UnionQuickHeap::new(children())),
        profile(rqe_iterators::UnionTrimmed::new(children(), 10, true)),
    ] {
        assert_eq!(other, flat_full);
    }
    insta::assert_debug_snapshot!(flat_full, @r#"
    {
      "Type": "UNION",
      "Child iterators": [{"Type": "EMPTY"}, {"Type": "EMPTY"}, {"Type": "EMPTY"}]
    }
    "#);
}

/// Type erasure is invisible to `FT.PROFILE`: an erased iterator prints exactly
/// what its concrete form prints, counters and children included, active and
/// suspended alike.
#[test]
fn type_erased_iterator_prints_like_its_concrete_form() {
    use crate::utils::Mock;
    use query_types::QueryNodeType;
    use rqe_iterators::TypeErasedRQEIterator;
    use rqe_iterators::union_opaque::UnionOpaque;

    fn labelled(label: &'static std::ffi::CStr, doc_id: u64) -> Mock<'static, 1> {
        let mock = Mock::new([doc_id]);
        mock.data().set_profile_label(label);
        mock
    }
    let union = || UnionOpaque {
        variant: UnionVariant::FlatFull(UnionFullFlat::new(vec![
            labelled(c"FIRST", 1),
            labelled(c"SECOND", 2),
        ])),
        query_node_type: QueryNodeType::Union,
        query_string: None,
    };
    let concrete = union();
    let erased = TypeErasedRQEIterator::boxed(union());

    let mut replier = init();
    let counters = ProfileCounters {
        read: 4,
        skip_to: 1,
        eof: false,
    };
    let concrete_reply = print_with_counters(&mut replier, &concrete, &counters, 0);
    insta::assert_debug_snapshot!(concrete_reply, @r#"
    {
      "Type": "UNION",
      "Query type": "UNION",
      "Number of reading operations": 5,
      "Child iterators": [{"Type": "FIRST"}, {"Type": "SECOND"}]
    }
    "#);
    assert_eq!(
        print_with_counters(&mut replier, &erased, &counters, 0),
        concrete_reply
    );

    let concrete_reply = print(&mut replier, &concrete, false);
    assert_eq!(
        assert_suspended_prints_as_active(Box::new(erased)),
        concrete_reply
    );
}

/// A bare union variant prints the counters of the `Profile` wrapping it, and
/// skips a child a resume removed rather than printing a hole for it.
#[test]
fn bare_union_variant_print_with_counters_and_a_removed_child() {
    use crate::utils::{Mock, MockRevalidateResult};
    use rqe_iterators::TypeErasedRQEIterator;
    use rqe_iterators_test_utils::{ResumeOutcomeExt, revalidate_via_resume};

    let mock_ctx = rqe_iterators_test_utils::MockContext::new(0, 0);
    let aborted: Mock<'_, 2> = Mock::new([10, 20]);
    aborted
        .data()
        .set_revalidate_result(MockRevalidateResult::Abort);
    let survivor: Mock<'_, 2> = Mock::new([15, 25]);
    let mut union = UnionFullFlat::new(vec![
        TypeErasedRQEIterator::boxed(aborted),
        TypeErasedRQEIterator::boxed(survivor),
    ]);
    assert_eq!(union.read().unwrap().unwrap().doc_id, 10);

    let guard = mock_ctx.spec_read();
    let union = revalidate_via_resume(TypeErasedRQEIterator::boxed(union), &guard)
        .expect("resume failed")
        .expect_moved();

    let mut replier = init();
    let counters = ProfileCounters {
        read: 2,
        skip_to: 1,
        eof: false,
    };
    let reply = print_with_counters(&mut replier, &union, &counters, 0);
    insta::assert_debug_snapshot!(reply, @r#"
    {
      "Type": "UNION",
      "Number of reading operations": 3,
      "Child iterators": [{"Type": "MOCK"}]
    }
    "#);
}

#[test]
fn union_limited_non_union_type() {
    use query_types::QueryNodeType;
    use rqe_iterators::union_opaque::UnionOpaque;

    let mut replier = init();
    let children = vec![
        rqe_iterators::Empty,
        rqe_iterators::Empty,
        rqe_iterators::Empty,
    ];
    let flat = UnionFullFlat::new(children);
    let iter = UnionOpaque {
        variant: UnionVariant::FlatFull(flat),
        query_node_type: QueryNodeType::Tag,
        query_string: None,
    };
    let reply = capture_single_reply(|| {
        let mut ctx = ProfilePrintCtx::new(true, false);
        let mut map = replier.map();
        iter.print_profile(&mut map, &mut ctx);
    });
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn union_limited_geo_prints_full() {
    use query_types::QueryNodeType;
    use rqe_iterators::union_opaque::UnionOpaque;

    let mut replier = init();
    let children = vec![rqe_iterators::Empty, rqe_iterators::Empty];
    let flat = UnionFullFlat::new(children);
    let iter = UnionOpaque {
        variant: UnionVariant::FlatFull(flat),
        query_node_type: QueryNodeType::Geo,
        query_string: None,
    };
    let reply = capture_single_reply(|| {
        let mut ctx = ProfilePrintCtx::new(true, false);
        let mut map = replier.map();
        iter.print_profile(&mut map, &mut ctx);
    });
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn union_limited_lexrange_collapses() {
    use query_types::QueryNodeType;
    use rqe_iterators::union_opaque::UnionOpaque;

    let mut replier = init();
    let children = vec![rqe_iterators::Empty];
    let flat = UnionFullFlat::new(children);
    let iter = UnionOpaque {
        variant: UnionVariant::FlatFull(flat),
        query_node_type: QueryNodeType::LexRange,
        query_string: None,
    };
    let reply = capture_single_reply(|| {
        let mut ctx = ProfilePrintCtx::new(true, false);
        let mut map = replier.map();
        iter.print_profile(&mut map, &mut ctx);
    });
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn union_with_query_string() {
    use query_types::QueryNodeType;
    use rqe_iterators::union_opaque::UnionOpaque;

    let mut replier = init();
    let children = vec![rqe_iterators::Empty];
    let flat = UnionFullFlat::new(children);
    let query_str = std::ffi::CString::new("hello").unwrap();
    let iter = UnionOpaque {
        variant: UnionVariant::FlatFull(flat),
        query_node_type: QueryNodeType::Prefix,
        query_string: Some(query_str.as_c_str()),
    };
    let reply = print(&mut replier, &iter, false);
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn union_lexrange_with_bound() {
    use query_types::QueryNodeType;
    use rqe_iterators::union_opaque::UnionOpaque;

    let mut replier = init();
    let children = vec![rqe_iterators::Empty];
    let flat = UnionFullFlat::new(children);
    let query_str = std::ffi::CString::new("bob").unwrap();
    let iter = UnionOpaque {
        variant: UnionVariant::FlatFull(flat),
        query_node_type: QueryNodeType::LexRange,
        query_string: Some(query_str.as_c_str()),
    };
    let reply = print(&mut replier, &iter, false);
    insta::assert_debug_snapshot!(reply);
}

// ── Term (inverted index) ───────────────────────────────────────

#[test]
fn term_with_query_term() {
    use ffi::{
        IndexFlags_Index_StoreByteOffsets, IndexFlags_Index_StoreFieldFlags,
        IndexFlags_Index_StoreFreqs, IndexFlags_Index_StoreTermOffsets,
    };
    use inverted_index::full::Full;
    use query_term::RSQueryTerm;

    let flags = IndexFlags_Index_StoreFreqs
        | IndexFlags_Index_StoreTermOffsets
        | IndexFlags_Index_StoreFieldFlags
        | IndexFlags_Index_StoreByteOffsets;
    let mut ii = inverted_index::InvertedIndex::<Full>::new(flags);
    let offsets: &[u8] = &[0, 1, 2, 3];
    let record = index_result::RSIndexResult::build_term()
        .borrowed_record(
            Some(RSQueryTerm::new("hello", 1, 0)),
            index_result::RSOffsetSlice::from_slice(offsets),
        )
        .doc_id(1)
        .field_mask(1)
        .frequency(1)
        .build();
    ii.add_record(&record).expect("add_record");
    let mock_ctx = rqe_iterators_test_utils::MockContext::new(1, 1);
    let reader = ii.reader();
    // SAFETY: mock_ctx provides a valid RedisSearchCtx.
    let mut iter = unsafe {
        rqe_iterators::inverted_index::Term::new(
            reader,
            mock_ctx.sctx(),
            RSQueryTerm::new("hello", 1, 0),
            1.0,
            rqe_iterators::NoOpChecker,
        )
    };
    // Read once to populate the current result with the term.
    let _ = iter.read();
    // The term is read from the result, which suspending converts in place.
    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(reply);
}

/// The production shape: every printed node is wrapped by
/// [`Profile`](rqe_iterators::profile::Profile), whose construction-time
/// estimate capture feeds the "Estimated number of matches" line — the bare
/// prints above legitimately omit it.
#[test]
fn term_profile_wrapped() {
    use ffi::{
        IndexFlags_Index_StoreByteOffsets, IndexFlags_Index_StoreFieldFlags,
        IndexFlags_Index_StoreFreqs, IndexFlags_Index_StoreTermOffsets,
    };
    use inverted_index::full::Full;
    use query_term::RSQueryTerm;

    let mut replier = init();
    let flags = IndexFlags_Index_StoreFreqs
        | IndexFlags_Index_StoreTermOffsets
        | IndexFlags_Index_StoreFieldFlags
        | IndexFlags_Index_StoreByteOffsets;
    let mut ii = inverted_index::InvertedIndex::<Full>::new(flags);
    let offsets: &[u8] = &[0, 1, 2, 3];
    let record = index_result::RSIndexResult::build_term()
        .borrowed_record(
            Some(RSQueryTerm::new("hello", 1, 0)),
            index_result::RSOffsetSlice::from_slice(offsets),
        )
        .doc_id(1)
        .field_mask(1)
        .frequency(1)
        .build();
    ii.add_record(&record).expect("add_record");
    let mock_ctx = rqe_iterators_test_utils::MockContext::new(1, 1);
    let reader = ii.reader();
    // SAFETY: mock_ctx provides a valid RedisSearchCtx.
    let iter = unsafe {
        rqe_iterators::inverted_index::Term::new(
            reader,
            mock_ctx.sctx(),
            RSQueryTerm::new("hello", 1, 0),
            1.0,
            rqe_iterators::NoOpChecker,
        )
    };
    let mut profile = rqe_iterators::profile::Profile::new(iter);
    let _ = profile.read();
    let reply = print(&mut replier, &profile, false);
    insta::assert_debug_snapshot!(reply);
}

// ── Tag (inverted index) ────────────────────────────────────────

#[test]
fn tag_with_query_term() {
    use ffi::IndexFlags_Index_DocIdsOnly;
    use inverted_index::doc_ids_only::DocIdsOnly;
    use query_term::RSQueryTerm;
    use rqe_core::RS_FIELDMASK_ALL;

    let mut replier = init();
    let mut ii = inverted_index::InvertedIndex::<DocIdsOnly>::new(IndexFlags_Index_DocIdsOnly);
    let record = index_result::RSIndexResult::build_term()
        .doc_id(1)
        .field_mask(RS_FIELDMASK_ALL)
        .build();
    ii.add_record(&record).expect("add_record");
    let mock_ctx = rqe_iterators_test_utils::MockContext::new(1, 1);
    let reader = ii.reader();
    // SAFETY: mock_ctx provides a valid RedisSearchCtx. The TagIndex
    // pointer points to a zeroed struct, fine with NoOpChecker.
    let mut iter = unsafe {
        rqe_iterators::inverted_index::Tag::new(
            reader,
            mock_ctx.sctx(),
            iterators_ffi::inverted_index::CTagIndexLookup::new(mock_ctx.tag_index()),
            RSQueryTerm::new("my_tag", 0, 0),
            0.0,
            rqe_iterators::NoOpChecker,
        )
    };
    // Read once to populate the current result with the term.
    let _ = iter.read();
    let reply = print(&mut replier, &iter, false);
    insta::assert_debug_snapshot!(reply);
}

// ── Missing (inverted index) ────────────────────────────────────

#[test]
fn missing_without_field() {
    use ffi::IndexFlags_Index_DocIdsOnly;
    use inverted_index::doc_ids_only::DocIdsOnly;

    let ii = inverted_index::InvertedIndex::<DocIdsOnly>::new(IndexFlags_Index_DocIdsOnly);
    let mock_ctx = rqe_iterators_test_utils::MockContext::new(0, 0);
    let reader = ii.reader();
    // SAFETY: mock_ctx provides a valid RedisSearchCtx with a zeroed spec
    // (null fields → empty field name). field_index is 0 (unused with NoOpChecker).
    let iter = unsafe {
        rqe_iterators::inverted_index::Missing::new(
            reader,
            mock_ctx.sctx(),
            0,
            rqe_iterators::NoOpChecker,
        )
    };
    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(reply);
}

#[cfg(not(miri))]
#[test]
fn missing_with_field() {
    use inverted_index::{doc_ids_only::DocIdsOnly, opaque::OpaqueEncoding};
    use rqe_iterators_test_utils::{GlobalGuard, TestContext};

    let _guard = GlobalGuard::default();
    let ctx = TestContext::missing(1..=3);
    let ii = DocIdsOnly::from_opaque(ctx.missing_inverted_index());
    let field_index = ctx.field_spec().index;
    // SAFETY: ctx provides a valid RedisSearchCtx with a valid spec,
    // missing.indexes, and field_index.
    let iter = unsafe {
        rqe_iterators::inverted_index::Missing::new(
            ii.reader(),
            ctx.sctx,
            field_index,
            rqe_iterators::NoOpChecker,
        )
    };
    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(reply);
}

// ── Numeric (inverted index) ─────────────────────────────────────

/// Build a [`NumericIteratorVariant`] for profile print tests.
fn make_numeric_variant<'a>(
    idx: &'a numeric_range_tree::NumericIndex,
    ctx: &'a rqe_iterators_test_utils::MockContext,
    filter: Option<&'a inverted_index::NumericFilter>,
    range_min: f64,
    range_max: f64,
) -> rqe_iterators::NumericIteratorVariant<'a> {
    let checker = unsafe {
        rqe_iterators::FieldExpirationChecker::new(
            ctx.sctx(),
            field::FieldFilterContext {
                field: field::FieldMaskOrIndex::Index(0),
                predicate: field::FieldExpirationPredicate::Default,
            },
            0,
        )
    };
    // SAFETY: nothing writes to the index while the iterator lives.
    unsafe {
        rqe_iterators::NumericIteratorVariant::new(
            idx.reader(),
            filter,
            checker,
            None,
            range_min,
            range_max,
        )
    }
}

#[test]
fn numeric_variant_unfiltered() {
    let mut idx = numeric_range_tree::NumericIndex::new(false);
    idx.add_record(
        &index_result::RSIndexResult::build_numeric(5.0)
            .doc_id(1)
            .build(),
    );
    let ctx = rqe_iterators_test_utils::MockContext::new(1, 1);
    let iter = make_numeric_variant(&idx, &ctx, None, 1.0, 10.0);

    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(reply);
}

#[test]
fn numeric_variant_geo() {
    let mut idx = numeric_range_tree::NumericIndex::new(false);
    idx.add_record(
        &index_result::RSIndexResult::build_numeric(5.0)
            .doc_id(1)
            .build(),
    );
    let ctx = rqe_iterators_test_utils::MockContext::new(1, 1);

    // Encode two known coordinates as geohash scores.
    use decorum::R64;
    let se_coords =
        geo::hash::WGS84Coordinates::new(R64::assert(34.0), R64::assert(31.0)).expect("SE coords");
    let se_hash = geo::hash::encode_wgs84(se_coords, geo::hash::GEO_STEP_MAX);
    let nw_coords =
        geo::hash::WGS84Coordinates::new(R64::assert(35.0), R64::assert(32.0)).expect("NW coords");
    let nw_hash = geo::hash::encode_wgs84(nw_coords, geo::hash::GEO_STEP_MAX);
    let se_score = se_hash.bits as f64;
    let nw_score = nw_hash.bits as f64;

    let geo_filter = ffi::GeoFilter {
        fieldIndex: rqe_core::RS_INVALID_FIELD_INDEX,
        lat: 0.0,
        lon: 0.0,
        radius: 1.0,
        unitType: ffi::GeoDistance_GEO_DISTANCE_M,
        numericFilters: std::ptr::null_mut(),
    };
    let filter = inverted_index::NumericFilter {
        geo_filter: &geo_filter as *const _ as *const _,
        min: f64::NEG_INFINITY,
        max: f64::INFINITY,
        min_inclusive: true,
        max_inclusive: true,
        ..Default::default()
    };
    let iter = make_numeric_variant(&idx, &ctx, Some(&filter), se_score, nw_score);

    let reply = assert_suspended_prints_as_active(Box::new(iter));
    insta::assert_debug_snapshot!(reply);
}

/// A disk wildcard is a shell around the enterprise backend's iterator, so its
/// profile is the backend's, before and after a suspend.
#[test]
fn disk_wildcard_prints_its_backend() {
    use rqe_iterators::RQEIteratorBoxed;

    let mut replier = init();
    let backend = rqe_iterators::id_list::IdListSorted::new(vec![1, 2, 3]);
    let expected = print(&mut replier, &backend, false);

    let disk = Box::new(rqe_iterators::wildcard::DiskWildcardIterator::new(
        rqe_iterators::TypeErasedRQEIterator::boxed(backend),
    ));
    assert_eq!(print(&mut replier, &*disk, false), expected);
    let suspended = disk.suspend();
    assert_eq!(print(&mut replier, &*suspended, false), expected);
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`QueryIteratorTree::optimize`] rewrites for a numeric `SORTBY`.
//!
//! Needs a real numeric range tree, so it relies on the full-FFI `TestContext`.
//!
//! Disabled under Miri: `TestContext` calls into the C library, which Miri
//! cannot execute.
#![cfg(not(miri))]

use std::{mem::discriminant, ptr::NonNull};

use query_eval::DocIdCoverage;
use query_types::QueryNodeFlags;
use redis_mock::reply::ReplyValue;
use rqe_iterators::{
    IteratorType,
    c2rust::{CRQEIterator, call_print_profile},
    interop::RQEIteratorWrapper,
    union_opaque::{UnionOpaque, UnionVariant},
};
use rqe_iterators_test_utils::capture_profile;

include!("optimizer_fixture.rs");

/// Whether `root` is a union that was trimmed for a `LIMIT`.
fn is_trimmed_union(root: NonNull<ffi::QueryIterator>) -> bool {
    // SAFETY: only called on a live root of `Union` type the tree owns.
    // 1. The numeric evaluator builds it through `RQEIteratorWrapper::boxed_new`.
    // 2. It wraps a `UnionOpaque` over `CRQEIterator` children. 3. The test
    // context owns the index data, which outlives the borrow.
    let wrapper =
        unsafe { RQEIteratorWrapper::<UnionOpaque<'_, CRQEIterator>>::ref_from_header_ptr(root) };
    matches!(wrapper.inner().variant, UnionVariant::Trimmed(_))
}

/// The `Optimizer mode` the numeric top-k at `root` reports in its profile.
fn optimizer_mode(root: NonNull<ffi::QueryIterator>) -> String {
    let profile = capture_profile(|map, ctx| {
        // SAFETY: `root` is a live iterator the tree owns, built by an
        // `RQEIteratorWrapper` constructor, which populates `PrintProfile`.
        unsafe { call_print_profile(root, map, ctx) }
    });
    let ReplyValue::Map(entries) = profile else {
        panic!("a profile is a map, got {profile:?}");
    };
    entries
        .into_iter()
        .find_map(|(key, value)| match (key, value) {
            (ReplyValue::SimpleString(key), ReplyValue::SimpleString(mode))
                if key == "Optimizer mode" =>
            {
                Some(mode)
            }
            _ => None,
        })
        .expect("the numeric top-k reports its optimizer mode")
}

#[test]
fn strategies_without_rewrite_leave_the_tree_unchanged() {
    for strategy in [Strategy::None, Strategy::NoSorter] {
        let mut fixture = OptimizerFixture::new(3, QueryNodeType::Wildcard);
        let (settled, tree) = fixture.optimize(strategy);
        assert_eq!(discriminant(&settled), discriminant(&strategy));
        assert_eq!(tree.doc_id_coverage(), DocIdCoverage::Dense);
        assert_eq!(tree.into_root().type_(), IteratorType::Wildcard);
    }
}

#[test]
fn partial_range_wraps_a_wildcard_root_in_a_numeric_top_k() {
    let mut fixture = OptimizerFixture::new(3, QueryNodeType::Wildcard);
    let (settled, tree) = fixture.optimize(Strategy::PartialRange(ascending(None)));
    assert!(matches!(settled, Strategy::PartialRange(_)));
    assert_eq!(tree.doc_id_coverage(), DocIdCoverage::Selective);
    let root = tree.root_ptr();
    // SAFETY: the tree owns its root, which is live.
    assert_eq!(unsafe { root.as_ref() }.type_, IteratorType::Optimus);
    assert_eq!(optimizer_mode(root), "Query partial range");
    assert_eq!(read_all(tree), [1, 2, 3]);
}

#[test]
fn partial_range_sorts_a_wildcard_root_in_descending_order() {
    let mut fixture = OptimizerFixture::new(3, QueryNodeType::Wildcard);
    let (_, tree) = fixture.optimize(Strategy::PartialRange(descending(None)));
    assert_eq!(read_all(tree), [3, 2, 1]);
}

#[test]
fn partial_range_wraps_a_filtered_root_in_a_numeric_top_k_over_the_sort_range() {
    // Documents 2 to 4 match the filter; the sort range keeps 3 to 5.
    let mut fixture = OptimizerFixture::intersection(6, &[(1.0, 4.0), (2.0, 6.0)]);
    let range = *fixture.filter(3.0, 5.0);
    let (settled, tree) = fixture.optimize(Strategy::PartialRange(ascending(Some(&range))));
    assert!(matches!(settled, Strategy::PartialRange(_)));
    assert_eq!(optimizer_mode(tree.root_ptr()), "Query partial range");
    assert_eq!(read_all(tree), [3, 4]);
}

#[test]
fn the_sort_order_overrides_the_sort_range_order() {
    let mut fixture = OptimizerFixture::intersection(6, &[(1.0, 4.0), (2.0, 6.0)]);
    let range = NumericFilter {
        ascending: true,
        ..*fixture.filter(3.0, 5.0)
    };
    let (_, tree) = fixture.optimize(Strategy::PartialRange(descending(Some(&range))));
    assert_eq!(read_all(tree), [4, 3]);
}

#[test]
fn undecided_settles_as_hybrid_and_wraps_the_root_in_a_numeric_top_k() {
    let mut fixture = OptimizerFixture::intersection(6, &[(1.0, 4.0), (2.0, 6.0)]);
    let range = *fixture.filter(f64::NEG_INFINITY, f64::INFINITY);
    let (settled, tree) = fixture.optimize(Strategy::Undecided(ascending(Some(&range))));
    assert!(matches!(settled, Strategy::Hybrid(_)));
    assert_eq!(optimizer_mode(tree.root_ptr()), "Hybrid");
    assert_eq!(read_all(tree), [2, 3, 4]);
}

#[test]
fn a_sort_field_without_numeric_index_keeps_unbounded_root_and_empties_bounded() {
    const OTHER_FIELD: &[u8] = b"other_num_field";

    // Unbounded walk over a field with no values: matches all tie on the missing
    // field, so the query root stays in place instead of turning empty.
    let mut fixture = OptimizerFixture::new(3, QueryNodeType::Wildcard);
    let field = fixture.context.add_field(OTHER_FIELD);
    // SAFETY: the field was just added, and nothing else accesses it yet.
    let field = unsafe { field.as_ptr().as_mut() }.expect("non-null");
    field.set_types(ffi::FieldType_INDEXFLD_T_NUMERIC);
    let field_index = field.index;

    let sort_by = NumericSortBy {
        field_name: OTHER_FIELD,
        ..ascending(None)
    };
    let (settled, tree) = fixture.optimize(Strategy::PartialRange(sort_by));
    assert!(matches!(settled, Strategy::PartialRange(_)));
    assert_eq!(tree.doc_id_coverage(), DocIdCoverage::Dense);
    assert_eq!(tree.into_root().type_(), IteratorType::Wildcard);

    // Bounded walk (lifted range or implied union bounds) requires a numeric
    // value, so a field with no numeric index matches nothing.
    let range = NumericFilter {
        field_index,
        min: 0.0,
        max: 10.0,
        min_inclusive: true,
        max_inclusive: true,
        ..NumericFilter::default()
    };
    let mut bounded_fixture = OptimizerFixture::new(3, QueryNodeType::Wildcard);
    let bounded_field = bounded_fixture.context.add_field(OTHER_FIELD);
    // SAFETY: the field was just added, and nothing else accesses it yet.
    let bounded_field = unsafe { bounded_field.as_ptr().as_mut() }.expect("non-null");
    bounded_field.set_types(ffi::FieldType_INDEXFLD_T_NUMERIC);
    let bounded_sort = NumericSortBy {
        field_name: OTHER_FIELD,
        ..ascending(Some(&range))
    };
    let (settled, tree) = bounded_fixture.optimize(Strategy::PartialRange(bounded_sort));
    assert!(matches!(settled, Strategy::PartialRange(_)));
    assert_eq!(tree.doc_id_coverage(), DocIdCoverage::Selective);
    assert_eq!(tree.into_root().type_(), IteratorType::Empty);
}

/// Trim the numeric union over documents `1..=1000` for a `LIMIT` of 10 in
/// `sort_by`'s order, and read what the trimmed union yields.
fn trimmed_numeric_root(sort_by: NumericSortBy<'_>) -> Vec<DocId> {
    let mut fixture = OptimizerFixture::new(1000, QueryNodeType::Numeric);
    let untrimmed_estimate = {
        let tree = fixture.tree();
        let root = tree.into_root();
        assert_eq!(root.type_(), IteratorType::Union);
        root.num_estimated()
    };

    let (settled, tree) = fixture.optimize(Strategy::PartialRange(sort_by));
    assert!(matches!(settled, Strategy::PartialRange(_)));
    let root = tree.root_ptr();
    // SAFETY: the tree owns its root, which is live.
    assert_eq!(unsafe { root.as_ref() }.type_, IteratorType::Union);
    assert!(is_trimmed_union(root));
    let mut root = tree.into_root();
    assert!(root.num_estimated() < untrimmed_estimate);
    let mut ids = Vec::new();
    while let Some(result) = root.read().expect("the read succeeds") {
        ids.push(result.doc_id);
    }
    ids
}

#[test]
fn partial_range_trims_a_numeric_root_union_to_its_lowest_ranges() {
    let ids = trimmed_numeric_root(ascending(None));
    assert!((1..=10).all(|id| ids.contains(&id)));
    assert!(!ids.contains(&1000));
}

#[test]
fn partial_range_trims_a_numeric_root_union_to_its_highest_ranges_descending() {
    let ids = trimmed_numeric_root(descending(None));
    assert!((991..=1000).all(|id| ids.contains(&id)));
    assert!(!ids.contains(&1));
}

#[test]
fn partial_range_leaves_a_single_range_numeric_root_unchanged() {
    let mut fixture = OptimizerFixture::new(3, QueryNodeType::Numeric);
    let unoptimized_type = fixture.tree().into_root().type_();
    assert_ne!(unoptimized_type, IteratorType::Union);

    let (settled, tree) = fixture.optimize(Strategy::PartialRange(ascending(None)));
    assert!(matches!(settled, Strategy::PartialRange(_)));
    // SAFETY: the tree owns its root, which is live.
    assert_eq!(unsafe { tree.root_ptr().as_ref() }.type_, unoptimized_type);
    assert_eq!(read_all(tree), [1, 2, 3]);
}

#[test]
fn partial_range_leaves_a_loading_numeric_root_untrimmed() {
    let mut fixture = OptimizerFixture::new(1000, QueryNodeType::Numeric);
    fixture.node.opts_mut().dist_field = c"v".as_ptr().cast_mut();
    fixture.node.opts_mut().flags |= QueryNodeFlags::LoadsValueAs;
    let untrimmed_estimate = fixture.tree().into_root().num_estimated();

    let (settled, tree) = fixture.optimize(Strategy::PartialRange(ascending(None)));
    assert!(matches!(settled, Strategy::PartialRange(_)));
    let root = tree.into_root();
    // The loading decorator reports its union's type.
    assert_eq!(root.type_(), IteratorType::Union);
    // Trimming would drop ranges from the estimate.
    assert_eq!(root.num_estimated(), untrimmed_estimate);
}

#[test]
#[should_panic(expected = "the hybrid strategy cannot be decided earlier")]
fn hybrid_cannot_be_decided_earlier() {
    let mut fixture = OptimizerFixture::new(3, QueryNodeType::Wildcard);
    let _ = fixture.optimize(Strategy::Hybrid(ascending(None)));
}

#[test]
#[should_panic(expected = "the sort field is numeric")]
fn a_non_numeric_sort_field_is_rejected() {
    const TAG_FIELD: &[u8] = b"tag_field";
    let mut fixture = OptimizerFixture::new(3, QueryNodeType::Wildcard);
    let field = fixture.context.add_field(TAG_FIELD);
    // SAFETY: the field was just added, and nothing else accesses it yet.
    let field = unsafe { field.as_ptr().as_mut() }.expect("non-null");
    field.set_types(ffi::FieldType_INDEXFLD_T_TAG);

    let sort_by = NumericSortBy {
        field_name: TAG_FIELD,
        ..ascending(None)
    };
    let _ = fixture.optimize(Strategy::PartialRange(sort_by));
}

#[test]
fn optimize_with_boundary_filters_lifted_keyset_union() {
    use query_eval::SortFieldBounds;

    // Docs 1..=6 with scores 1.0..=6.0. Implied hull is [2, 5], unconditional tail is (2, 5],
    // and boundary matches only doc 2 (not doc 1 or anything else outside (2, 5]).
    let mut fixture = OptimizerFixture::new(6, QueryNodeType::Wildcard);
    let mut boundary_node = MockQueryNode::new(QueryNodeType::Numeric);
    let mut boundary_filter = fixture.filter(2.0, 2.0);
    boundary_node.set_numeric_filter(&mut *boundary_filter as *mut NumericFilter);
    // SAFETY: `boundary_node` is a valid numeric node referencing `boundary_filter`.
    let boundary_tree = QueryIteratorTree::new(
        &mut fixture.ctx,
        unsafe { QueryNodeMut::new(boundary_node.as_non_null()) },
        Config::default(),
    );
    // SAFETY: `fixture` (and its `TestContext`/`QueryEvalContext`) outlives `boundary_tree`
    // and `tree` for the remainder of this test.
    let boundary_tree = unsafe { boundary_tree.erase_lifetime() };

    let unconditional = [SortFieldBounds {
        min: 2.0,
        max: 5.0,
        min_inclusive: false,
        max_inclusive: true,
    }];
    let sort_by = NumericSortBy {
        implied_bounds: Some(SortFieldBounds {
            min: 2.0,
            max: 5.0,
            min_inclusive: true,
            max_inclusive: true,
        }),
        unconditional_ranges: &unconditional,
        ..ascending(None)
    };
    let sctx = fixture.context.sctx;
    // SAFETY: `fixture.node` is a valid wildcard node.
    let ast_root = unsafe { QueryNodeRef::new(fixture.node.as_non_null()) };
    let optimization = IteratorOptimization {
        strategy: Strategy::PartialRange(sort_by),
        limit: 10,
    };
    // SAFETY: `fixture` outlives `tree` for the remainder of this test.
    let mut tree = unsafe { fixture.tree().erase_lifetime() };
    // SAFETY: 1.–4. hold for `OptimizerFixture`; 5. `boundary_tree` was just built against `sctx`
    // and is unprofiled.
    let settled = unsafe {
        tree.optimize_with_boundary(&optimization, &ast_root, Some(boundary_tree), sctx)
            .expect("optimize_with_boundary succeeds")
    };
    assert!(matches!(settled, Strategy::PartialRange(_)));
    assert_eq!(read_all(tree), [2, 3, 4, 5]);
}

#[test]
fn optimize_with_boundary_does_not_drop_union_filter_on_numeric_root() {
    use query_eval::SortFieldBounds;

    // A numeric root that would otherwise enter the `trim_union_iterator` fast path must still
    // wrap in a numeric top-k when `unconditional_ranges` or `boundary_tree` is supplied.
    let mut fixture = OptimizerFixture::new(1000, QueryNodeType::Numeric);
    let unconditional = [SortFieldBounds {
        min: 995.0,
        max: 1000.0,
        min_inclusive: true,
        max_inclusive: true,
    }];
    let sort_by = NumericSortBy {
        implied_bounds: Some(SortFieldBounds {
            min: 1.0,
            max: 1000.0,
            min_inclusive: true,
            max_inclusive: true,
        }),
        unconditional_ranges: &unconditional,
        ..ascending(None)
    };
    let sctx = fixture.context.sctx;
    // SAFETY: `fixture.node` is a valid numeric node.
    let ast_root = unsafe { QueryNodeRef::new(fixture.node.as_non_null()) };
    let optimization = IteratorOptimization {
        strategy: Strategy::PartialRange(sort_by),
        limit: 10,
    };
    let mut tree = fixture.tree();
    // SAFETY: 1.–4. hold for `OptimizerFixture`; 5. `boundary_tree` is `None`.
    let settled = unsafe {
        tree.optimize_with_boundary(&optimization, &ast_root, None, sctx)
            .expect("optimize_with_boundary succeeds")
    };
    assert!(matches!(settled, Strategy::PartialRange(_)));
    // SAFETY: `tree` owns its live root.
    assert_eq!(
        unsafe { tree.root_ptr().as_ref() }.type_,
        IteratorType::Optimus
    );
    assert_eq!(read_all(tree), [995, 996, 997, 998, 999, 1000]);
}

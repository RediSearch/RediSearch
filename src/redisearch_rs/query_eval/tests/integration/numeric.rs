/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! QN_NUMERIC → numeric range iterator.
//!
//! Needs a real numeric range tree, so it relies on the full-FFI `TestContext`.
//!
//! Disabled under Miri: `TestContext` calls into the C library, which Miri
//! cannot execute.
#![cfg(not(miri))]

use std::ffi::{CStr, CString};

use index_result::RSIndexResult;
use inverted_index::NumericFilter;
use query::mock::MockQueryNode;
use query_eval::{Config, EvalResult, QueryEvalContext, QueryNodeMut, eval_node};
use query_types::{QueryNodeFlags, QueryNodeType};
use rqe_iterators::{IteratorType, IteratorsConfig, RQEIterator, ResumeOutcome};
use rqe_iterators_test_utils::ContractChecker;
use rqe_iterators_test_utils::{
    GlobalGuard, ResumeOutcomeExt, TestContext, revalidate_via_resume, revalidate_via_resume_across,
};

/// Owns everything a `QN_NUMERIC` evaluation borrows — the FFI `TestContext`, the
/// [`QueryEvalContext`], the config, the filter, and the node — so
/// [`eval`](Self::eval) can hand the evaluated iterator back to the caller.
///
/// The iterator borrows `ctx`, which in turn points into the other fields, so
/// they must all outlive it. They can: `TestContext` keeps its `QueryEvalCtx`,
/// range tree, and field spec behind heap allocations, and `config`/`filter` are
/// boxed, so every pointer stays valid after the fixture is moved out of
/// [`new`](Self::new).
struct NumericFixture {
    _guard: GlobalGuard,
    _context: TestContext,
    ctx: QueryEvalContext,
    node: MockQueryNode,
    // Boxed so their addresses stay stable and they outlive the iterator; the
    // `QueryEvalCtx`/node hold raw pointers into them.
    _config: Box<IteratorsConfig>,
    _filter: Box<NumericFilter>,
    /// The `$yield_value_as` alias the node borrows, if any.
    _alias: Option<CString>,
}

impl NumericFixture {
    /// Numeric range tree over documents `1..=3` (values `1.0, 2.0, 3.0`) with a
    /// `QN_NUMERIC` node for the inclusive filter `[min, max]`.
    fn new(min: f64, max: f64) -> Self {
        Self::with_alias(min, max, None)
    }

    /// Like [`new`](Self::new), with the node carrying the `$yield_value_as` alias `alias`.
    fn with_alias(min: f64, max: f64, alias: Option<&CStr>) -> Self {
        let _guard = GlobalGuard::default();

        // Documents 1..=3 with numeric values 1.0, 2.0, 3.0.
        let records = (1u64..=3).map(|i| RSIndexResult::build_numeric(i as f64).doc_id(i).build());
        let context = TestContext::numeric(records, false);

        // The numeric path reads `config.min_union_iter_heap`, which the zero-init
        // `QueryEvalCtx` leaves NULL; provide a real, stably-addressed config.
        let qctx = context.qctx();
        let mut config = Box::new(IteratorsConfig {
            max_prefix_expansions: 200,
            min_term_prefix: 2,
            min_stem_length: 4,
            min_union_iter_heap: 20,
        });
        // SAFETY: `qctx` is a valid, exclusively-owned `QueryEvalCtx`; `config` is
        // boxed, so it outlives `ctx` and shares the C config layout.
        unsafe { (*qctx.as_ptr()).config = (&mut *config as *mut IteratorsConfig).cast() };
        // SAFETY: `qctx` upholds the `QueryEvalContext::new` invariants, and is
        // exclusively owned by this fixture.
        let ctx = unsafe { QueryEvalContext::new(qctx) };

        let mut filter = Box::new(NumericFilter {
            min,
            max,
            min_inclusive: true,
            max_inclusive: true,
            field_index: context.field_spec().index,
            ..Default::default()
        });
        let mut node = numeric_node(&mut filter);
        let alias = alias.map(CStr::to_owned);
        if let Some(alias) = &alias {
            // The evaluator only reads the alias; the fixture owns it.
            node.opts_mut().dist_field = alias.as_ptr().cast_mut();
            node.opts_mut().flags |= QueryNodeFlags::LoadsValueAs;
        }

        Self {
            _guard,
            _context: context,
            ctx,
            node,
            _config: config,
            _filter: filter,
            _alias: alias,
        }
    }

    /// A second, plain numeric filter on the same field, for building compound
    /// nodes around the fixture's own node.
    fn filter(&self, min: f64, max: f64) -> Box<NumericFilter> {
        Box::new(NumericFilter {
            min,
            max,
            min_inclusive: true,
            max_inclusive: true,
            field_index: self._filter.field_index,
            ..Default::default()
        })
    }

    /// Evaluate `node`, which must be built from the fixture's nodes.
    fn eval_other<'a>(&'a mut self, node: &MockQueryNode) -> Option<EvalResult<'a>> {
        // SAFETY: `node` is a valid, live `RSQueryNode` for the call.
        let node_ref = unsafe { QueryNodeMut::new(node.as_non_null()) };
        eval_node(&mut self.ctx, node_ref, Config::default()).map(|e| e.into_boxed())
    }

    /// Evaluate the node, returning the boxed iterator, or `None` when evaluation
    /// produced no iterator.
    fn eval(&mut self) -> Option<EvalResult<'_>> {
        // SAFETY: `self.node` is a valid, live `RSQueryNode` for the call.
        let node_ref = unsafe { QueryNodeMut::new(self.node.as_non_null()) };
        eval_node(&mut self.ctx, node_ref, Config::default()).map(|e| e.into_boxed())
    }
}

/// A `QN_NUMERIC` node over `filter`, which must outlive it.
fn numeric_node(filter: &mut NumericFilter) -> MockQueryNode {
    let mut node = MockQueryNode::new(QueryNodeType::Numeric);
    node.opts_mut().weight = 1.0;
    node.set_numeric_filter(filter as *mut NumericFilter);
    node
}

#[test]
fn eval_numeric_filters_range() {
    // Filter 2.0 <= x <= 3.0 → documents 2 and 3.
    let mut fixture = NumericFixture::new(2.0, 3.0);
    let mut it = ContractChecker::new(fixture.eval().expect("should not be None"));
    // A single sub-range covers all three docs, so `build_union` collapses to the
    // numeric leaf iterator rather than wrapping it in a union.
    assert_eq!(it.type_(), IteratorType::InvIdxNumeric);

    for expected in [2, 3] {
        let r = it.read().unwrap().expect("should have a result");
        assert_eq!(r.doc_id, expected);
    }
    assert!(matches!(it.read(), Ok(None)));
}

#[test]
fn eval_numeric_gap_yields_no_results() {
    // Filter 1.4 <= x <= 1.6 falls in a gap *inside* the indexed range (no doc
    // has such a value), so the sub-range iterator is still built but filters
    // every record out. The single sub-range collapses to the numeric leaf.
    let mut fixture = NumericFixture::new(1.4, 1.6);
    let mut it = ContractChecker::new(fixture.eval().expect("should not be None"));
    assert_eq!(it.type_(), IteratorType::InvIdxNumeric);
    assert!(
        matches!(it.read(), Ok(None)),
        "a numeric filter matching no record must yield no results"
    );
}

#[test]
fn eval_numeric_out_of_range_yields_no_results() {
    // Filter 10.0 <= x <= 20.0 is entirely outside the indexed range, so no
    // sub-range matches and evaluation short-circuits to `None` (no iterator).
    let mut fixture = NumericFixture::new(10.0, 20.0);
    assert!(
        fixture.eval().is_none(),
        "a fully out-of-range numeric filter must not build an iterator"
    );
}

#[test]
fn eval_numeric_with_alias_under_not_is_rejected() {
    let mut fixture = NumericFixture::with_alias(2.0, 3.0, Some(c"v"));
    fixture.ctx.set_in_not_sub_tree(true);
    assert!(fixture.eval().is_none());
    assert_eq!(
        fixture.ctx.status().code(),
        query_error::QueryErrorCode::BadAttr
    );
    assert!(fixture.ctx.yield_requests().is_empty());
}

/// `$yield_value_as` wraps the clause in the index-loading decorator, which reports the
/// clause's own type, and binds the reserved yield request to it.
#[test]
fn eval_numeric_with_alias_decorates_and_binds() {
    let undecorated = NumericFixture::new(2.0, 3.0)
        .eval()
        .expect("should not be None")
        .type_();
    let mut fixture = NumericFixture::with_alias(2.0, 3.0, Some(c"v"));
    {
        let mut it = ContractChecker::new(fixture.eval().expect("should not be None"));
        assert_eq!(it.type_(), undecorated);
        for expected in [2, 3] {
            let r = it.read().unwrap().expect("should have a result");
            assert_eq!(r.doc_id, expected);
            // No pipeline bound a key, so nothing is pushed.
            assert!(r.yielded_values().is_empty());
        }
        assert!(matches!(it.read(), Ok(None)));
    }

    let requests = fixture.ctx.yield_requests();
    assert_eq!(requests.len(), 1);
    // SAFETY: the request names the fixture's live alias.
    assert_eq!(unsafe { CStr::from_ptr(requests[0].key_name) }, c"v");
    let handle = requests[0].key_handle;
    assert!(
        !handle.is_null(),
        "the decorator must be bound to the request"
    );
    // SAFETY: non-null checked; the handle is owned by the request array.
    let is_valid = unsafe { handle.as_ref() }.unwrap().is_valid;
    assert!(
        !is_valid,
        "freeing the decorator must invalidate its handle"
    );
}

/// A weight-0 union normally takes the quick exit, which keeps one child per
/// document. With a loading child it aggregates every child on the document,
/// so the loading one cannot be the child it skips.
#[test]
fn eval_zero_weight_union_with_loading_child_aggregates_every_child() {
    let mut fixture = NumericFixture::with_alias(1.0, 2.0, Some(c"v"));
    let mut other_filter = fixture.filter(2.0, 3.0);
    let other = numeric_node(&mut other_filter);
    let mut union = MockQueryNode::new(QueryNodeType::Union);
    union.opts_mut().weight = 0.0;
    union.set_children(&[fixture.node.as_ptr(), other.as_ptr()]);

    let mut it = ContractChecker::new(fixture.eval_other(&union).expect("should not be None"));
    assert_eq!(it.type_(), IteratorType::Union);
    let mut children_per_doc = Vec::new();
    while let Some(r) = it.read().unwrap() {
        let children = r.as_aggregate().expect("a union yields aggregates").len();
        children_per_doc.push((r.doc_id, children));
    }
    // Doc 2 is in both ranges.
    assert_eq!(children_per_doc, [(1, 1), (2, 2), (3, 1)]);
}

#[test]
fn a_tree_replaced_behind_the_fields_pointer_aborts_its_iterators() {
    let mut fixture = NumericFixture::new(1.0, 3.0);
    let tree_ptr = fixture._context.numeric_range_tree();
    // The iterator borrows the whole fixture; the spec guard is taken through this pointer.
    let context: *const TestContext = &raw const fixture._context;
    let mut it = fixture.eval().expect("the range matches");
    assert_eq!(it.read().unwrap().map(|r| r.doc_id), Some(1));
    // SAFETY: the context lives as long as the fixture, and is only read through here.
    let guard = unsafe { &*context }.spec_read();
    let it = revalidate_via_resume(it, &guard).unwrap().expect_ok();

    // The same documents in a tree of its own: same shape and revision, another identity.
    let mut replacement = numeric_range_tree::NumericRangeTree::new(true);
    for doc_id in 1u64..=3 {
        replacement.add(doc_id, doc_id as f64, false, false, 0);
    }
    let outcome = revalidate_via_resume_across(it, &guard, || {
        // SAFETY: the iterator is suspended and holds raw pointers only; the field owns the
        // tree, which this overwrites in place.
        unsafe { *tree_ptr.as_ptr() = replacement };
    });
    assert!(matches!(outcome, Ok(ResumeOutcome::Aborted)));
}

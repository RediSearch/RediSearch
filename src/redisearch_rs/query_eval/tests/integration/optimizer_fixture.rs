/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// The `QueryIteratorTree::optimize` fixture, textually included by
// `integration/optimizer.rs` and by `optimizer_heap_reserve.rs`, a test binary
// of its own.

use index_result::RSIndexResult;
use inverted_index::NumericFilter;
use query::mock::MockQueryNode;
use query_eval::{
    Config, IteratorOptimization, NumericSortBy, OptimizeError, QueryEvalContext,
    QueryIteratorTree, QueryNodeMut, QueryNodeRef, Strategy, scorers::BuiltInScorer,
};
use query_types::QueryNodeType;
use rqe_core::DocId;
use rqe_iterators::{IteratorsConfig, RQEIterator};
use rqe_iterators_test_utils::{GlobalGuard, TestContext};

/// The name of the numeric field of [`TestContext::numeric`].
const FIELD_NAME: &[u8] = b"num_field";

/// A numeric index over documents `1..=num_docs`, each with its id as value,
/// and the query tree a test optimizes.
struct OptimizerFixture {
    _guard: GlobalGuard,
    context: TestContext,
    ctx: QueryEvalContext,
    node: MockQueryNode,
    /// The children of [`Self::node`], if any.
    children: Vec<MockQueryNode>,
    // Boxed so their addresses stay stable; the `QueryEvalCtx` and the nodes
    // hold raw pointers into them.
    _config: Box<IteratorsConfig>,
    filters: Vec<Box<NumericFilter>>,
    /// The query-evaluation config the tree is built under.
    config: Config,
}

impl OptimizerFixture {
    /// A query tree made of a single `node_type` node. A numeric node filters
    /// the field over its whole range.
    fn new(num_docs: u64, node_type: QueryNodeType) -> Self {
        let mut fixture = Self::empty(num_docs, node_type);
        if node_type == QueryNodeType::Numeric {
            let mut filter = fixture.filter(f64::NEG_INFINITY, f64::INFINITY);
            fixture
                .node
                .set_numeric_filter(&mut *filter as *mut NumericFilter);
            fixture.filters.push(filter);
        }
        fixture
    }

    /// A query tree intersecting one numeric range of the field per item of
    /// `ranges`.
    fn intersection(num_docs: u64, ranges: &[(f64, f64)]) -> Self {
        let mut fixture = Self::empty(num_docs, QueryNodeType::Phrase);
        for &(min, max) in ranges {
            let mut filter = fixture.filter(min, max);
            let mut child = MockQueryNode::new(QueryNodeType::Numeric);
            child.opts_mut().weight = 1.0;
            child.set_numeric_filter(&mut *filter as *mut NumericFilter);
            fixture.filters.push(filter);
            fixture.children.push(child);
        }
        let children: Vec<_> = fixture.children.iter().map(MockQueryNode::as_ptr).collect();
        fixture.node.set_children(&children);
        fixture
    }

    /// The index, and a `node_type` query tree with no filter or child yet.
    fn empty(num_docs: u64, node_type: QueryNodeType) -> Self {
        let _guard = GlobalGuard::default();
        let records =
            (1..=num_docs).map(|i| RSIndexResult::build_numeric(i as f64).doc_id(i).build());
        let context = TestContext::numeric(records, false);
        for i in 1..=num_docs {
            context.add_document(&format!("doc{i}"));
        }

        let mut config = Box::new(IteratorsConfig {
            max_prefix_expansions: 200,
            min_term_prefix: 2,
            min_stem_length: 4,
            min_union_iter_heap: 20,
        });
        let mut qctx = context.qctx();
        // SAFETY: `qctx` is a valid, exclusively-owned `QueryEvalCtx`; `config` is
        // boxed, so it outlives `ctx` and shares the C config layout.
        unsafe { qctx.as_mut() }.config = (&mut *config as *mut IteratorsConfig).cast();
        // SAFETY: 1. and 2. `TestContext` fills `qctx` and every pointer field
        // in it, all live as long as the fixture. 3. The fixture owns `qctx`
        // exclusively. 4. No query evaluated here carries a KNN blob.
        let ctx = unsafe { QueryEvalContext::new(qctx) };

        let mut node = MockQueryNode::new(node_type);
        node.opts_mut().weight = 1.0;

        Self {
            _guard,
            context,
            ctx,
            node,
            children: Vec::new(),
            _config: config,
            filters: Vec::new(),
            config: Config::default(),
        }
    }

    /// Turn score skipping on for the index and rank under the default built-in scorer, so
    /// that the tree's leaves report their score bounds.
    fn with_score_skipping(mut self) -> Self {
        // SAFETY: the test context owns a live spec that nothing else accesses meanwhile.
        unsafe { (*self.context.spec).flags |= ffi::IndexFlags_Index_DiskScoreSkipping };
        self.config.default_scorer = Some(BuiltInScorer::default());
        self
    }

    /// The inclusive range `[min, max]` of the numeric field.
    fn filter(&self, min: f64, max: f64) -> Box<NumericFilter> {
        Box::new(NumericFilter {
            min,
            max,
            min_inclusive: true,
            max_inclusive: true,
            field_index: self.context.field_spec().index,
            ..Default::default()
        })
    }

    /// Build the iterator tree from the fixture's query tree.
    fn tree(&mut self) -> QueryIteratorTree<'_> {
        // SAFETY: 1. `self.node` is a valid, initialised `RSQueryNode`. 2. and
        // 3. Nothing else accesses the node, its children or the filters they
        // point to while the tree is built. 4. to 6. The fixture's nodes are
        // numeric, phrase or wildcard nodes: none has a token or keys.
        let node = unsafe { QueryNodeMut::new(self.node.as_non_null()) };
        QueryIteratorTree::new(&mut self.ctx, node, self.config)
    }

    /// Optimize a fresh iterator tree for `strategy` and a `LIMIT` of 10, and
    /// hand back the strategy it settled on and the optimized tree.
    fn optimize<'query>(
        &mut self,
        strategy: Strategy<'query>,
    ) -> (Strategy<'query>, QueryIteratorTree<'_>) {
        let (settled, tree) = self.try_optimize(strategy, 10);
        (settled.expect("the optimizer reserves its heap"), tree)
    }

    /// Optimize a fresh iterator tree for `strategy` and `limit`, and hand
    /// back the outcome and the tree.
    fn try_optimize<'query>(
        &mut self,
        strategy: Strategy<'query>,
        limit: usize,
    ) -> (
        Result<Strategy<'query>, OptimizeError>,
        QueryIteratorTree<'_>,
    ) {
        let sctx = self.context.sctx;
        // SAFETY: 1. `self.node` is a valid, initialised `RSQueryNode`. 2. It is
        // only read while the tree is built and optimized.
        let ast_root = unsafe { QueryNodeRef::new(self.node.as_non_null()) };
        let optimization = IteratorOptimization { strategy, limit };
        let mut tree = self.tree();
        // SAFETY: 1. and 2. The test context owns a valid, in-memory search
        // context and field tree, which outlive the tree. 3. The tree was just
        // built from `ast_root`, and is not profiled. 4. Nothing mutates the
        // field tree during the test.
        let settled = unsafe { tree.optimize(&optimization, &ast_root, sctx) };
        (settled, tree)
    }
}

/// Sort by the numeric field of [`TestContext::numeric`] in ascending order,
/// over `range`.
const fn ascending(range: Option<&NumericFilter>) -> NumericSortBy<'_> {
    NumericSortBy {
        field_name: FIELD_NAME,
        ascending: true,
        range,
        implied_bounds: None,
        sort_asc_map: 1,
        tie_break_sort_idx: &[],
    }
}

/// Like [`ascending`], in descending order.
const fn descending(range: Option<&NumericFilter>) -> NumericSortBy<'_> {
    NumericSortBy {
        ascending: false,
        sort_asc_map: 0,
        ..ascending(range)
    }
}

/// Read every document `tree` yields.
fn read_all(tree: QueryIteratorTree<'_>) -> Vec<DocId> {
    let mut it = tree.into_root();
    let mut ids = Vec::new();
    while let Some(result) = it.read().expect("the read succeeds") {
        ids.push(result.doc_id);
    }
    ids
}

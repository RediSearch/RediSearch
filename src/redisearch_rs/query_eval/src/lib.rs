/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Query evaluation: traverses a parsed query AST and builds an executable
//! iterator tree.
//!
//! [`eval_node`] converts a parsed query AST node into an executable iterator
//! tree by dispatching on the
//! [`QueryNodeType`](query_types::QueryNodeType) discriminant. Each node type is
//! evaluated by its own module — [`token`] for `QN_TOKEN`, [`union`] for
//! `QN_UNION`, and so on — mirroring the per-node-type layout of this crate's
//! integration tests. This module keeps what they share: the evaluator
//! [`Config`], the [`Evaluated`] outcome type, the dispatcher and its
//! [`QueryIteratorTree::new`] entry point, and the helpers for evaluating a
//! child node ([`eval_child_iterator`]) and lowering an evaluated one
//! ([`into_child_iterator`]).

use std::{marker::PhantomData, ptr::NonNull};

use query_types::{QueryNodeOptions, scorers::slop_forces_offsets};
use rqe_iterators::{
    Empty, IteratorType, RQEIterator, TypeErasedRQEIterator, c2rust::CRQEIterator,
    interop::RQEIteratorWrapper,
};

// The query wrapper types live in the `query` crate (`c_wrappers/query`), and
// the scorer/expander name modules in `query_types`; both are re-exported here
// so `query_eval` (and its FFI crate) can refer to them through a single module.
pub use query::{QueryEvalContext, QueryNode, QueryNodeMut, QueryNodeRef};

pub use query_types::{expanders, scorers};

use scorers::{BuiltInScorer, RequestedScorer};

mod config;
pub mod constant_leaf_bound;
mod disk;
mod expansion;
mod index_load;
mod leaf_bound;
mod nodes;
mod optimizer;

pub use config::Config;
pub use optimizer::{
    IteratorOptimization, NumericSortBy, OptimizeError, SortFieldBounds, Strategy,
};

use nodes::{
    fuzzy, geo, geometry, ids, missing, nested, not, null, numeric, optional, phrase, prefix,
    sparse_vector, tag, token, union, vector, wildcard, wildcard_query,
};

/// The return type of [`eval_node`]: a type-erased Rust iterator, see
/// [`TypeErasedRQEIterator`].
pub type EvalResult<'index> = TypeErasedRQEIterator<'index>;

/// The outcome of evaluating a query node.
///
/// The variant records *how* the resulting iterator is currently represented,
/// so it can be handed across the FFI boundary — or composed into a parent Rust
/// iterator — without a redundant wrapper or allocation. Three shapes occur
/// while the dispatcher is only partially ported:
///
/// - [`Evaluated::RustLeaf`] — a Rust iterator held as a trait object, not yet
///   lowered to the C ABI.
/// - [`Evaluated::C`] — an iterator *built by* a C constructor a ported node
///   calls. Handed straight back to C so the C-side
///   optimizer/profiler keep seeing the original iterator.
/// - [`Evaluated::RustCompound`] — an owning C-ABI handle that Rust built and
///   already lowered, returned as-is rather than as a trait object (see the
///   variant docs for the two cases that need this shape).
// TODO: Remove this enum once C iterator constructors no longer return owning
// raw handles to the evaluator.
#[must_use = "an unconsumed `Evaluated` may leak its owning iterator handle; consume it via `into_c_iterator` or `into_boxed`"]
pub enum Evaluated<'index> {
    /// An iterator implemented in Rust, held as a boxed trait object.
    ///
    /// Lowered to the C ABI lazily (via [`RQEIteratorWrapper::boxed_new`]) only
    /// if and when it crosses back to C.
    RustLeaf(EvalResult<'index>),

    /// An owning C iterator handle built by a C constructor called by a ported
    /// node (e.g. [`ffi::NewVectorIterator`]).
    C(NonNull<ffi::QueryIterator>),

    /// An owning C-ABI [`QueryIterator`](ffi::QueryIterator) handle that Rust
    /// built and already lowered, returned as-is rather than as an
    /// [`Evaluated::RustLeaf`] `Box<dyn …>`. Two cases need this shape:
    ///
    /// - A Rust *compound* iterator (e.g.
    ///   [`Optional`](rqe_iterators::optional::Optional)) lowered via
    ///   [`RQEIteratorWrapper::boxed_new_compound`]. It must reach the still
    ///   C-driven optimizer and profiler as an
    ///   `RQEIteratorWrapper<Compound<CRQEIterator>>`: only that shape carries the
    ///   [`ProfileChildren`](rqe_iterators::interop::ProfileChildren) callback the
    ///   profiler needs to recurse into the child, and keeps the child a concrete
    ///   [`CRQEIterator`] so the optimizer's in-place tree rewrites keep working.
    ///   Lowering it via [`RQEIteratorWrapper::boxed_new`] instead would drop the
    ///   child's profile counters.
    /// - A child iterator handed straight back unchanged — e.g. the optional
    ///   reducer's wildcard passthrough, where the optional node collapses to its
    ///   already-lowered wildcard child. Re-wrapping it as an [`Evaluated::RustLeaf`]
    ///   `Box<dyn …>` would add a redundant [`RQEIteratorWrapper`] layer and hide
    ///   the original iterator from the C-side optimizer and profiler.
    ///
    /// A freshly built Rust leaf (e.g. the optional reducer's wildcard *fallback*)
    /// needs none of this and is returned as a plain [`Evaluated::RustLeaf`] instead.
    ///
    /// Lifecycle-wise this is identical to [`Evaluated::C`]: an owning handle
    /// handed back untouched by [`into_c_iterator`](Self::into_c_iterator), or
    /// re-wrapped as a [`CRQEIterator`] child by [`into_boxed`](Self::into_boxed).
    /// The separate variant exists only to record that Rust, not C, built it.
    //
    // A typed `Box<dyn …>` (deferring the lowering to `into_c_iterator`) was
    // considered and rejected: the compound's child must already be a concrete
    // `CRQEIterator` for the C-side profiler/optimizer, so there is no pure-Rust
    // subtree to preserve; every consumer (the C entrypoint, or an outer Rust
    // compound) re-lowers to a handle anyway; and it would not cover the
    // passthrough case, which is a child handle, not a compound.
    //
    // Once profiling and the optimizer no longer reach into the tree as C
    // `*mut QueryIterator` nodes, these can hold pure-Rust `Box<dyn …>`
    // children and this variant can fold back into `RustLeaf`.
    RustCompound(NonNull<ffi::QueryIterator>),
}

impl<'index> Evaluated<'index> {
    /// Type-erase a Rust iterator into an [`Evaluated::RustLeaf`].
    pub(crate) fn rust_leaf<I>(iter: I) -> Self
    where
        I: RQEIterator<'index>,
    {
        Self::RustLeaf(TypeErasedRQEIterator::boxed(iter))
    }

    /// Consume into an owning C [`QueryIterator`](ffi::QueryIterator) pointer.
    ///
    /// An [`Evaluated::RustLeaf`] iterator is lowered via
    /// [`RQEIteratorWrapper::boxed_new`]; an already-lowered handle
    /// ([`Evaluated::C`] or [`Evaluated::RustCompound`]) is returned as-is, so
    /// C-side introspection (optimizer, profiler) keeps seeing the same iterator.
    pub fn into_c_iterator(self) -> NonNull<ffi::QueryIterator> {
        match self {
            Evaluated::RustLeaf(it) => RQEIteratorWrapper::boxed_new(it),
            Evaluated::C(it) | Evaluated::RustCompound(it) => it,
        }
    }

    /// Consume into a boxed Rust iterator, wrapping an already-lowered C-ABI
    /// handle in a [`CRQEIterator`] shim so it satisfies the Rust iterator trait.
    ///
    /// Used by Rust consumers that compose evaluated children as trait objects.
    pub fn into_boxed(self) -> EvalResult<'index> {
        match self {
            Evaluated::RustLeaf(it) => it,
            Evaluated::C(it) | Evaluated::RustCompound(it) => {
                // SAFETY: both handle variants hold a valid, owning `QueryIterator`
                // with all required callbacks populated — `Evaluated::C` came from
                // a C iterator constructor, `Evaluated::RustCompound` from an
                // `RQEIteratorWrapper` constructor — exactly the
                // preconditions of `CRQEIterator::new`.
                TypeErasedRQEIterator::boxed(unsafe { CRQEIterator::new(it) })
            }
        }
    }
}

/// Which document ids the root iterator of a [`QueryIteratorTree`] visits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocIdCoverage {
    /// Every document id, in ascending order: a wildcard scan.
    Dense,
    /// Only the document ids that match, which may be few.
    Selective,
}

/// The executable iterator tree built from a parsed query AST.
///
/// A dedicated type rather than a bare root iterator, so it can carry more as
/// the evaluator grows.
///
/// The tree borrows the [`QueryEvalContext`] it was built from for `'index`:
/// its iterators read index data reached through that context.
pub struct QueryIteratorTree<'index> {
    /// Owns every iterator in the tree, through its children.
    // Private, as a `CRQEIterator` carries no lifetime: safe code only gets it
    // out bound to `'index` (`into_root`) or as a raw pointer, which needs
    // `unsafe` to use beyond the borrow of the context.
    root: CRQEIterator,
    /// Which document ids [`Self::root`] visits, decided before
    /// [`Self::into_profiled`] wraps it in a profile iterator that hides its
    /// type.
    coverage: DocIdCoverage,
    // FIXME: remove once CRQEIterator has been removed (MOD-14254) so `root` can carry the lifetime itself.
    _ctx: PhantomData<&'index mut QueryEvalContext>,
}

impl<'index> QueryIteratorTree<'index> {
    /// Build the executable iterator tree for a parsed query AST.
    ///
    /// Evaluates `root` via [`eval_node`], substituting an [`Empty`] iterator
    /// when it yields none.
    pub fn new(ctx: &'index mut QueryEvalContext, root: QueryNodeMut<'_>, config: Config) -> Self {
        let root = into_child_iterator(eval_root(ctx, root, config));
        let coverage = DocIdCoverage::of(&root);
        Self::from_root(root, coverage)
    }

    const fn from_root(root: CRQEIterator, coverage: DocIdCoverage) -> Self {
        Self {
            root,
            coverage,
            _ctx: PhantomData,
        }
    }

    /// Wrap every iterator in the tree in a profile iterator, via
    /// [`CRQEIterator::into_profiled`].
    ///
    /// # Panics
    ///
    /// Panics if the tree has already been profiled.
    pub fn into_profiled(self) -> Self {
        Self::from_root(self.root.into_profiled(), self.coverage)
    }

    /// Consume the tree into its root iterator, which still borrows the
    /// context for `'index`.
    pub fn into_root(self) -> impl RQEIterator<'index> + 'index {
        self.root
    }

    /// The root iterator, still owned by the tree.
    pub const fn root_ptr(&self) -> NonNull<ffi::QueryIterator> {
        self.root.as_raw()
    }

    /// Which document ids the root iterator visits, unchanged by
    /// [`Self::into_profiled`].
    pub const fn doc_id_coverage(&self) -> DocIdCoverage {
        self.coverage
    }

    /// Replace the whole tree with an iterator that matches nothing, freeing the built one.
    ///
    /// For a request that timed out while building the tree: a tree built in part could answer
    /// a NOT with documents that do not match, so the request reads none.
    pub fn replace_with_empty(&mut self) {
        self.set_root(into_child_iterator(None));
    }

    /// Replace the root iterator with `root`, freeing the previous one.
    fn set_root(&mut self, root: CRQEIterator) {
        self.coverage = DocIdCoverage::of(&root);
        self.root = root;
    }

    /// Consume the tree into its owning root iterator handle.
    pub fn into_raw_root(self) -> NonNull<ffi::QueryIterator> {
        self.root.into_raw()
    }

    /// Detach the tree from the borrow of the context it was built from.
    ///
    /// # Safety
    ///
    /// For as long as the returned tree is alive:
    ///
    /// 1. The index and request data used by the tree must satisfy the lifetime
    ///    requirements of [`QueryEvalContext::new`].
    /// 2. No other iterator tree may be built from that context.
    pub unsafe fn erase_lifetime(self) -> QueryIteratorTree<'static> {
        QueryIteratorTree::from_root(self.root, self.coverage)
    }
}

impl DocIdCoverage {
    /// [`Self::Dense`] for a wildcard iterator, whether it walks the doc id
    /// range or the index's existing-docs inverted index.
    fn of(root: &CRQEIterator) -> Self {
        match root.type_ {
            IteratorType::Wildcard | IteratorType::InvIdxWildcard => Self::Dense,
            _ => Self::Selective,
        }
    }
}

/// Whether the disk term readers of a subtree must read offsets whatever the
/// scorer.
///
/// A phrase that filters by term position
/// ([`filters_by_position`](rqe_iterators::intersection::filters_by_position))
/// checks the positions in its children's results, but the children don't
/// carry the phrase's slop or order, so their own options never ask for
/// offsets. The phrase therefore evaluates them under
/// [`Required`](Self::Required).
///
/// - [`eval_node`] starts at [`Automatic`](Self::Automatic).
/// - Union, optional and phrase nodes pass the requirement on, so it reaches
///   every term a child expands into; a phrase that filters by position
///   raises it to [`Required`](Self::Required).
/// - NOT and a vector query's filter restart their child at
///   [`Automatic`](Self::Automatic): a NOT yields virtual results, and a
///   phrase never looks inside a hybrid result, so neither exposes the child's
///   positions to an enclosing phrase.
/// - Term leaves (token, prefix, fuzzy, wildcard query) hand it to
///   [`expansion_needs_offsets`]; every other leaf ignores it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OffsetRequirement {
    /// The node's own options and the scorer decide.
    Automatic,
    /// An enclosing phrase filters by term position.
    Required,
}

/// Evaluate a single query node, producing the corresponding iterator.
///
/// Returns `None` when the node produces no results.
///
/// The node is taken as an **exclusive** [`QueryNodeMut`], by value. Evaluation
/// mutates the AST — it narrows children's field masks and normalizes tag,
/// prefix and wildcard tokens in place — so a shared borrow would be a lie.
/// Taking it by value is also what lets the borrow checker police that: an arm
/// that reads a payload out of the node (e.g. a token handle) keeps it
/// shared-borrowed, and can therefore neither mutate it nor hand it on to a
/// callee that might.
pub fn eval_node<'index>(
    ctx: &'index mut QueryEvalContext,
    node: QueryNodeMut<'_>,
    config: Config,
) -> Option<Evaluated<'index>> {
    eval_node_with_offsets(ctx, node, config, OffsetRequirement::Automatic)
}

/// [`eval_node`] for the root of a [`QueryIteratorTree`]: a numeric root leaves out its score
/// bound, see [`NumericBound::Omitted`](numeric::NumericBound::Omitted).
fn eval_root<'index>(
    ctx: &'index mut QueryEvalContext,
    node: QueryNodeMut<'_>,
    config: Config,
) -> Option<Evaluated<'index>> {
    match node.as_enum() {
        QueryNode::Numeric { nf, .. } => {
            numeric::eval(ctx, &node, nf, config, numeric::NumericBound::Omitted)
        }
        _ => eval_node(ctx, node, config),
    }
}

/// [`eval_node`] under the [`OffsetRequirement`] imposed by the node's
/// ancestors.
fn eval_node_with_offsets<'index>(
    ctx: &'index mut QueryEvalContext,
    node: QueryNodeMut<'_>,
    config: Config,
    offsets: OffsetRequirement,
) -> Option<Evaluated<'index>> {
    match node.as_enum() {
        QueryNode::Null => Some(null::eval()),
        QueryNode::Wildcard => Some(wildcard::eval(ctx, &node)),
        QueryNode::Ids { keys, doc_ids } => Some(ids::eval(ctx, keys, doc_ids)),
        QueryNode::Missing { field_index } => {
            missing::eval(ctx, field_index).map(Evaluated::RustLeaf)
        }
        QueryNode::Optional => Some(optional::eval(ctx, node, config, offsets)),
        QueryNode::Not => Some(not::eval(ctx, node, config)),
        QueryNode::Phrase { exact } => phrase::eval(ctx, node, exact, config, offsets),
        QueryNode::Union => Some(union::eval(ctx, node, config, offsets)),
        QueryNode::Numeric { nf, .. } => {
            numeric::eval(ctx, &node, nf, config, numeric::NumericBound::Reported)
        }
        QueryNode::Geo { gf } => geo::eval(ctx, gf, config),
        QueryNode::Token { tok } => token::eval(ctx, &node, tok, config, offsets),
        QueryNode::Geometry { geomq } => geometry::eval(ctx, geomq),
        QueryNode::Vector { vq } => vector::eval(ctx, node, vq, config),
        QueryNode::Prefix { tok, mode } => prefix::eval(ctx, &node, tok, mode, config, offsets),
        QueryNode::Fuzzy { tok, max_dist } => {
            fuzzy::eval(ctx, &node, tok, max_dist, config, offsets)
        }
        QueryNode::Tag { field_index, .. } => tag::eval(ctx, node, field_index, config),
        QueryNode::Nested { field_index } => nested::eval(ctx, node, field_index, config),
        QueryNode::SparseVector { field_index, blob } => {
            // The blob borrows the request's PARAMS, not the node, so it is
            // detached from the node borrow before the node is passed on.
            // SAFETY: see `QueryNode::SparseVector`: the blob outlives the AST.
            let blob = unsafe { std::slice::from_raw_parts(blob.as_ptr(), blob.len()) };
            sparse_vector::eval(ctx, node, field_index, blob, config)
        }
        // A lex range only ever hangs off a tag node, whose evaluator dispatches
        // its own children, so reaching it from here is a bug.
        QueryNode::LexRange { .. } => {
            unreachable!("a lex range is evaluated as a child of a tag node")
        }
        // Binds nothing, so the node stays free to be passed on by value —
        // evaluation rewrites its token.
        QueryNode::WildcardQuery { .. } => wildcard_query::eval(ctx, node, config, offsets),
    }
}

/// Evaluate a child node into an owning [`CRQEIterator`] for use as a child of
/// a Rust compound iterator, lowered by [`into_child_iterator`].
fn eval_child_iterator(
    ctx: &mut QueryEvalContext,
    child: QueryNodeMut<'_>,
    config: Config,
    offsets: OffsetRequirement,
) -> CRQEIterator {
    into_child_iterator(eval_node_with_offsets(&mut *ctx, child, config, offsets))
}

/// Lower an evaluated node into an owning [`CRQEIterator`], for use as a child
/// of a Rust compound iterator or as the root of a [`QueryIteratorTree`].
///
/// A `None` node (no results) becomes a freshly boxed [`Empty`] so a reducer
/// can apply its empty-child rules, since a missing child is equivalent to one
/// that matches nothing.
fn into_child_iterator(evaluated: Option<Evaluated<'_>>) -> CRQEIterator {
    let ptr = match evaluated {
        Some(ev) => ev.into_c_iterator(),
        None => RQEIteratorWrapper::boxed_new(Empty),
    };
    // SAFETY: `ptr` is a valid, owning C `QueryIterator` with all callbacks
    // populated — exactly the precondition of `CRQEIterator::new`.
    unsafe { CRQEIterator::new(ptr) }
}

/// Whether a term disk reader must carry term offsets: required when the node
/// forces slop/in-order matching ([`slop_forces_offsets`]), when an enclosing
/// phrase does so on its behalf ([`OffsetRequirement::Required`]), or when the
/// effective scorer needs positions. Never required on an index created with
/// `NOOFFSETS` (no [`ffi::IndexFlags_Index_StoreTermOffsets`]), which stores
/// none to read.
/// Used only on the disk path.
fn expansion_needs_offsets(
    ctx: &mut QueryEvalContext,
    opts: &QueryNodeOptions,
    config: Config,
    offsets: OffsetRequirement,
) -> bool {
    if ctx.spec().flags & ffi::IndexFlags_Index_StoreTermOffsets == 0 {
        return false;
    }
    // A custom (non built-in) scorer conservatively needs offsets since we
    // can't resolve what it does.
    offsets == OffsetRequirement::Required
        || slop_forces_offsets(opts.max_slop, opts.in_order)
        || effective_scorer(ctx, config).is_none_or(BuiltInScorer::needs_offsets)
}

/// How the query's composites combine their children's bounds: as the scorer ranking it,
/// [`effective_scorer`], combines their scores.
pub(crate) fn bound_composition(
    ctx: &QueryEvalContext,
    config: Config,
) -> rqe_iterators::score_bound::BoundComposition {
    rqe_iterators::score_bound::BoundComposition::for_scorer(effective_scorer(ctx, config))
}

/// The built-in scorer ranking the query's results, or [`None`] for a custom
/// one: the query's own scorer wins, and a query that sets none falls back to
/// the configured [`default_scorer`](Config::default_scorer).
fn effective_scorer(ctx: &QueryEvalContext, config: Config) -> Option<BuiltInScorer> {
    match ctx.scorer() {
        RequestedScorer::Unset => config.default_scorer,
        RequestedScorer::Custom(_) => None,
        RequestedScorer::BuiltIn(scorer) => Some(scorer),
    }
}

#[cfg(test)]
mod _test_link {
    extern crate redisearch_rs;
    redis_mock::mock_or_stub_missing_redis_c_symbols!();
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Evaluation of index loading, the `$yield_value_as` query attribute on a numeric or tag
//! clause.
//!
//! The parser admits it only on numeric and tag nodes while unstable features
//! are enabled, marking the node with [`QueryNodeFlags::LoadsValueAs`] and
//! storing the alias on its
//! [`dist_field`](query_types::QueryNodeOptions::dist_field). Evaluation
//! reserves a yield request under the alias. A numeric clause wraps its
//! iterator in an [`IndexLoad`] decorator bound to it, since its value is
//! decoded per hit; a tag clause's value is the query term of each of its
//! readers, so it [marks those terms](yield_request_idx) instead.

use query::YieldRequestId;
use query_error::QueryErrorCode;
use query_types::QueryNodeFlags;
use rqe_iterators::index_load::{self, IndexLoad};

use crate::{Evaluated, QueryEvalContext, QueryNodeRef, into_child_iterator};

/// Reserve the yield request of `node`'s alias, if it has one.
///
/// Reserved before anything can find the clause empty, so the pipeline learns
/// the alias even when nothing matches and the request stays unbound.
///
/// Returns `None`, with the reason reported into the query
/// [`status`](QueryEvalContext::status), when the clause is under a `NOT`: the
/// documents a `NOT` yields are the ones the clause did not match, so there is
/// no value to load.
pub(crate) fn reserve_alias_request(
    ctx: &mut QueryEvalContext,
    node: &QueryNodeRef,
) -> Option<Option<YieldRequestId>> {
    if !loads(node) {
        return Some(None);
    }
    if ctx.in_not_sub_tree() {
        ctx.status().set_error(
            QueryErrorCode::BadAttr,
            "`$yield_value_as` is not supported under a negation",
        );
        return None;
    }
    let alias = node.opts().dist_field;
    debug_assert!(!alias.is_null(), "a loading node carries its alias");
    // SAFETY: (1) `alias` is the NUL-terminated name the parser stored on the
    // node's options. (2) The request borrows it; the node owns it, and the AST
    // outlives the yield-request array.
    Some(Some(unsafe { ctx.add_yield_request(alias, false) }))
}

/// Wrap `evaluated` in an index-loading decorator bound to `request`, or hand
/// it back unchanged when the clause loads nothing.
pub(crate) fn wrap_in_value_loader<'index>(
    ctx: &mut QueryEvalContext,
    request: Option<YieldRequestId>,
    evaluated: Evaluated<'index>,
) -> Evaluated<'index> {
    let Some(request) = request else {
        return evaluated;
    };
    let mut decorator = IndexLoad::new(into_child_iterator(Some(evaluated)));
    // SAFETY: (1) `request` was reserved on `ctx` by `reserve_alias_request`.
    // (2) The key slot is the decorator's own, which keeps its address until
    // the decorator is freed. (3) The handle is installed on the decorator just
    // below. (4) The AST, which owns the yield-request array, outlives the
    // iterator tree.
    let handle = unsafe { ctx.bind_yield_request_key(request, decorator.key_slot()) };
    // SAFETY: (1) `handle` lives as long as the AST, and only this decorator,
    // which clears its validity flag when freed, writes it.
    unsafe { decorator.set_handle(Some(handle)) };
    Evaluated::RustCompound(index_load::boxed_new(decorator))
}

/// Spend `request` on the [yield request index](query_term::YieldTarget::yield_request_idx)
/// a tag clause sets on its readers' query terms: the request's index, so the
/// pipeline loads each marked term's string under that request's key.
///
/// The request is never bound to an iterator: its value is in the hit tree.
pub(crate) fn yield_request_idx(request: YieldRequestId) -> u32 {
    u32::try_from(request.index()).expect("a query reserves far fewer than `u32::MAX` requests")
}

/// Whether `node` itself loads a value.
pub(crate) fn loads(node: &QueryNodeRef) -> bool {
    node.opts().flags.contains(QueryNodeFlags::LoadsValueAs)
}

/// Whether `node` or a node under it loads a value.
pub(crate) fn subtree_loads(node: &QueryNodeRef) -> bool {
    loads(node) || node.children().any(|child| subtree_loads(&child))
}

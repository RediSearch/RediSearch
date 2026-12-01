/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Leaf iterators over the [tuple range tree](numeric_range_tree::TupleRangeTree) of
//! a NESTED field.
//!
//! A leaf is read exactly as a numeric range is — the same [`RawNumeric`]
//! iterator, revalidated through the tree's revision — only through a
//! [`FilterTupleReader`], which keeps the records whose key a group selected and
//! returns them as numeric results.

use std::ptr::NonNull;

use ffi::QueryIterator;
use inverted_index::{FilterTupleReader, TupleFilter};
use numeric_range_tree::tuple::{RawTupleIndexReader, TupleIndexReader};
use numeric_range_tree::{NodeIndex, TupleKey, TupleRangeTree};
use query_types::QueryNodeType;
use ref_mode::Active;

use super::numeric::{RangeSource, RawNumeric};
use crate::NoOpChecker;
use crate::c2rust::CRQEIterator;

/// A leaf iterator of a tuple range tree, in any [`Ref`](ref_mode::Ref) mode.
///
/// JSON documents carry no per-field expiration, so nothing is checked per entry;
/// the result processor drops expired and deleted documents.
pub type RawTupleLeaf<'query, Rf> = RawNumeric<
    'query,
    Rf,
    FilterTupleReader<RawTupleIndexReader<Rf>>,
    NoOpChecker,
    FilterTupleReader<TupleIndexReader<'query>>,
    TupleKey,
>;

/// The live leaf iterator of a tuple range tree.
pub type TupleLeaf<'index> = RawTupleLeaf<'index, Active<'index>>;

/// One leaf to read: the node holding it, and the keys to keep, or `None` when
/// every key of the leaf is selected.
pub type TupleLeafPlan = (NodeIndex, Option<TupleFilter>);

/// The iterator over the union of `leaves` of `tree`: one [`TupleLeaf`] per leaf,
/// combined by the same union a numeric range query builds.
///
/// Returns `None` when `leaves` is empty.
///
/// # Safety
///
/// 1. `tree` satisfies the requirements of [`RangeSource::new`] for as long as
///    the returned iterator lives.
/// 2. Each node of `leaves` holds a range of `tree`.
pub unsafe fn build_tuple_iterator(
    tree: NonNull<TupleRangeTree>,
    leaves: Vec<TupleLeafPlan>,
    min_union_iter_heap: usize,
    weight: f64,
) -> Option<NonNull<QueryIterator>> {
    if leaves.is_empty() {
        return None;
    }
    // SAFETY: 1.
    let tree_ref: &TupleRangeTree = unsafe { tree.as_ref() };
    let children: Vec<CRQEIterator> = leaves
        .into_iter()
        .map(|(node, filter)| {
            let range = tree_ref
                .node(node)
                .range()
                .expect("planned nodes hold a range (2.)");
            let reader = FilterTupleReader::new(filter, range.key_reader());
            // SAFETY: 1.
            let source = unsafe { RangeSource::new(tree, node) };
            // SAFETY: `reader` reads the range `node` holds (2.).
            let leaf: TupleLeaf<'_> =
                unsafe { RawNumeric::new(reader, NoOpChecker, Some(source), None, None) };
            CRQEIterator::from_rust_leaf(leaf)
        })
        .collect();
    Some(crate::union_opaque::build_union(
        children,
        true,
        min_union_iter_heap,
        QueryNodeType::Nested,
        weight,
    ))
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Rewrites of a [`QueryIteratorTree`] for a numeric `SORTBY` with a `LIMIT`.
//!
//! The strategy is picked from the parsed query, before the tree is built: see
//! [`Strategy`]. [`QueryIteratorTree::optimize`] then applies it to the tree.

use std::ptr::NonNull;

use field::{FieldExpirationPredicate, FieldFilterContext, FieldMaskOrIndex};
use inverted_index::NumericFilter;
use numeric_range_tree::NumericRangeTree;
use numeric_score_source::{
    NumericOptimizerMode, new_numeric_top_k_query_iterator, range_iterator::NumericTreeRef,
};
use query_types::QueryNodeType;
use rqe_iterators::{Empty, IteratorType, c2rust::CRQEIterator, union_opaque::trim_union_iterator};

use crate::{QueryIteratorTree, QueryNodeRef, index_load};

/// How the query optimizer executes a query, picked from the parsed query.
#[derive(Debug, Clone, Copy)]
pub enum Strategy<'query> {
    /// No optimization.
    None,
    /// A numeric `SORTBY` along terms that need scoring, which
    /// [`QueryIteratorTree::optimize`] settles as [`Hybrid`](Self::Hybrid).
    Undecided(NumericSortBy<'query>),
    /// Scan only as much of the sort field's numeric range as the `LIMIT`
    /// needs, filtered by the rest of the query.
    PartialRange(NumericSortBy<'query>),
    /// No sorting needed: stop once enough results are found.
    NoSorter,
    /// Scan a reduced range of the sort field, filtered by the rest of the
    /// query, widening it when the filter matches too few documents.
    Hybrid(NumericSortBy<'query>),
}

/// The numeric field a query sorts its results by.
#[derive(Debug, Clone, Copy)]
pub struct NumericSortBy<'query> {
    /// The field's name, as given to `SORTBY`.
    pub field_name: &'query [u8],
    /// Whether the results are sorted in ascending order.
    pub ascending: bool,
    /// The range the query filters the field with, taken out of the query
    /// tree; `None` sorts over the whole field. Its own sort order is ignored
    /// in favor of [`ascending`](Self::ascending).
    pub range: Option<&'query NumericFilter>,
}

/// What the query optimizer decided from the parsed query.
#[derive(Debug, Clone, Copy)]
pub struct IteratorOptimization<'query> {
    /// The strategy picked so far.
    pub strategy: Strategy<'query>,
    /// The number of results the query needs: its `LIMIT` offset plus count.
    pub limit: usize,
}

/// An error rewriting a [`QueryIteratorTree`] for the optimizer.
#[derive(Debug, thiserror::Error)]
pub enum OptimizeError {
    /// The heap holding the top `limit` results could not be allocated.
    #[error("OFFSET/LIMIT too large for optimizer allocation")]
    HeapReserve,
}

impl QueryIteratorTree<'_> {
    /// Rewrite the tree for `optimization`, returning the strategy it settles
    /// on.
    ///
    /// `ast_root` is the root of the query tree this iterator tree was built
    /// from, after the optimizer took the sort field's range out of it.
    ///
    /// - [`PartialRange`](Strategy::PartialRange): when the query is a single
    ///   numeric range, trims its union to the ranges the `LIMIT` needs.
    ///   Otherwise, the root becomes the filter of a numeric top-k over the
    ///   sort field.
    /// - [`Undecided`](Strategy::Undecided): settles as
    ///   [`Hybrid`](Strategy::Hybrid), and the root becomes the filter of a
    ///   numeric top-k over the sort field.
    /// - Other strategies leave the tree unchanged.
    ///
    /// # Errors
    ///
    /// Returns [`OptimizeError::HeapReserve`], leaving the tree unchanged,
    /// when the numeric top-k cannot reserve its heap.
    ///
    /// # Panics
    ///
    /// Panics when `optimization` is [`Hybrid`](Strategy::Hybrid), which only
    /// this function decides, and when the sort field is not a numeric field
    /// of the index.
    ///
    /// # Safety
    ///
    /// 1. `sctx` is [valid] for a [`RedisSearchCtx`](ffi::RedisSearchCtx) with
    ///    a [valid], in-memory `spec`, both outliving the tree at a stable
    ///    address. The request timeout reached through `sctx.limits` must also
    ///    remain valid at a stable address until the tree is dropped. Timeout
    ///    source changes and deadline writes may happen only between probes;
    ///    only the blocked-client flag may change concurrently.
    /// 2. The field trees of `sctx.spec` outlive the tree.
    /// 3. The tree was built from the query tree under `ast_root`, and has not
    ///    been profiled.
    /// 4. The field trees of `sctx.spec` are mutated only while the tree is idle
    ///    across a release of the spec lock, after which the tree is revalidated
    ///    before its next read and dropped if revalidation aborts.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn optimize<'query>(
        &mut self,
        optimization: &IteratorOptimization<'query>,
        ast_root: &QueryNodeRef,
        sctx: NonNull<ffi::RedisSearchCtx>,
    ) -> Result<Strategy<'query>, OptimizeError> {
        self.debug_assert_not_profiled();
        // SAFETY: 1.
        let spec = unsafe { sctx.as_ref() }.spec;
        // SAFETY: 1.
        let spec = unsafe { spec.as_ref() }.expect("the search context has a spec");
        assert_in_memory_spec(spec);
        let limit = optimization.limit;
        match optimization.strategy {
            Strategy::Hybrid(_) => panic!("the hybrid strategy cannot be decided earlier"),
            Strategy::None | Strategy::NoSorter => {}
            Strategy::PartialRange(sort_by) => {
                let root_type = self.root.type_;
                if root_type != IteratorType::Wildcard
                    && ast_root.node_type() == QueryNodeType::Numeric
                {
                    // A loading clause's decorator reports its union's type,
                    // but is not one.
                    if root_type == IteratorType::Union && !index_load::loads(ast_root) {
                        // SAFETY: 1. On an in-memory spec (1.), a non-loading
                        // numeric node with a `Union` root evaluates to a union
                        // wrapper. 2. The tree owns its root and is borrowed
                        // exclusively. 3. The tree is not suspended while being
                        // optimized, and its field trees outlive it (2.) and stay
                        // unchanged meanwhile (4.).
                        unsafe {
                            trim_union_iterator(self.root.as_raw(), limit, sort_by.ascending)
                        };
                    }
                } else {
                    // SAFETY: forwarded from 1., 2. and 4.
                    unsafe {
                        self.wrap_in_numeric_top_k(
                            &sort_by,
                            limit,
                            NumericOptimizerMode::PartialRange,
                            sctx,
                            spec,
                        )
                    }?;
                }
            }
            Strategy::Undecided(sort_by) => {
                // SAFETY: forwarded from 1., 2. and 4.
                unsafe {
                    self.wrap_in_numeric_top_k(
                        &sort_by,
                        limit,
                        NumericOptimizerMode::Hybrid,
                        sctx,
                        spec,
                    )
                }?;
                return Ok(Strategy::Hybrid(sort_by));
            }
        }
        Ok(optimization.strategy)
    }

    /// Check precondition 3 of [`Self::optimize`] that can be checked: the
    /// rewrites reach into the root iterator, which profiling hides.
    fn debug_assert_not_profiled(&self) {
        debug_assert_ne!(
            self.root.type_,
            IteratorType::Profile,
            "the optimizer must run before profiling"
        );
    }

    /// Make the root the filter of a numeric top-k over `sort_by`, which
    /// yields the first `limit` results in sort order.
    ///
    /// When the field has no numeric index yet, the root becomes an [`Empty`]
    /// iterator instead. When the top-k cannot reserve its heap, the root is
    /// left in place.
    ///
    /// # Safety
    ///
    /// 1., 2. and 4. of [`Self::optimize`], with `spec` being `sctx`'s spec.
    unsafe fn wrap_in_numeric_top_k(
        &mut self,
        sort_by: &NumericSortBy,
        limit: usize,
        mode: NumericOptimizerMode,
        sctx: NonNull<ffi::RedisSearchCtx>,
        spec: &ffi::IndexSpec,
    ) -> Result<(), OptimizeError> {
        // Look the field up again, as the spec's fields may have been
        // reallocated since the query was parsed.
        // SAFETY: `spec` is valid (1.), and the name is valid for its length.
        let field = unsafe {
            ffi::IndexSpec_GetFieldWithLength(
                spec,
                sort_by.field_name.as_ptr().cast(),
                sort_by.field_name.len(),
            )
        };
        // SAFETY: the lookup returns either null or a pointer into the fields
        // of the valid spec (1.).
        let field = unsafe { field.as_ref() }.expect("the sort field is in the spec");
        // Only a numeric field's tree is a `NumericRangeTree`.
        assert_numeric_field(field);
        let field_index = field.index;

        let Some(tree) = NonNull::new(field.tree.cast::<NumericRangeTree>()) else {
            // No document has a value for the field: nothing to scan.
            self.set_root(CRQEIterator::from_rust_leaf(Empty));
            return Ok(());
        };
        // SAFETY:
        // 1. A non-null field tree is a live tree owned by the field, at a
        //    stable address, and outliving `self` (2.).
        // 2. `field.tree` is the owner's own pointer, copied rather than
        //    derived from a reference to the tree.
        // 3. By 4.
        let tree = unsafe { NumericTreeRef::from_raw(tree) };

        let mut filter = sort_by.range.copied().unwrap_or(NumericFilter {
            field_index,
            min: f64::NEG_INFINITY,
            max: f64::INFINITY,
            min_inclusive: true,
            max_inclusive: true,
            ..NumericFilter::default()
        });
        filter.ascending = sort_by.ascending;
        let field_filter = FieldFilterContext {
            field: FieldMaskOrIndex::Index(field_index),
            predicate: FieldExpirationPredicate::Default,
        };
        let num_docs = spec.docs.size;

        // The top-k takes the root over as its filter child; this stands in
        // for it meanwhile.
        let placeholder = CRQEIterator::from_rust_leaf(Empty);
        let root = std::mem::replace(&mut self.root, placeholder);
        // SAFETY: 1. by 1. 2. by 2.
        let top_k = unsafe {
            new_numeric_top_k_query_iterator(
                sctx,
                tree,
                filter,
                limit,
                num_docs,
                mode,
                Some(root),
                field_filter,
            )
        };
        match top_k {
            Ok(top_k) => {
                self.set_root(top_k);
                Ok(())
            }
            Err(err) => {
                // Restoring the same root leaves the coverage as it was.
                self.root = err.child.expect("the top-k hands its filter child back");
                Err(OptimizeError::HeapReserve)
            }
        }
    }
}

/// Check that the spec is in memory, as precondition 1 of
/// [`QueryIteratorTree::optimize`] requires.
#[track_caller]
fn assert_in_memory_spec(spec: &ffi::IndexSpec) {
    assert!(
        spec.diskSpec.is_null(),
        "the optimizer reads in-memory numeric trees only"
    );
}

/// Check that the sort field's tree is a [`NumericRangeTree`].
#[track_caller]
fn assert_numeric_field(field: &ffi::FieldSpec) {
    assert!(
        field.types() & ffi::FieldType_INDEXFLD_T_NUMERIC != 0,
        "the sort field is numeric"
    );
}

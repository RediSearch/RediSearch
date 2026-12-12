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
    DiskNumericTopKError, NumericOptimizerMode, NumericRangeBound, NumericTopKSortSpec,
    new_disk_numeric_top_k_query_iterator_with_union, new_numeric_top_k_query_iterator_with_sort,
    range_iterator::NumericTreeRef,
};
use query_types::QueryNodeType;
use rqe_iterators::{Empty, IteratorType, c2rust::CRQEIterator, union_opaque::trim_union_iterator};

use crate::{QueryIteratorTree, QueryNode, QueryNodeRef, index_load};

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

/// Bounds on the primary numeric sort field implied by the query tree (for
/// example, the hull of a keyset pagination union) when no standalone range
/// could be lifted out of the AST.
#[derive(Debug, Clone, Copy)]
pub struct SortFieldBounds {
    /// Lower bound of the implied range.
    pub min: f64,
    /// Upper bound of the implied range.
    pub max: f64,
    /// Whether `min` is inclusive.
    pub min_inclusive: bool,
    /// Whether `max` is inclusive.
    pub max_inclusive: bool,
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
    /// Implied range bounds derived from the query tree (e.g. a union whose
    /// branches all bound the sort field) when `range` is `None`.
    pub implied_bounds: Option<SortFieldBounds>,
    /// Bitmask of sort directions (bit 0 = primary key, bit `i + 1` = tie-break
    /// key `i`; set = ASC, clear = DESC), matching `PLN_ArrangeStep::sortAscMap`.
    pub sort_asc_map: u64,
    /// Sorting-vector slot indices for tie-break keys following the primary key.
    pub tie_break_sort_idx: &'query [i16],
    /// Pure numeric range branches lifted out of a keyset/lexicographic union.
    pub unconditional_ranges: &'query [SortFieldBounds],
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
    /// The disk backend could not provide the sort field's ranges.
    #[error("{0}")]
    DiskRanges(String),
}

impl<'index> QueryIteratorTree<'index> {
    /// Rewrite the tree for `optimization`, returning the strategy it settles
    /// on.
    ///
    /// `ast_root` is the root of the query tree this iterator tree was built
    /// from, after the optimizer took the sort field's range out of it.
    ///
    /// - [`PartialRange`](Strategy::PartialRange): when the query is a single
    ///   numeric range, trims its union to the ranges the `LIMIT` needs. On
    ///   disk, where that range is one reader with no ranges to trim, a range
    ///   on the sort field that loads no value becomes the range of a numeric
    ///   top-k replacing the root. Otherwise, the root becomes the filter of a
    ///   numeric top-k over the sort field.
    /// - [`Undecided`](Strategy::Undecided): settles as
    ///   [`Hybrid`](Strategy::Hybrid), and the root becomes the filter of a
    ///   numeric top-k over the sort field.
    /// - Other strategies leave the tree unchanged.
    ///
    /// # Errors
    ///
    /// Returns [`OptimizeError`], leaving the tree unchanged, when the numeric
    /// top-k cannot reserve its heap or, on disk, read the sort field.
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
    ///    a [valid] `spec`, both outliving the tree at a stable address. For a
    ///    disk spec, its `diskSpec` and `sctx.diskQueryView` also outlive the
    ///    tree, with no other live Rust reference to the disk spec. The request timeout reached through `sctx.limits` must also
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
        // SAFETY: 1.–4. by 1.–4.; 5. holds trivially because `boundary_tree` is `None`.
        unsafe { self.optimize_with_boundary(optimization, ast_root, None, sctx) }
    }

    /// Like [`Self::optimize`], adopting an optional `boundary_tree` compiled
    /// from the conditional branches of a lifted keyset/lexicographic union.
    ///
    /// # Errors
    ///
    /// Same as [`Self::optimize`].
    ///
    /// # Safety
    ///
    /// 1. `sctx` satisfies precondition 1 of [`Self::optimize`].
    /// 2. The field trees of `sctx.spec` satisfy precondition 2 of [`Self::optimize`].
    /// 3. `self` and `ast_root` satisfy precondition 3 of [`Self::optimize`].
    /// 4. Field-tree mutations satisfy precondition 4 of [`Self::optimize`].
    /// 5. `boundary_tree`, when `Some`, was built against `sctx` and has not
    ///    been profiled.
    pub unsafe fn optimize_with_boundary<'query>(
        &mut self,
        optimization: &IteratorOptimization<'query>,
        ast_root: &QueryNodeRef,
        boundary_tree: Option<QueryIteratorTree<'index>>,
        sctx: NonNull<ffi::RedisSearchCtx>,
    ) -> Result<Strategy<'query>, OptimizeError> {
        self.debug_assert_not_profiled();
        let boundary_iter = boundary_tree.map(|tree| {
            tree.debug_assert_not_profiled();
            tree.root
        });
        // SAFETY: 1.
        let spec = unsafe { sctx.as_ref() }.spec;
        // SAFETY: 1.
        let spec = unsafe { spec.as_ref() }.expect("the search context has a spec");
        let limit = optimization.limit;
        match optimization.strategy {
            Strategy::Hybrid(_) => panic!("the hybrid strategy cannot be decided earlier"),
            Strategy::None | Strategy::NoSorter => {}
            Strategy::PartialRange(sort_by) => {
                let root_type = self.root.type_;
                if root_type != IteratorType::Wildcard
                    && ast_root.node_type() == QueryNodeType::Numeric
                    && sort_by.unconditional_ranges.is_empty()
                    && boundary_iter.is_none()
                {
                    if !spec.diskSpec.is_null() {
                        // SAFETY: forwarded from 1., 2. and 4.
                        unsafe {
                            self.optimize_disk_numeric_query(&sort_by, ast_root, limit, sctx, spec)
                        }?;
                    // A loading clause's decorator reports its union's type,
                    // but is not one.
                    } else if root_type == IteratorType::Union && !index_load::loads(ast_root) {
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
                    // SAFETY: forwarded from 1., 2., 4. and 5.
                    unsafe {
                        self.wrap_in_numeric_top_k(
                            &sort_by,
                            limit,
                            NumericOptimizerMode::PartialRange,
                            boundary_iter,
                            sctx,
                            spec,
                        )
                    }?;
                }
            }
            Strategy::Undecided(sort_by) => {
                // SAFETY: forwarded from 1., 2., 4. and 5.
                unsafe {
                    self.wrap_in_numeric_top_k(
                        &sort_by,
                        limit,
                        NumericOptimizerMode::Hybrid,
                        boundary_iter,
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

    /// The root of a numeric-only query `ast_root` on a disk spec: a range on
    /// the sort field becomes the top-k's own range, while a range on another
    /// field, or one that loads a value, is only its filter.
    ///
    /// # Safety
    ///
    /// 1. `sctx`, the field trees of `spec`, and field-tree mutations satisfy
    ///    preconditions 1., 2. and 4. of [`Self::optimize`], with `spec` being
    ///    `sctx`'s spec.
    unsafe fn optimize_disk_numeric_query(
        &mut self,
        sort_by: &NumericSortBy,
        ast_root: &QueryNodeRef,
        limit: usize,
        sctx: NonNull<ffi::RedisSearchCtx>,
        spec: &ffi::IndexSpec,
    ) -> Result<(), OptimizeError> {
        let mode = NumericOptimizerMode::PartialRange;
        let field = sort_field(spec, sort_by);
        if let QueryNode::Numeric { nf, .. } = ast_root.as_enum()
            && nf.field_index == field.index
            && !index_load::loads(ast_root)
        {
            let range = *nf;
            // SAFETY: 1. by 1.; `boundary_iter` is `None`, so 2. holds trivially.
            let top_k = unsafe {
                numeric_top_k(sort_by, Some(&range), limit, mode, None, sctx, spec, None)
            }
            .map_err(|(err, _)| err)?;
            self.set_root(top_k);
            return Ok(());
        }
        // SAFETY: 1. by 1.; `boundary_iter` is `None`, so 2. holds trivially.
        unsafe { self.wrap_in_numeric_top_k(sort_by, limit, mode, None, sctx, spec) }
    }

    /// Make the root the filter of a numeric top-k over `sort_by`, which
    /// yields the first `limit` results in sort order.
    ///
    /// When the field has no numeric index yet, a bounded sort turns the root
    /// into an [`Empty`] iterator while an unbounded sort leaves the root in
    /// place. When the top-k cannot be built, the root is left in place.
    ///
    /// # Safety
    ///
    /// 1. `sctx`, the field trees of `spec`, and field-tree mutations satisfy
    ///    preconditions 1., 2. and 4. of [`Self::optimize`], with `spec` being
    ///    `sctx`'s spec.
    /// 2. `boundary_iter`, when `Some`, was built against `sctx` and has not
    ///    been profiled.
    unsafe fn wrap_in_numeric_top_k(
        &mut self,
        sort_by: &NumericSortBy,
        limit: usize,
        mode: NumericOptimizerMode,
        boundary_iter: Option<CRQEIterator>,
        sctx: NonNull<ffi::RedisSearchCtx>,
        spec: &ffi::IndexSpec,
    ) -> Result<(), OptimizeError> {
        // The top-k takes the root over as its filter child; this stands in
        // for it meanwhile.
        let placeholder = CRQEIterator::from_rust_leaf(Empty);
        let root = std::mem::replace(&mut self.root, placeholder);
        // SAFETY: 1. by 1. 2. by 2.
        match unsafe {
            numeric_top_k(
                sort_by,
                sort_by.range,
                limit,
                mode,
                boundary_iter,
                sctx,
                spec,
                Some(root),
            )
        } {
            Ok(top_k) => {
                self.set_root(top_k);
                Ok(())
            }
            Err((err, child)) => {
                // Restoring the same root leaves the coverage as it was.
                self.root = child.expect("the top-k hands its filter child back");
                Err(err)
            }
        }
    }
}

/// The numeric top-k over `sort_by` restricted to `range` (or
/// `sort_by.implied_bounds`, or the whole field when both are `None`), filtered
/// by `child`.
///
/// An in-memory field with no numeric index yet yields an [`Empty`] iterator
/// (dropping `child`) when `range` or `implied_bounds` requires a value, or
/// returns `child` unchanged for an unbounded walk.
///
/// # Errors
///
/// Returns the [`OptimizeError`] with `child` when the top-k cannot be built.
///
/// # Safety
///
/// 1. `sctx`, the field trees of `spec`, and field-tree mutations satisfy
///    preconditions 1., 2. and 4. of [`QueryIteratorTree::optimize`], with
///    `spec` being `sctx`'s spec.
/// 2. `boundary_iter`, when `Some`, was built against `sctx` and has not been
///    profiled.
#[expect(
    clippy::too_many_arguments,
    reason = "one parameter per optimizer input"
)]
unsafe fn numeric_top_k(
    sort_by: &NumericSortBy,
    range: Option<&NumericFilter>,
    limit: usize,
    mode: NumericOptimizerMode,
    boundary_iter: Option<CRQEIterator>,
    sctx: NonNull<ffi::RedisSearchCtx>,
    spec: &ffi::IndexSpec,
    child: Option<CRQEIterator>,
) -> Result<CRQEIterator, (OptimizeError, Option<CRQEIterator>)> {
    let field = sort_field(spec, sort_by);
    let field_index = field.index;
    let mut filter = if let Some(range) = range {
        *range
    } else if let Some(bounds) = sort_by.implied_bounds {
        NumericFilter {
            field_index,
            min: bounds.min,
            max: bounds.max,
            min_inclusive: bounds.min_inclusive,
            max_inclusive: bounds.max_inclusive,
            ..NumericFilter::default()
        }
    } else {
        NumericFilter {
            field_index,
            min: f64::NEG_INFINITY,
            max: f64::INFINITY,
            min_inclusive: true,
            max_inclusive: true,
            ..NumericFilter::default()
        }
    };
    filter.ascending = sort_by.ascending;
    let field_filter = FieldFilterContext {
        field: FieldMaskOrIndex::Index(field_index),
        predicate: FieldExpirationPredicate::Default,
    };
    let union_filter =
        (!sort_by.unconditional_ranges.is_empty() || boundary_iter.is_some()).then(|| {
            let unconditional: Box<[NumericRangeBound]> = sort_by
                .unconditional_ranges
                .iter()
                .map(|b| NumericRangeBound {
                    min: b.min,
                    max: b.max,
                    min_inclusive: b.min_inclusive,
                    max_inclusive: b.max_inclusive,
                })
                .collect();
            (unconditional, boundary_iter)
        });

    if !spec.diskSpec.is_null() {
        // A disk spec keeps no in-memory doc table, so the scoring stats carry
        // its size.
        let num_docs = spec.stats.scoring.numDocuments;
        // SAFETY: 1. by 1.
        let top_k = unsafe {
            new_disk_numeric_top_k_query_iterator_with_union(
                sctx,
                filter,
                limit,
                num_docs,
                mode,
                child,
                field_filter,
                union_filter,
            )
        };
        return top_k.map_err(|err| match err {
            DiskNumericTopKError::Ranges { message, child } => {
                (OptimizeError::DiskRanges(message), child)
            }
            DiskNumericTopKError::HeapReserve(err) => (OptimizeError::HeapReserve, err.child),
        });
    }

    let requires_value = range.is_some() || sort_by.implied_bounds.is_some();
    let Some(tree) = NonNull::new(field.tree.cast::<NumericRangeTree>()) else {
        // No numeric index for the field, so no document has a value for it. A range
        // lifted out of the query (or implied by a union) matches nothing; otherwise
        // the query alone decides the matches, which all tie on the field, so leave
        // the child iterator unoptimized.
        if !requires_value {
            return Ok(child.unwrap_or_else(|| CRQEIterator::from_rust_leaf(Empty)));
        }
        return Ok(CRQEIterator::from_rust_leaf(Empty));
    };
    // SAFETY:
    // 1. A non-null field tree is a live tree owned by the field, at a
    //    stable address, and outliving the iterator tree (2.).
    // 2. `field.tree` is the owner's own pointer, copied rather than
    //    derived from a reference to the tree.
    // 3. By 4.
    let tree = unsafe { NumericTreeRef::from_raw(tree) };
    let num_docs = spec.docs.size;
    // Only an unbounded walk over the whole field can leave matches without a sort
    // value unvisited.
    let sort_spec = NumericTopKSortSpec {
        sort_asc_map: sort_by.sort_asc_map,
        tie_break_sort_idx: sort_by.tie_break_sort_idx,
        collect_missing: !requires_value,
    };
    // SAFETY: 1. by 1. 2. by 2.
    unsafe {
        new_numeric_top_k_query_iterator_with_sort(
            sctx,
            tree,
            filter,
            limit,
            num_docs,
            mode,
            child,
            field_filter,
            &sort_spec,
            union_filter,
        )
    }
    .map_err(|err| (OptimizeError::HeapReserve, err.child))
}

/// The sort field of `sort_by` in `spec`, looked up again, as the spec's
/// fields may have been reallocated since the query was parsed.
///
/// # Panics
///
/// Panics when the sort field is not a numeric field of `spec`.
fn sort_field<'spec>(
    spec: &'spec ffi::IndexSpec,
    sort_by: &NumericSortBy,
) -> &'spec ffi::FieldSpec {
    // SAFETY: `spec` is valid, and the name is valid for its length.
    let field = unsafe {
        ffi::IndexSpec_GetFieldWithLength(
            spec,
            sort_by.field_name.as_ptr().cast(),
            sort_by.field_name.len(),
        )
    };
    // SAFETY: the lookup returns either null or a pointer into the fields
    // of the valid spec.
    let field = unsafe { field.as_ref() }.expect("the sort field is in the spec");
    // Only a numeric field's tree is a `NumericRangeTree`.
    assert_numeric_field(field);
    field
}

/// Check that the sort field's tree is a [`NumericRangeTree`].
#[track_caller]
fn assert_numeric_field(field: &ffi::FieldSpec) {
    assert!(
        field.types() & ffi::FieldType_INDEXFLD_T_NUMERIC != 0,
        "the sort field is numeric"
    );
}

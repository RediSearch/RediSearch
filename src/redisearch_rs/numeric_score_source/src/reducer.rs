/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Construction dispatch for numeric top-k, keeping this decision logic out of
//! the FFI boundary.

use std::{collections::TryReserveError, num::NonZeroUsize};

use inverted_index::NumericFilter;
use numeric_range_tree::RangeWindow;
use rqe_iterators::{ExpirationChecker, RQEIterator, c2rust::CRQEIterator, utils::TimeoutContext};
use top_k::{ChildReduction, ScoreOrdering, TopKHeap, reduce_child};

use crate::{
    DocValidity, NoTieBreak, NumericOptimizerMode, NumericOrder, NumericRangeBound,
    NumericRangeIndex, NumericScoreSource, NumericTopKIterator, UnscoredLiveDocsFn, assemble,
    range_index::FilteredTree, range_iterator::NumericTreeRef, source::estimate_limit,
};

/// Error of [`new_numeric_top_k`]: the heap's initial, capped reservation
/// failed.
pub struct HeapReserveError {
    /// Why the reservation failed.
    pub error: TryReserveError,
    /// The filter child, handed back untouched.
    pub child: Option<CRQEIterator>,
}

impl std::fmt::Debug for HeapReserveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeapReserveError")
            .field("error", &self.error)
            .field("child", &self.child.is_some())
            .finish()
    }
}

/// Build the numeric top-k iterator for the given query, applying
/// [`reduce_child`] and choosing the unfiltered or filtered construction.
///
/// `num_docs` is the total document count; with the child's selectivity
/// estimate it sizes the initial retry window. `mode` is the strategy the query
/// plan picked. The sort direction is `filter.ascending`. `validity`,
/// `expiration` and `timeout` are the source's [`DocValidity`],
/// [`ExpirationChecker`] and [`TimeoutContext`]. An empty child or `k == 0`
/// returns [`None`]; callers raise a zero `LIMIT` to the default first, as C's
/// `QOptimizer_Parse` does.
///
/// # Errors
///
/// Returns [`HeapReserveError`] when the heap's initial, capped reservation
/// fails; `k` alone does not cause it, as the heap grows towards `k` on demand.
#[expect(clippy::too_many_arguments, reason = "one parameter per query input")]
pub fn new_numeric_top_k<'index, V, E, T>(
    tree: impl Into<NumericTreeRef<'index>>,
    filter: NumericFilter,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    validity: V,
    expiration: E,
    timeout: T,
    child: Option<CRQEIterator>,
) -> Result<Option<NumericTopKIterator<'index, V, E, T>>, HeapReserveError>
where
    V: DocValidity + 'index,
    E: ExpirationChecker + 'index,
    T: TimeoutContext + 'index,
{
    new_numeric_top_k_over(
        FilteredTree::new(tree, filter),
        k,
        num_docs,
        mode,
        validity,
        expiration,
        timeout,
        child,
    )
}

/// What [`new_numeric_top_k_over`] builds: the iterator, [`None`] when the
/// query can yield nothing, or the heap reservation failure.
pub type NumericTopKBuild<'index, V, E, T, R, O = NumericOrder<NoTieBreak>> =
    Result<Option<NumericTopKIterator<'index, V, E, T, CRQEIterator, R, O>>, HeapReserveError>;

/// [`new_numeric_top_k`] over any [`NumericRangeIndex`].
///
/// # Errors
///
/// Returns [`HeapReserveError`] when the heap's initial, capped reservation
/// fails; `k` alone does not cause it, as the heap grows towards `k` on demand.
#[expect(clippy::too_many_arguments, reason = "one parameter per query input")]
pub fn new_numeric_top_k_over<'index, V, E, T, R>(
    index: R,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    validity: V,
    expiration: E,
    timeout: T,
    child: Option<CRQEIterator>,
) -> NumericTopKBuild<'index, V, E, T, R>
where
    V: DocValidity + 'index,
    E: ExpirationChecker + 'index,
    T: TimeoutContext + 'index,
    R: NumericRangeIndex<'index> + 'index,
{
    let ascending = index.filter().ascending;
    new_numeric_top_k_over_with_order(
        index,
        k,
        num_docs,
        mode,
        NumericOrder::<NoTieBreak>::single_key(ascending),
        None,
        None,
        validity,
        expiration,
        timeout,
        child,
    )
}

/// Like [`new_numeric_top_k`], with an explicit [`ScoreOrdering`] (for
/// multi-key tie-breaks and direction-aware doc-id tie-breaking), optional
/// `unscored_live_docs` enumerator to collect matches lacking the sort field
/// when an unbounded walk finishes short of `k`, and optional lifted
/// keyset-union filter.
///
/// # Errors
///
/// Returns [`HeapReserveError`] when the heap's initial, capped reservation
/// fails; `k` alone does not cause it, as the heap grows towards `k` on demand.
#[expect(clippy::too_many_arguments, reason = "one parameter per query input")]
pub fn new_numeric_top_k_with_order<'index, V, E, T, O>(
    tree: impl Into<NumericTreeRef<'index>>,
    filter: NumericFilter,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    order: O,
    unscored_live_docs: Option<UnscoredLiveDocsFn>,
    union_filter: Option<(Box<[NumericRangeBound]>, Option<CRQEIterator>)>,
    validity: V,
    expiration: E,
    timeout: T,
    child: Option<CRQEIterator>,
) -> NumericTopKBuild<'index, V, E, T, FilteredTree<'index>, O>
where
    V: DocValidity + 'index,
    E: ExpirationChecker + 'index,
    T: TimeoutContext + 'index,
    O: ScoreOrdering + 'index,
{
    new_numeric_top_k_over_with_order(
        FilteredTree::new(tree, filter),
        k,
        num_docs,
        mode,
        order,
        unscored_live_docs,
        union_filter,
        validity,
        expiration,
        timeout,
        child,
    )
}

/// Like [`new_numeric_top_k_over`], with an explicit [`ScoreOrdering`],
/// optional `unscored_live_docs` enumerator, and optional lifted keyset-union
/// filter.
///
/// # Errors
///
/// Returns [`HeapReserveError`] when the heap's initial, capped reservation
/// fails; `k` alone does not cause it, as the heap grows towards `k` on demand.
#[expect(clippy::too_many_arguments, reason = "one parameter per query input")]
pub fn new_numeric_top_k_over_with_order<'index, V, E, T, R, O>(
    index: R,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    order: O,
    unscored_live_docs: Option<UnscoredLiveDocsFn>,
    union_filter: Option<(Box<[NumericRangeBound]>, Option<CRQEIterator>)>,
    validity: V,
    expiration: E,
    timeout: T,
    child: Option<CRQEIterator>,
) -> NumericTopKBuild<'index, V, E, T, R, O>
where
    V: DocValidity + 'index,
    E: ExpirationChecker + 'index,
    T: TimeoutContext + 'index,
    R: NumericRangeIndex<'index> + 'index,
    O: ScoreOrdering + 'index,
{
    let Some(k) = NonZeroUsize::new(k) else {
        return Ok(None);
    };
    let heap = match TopKHeap::try_new(k, order) {
        Ok(heap) => heap,
        Err(error) => return Err(HeapReserveError { error, child }),
    };

    let (source, child) = match reduce_child(child) {
        ChildReduction::Empty => return Ok(None),
        ChildReduction::Unfiltered => (NumericScoreSource::unfiltered_over(index), None),
        ChildReduction::Filtered(child) => {
            let child_estimate = child.num_estimated();
            // Size the initial window from the child's selectivity, so the range
            // is wide enough to likely hold `k` matching docs; the source widens
            // it on retry when the child proves more selective than estimated.
            let window = RangeWindow {
                offset: 0,
                limit: estimate_limit(num_docs, child_estimate, k.get()),
            };
            let source = NumericScoreSource::filtered_over(index, window, num_docs);
            (source, Some(child))
        }
    };
    let source = source
        .with_optimizer_mode(mode)
        .with_validity(validity)
        .with_expiration(expiration)
        .with_timeout(timeout);
    let source = match unscored_live_docs {
        Some(live_docs) => source.with_collect_missing(live_docs),
        None => source,
    };
    let source = match union_filter {
        Some((unconditional, boundary)) => source.with_union_filter(unconditional, boundary),
        None => source,
    };
    Ok(Some(assemble(source, child, heap)))
}

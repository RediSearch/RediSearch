/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Numeric-field-backed [`top_k::ScoreSource`] and [`NumericTopKIterator`] for
//! top-k optimizer queries.
//!
//! # Overview
//!
//! This crate provides [`NumericScoreSource`], a concrete [`top_k::ScoreSource`]
//! that drives [`TopKIterator`] using a numeric field's values as scores.

// Force-link the umbrella `redisearch_rs` crate so the `QueryError_*` (and other)
// Rust FFI symbols that `libredisearch_c_bundle.a` calls back into are retained in the
// lib unit-test binary, which links the C archive via the `unittest` feature.
#[cfg(test)]
extern crate redisearch_rs;
// Stub the C symbols (e.g. OpenSSL) that the linked archive references but these
// unit tests never exercise, so the binary links without pulling in those libs.
#[cfg(test)]
redis_mock::mock_or_stub_missing_redis_c_symbols!();

pub mod range_iterator;
pub mod reducer;
pub mod score_batch;
pub mod source;

pub use range_iterator::NumericRangeIterator;
pub use reducer::{HeapReserveError, new_numeric_top_k};
pub use score_batch::NumericScoreBatch;
pub use source::{AllValid, DocValidity, NumericOptimizerMode, NumericScoreSource};

use std::cmp::Ordering;
use std::num::NonZeroUsize;

use redis_reply::MapBuilder;
use rqe_iterators::{
    ExpirationChecker, NoOpChecker, RQEIterator,
    c2rust::CRQEIterator,
    profile_print::{ProfilePrint, ProfilePrintCtx},
    utils::{NoTimeoutChecker, TimeoutContext},
};
use top_k::{
    Ascending, RankOrder, ScoredResult, TopKHeap, TopKIterator, TopKMetrics, TopKMode,
    TopKSourceProfile,
};

/// Numeric `SORTBY` applies the same direction to the numeric value and to
/// the internal document ID used to break ties.
#[derive(Clone, Copy)]
pub enum NumericSortOrder {
    /// Rank lower values and IDs first.
    Asc,
    /// Rank higher values and IDs first.
    Desc,
}

impl NumericSortOrder {
    const fn from_ascending(ascending: bool) -> Self {
        if ascending { Self::Asc } else { Self::Desc }
    }
}

impl RankOrder for NumericSortOrder {
    #[inline]
    fn compare(self, a: ScoredResult, b: ScoredResult) -> Ordering {
        let (first, second) = match self {
            Self::Asc => (a, b),
            Self::Desc => (b, a),
        };
        Ascending.compare(first, second)
    }
}

/// A [`TopKIterator`] parameterised over [`NumericScoreSource`].
///
/// Production code uses [`new_numeric_top_k`] for child reduction and fallible
/// heap allocation.
///
/// `I` is the filter child iterator type, defaulting to the production
/// [`CRQEIterator`]; the iterator implements [`ProfilePrint`] whenever `I` does.
/// An unfiltered iterator carries no child, so `I` is then an unused phantom.
pub type NumericTopKIterator<
    'index,
    V = AllValid,
    E = NoOpChecker,
    T = NoTimeoutChecker,
    I = CRQEIterator,
> = TopKIterator<'index, NumericScoreSource<'index, V, E, T>, I, NumericSortOrder>;

/// Construct an unfiltered [`NumericTopKIterator`] (no filter child).
///
/// Every record is fed through the heap, which retains the top `k` by numeric
/// value: a numeric source has no native top-k, so the heap ([`TopKMode::Batches`]
/// with no child) performs the selection. The sort direction is taken from the
/// `source` (`SORTBY field ASC`/`DESC`).
pub fn new_numeric_top_k_unfiltered<
    'index,
    V: DocValidity + 'index,
    E: ExpirationChecker + 'index,
    T: TimeoutContext + 'index,
>(
    source: NumericScoreSource<'index, V, E, T>,
    k: NonZeroUsize,
) -> NumericTopKIterator<'index, V, E, T> {
    let heap = TopKHeap::new(k, NumericSortOrder::from_ascending(source.ascending()));
    assemble(source, None, heap)
}

/// Construct a filtered [`NumericTopKIterator`] over `child`.
///
/// Uses [`TopKMode::Batches`]: the source's batch is intersected with the
/// child filter, and the heap keeps the top `k` by numeric value. The sort
/// direction is taken from the `source` (`SORTBY field ASC`/`DESC`).
pub fn new_numeric_top_k_filtered<'index, V, E, T, C>(
    source: NumericScoreSource<'index, V, E, T>,
    child: C,
    k: NonZeroUsize,
) -> NumericTopKIterator<'index, V, E, T, C>
where
    V: DocValidity + 'index,
    E: ExpirationChecker + 'index,
    T: TimeoutContext + 'index,
    C: RQEIterator<'index> + 'index,
{
    let heap = TopKHeap::new(k, NumericSortOrder::from_ascending(source.ascending()));
    assemble(source, Some(child), heap)
}

/// Wrap `source` and `child` around a `heap` of capacity `k`.
///
/// Without a child every record read reaches the heap, so the source's window
/// is narrowed to the best-scored ranges covering `k` documents
/// ([`narrow_window_to_top_k`](NumericScoreSource::narrow_window_to_top_k)).
pub(crate) fn assemble<'index, V, E, T, C>(
    mut source: NumericScoreSource<'index, V, E, T>,
    child: Option<C>,
    heap: TopKHeap<'index, NumericSortOrder>,
) -> NumericTopKIterator<'index, V, E, T, C>
where
    V: DocValidity + 'index,
    E: ExpirationChecker + 'index,
    T: TimeoutContext + 'index,
    C: RQEIterator<'index> + 'index,
{
    if child.is_none() {
        source.narrow_window_to_top_k(heap.capacity().get());
    }
    TopKIterator::from_heap(source, child, heap, TopKMode::Batches)
}

impl<V: DocValidity, E: ExpirationChecker, T: TimeoutContext> TopKSourceProfile
    for NumericScoreSource<'_, V, E, T>
{
    /// Render the numeric optimizer's profile entry: an `OPTIMIZER` header, the
    /// [`NumericOptimizerMode`] the query plan picked, and the child subtree.
    ///
    /// `mode` and `metrics` are unused: the reported strategy is fixed by the plan
    /// and carried on the source, and the entry exposes no runtime counters. The
    /// key set is a stable part of the `FT.PROFILE` reply, so adding one is an API
    /// change rather than a detail of this impl.
    fn print_profile(
        &self,
        _mode: TopKMode,
        _metrics: &TopKMetrics,
        map: &mut MapBuilder<'_>,
        ctx: &mut ProfilePrintCtx<'_>,
        child: Option<&dyn ProfilePrint>,
    ) {
        map.kv_simple_string(c"Type", c"OPTIMIZER");
        ctx.print_optional_counters(map);
        map.kv_simple_string(c"Optimizer mode", self.optimizer_mode().profile_name());

        if let Some(child) = child {
            let mut child_map = map.kv_map(c"Child iterator");
            let mut child_ctx = ctx.child_ctx();
            child.print_profile(&mut child_map, &mut child_ctx);
        }
    }
}

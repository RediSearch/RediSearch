/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Mock implementations of [`ScoreBatch`] and [`ScoreSource`] for use in unit
//! tests and benchmarks.
//!
//! Gated behind the `test-utils` feature.

use std::collections::{HashMap, HashSet};

use index_result::RSIndexResult;
use rqe_core::DocId;
use rqe_iterators::RQEIteratorError;

use crate::{
    ScoredResult,
    traits::{BatchStrategy, ScoreBatch, ScoreSource},
};

/// A [`ScoreBatch`] backed by a pre-sorted `Vec<(DocId, f64)>`.
///
/// Doc IDs must be strictly increasing; this is validated in debug builds.
pub struct MockScoreBatch {
    items: Vec<(DocId, f64)>,
    pos: usize,
}

impl MockScoreBatch {
    /// Creates a batch from a vector of `(doc_id, score)` pairs.
    ///
    /// The pairs must be sorted by `doc_id` in strictly ascending order (asserted in debug builds).
    pub fn new(items: Vec<(DocId, f64)>) -> Self {
        debug_assert!(
            items.windows(2).all(|w| w[0].0 < w[1].0),
            "MockScoreBatch: doc IDs must be strictly increasing"
        );
        Self { items, pos: 0 }
    }
}

impl ScoreBatch for MockScoreBatch {
    fn next(&mut self) -> Result<Option<(DocId, f64)>, RQEIteratorError> {
        let item = self.items.get(self.pos).copied();
        if item.is_some() {
            self.pos += 1;
        }
        Ok(item)
    }

    fn skip_to(&mut self, target: DocId) -> Result<Option<(DocId, f64)>, RQEIteratorError> {
        self.pos += self.items[self.pos..].partition_point(|(id, _)| *id < target);
        self.next()
    }
}

/// A [`ScoreSource`] backed by fixed data for use in tests and benchmarks.
///
/// # Usage
///
/// ```rust
/// # use top_k::mock::MockScoreSource;
/// # use top_k::traits::BatchStrategy;
/// let source = MockScoreSource::new(
///     // Two batches: each is a Vec<(doc_id, score)>
///     vec![
///         vec![(1, 0.5), (3, 0.8)],
///         vec![(5, 0.2), (7, 0.9)],
///     ],
///     // Per-doc scores for adhoc-BF lookup
///     vec![(1, 0.5), (3, 0.8), (5, 0.2), (7, 0.9)],
///     // Batch strategy: always Continue
///     |_, _| BatchStrategy::Continue,
/// );
/// ```
pub struct MockScoreSource {
    batches: Vec<Vec<(DocId, f64)>>,
    batch_pos: usize,
    scores: HashMap<DocId, f64>,
    batch_strategy: Box<dyn FnMut(usize, usize) -> BatchStrategy>,
    accept_candidate: Box<dyn FnMut(DocId, f64) -> Result<bool, RQEIteratorError>>,
    num_estimated: usize,
    /// Exact scores applied by [`ScoreSource::rerank`]. `None` disables
    /// reranking (the default); `Some` map rescores any retained doc it
    /// contains and leaves the rest untouched.
    rerank_scores: Option<HashMap<DocId, f64>>,
    /// Doc ids reported expired by [`ScoreSource::is_expired`]. Empty by default.
    expired: HashSet<DocId>,
    /// Number of [`ScoreSource::check_timeout`] calls after which it starts
    /// reporting a fired deadline. `None` (default) never times out.
    timeout_after_n_checks: Option<usize>,
    /// One-shot deadline: fire on exactly this [`ScoreSource::check_timeout`]
    /// call (1-based), then resume returning `Ok`. `None` (default) disables it.
    timeout_once_at: Option<usize>,
    /// Count of [`ScoreSource::check_timeout`] calls so far.
    n_timeout_checks: usize,
    /// Number of [`ScoreSource::check_memory`] and [`ScoreSource::check_memory_now`]
    /// calls after which they start reporting a memory stop. `None` (default)
    /// never stops.
    memory_stop_after_n_checks: Option<usize>,
    /// True when every supplied batch has already passed the filter.
    filtered_batches: bool,
    /// Count of memory checks so far.
    n_memory_checks: usize,
    /// Returned by [`ScoreSource::yields_child_record`]. `true` by default.
    yields_child_record: bool,
    /// Returned by [`ScoreSource::can_collect_after_lock_release`]. `false` by
    /// default, the answer that is always safe.
    can_collect_after_lock_release: bool,
}

impl MockScoreSource {
    /// Creates a new `MockScoreSource`.
    ///
    /// - `batches` — sequence of batches; each inner `Vec` is one [`MockScoreBatch`].
    /// - `scores`  — per-document scores returned by [`lookup_score`].
    /// - `batch_strategy` — function called after each batch (Batches mode only).
    ///
    /// `num_estimated` defaults to the total number of entries across all batches.
    ///
    /// [`lookup_score`]: ScoreSource::lookup_score
    pub fn new(
        batches: Vec<Vec<(DocId, f64)>>,
        scores: Vec<(DocId, f64)>,
        batch_strategy: impl FnMut(usize, usize) -> BatchStrategy + 'static,
    ) -> Self {
        // Adhoc mode serves results from `scores` rather than from batches, so
        // the bound has to cover both — the real source's estimate
        // (`k.min(index_size())`) is mode-independent for the same reason, and an
        // estimate below what the iterator goes on to yield is not a bound.
        let num_estimated = batches
            .iter()
            .map(Vec::len)
            .sum::<usize>()
            .max(scores.len());
        Self {
            batches,
            batch_pos: 0,
            scores: scores.into_iter().collect(),
            batch_strategy: Box::new(batch_strategy),
            accept_candidate: Box::new(|_, _| Ok(true)),
            num_estimated,
            rerank_scores: None,
            expired: HashSet::new(),
            timeout_after_n_checks: None,
            timeout_once_at: None,
            n_timeout_checks: 0,
            memory_stop_after_n_checks: None,
            filtered_batches: false,
            n_memory_checks: 0,
            yields_child_record: true,
            can_collect_after_lock_release: false,
        }
    }

    /// Override the `num_estimated` value.
    pub fn with_num_estimated(mut self, n: usize) -> Self {
        self.num_estimated = n;
        self
    }

    /// Enable reranking with the given exact scores. After an adhoc scan, each
    /// retained doc present in `scores` is rescored to that value; docs absent
    /// from the map keep their adhoc score, mirroring the disk path's handling
    /// of labels with no exact distance.
    pub fn with_rerank(mut self, scores: Vec<(DocId, f64)>) -> Self {
        self.rerank_scores = Some(scores.into_iter().collect());
        self
    }

    /// Report the given doc ids as expired from [`ScoreSource::is_expired`].
    pub fn with_expired(mut self, docs: impl IntoIterator<Item = DocId>) -> Self {
        self.expired = docs.into_iter().collect();
        self
    }

    /// Override [`ScoreSource::accept_candidate`].
    pub fn with_candidate_filter(
        mut self,
        accept: impl FnMut(DocId, f64) -> Result<bool, RQEIteratorError> + 'static,
    ) -> Self {
        self.accept_candidate = Box::new(accept);
        self
    }

    /// Build every yielded result from the source, as a numeric `SORTBY` does,
    /// instead of handing back the child's record (see
    /// [`ScoreSource::yields_child_record`]).
    pub fn without_child_records(mut self) -> Self {
        self.yields_child_record = false;
        self
    }

    /// Report that collection survives a lock release, as a source holding no
    /// reshapeable index state does (see
    /// [`ScoreSource::can_collect_after_lock_release`]).
    pub fn collectable_after_lock_release(mut self) -> Self {
        self.can_collect_after_lock_release = true;
        self
    }

    /// Make [`ScoreSource::check_timeout`] report a fired deadline from its
    /// `n`-th call onward (1-based).
    pub fn with_timeout_after(mut self, n: usize) -> Self {
        self.timeout_after_n_checks = Some(n);
        self
    }

    /// Make [`ScoreSource::check_timeout`] report a fired deadline on exactly
    /// its `n`-th call (1-based) and `Ok` on every other call, so a timed-out
    /// scan can be followed by a clean retry.
    pub fn with_timeout_once_at(mut self, n: usize) -> Self {
        self.timeout_once_at = Some(n);
        self
    }

    /// Supply batches that already satisfy the complete child filter.
    pub fn with_filtered_batches(mut self) -> Self {
        self.filtered_batches = true;
        self
    }

    /// Make [`ScoreSource::check_memory`] and [`ScoreSource::check_memory_now`]
    /// report a memory stop from their `n`-th call onward (1-based), counted
    /// together.
    pub fn with_memory_stop_after(mut self, n: usize) -> Self {
        self.memory_stop_after_n_checks = Some(n);
        self
    }
}

/// Renders the child subtree it is handed, so tests can check what a
/// [`TopKIterator`](crate::TopKIterator) passes down to its source.
impl crate::TopKSourceProfile for MockScoreSource {
    fn print_profile(
        &self,
        _mode: crate::TopKMode,
        _metrics: &crate::TopKMetrics,
        map: &mut redis_reply::MapBuilder<'_>,
        ctx: &mut rqe_iterators::profile_print::ProfilePrintCtx<'_>,
        child: Option<&dyn rqe_iterators::profile_print::ProfilePrint>,
    ) {
        map.kv_simple_string(c"Type", c"MOCK SCORE SOURCE");
        if let Some(child) = child {
            let mut child_map = map.kv_map(c"Child iterator");
            let mut child_ctx = ctx.child_ctx();
            child.print_profile(&mut child_map, &mut child_ctx);
        }
    }
}

impl ScoreSource for MockScoreSource {
    type Batch = MockScoreBatch;

    fn batch_is_filtered(&self) -> bool {
        self.filtered_batches
    }

    fn next_batch(&mut self) -> Result<Option<Self::Batch>, RQEIteratorError> {
        let batch = self
            .batches
            .get(self.batch_pos)
            .cloned()
            .map(MockScoreBatch::new);
        if batch.is_some() {
            self.batch_pos += 1;
        }
        Ok(batch)
    }

    fn lookup_score(&mut self, doc_id: DocId) -> Option<f64> {
        self.scores.get(&doc_id).copied()
    }

    fn accept_candidate(&mut self, doc_id: DocId, score: f64) -> Result<bool, RQEIteratorError> {
        (self.accept_candidate)(doc_id, score)
    }

    fn is_expired(&self, result: &RSIndexResult) -> bool {
        self.expired.contains(&result.doc_id)
    }

    fn num_estimated(&self) -> usize {
        self.num_estimated
    }

    fn rewind(&mut self) {
        self.batch_pos = 0;
    }

    fn build_result<'r>(&self, doc_id: DocId, _score: f64) -> RSIndexResult<'r>
    where
        Self: 'r,
    {
        RSIndexResult::build_virt().doc_id(doc_id).build()
    }

    fn attach_yielded_score<'r>(&self, _result: &mut RSIndexResult<'r>, _score: f64)
    where
        Self: 'r,
    {
    }

    fn batch_strategy(&mut self, heap_count: usize, k: usize) -> BatchStrategy {
        (self.batch_strategy)(heap_count, k)
    }

    fn check_timeout(&mut self) -> Result<(), RQEIteratorError> {
        self.n_timeout_checks += 1;
        if self
            .timeout_after_n_checks
            .is_some_and(|n| self.n_timeout_checks >= n)
            || self
                .timeout_once_at
                .is_some_and(|n| self.n_timeout_checks == n)
        {
            return Err(RQEIteratorError::Stopped);
        }
        Ok(())
    }

    fn check_memory(&mut self) -> Result<(), RQEIteratorError> {
        self.n_memory_checks += 1;
        if self
            .memory_stop_after_n_checks
            .is_some_and(|n| self.n_memory_checks >= n)
        {
            return Err(RQEIteratorError::Stopped);
        }
        Ok(())
    }

    fn check_memory_now(&mut self) -> Result<(), RQEIteratorError> {
        self.check_memory()
    }

    fn should_rerank(&self) -> bool {
        self.rerank_scores.is_some()
    }

    fn rerank(&mut self, results: &mut [ScoredResult]) {
        let Some(scores) = &self.rerank_scores else {
            return;
        };
        for result in results.iter_mut() {
            if let Some(&exact) = scores.get(&result.doc_id) {
                result.score = exact;
            }
        }
    }

    fn iterator_type(&self) -> rqe_iterator_type::IteratorType {
        rqe_iterator_type::IteratorType::Mock
    }

    fn yields_child_record(&self) -> bool {
        self.yields_child_record
    }

    fn can_collect_after_lock_release(&self) -> bool {
        self.can_collect_after_lock_release
    }

    fn release_index_handles(&mut self) {
        // In-memory batches and scores only; nothing borrows from an index.
    }
}

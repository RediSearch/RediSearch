/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Integration tests for [`TopKIterator`].

use std::num::NonZeroUsize;

use rqe_core::{DocId, FieldMask, RS_FIELDMASK_ALL};

use index_result::{RSIndexResult, RSOffsetSlice, RSQueryTerm, RSTermRecord};
use index_spec::IndexSpecReadGuard;
use rqe_iterator_type::IteratorType;
use rqe_iterators::{
    IdList, RQEIterator, RQEIteratorError, RQESuspendedIterator, ResumeOutcome, SkipToOutcome,
    TypeErasedRQEIterator, c2rust::CRQEIterator, interop::ProfileChildren, union::Union,
};
use rqe_iterators_test_utils::{ContractChecker, ResumeOutcomeExt, revalidate_via_resume};
use top_k::Ascending;
use top_k::{
    BatchStrategy, ScoreBatch, ScoreSource, TopKIterator, TopKMode, mock::MockScoreBatch,
    mock::MockScoreSource,
};

// ── Error path stubs ─────────────────────────────────────────────────────────────

struct InterruptibleBatch {
    inner: MockScoreBatch,
    remaining: Option<usize>,
}

impl ScoreBatch for InterruptibleBatch {
    fn next(&mut self) -> Result<Option<(DocId, f64)>, RQEIteratorError> {
        if let Some(remaining) = &mut self.remaining {
            if *remaining == 0 {
                return Err(RQEIteratorError::Stopped);
            }
            *remaining -= 1;
        }
        self.inner.next()
    }

    fn skip_to(&mut self, target: DocId) -> Result<Option<(DocId, f64)>, RQEIteratorError> {
        while let Some(pair) = self.next()? {
            if pair.0 >= target {
                return Ok(Some(pair));
            }
        }
        Ok(None)
    }
}

/// [`ScoreSource`] that serves one batch and then fails, so a collection abort
/// leaves entries already in the heap.
#[derive(Default)]
struct PartialThenTimingOutSource {
    batches_served: usize,
    batch_error_after: Option<usize>,
}

impl_leaf_source_profile!(PartialThenTimingOutSource);

impl ScoreSource for PartialThenTimingOutSource {
    fn release_index_handles(&mut self) {
        // Only a call counter; its batches are built in memory.
    }

    fn can_collect_after_lock_release(&self) -> bool {
        // Never crosses a lock release in these tests; `false` is the safe answer.
        false
    }

    type Batch = InterruptibleBatch;

    fn next_batch(&mut self) -> Result<Option<Self::Batch>, RQEIteratorError> {
        if self.batches_served == 0 {
            self.batches_served += 1;
            return Ok(Some(InterruptibleBatch {
                inner: MockScoreBatch::new(vec![(1, 0.5), (2, 0.25)]),
                remaining: self.batch_error_after,
            }));
        }
        Err(RQEIteratorError::Stopped)
    }

    fn lookup_score(&mut self, _: DocId) -> Option<f64> {
        None
    }

    fn num_estimated(&self) -> usize {
        2
    }

    fn rewind(&mut self) {
        self.batches_served = 0;
    }

    fn build_result<'r>(&self, doc_id: DocId, _: f64) -> RSIndexResult<'r>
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

    fn yields_child_record(&self) -> bool {
        true
    }

    fn batch_strategy(&mut self, _: usize, _: usize) -> BatchStrategy {
        BatchStrategy::Continue
    }

    fn check_timeout(&mut self) -> Result<(), RQEIteratorError> {
        Ok(())
    }

    fn iterator_type(&self) -> rqe_iterator_type::IteratorType {
        rqe_iterator_type::IteratorType::Mock
    }
}

/// [`ScoreSource`] whose [`ScoreSource::next_batch`] unconditionally returns [`RQEIteratorError::Stopped`],
/// counting how many times it was driven.
///
/// Used to verify that timeout errors propagate correctly through [`TopKIterator`],
/// and that a scan the iterator abandons is not silently restarted.
#[derive(Default)]
struct TimingOutSource {
    next_batch_calls: usize,
}

impl_leaf_source_profile!(TimingOutSource);

impl ScoreSource for TimingOutSource {
    fn release_index_handles(&mut self) {
        // Only a call counter; its batches are built in memory.
    }

    fn can_collect_after_lock_release(&self) -> bool {
        // Never crosses a lock release in these tests; `false` is the safe answer.
        false
    }

    type Batch = MockScoreBatch;

    fn next_batch(&mut self) -> Result<Option<Self::Batch>, RQEIteratorError> {
        self.next_batch_calls += 1;
        Err(RQEIteratorError::Stopped)
    }

    fn lookup_score(&mut self, _: DocId) -> Option<f64> {
        None
    }

    fn num_estimated(&self) -> usize {
        0
    }

    fn rewind(&mut self) {}

    fn build_result<'r>(&self, doc_id: DocId, _: f64) -> RSIndexResult<'r>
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

    fn yields_child_record(&self) -> bool {
        true
    }

    fn batch_strategy(&mut self, _: usize, _: usize) -> BatchStrategy {
        BatchStrategy::Continue
    }

    fn check_timeout(&mut self) -> Result<(), RQEIteratorError> {
        Ok(())
    }

    fn iterator_type(&self) -> rqe_iterator_type::IteratorType {
        rqe_iterator_type::IteratorType::Mock
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Ascending comparator: lower score is better (e.g. vector distance).
fn make_child<'a>(ids: Vec<DocId>) -> TypeErasedRQEIterator<'a> {
    TypeErasedRQEIterator::new(Box::new(IdList::<true>::new(ids)))
}

/// A child result carrying the scoring inputs a text match contributes —
/// frequency and field mask — set to values [`RSIndexResult::build_metric`]
/// never produces, so [`drain_scoring_fields`] can tell the two records apart.
fn scoring_child_result<'a>() -> RSIndexResult<'a> {
    RSIndexResult::build_virt()
        .frequency(7)
        .field_mask(0xABC)
        .build()
}

/// Read `it` to EOF, keeping the fields that tell a propagated child record
/// apart from a metric-only one.
fn drain_scoring_fields<'a>(it: &mut impl RQEIterator<'a>) -> Vec<(DocId, u32, FieldMask)> {
    let mut emitted = Vec::new();
    while let Some(r) = it.read().unwrap() {
        emitted.push((r.doc_id, r.freq, r.field_mask));
    }
    emitted
}

/// Child yielding, for each id of an [`IdList`], a term record owning its query
/// term, as an inverted index reader does.
struct TermLeaf<'index> {
    ids: IdList<'index, true>,
    result: RSIndexResult<'index>,
    abort_on_resume: bool,
}

impl TermLeaf<'_> {
    const OFFSETS: &'static [u8] = &[1, 2, 3];

    fn new(ids: Vec<DocId>, term: &str) -> Self {
        Self {
            ids: IdList::new(ids),
            result: RSIndexResult::build_term()
                .borrowed_record(
                    Some(RSQueryTerm::new(term, 1, 0)),
                    RSOffsetSlice::from_slice(Self::OFFSETS),
                )
                .build(),
            abort_on_resume: false,
        }
    }

    /// Make [`resume`](RQESuspendedIterator::resume) report [`ResumeOutcome::Aborted`], as a
    /// leaf whose index changed under it does.
    fn aborting_on_resume(mut self) -> Self {
        self.abort_on_resume = true;
        self
    }
}

impl rqe_iterators::profile_print::ProfilePrint for TermLeaf<'_> {
    fn print_profile(
        &self,
        map: &mut redis_reply::MapBuilder<'_>,
        ctx: &mut rqe_iterators::profile_print::ProfilePrintCtx<'_>,
    ) {
        ctx.print_leaf(c"TERM_LEAF", map);
    }
}

impl<'index> RQEIterator<'index> for TermLeaf<'index> {
    type Suspended = Self;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        // Nothing to weaken: the record's offsets borrow `'static` data.
        self
    }

    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        self.ids.current()?;
        Some(&mut self.result)
    }

    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        let Some(r) = self.ids.read()? else {
            return Ok(None);
        };
        self.result.doc_id = r.doc_id;
        Ok(Some(&mut self.result))
    }

    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        let Some(outcome) = self.ids.skip_to(doc_id)? else {
            return Ok(None);
        };
        let (found, doc_id) = match outcome {
            SkipToOutcome::Found(r) => (true, r.doc_id),
            SkipToOutcome::NotFound(r) => (false, r.doc_id),
        };
        self.result.doc_id = doc_id;
        Ok(Some(if found {
            SkipToOutcome::Found(&mut self.result)
        } else {
            SkipToOutcome::NotFound(&mut self.result)
        }))
    }

    fn rewind(&mut self) {
        self.ids.rewind();
    }

    fn num_estimated(&self) -> usize {
        self.ids.num_estimated()
    }

    fn last_doc_id(&self) -> DocId {
        self.ids.last_doc_id()
    }

    fn at_eof(&self) -> bool {
        self.ids.at_eof()
    }

    fn type_(&self) -> IteratorType {
        IteratorType::Mock
    }

    fn intersection_sort_weight(&self, _: bool) -> f64 {
        1.0
    }
}

impl<'query> RQESuspendedIterator<'query> for TermLeaf<'query> {
    type Resumed<'index>
        = TermLeaf<'index>
    where
        'query: 'index;

    fn resume<'index>(
        self: Box<Self>,
        _guard: &IndexSpecReadGuard<'index>,
    ) -> Result<ResumeOutcome<Box<Self::Resumed<'index>>>, RQEIteratorError>
    where
        'query: 'index,
    {
        if self.abort_on_resume {
            // Consumed and dropped, as an aborted resume must be.
            return Ok(ResumeOutcome::Aborted);
        }
        // SAFETY: the record borrows only `'static` data and a shared term, so
        // shortening `'query` to `'index` is sound; the allocation is reused.
        let resumed = unsafe { Box::from_raw(Box::into_raw(self).cast::<TermLeaf<'index>>()) };
        Ok(ResumeOutcome::Ok(resumed))
    }

    fn last_doc_id(&self) -> DocId {
        RQEIterator::last_doc_id(self)
    }

    fn num_estimated(&self) -> usize {
        RQEIterator::num_estimated(self)
    }
}

/// Build an [`IdList`] from `ids` and wrap it in a [`CRQEIterator`] so the
/// typed-child `TopKIterator` variant (which supports [`ProfileChildren`]) can
/// be exercised in tests.
fn make_crqe_child(ids: Vec<DocId>) -> CRQEIterator {
    CRQEIterator::from_rust_leaf(IdList::<true>::new(ids))
}

// ── State machine ─────────────────────────────────────────────────────────────

#[test]
fn candidate_rejection_uses_the_score_in_every_collection_mode() {
    for (name, mode, ids) in [
        ("filtered", TopKMode::Batches, Some(vec![1, 2, 3])),
        ("unfiltered", TopKMode::Batches, None),
        ("adhoc", TopKMode::AdhocBF, Some(vec![1, 2, 3])),
        ("direct", TopKMode::Unfiltered, None),
    ] {
        let scores = vec![(1, 1.0), (2, 2.0), (3, 3.0)];
        let source =
            MockScoreSource::new(vec![scores.clone()], scores, |_, _| BatchStrategy::Continue)
                .with_candidate_filter(|_, score| Ok(score > 1.0));
        let mut it = TopKIterator::new_with_mode(
            source,
            ids.map(IdList::<true>::new),
            NonZeroUsize::new(3).unwrap(),
            Ascending,
            mode,
        );
        let mut ids = Vec::new();
        while let Some(result) = it.read().unwrap() {
            ids.push(result.doc_id);
        }
        assert_eq!(ids, vec![2, 3], "{name}");
    }
}

#[test]
fn candidate_errors_propagate_with_a_child_and_in_direct_mode() {
    for (mode, child) in [
        (TopKMode::Batches, Some(IdList::<true>::new(vec![1]))),
        (TopKMode::AdhocBF, Some(IdList::<true>::new(vec![1]))),
        (TopKMode::Unfiltered, None),
    ] {
        let source = MockScoreSource::new(vec![vec![(1, 1.0)]], vec![(1, 1.0)], |_, _| {
            BatchStrategy::Continue
        })
        .with_candidate_filter(|_, _| Err(RQEIteratorError::Stopped));
        let mut it = TopKIterator::new_with_mode(
            source,
            child,
            NonZeroUsize::new(1).unwrap(),
            Ascending,
            mode,
        );
        assert!(
            matches!(it.read(), Err(RQEIteratorError::Stopped)),
            "{mode:?}"
        );
    }
}

#[test]
fn read_triggers_collection_on_first_call() {
    let source = MockScoreSource::new(vec![vec![(1, 1.0), (2, 2.0)]], vec![], |_, _| {
        BatchStrategy::Continue
    });
    let mut it = ContractChecker::new_unordered(TopKIterator::new_unfiltered(
        source,
        NonZeroUsize::new(5).unwrap(),
        Ascending,
    ));

    assert!(!it.at_eof());
    let result = it.read().unwrap().expect("should have a result");
    assert_eq!(result.doc_id, 1);
}

#[test]
fn rewind_resets_to_not_started() {
    let source = MockScoreSource::new(vec![vec![(1, 1.0), (2, 2.0)]], vec![], |_, _| {
        BatchStrategy::Continue
    });
    let mut it = ContractChecker::new_unordered(TopKIterator::new_unfiltered(
        source,
        NonZeroUsize::new(5).unwrap(),
        Ascending,
    ));
    it.read().unwrap();
    it.read().unwrap();
    let eof = it.read().unwrap();

    assert!(eof.is_none());
    assert!(it.at_eof());
    it.rewind();
    assert!(!it.at_eof());

    let result = it
        .read()
        .unwrap()
        .expect("should have a result after rewind");
    assert_eq!(result.doc_id, 1);
}

#[test]
fn eof_set_after_results_exhausted() {
    let source = MockScoreSource::new(vec![vec![(1, 1.0)]], vec![], |_, _| BatchStrategy::Continue);
    let mut it = ContractChecker::new_unordered(TopKIterator::new_unfiltered(
        source,
        NonZeroUsize::new(5).unwrap(),
        Ascending,
    ));
    it.read().unwrap();
    let eof = it.read().unwrap();
    assert!(eof.is_none());
    assert!(it.at_eof());
}

/// Both yield paths must report exhaustion the same way: `current()` is the
/// negation of `at_eof()`, so the read that finds nothing has to drop the record
/// it was holding rather than leave a consumed document visible.
#[test]
fn filtered_path_clears_current_once_exhausted() {
    let source = MockScoreSource::new(vec![vec![(1, 1.0), (2, 2.0)]], vec![], |_, _| {
        BatchStrategy::Continue
    });
    let mut it = TopKIterator::new(
        source,
        make_child(vec![1, 2]),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    );

    assert!(it.read().unwrap().is_some());
    assert!(it.read().unwrap().is_some());
    assert!(it.read().unwrap().is_none(), "two documents, then EOF");

    assert!(it.at_eof());
    assert!(
        it.current().is_none(),
        "the filtered path must not leave the last yielded record current",
    );
}

#[test]
fn last_doc_id_starts_at_zero_tracks_reads_and_resets_on_rewind() {
    let source = MockScoreSource::new(vec![vec![(1, 1.0), (2, 2.0)]], vec![], |_, _| {
        BatchStrategy::Continue
    });
    let mut it = ContractChecker::new_unordered(TopKIterator::new_unfiltered(
        source,
        NonZeroUsize::new(5).unwrap(),
        Ascending,
    ));

    assert_eq!(it.last_doc_id(), 0);

    it.read().unwrap();
    assert_eq!(it.last_doc_id(), 1);
    it.read().unwrap();
    assert_eq!(it.last_doc_id(), 2);

    it.rewind();
    assert_eq!(it.last_doc_id(), 0);
}

#[test]
fn num_estimated_capped_at_k() {
    let source = MockScoreSource::new(vec![vec![(1, 1.0), (2, 2.0), (3, 3.0)]], vec![], |_, _| {
        BatchStrategy::Continue
    })
    .with_num_estimated(100);
    let it = ContractChecker::new_unordered(TopKIterator::new_unfiltered(
        source,
        NonZeroUsize::new(3).unwrap(),
        Ascending,
    ));

    assert_eq!(it.num_estimated(), 3);
}

/// A filtered query yields the intersection, so a selective child bounds the
/// estimate even when `k` and the source estimate are both far larger.
#[test]
fn num_estimated_capped_by_child() {
    let source = MockScoreSource::new(vec![vec![(1, 1.0), (2, 2.0), (3, 3.0)]], vec![], |_, _| {
        BatchStrategy::Continue
    })
    .with_num_estimated(100);
    let it = TopKIterator::new(
        source,
        make_child(vec![2]),
        NonZeroUsize::new(100).unwrap(),
        Ascending,
    );

    assert_eq!(it.num_estimated(), 1);
}

// ── Unfiltered path ───────────────────────────────────────────────────────────

#[test]
fn unfiltered_yields_batch_in_source_order() {
    // Scores are descending (0.9 → 0.5 → 0.1) while doc IDs are ascending.
    // If the iterator re-sorted by score it would yield [3, 2, 1]; source order gives [1, 2, 3].
    let source = MockScoreSource::new(vec![vec![(1, 0.9), (2, 0.5), (3, 0.1)]], vec![], |_, _| {
        BatchStrategy::Continue
    });
    let mut it = ContractChecker::new_unordered(TopKIterator::new_unfiltered(
        source,
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));
    let ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(ids, vec![1, 2, 3]);
}

#[test]
fn unfiltered_empty_source_is_immediate_eof() {
    let source = MockScoreSource::new(vec![], vec![], |_, _| BatchStrategy::Continue);
    let mut it = ContractChecker::new_unordered(TopKIterator::new_unfiltered(
        source,
        NonZeroUsize::new(5).unwrap(),
        Ascending,
    ));
    assert!(it.read().unwrap().is_none());
    assert!(it.at_eof());
}

// ── Timeout ─────────────────────────────────────────────────────────────────

#[test]
fn direct_batch_retries_the_unserved_hit() {
    let source = MockScoreSource::new(vec![vec![(1, 0.5), (2, 0.9)]], vec![], |_, _| {
        BatchStrategy::Continue
    })
    .with_timeout_once_at(1);
    let mut it = TopKIterator::new_unfiltered(source, NonZeroUsize::new(2).unwrap(), Ascending);
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
    assert_eq!(it.read().unwrap().map(|r| r.doc_id), Some(1));
    assert_eq!(it.read().unwrap().map(|r| r.doc_id), Some(2));
    assert!(it.read().unwrap().is_none());
}

#[test]
fn interrupted_yield_keeps_the_captured_term_and_offsets() {
    // One batch boundary and the first yield succeed before the deadline.
    let source = MockScoreSource::new(vec![vec![(1, 0.5), (2, 0.9)]], vec![], |_, _| {
        BatchStrategy::Stop
    })
    .with_timeout_once_at(3);
    let mut it = TopKIterator::new(
        source,
        TypeErasedRQEIterator::new(Box::new(TermLeaf::new(vec![1, 2], "foo"))),
        NonZeroUsize::new(2).unwrap(),
        Ascending,
    );
    assert_eq!(it.read().unwrap().map(|r| r.doc_id), Some(1));
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
    let second = it.read().unwrap().unwrap();
    assert_eq!(second.doc_id, 2);
    let record = second.as_term().unwrap();
    assert_eq!(
        record.query_term().and_then(RSQueryTerm::as_bytes),
        Some(b"foo".as_slice())
    );
    assert_eq!(record.offsets(), TermLeaf::OFFSETS);
    assert!(it.read().unwrap().is_none());
}

#[test]
fn unfiltered_timeout_propagated() {
    let mut it = ContractChecker::new_unordered(TopKIterator::new_unfiltered(
        TimingOutSource::default(),
        NonZeroUsize::new(5).unwrap(),
        Ascending,
    ));
    assert!(matches!(
        it.read().unwrap_err(),
        rqe_iterators::RQEIteratorError::Stopped
    ));
}

/// Collection work must stay bounded across repeated reads of an iterator whose
/// collection keeps failing. A caller that reads again after a timeout — an
/// `FT.CURSOR READ`, which arrives with a fresh deadline — otherwise drives a
/// full scan every time and the query never terminates.
#[test]
fn failed_collection_is_not_restarted_on_every_read() {
    const READS: usize = 5;

    let mut it = TopKIterator::new_unfiltered(
        TimingOutSource::default(),
        NonZeroUsize::new(5).unwrap(),
        Ascending,
    );
    for _ in 0..READS {
        // Reporting the timeout again, or EOF, is fine; re-scanning is not.
        let _ = it.read();
    }

    assert_eq!(
        it.source().next_batch_calls,
        1,
        "each read restarted collection, so retrying is unbounded work"
    );
}

/// What an aborted scan already collected is still served: under `ON_TIMEOUT
/// RETURN` those rows are the partial answer the caller asked for, and serving
/// them is what carries the iterator to EOF.
#[test]
fn failed_collection_yields_what_it_collected() {
    let mut it = TopKIterator::new_with_mode(
        PartialThenTimingOutSource::default(),
        None::<TypeErasedRQEIterator<'_>>,
        NonZeroUsize::new(5).unwrap(),
        Ascending,
        TopKMode::Batches,
    );

    assert!(matches!(it.read().unwrap_err(), RQEIteratorError::Stopped));

    let mut emitted = Vec::new();
    while let Some(r) = it.read().unwrap() {
        emitted.push(r.doc_id);
    }
    assert_eq!(emitted, vec![2, 1], "best score first");
    assert!(it.at_eof(), "the spent iterator must report EOF");
}

#[test]
fn batch_read_errors_preserve_already_collected_hits() {
    for (name, child_ids, batch_error_after) in [
        ("unfiltered next", None, 1),
        ("filtered next", Some(vec![1, 2]), 1),
        ("filtered skip", Some(vec![1, 4]), 2),
    ] {
        let source = PartialThenTimingOutSource {
            batch_error_after: Some(batch_error_after),
            ..Default::default()
        };
        let mut it = TopKIterator::new_with_mode(
            source,
            child_ids.map(IdList::<true>::new),
            NonZeroUsize::new(5).unwrap(),
            Ascending,
            TopKMode::Batches,
        );

        assert!(
            matches!(it.read(), Err(RQEIteratorError::Stopped)),
            "{name}"
        );
        let emitted: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
        assert_eq!(emitted, vec![1], "{name}");
        assert!(it.at_eof(), "{name}");
    }
}

/// Only an explicit rewind starts a new scan, so a failed collection does not
/// leave the iterator permanently spent.
#[test]
fn rewind_after_failed_collection_recollects() {
    let mut it = TopKIterator::new_unfiltered(
        TimingOutSource::default(),
        NonZeroUsize::new(5).unwrap(),
        Ascending,
    );

    assert!(it.read().is_err());
    assert_eq!(it.source().next_batch_calls, 1);

    it.rewind();
    assert!(it.read().is_err());
    assert_eq!(
        it.source().next_batch_calls,
        2,
        "rewind must drive a fresh scan"
    );
}

// ── Batches intersection ──────────────────────────────────────────────────

#[test]
fn batch_filter_keeps_late_hits_after_an_empty_chunk() {
    let batch = (1..=130).map(|id| (id, -(id as f64))).collect();
    let source = MockScoreSource::new(vec![batch], vec![], |_, _| BatchStrategy::Stop);
    let mut it = TopKIterator::new(
        source,
        make_child(vec![129, 130]),
        NonZeroUsize::new(2).unwrap(),
        Ascending,
    )
    .with_trim_deep_results(true);
    it.set_batch_filter(|rows| if rows[0].0 == 129 { rows.len() } else { 0 });
    let ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(ids, [130, 129]);
    assert_eq!(it.metrics().batch_filter_probes, 130);
}

#[test]
fn incomplete_probe_retries_the_whole_slice_and_keeps_later_hits() {
    let batch = (1..=130).map(|id| (id, id as f64)).collect();
    let source = MockScoreSource::new(vec![batch], vec![], |_, _| BatchStrategy::Stop);
    let mut it = TopKIterator::new(
        source,
        make_child(vec![1, 65, 88, 128, 129]),
        NonZeroUsize::new(5).unwrap(),
        Ascending,
    )
    .with_trim_deep_results(true);
    it.set_source_batch_filter(|_, rows| (rows[0].0 != 65).then_some(1));
    let ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(ids, [1, 65, 88, 128, 129]);
    assert_eq!(it.metrics().batch_filter_probes, 66);
}

#[test]
fn rich_results_require_the_child_even_with_a_batch_filter() {
    let source = MockScoreSource::new(vec![vec![(1, 0.1), (2, 0.2)]], vec![], |_, _| {
        BatchStrategy::Stop
    });
    let mut it = TopKIterator::new(source, make_child(vec![2]), NonZeroUsize::MIN, Ascending);
    it.set_batch_filter(|_| panic!("cannot bypass a scoring child"));
    assert_eq!(it.read().unwrap().unwrap().doc_id, 2);
    assert_eq!(it.metrics().batch_filter_probes, 0);
}

#[test]
fn restoring_rich_results_discards_an_installed_filter() {
    let source = MockScoreSource::new(vec![vec![(1, 0.1)]], vec![], |_, _| BatchStrategy::Stop);
    let mut it = TopKIterator::new(source, make_child(vec![1]), NonZeroUsize::MIN, Ascending)
        .with_trim_deep_results(true);
    it.set_batch_filter(|rows| rows.len());
    let mut rich = it.with_trim_deep_results(false);
    assert_eq!(rich.read().unwrap().unwrap().doc_id, 1);
    assert_eq!(rich.metrics().batch_filter_probes, 0);
}

#[test]
fn exact_chunk_does_not_probe_an_empty_tail() {
    let batch = (1..=64).map(|id| (id, id as f64)).collect();
    let source = MockScoreSource::new(vec![batch], vec![], |_, _| BatchStrategy::Stop);
    let mut it = TopKIterator::new(
        source,
        make_child((1..=64).collect()),
        NonZeroUsize::MIN,
        Ascending,
    )
    .with_trim_deep_results(true);
    it.set_batch_filter(|rows| {
        assert!(!rows.is_empty());
        rows.len()
    });
    assert_eq!(it.read().unwrap().unwrap().doc_id, 1);
    assert_eq!(it.metrics().batch_filter_probes, 64);
}

#[test]
fn batch_filter_preserves_the_first_unserved_result_across_a_yield_timeout() {
    let batch = (1..=64).map(|id| (id, id as f64)).collect();
    // One probe, one batch boundary, then a one-shot timeout before the first yield.
    let source = MockScoreSource::new(vec![batch], vec![], |_, _| BatchStrategy::Stop)
        .with_timeout_once_at(3);
    let mut it = TopKIterator::new(
        source,
        make_child((1..=64).collect()),
        NonZeroUsize::MIN,
        Ascending,
    )
    .with_trim_deep_results(true);
    it.set_batch_filter(|rows| rows.len());
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
    assert_eq!(it.read().unwrap().map(|r| r.doc_id), Some(1));
    assert!(it.read().unwrap().is_none());
}

#[test]
fn batch_filter_propagates_a_first_row_error_without_probing() {
    let source = PartialThenTimingOutSource {
        batch_error_after: Some(0),
        ..Default::default()
    };
    let mut it = TopKIterator::new(source, make_child(vec![1]), NonZeroUsize::MIN, Ascending)
        .with_trim_deep_results(true);
    it.set_batch_filter(|_| panic!("no row to probe"));
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
    assert_eq!(it.metrics().batch_filter_probes, 0);
    assert!(it.read().unwrap().is_none());
}

#[test]
fn trim_setting_cannot_reinterpret_buffered_batch_results() {
    let source = MockScoreSource::new(vec![vec![(1, 0.1), (2, 0.2)]], vec![], |_, _| {
        BatchStrategy::Stop
    });
    let mut it = TopKIterator::new(
        source,
        make_child(vec![1, 2]),
        NonZeroUsize::new(2).unwrap(),
        Ascending,
    )
    .with_trim_deep_results(true);
    it.set_batch_filter(|rows| rows.len());
    assert_eq!(it.read().unwrap().unwrap().doc_id, 1);
    let mut buffered = it.with_trim_deep_results(false);
    assert_eq!(buffered.read().unwrap().map(|r| r.doc_id), Some(2));
}

#[test]
fn batch_filter_checks_timeout_before_probing() {
    let source = MockScoreSource::new(vec![vec![(1, 1.0)]], vec![], |_, _| BatchStrategy::Stop)
        .with_timeout_after(0);
    let mut it = TopKIterator::new(source, make_child(vec![1]), NonZeroUsize::MIN, Ascending)
        .with_trim_deep_results(true);
    it.set_batch_filter(|_| panic!("deadline already reached"));
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
}

#[test]
fn switching_after_batch_probes_restarts_from_the_child() {
    let source = MockScoreSource::new(vec![vec![(1, 0.1)]], vec![(2, 0.5)], |_, _| {
        BatchStrategy::SwitchToAdhoc
    });
    let mut it = TopKIterator::new(
        source,
        make_child(vec![1, 2]),
        NonZeroUsize::new(2).unwrap(),
        Ascending,
    )
    .with_trim_deep_results(true);
    it.set_batch_filter(|rows| rows.len());
    assert_eq!(it.read().unwrap().unwrap().doc_id, 2);
    assert!(it.read().unwrap().is_none());
    assert_eq!(it.metrics().batch_filter_probes, 1);
    assert_eq!(it.metrics().strategy_switches, 1);
}

#[test]
fn batches_overlap_intersection() {
    // Child: [1,3,5], Batch: [(1,0.9),(2,0.8),(3,0.7),(4,0.6),(5,0.5)]
    // Matches: 1→0.9, 3→0.7, 5→0.5  → best-first ASC: 5, 3, 1
    let source = MockScoreSource::new(
        vec![vec![(1, 0.9), (2, 0.8), (3, 0.7), (4, 0.6), (5, 0.5)]],
        vec![],
        |_, _| BatchStrategy::Continue,
    );
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![1, 3, 5]),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![5, 3, 1]);
}

#[test]
fn batches_disjoint_yields_nothing() {
    let source = MockScoreSource::new(vec![vec![(1, 1.0), (2, 2.0), (3, 3.0)]], vec![], |_, _| {
        BatchStrategy::Continue
    });
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![10, 20]),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));
    assert!(it.read().unwrap().is_none());
    assert!(it.at_eof());
}

#[test]
fn batches_empty_child_yields_nothing() {
    let source = MockScoreSource::new(vec![vec![(1, 1.0), (2, 2.0)]], vec![], |_, _| {
        BatchStrategy::Continue
    });
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![]),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));
    assert!(it.read().unwrap().is_none());
    assert!(it.at_eof());
}

#[test]
fn batches_multiple_batches() {
    // Batch 1: [(1,3.0),(2,4.0)], Batch 2: [(3,1.0),(4,2.0)]
    // Child: [1,3,4]  Matches: 1→3.0, 3→1.0, 4→2.0  best-first → 3,4,1
    let source = MockScoreSource::new(
        vec![vec![(1, 3.0), (2, 4.0)], vec![(3, 1.0), (4, 2.0)]],
        vec![],
        |_, _| BatchStrategy::Continue,
    );
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![1, 3, 4]),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![3, 4, 1]);
}

/// Build a no-child Batches iterator, exercising the heap-driven top-k path a
/// numeric `SORTBY` with no query filter uses.
fn batches_no_child(
    batches: Vec<Vec<(DocId, f64)>>,
    k: usize,
) -> TopKIterator<'static, MockScoreSource, TypeErasedRQEIterator<'static>> {
    let source = MockScoreSource::new(batches, vec![], |_, _| BatchStrategy::Continue);
    TopKIterator::new_with_mode(
        source,
        None,
        NonZeroUsize::new(k).unwrap(),
        Ascending,
        TopKMode::Batches,
    )
}

#[test]
fn batches_no_child_keeps_top_k() {
    // The heap must retain the three lowest by score and yield them best-first,
    // not stream all five in doc-id order.
    let mut it = batches_no_child(
        vec![vec![(1, 5.0), (2, 1.0), (3, 4.0), (4, 2.0), (5, 3.0)]],
        3,
    );
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![2, 4, 5]);
}

#[test]
fn batches_no_child_keeps_top_k_across_chunks() {
    for (name, docs) in [("full chunk", 64), ("partial final chunk", 200)] {
        let score = |id: DocId| ((id * 37) % 211) as f64;
        let batch: Vec<(DocId, f64)> = (1..=docs).map(|id| (id, score(id))).collect();
        let k = 70;
        let mut expected: Vec<DocId> = (1..=docs).collect();
        expected.sort_by(|&a, &b| score(a).total_cmp(&score(b)));
        expected.truncate(k);

        let mut it = batches_no_child(vec![batch], k);
        let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
        assert_eq!(doc_ids, expected, "{name}");
    }
}

#[test]
fn batches_no_child_fewer_than_k_yields_all() {
    let mut it = batches_no_child(vec![vec![(1, 3.0), (2, 1.0)]], 5);
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![2, 1]);
}

#[test]
fn batches_no_child_spans_multiple_batches() {
    // Top-k selection must consider every batch, not just the first.
    let mut it = batches_no_child(vec![vec![(1, 9.0), (2, 1.0)], vec![(3, 2.0), (4, 8.0)]], 2);
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![2, 3]);
}

#[test]
fn batches_expired_doc_shrinks_results_without_refill() {
    // Doc 1 expires after collection. It still fills the heap to k=2 during
    // batch 1 (so the strategy sees a full heap and stops — batch 2's better
    // candidate 3 is never pulled), and is dropped only at yield. Expiration
    // must shrink the result count, not refill from candidate 3.
    let source = MockScoreSource::new(
        vec![vec![(1, 1.0), (2, 2.0)], vec![(3, 0.5)]],
        vec![],
        |count, k| {
            if count >= k {
                BatchStrategy::Stop
            } else {
                BatchStrategy::Continue
            }
        },
    )
    .with_expired([1]);
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![1, 2, 3]),
        NonZeroUsize::new(2).unwrap(),
        Ascending,
    ));
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![2]);
    assert!(it.at_eof());
}

#[test]
fn unfiltered_expired_docs_dropped_at_yield() {
    // The single direct batch is the complete result set; expired entries are
    // skipped while streaming, shrinking the yielded count.
    let source = MockScoreSource::new(vec![vec![(1, 0.1), (2, 0.2), (3, 0.3)]], vec![], |_, _| {
        BatchStrategy::Continue
    })
    .with_expired([1, 3]);
    let mut it = ContractChecker::new_unordered(TopKIterator::new_unfiltered(
        source,
        NonZeroUsize::new(3).unwrap(),
        Ascending,
    ));
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![2]);
    assert!(it.at_eof());
}

#[test]
fn unfiltered_timeout_polled_while_skipping_expired() {
    // A run of expired docs at the front of the direct batch must not drain past
    // the deadline: the per-step poll fires on the expired skip and surfaces
    // TimedOut instead of skipping ahead to the live doc 3.
    let source = MockScoreSource::new(vec![vec![(1, 0.1), (2, 0.2), (3, 0.3)]], vec![], |_, _| {
        BatchStrategy::Continue
    })
    .with_expired([1, 2])
    .with_timeout_after(1);
    let mut it = ContractChecker::new_unordered(TopKIterator::new_unfiltered(
        source,
        NonZeroUsize::new(3).unwrap(),
        Ascending,
    ));
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
}

#[test]
fn yield_timeout_polled_while_skipping_expired() {
    // Collected top-k results that expired must not drain past the deadline at
    // yield time: the per-step poll fires on the expired skip and surfaces
    // TimedOut instead of skipping ahead to the live doc 3.
    let source = MockScoreSource::new(vec![vec![(1, 0.1), (2, 0.2), (3, 0.3)]], vec![], |_, _| {
        BatchStrategy::Stop
    })
    .with_expired([1, 2])
    // 1 for the batch-boundary poll in collection, then the yield-time poll trips.
    .with_timeout_after(2);
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![1, 2, 3]),
        NonZeroUsize::new(3).unwrap(),
        Ascending,
    ));
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
}

#[test]
fn unfiltered_timeout_polled_before_yielding_valid() {
    // No docs expire, so the deadline is never reached via an expired skip. It
    // must still stop yielding: the first read returns a live doc, the second
    // trips the per-step poll instead of streaming the rest of the batch.
    let source = MockScoreSource::new(vec![vec![(1, 0.1), (2, 0.2), (3, 0.3)]], vec![], |_, _| {
        BatchStrategy::Continue
    })
    .with_timeout_after(2);
    let mut it = ContractChecker::new_unordered(TopKIterator::new_unfiltered(
        source,
        NonZeroUsize::new(3).unwrap(),
        Ascending,
    ));
    assert_eq!(it.read().unwrap().map(|r| r.doc_id), Some(1));
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
}

#[test]
fn yield_timeout_polled_before_yielding_valid() {
    // Same guarantee on the heap-backed yield path: with no expired docs, the
    // deadline still halts yielding after the first live result.
    let source = MockScoreSource::new(vec![vec![(1, 0.1), (2, 0.2), (3, 0.3)]], vec![], |_, _| {
        BatchStrategy::Stop
    })
    // 1 for the batch-boundary poll in collection, then the first yield passes and
    // the second trips.
    .with_timeout_after(3);
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![1, 2, 3]),
        NonZeroUsize::new(3).unwrap(),
        Ascending,
    ));
    assert_eq!(it.read().unwrap().map(|r| r.doc_id), Some(1));
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
}

#[test]
fn timed_out_collection_serves_its_hits_even_if_the_deadline_clears() {
    // A scan that times out after collecting some hits serves exactly those hits
    // and then reports EOF, even though the one-shot deadline clears before the
    // next read. Re-collecting instead would be unbounded, because every read can
    // arrive with a fresh deadline. The documents the aborted scan never reached
    // are lost rather than duplicated: the collection paths append to the heap
    // without de-duping, so a second pass would resurface doc 1.
    let source = MockScoreSource::new(vec![], vec![(1, 0.1), (2, 0.2), (3, 0.3)], |_, _| {
        BatchStrategy::Continue
    })
    .with_timeout_once_at(2);
    let mut it = ContractChecker::new_unordered(TopKIterator::new_with_mode(
        source,
        Some(make_child(vec![1, 2, 3])),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
        TopKMode::AdhocBF,
    ));

    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));

    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(
        doc_ids,
        vec![1],
        "only the hit the aborted scan had already made"
    );
    assert!(it.at_eof());
}

/// A memory stop while intersecting a batch aborts collection, and the iterator serves the hits
/// the heap already holds, as for a timeout; the pipeline above it ends on the stop.
#[test]
fn batches_memory_stop_mid_intersection_serves_the_hits_so_far() {
    let source = MockScoreSource::new(
        vec![vec![(1, 0.1), (2, 0.2), (3, 0.3), (4, 0.4)]],
        vec![],
        |_, _| BatchStrategy::Continue,
    )
    .with_memory_stop_after(3);
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![1, 2, 3, 4]),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));

    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));

    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![1, 2]);
}

/// Collection that ends before the amortized checks fire still reads memory once more as it ends.
#[test]
fn batches_read_memory_once_more_when_collection_ends() {
    let source = MockScoreSource::new(vec![vec![(1, 0.1), (2, 0.2)]], vec![], |_, _| {
        BatchStrategy::Continue
    })
    // Two intersection checks, then the one before finalizing.
    .with_memory_stop_after(3);
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![1, 2]),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));

    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
}

#[test]
fn strategy_stop_stops_after_first_batch() {
    let source = MockScoreSource::new(
        vec![
            vec![(1, 1.0), (2, 2.0)],
            vec![(3, 0.5)], // NOT fetched
            vec![(4, 0.1)], // NOT fetched
        ],
        vec![],
        |_, _| BatchStrategy::Stop,
    );
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![1, 2, 3, 4]),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids.len(), 2);
}

/// When collection fails mid-batch, the heap holds partial results.
/// A subsequent rewind() followed by read() must not produce duplicate doc IDs.
#[test]
fn rewind_after_mid_collect_error_does_not_retain_stale_heap() {
    use rqe_iterators::RQEIteratorError;
    use top_k::{BatchStrategy, ScoreSource, mock::MockScoreBatch};

    struct OnceErrorSource {
        batch_call: u32,
        rewind_count: u32,
    }

    impl_leaf_source_profile!(OnceErrorSource);

    impl ScoreSource for OnceErrorSource {
        fn release_index_handles(&mut self) {
            // Only call counters; its batches are built in memory.
        }

        fn can_collect_after_lock_release(&self) -> bool {
            // Never crosses a lock release in these tests; `false` is the safe answer.
            false
        }

        type Batch = MockScoreBatch;

        fn next_batch(&mut self) -> Result<Option<Self::Batch>, RQEIteratorError> {
            let n = self.batch_call;
            self.batch_call += 1;
            if self.rewind_count == 0 {
                // Session 1: return one batch then error, leaving the heap dirty.
                match n {
                    0 => Ok(Some(MockScoreBatch::new(vec![(1, 1.0), (3, 3.0)]))),
                    _ => Err(RQEIteratorError::Stopped),
                }
            } else {
                // Session 2 (after rewind): return the same batch then stop cleanly.
                match n {
                    0 => Ok(Some(MockScoreBatch::new(vec![(1, 1.0), (3, 3.0)]))),
                    _ => Ok(None),
                }
            }
        }

        fn num_estimated(&self) -> usize {
            10
        }

        fn rewind(&mut self) {
            self.batch_call = 0;
            self.rewind_count += 1;
        }

        fn lookup_score(&mut self, _: DocId) -> Option<f64> {
            Some(10f64)
        }

        fn build_result<'r>(&self, doc_id: DocId, _: f64) -> RSIndexResult<'r>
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

        fn yields_child_record(&self) -> bool {
            true
        }

        fn batch_strategy(&mut self, _heap_count: usize, _k: usize) -> BatchStrategy {
            BatchStrategy::Continue
        }

        fn check_timeout(&mut self) -> Result<(), RQEIteratorError> {
            Ok(())
        }

        fn iterator_type(&self) -> rqe_iterator_type::IteratorType {
            rqe_iterator_type::IteratorType::Mock
        }
    }

    let source = OnceErrorSource {
        batch_call: 0,
        rewind_count: 0,
    };
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![1, 3]),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));

    // Session 1: the source returns one batch (doc 1, doc 3 land in the heap)
    // then errors before finalize_collection() can drain it.
    assert!(matches!(it.read().unwrap_err(), RQEIteratorError::Stopped));

    it.rewind();

    // Session 2: the source replays the same batch.  If the heap was not cleared
    // by rewind(), doc 1 and doc 3 are added a second time and appear twice.
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![1, 3]);
}

#[test]
fn strategy_switch_to_adhoc() {
    // First call to batch_strategy → SwitchToAdhoc; subsequent → Continue.
    let mut call_count = 0u32;
    let strategy = move |_heap: usize, _k: usize| {
        call_count += 1;
        if call_count == 1 {
            BatchStrategy::SwitchToAdhoc
        } else {
            BatchStrategy::Continue
        }
    };
    // Doc 2 is found in BOTH phases: the batch (score 3.0) and the adhoc scan
    // (score 1.0). On SwitchToAdhoc the heap is cleared before the adhoc rescan,
    // so doc 2 must be admitted exactly once — without the clear it would appear
    // twice, since TopKHeap::push only de-dups against the worst heap element.
    // Doc 1 is batch-only (absent from the adhoc scores map) and is dropped.
    let source = MockScoreSource::new(
        vec![vec![(1, 5.0), (2, 3.0)]],
        vec![(2, 1.0), (3, 2.0)],
        strategy,
    );
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![1, 2, 3]),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    // Adhoc-only scores, doc 2 exactly once: 2(1.0), 3(2.0).
    assert_eq!(doc_ids, vec![2, 3]);
}

#[test]
fn strategy_expand_window_preserves_heap() {
    // Two disjoint windows; the match from the first window (doc 1) must survive
    // into the result after the second window is collected. A cleared heap would
    // drop it and yield only [2].
    // Call 0 → ExpandWindow (advance to the next window, keep the heap).
    // Call 1 → Stop.
    let call_count = std::cell::Cell::new(0u32);
    let strategy = move |_: usize, _: usize| {
        let n = call_count.get();
        call_count.set(n + 1);
        if n == 0 {
            BatchStrategy::ExpandWindow
        } else {
            BatchStrategy::Stop
        }
    };
    let source = MockScoreSource::new(vec![vec![(1, 1.0)], vec![(2, 2.0)]], vec![], strategy);
    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        make_child(vec![1, 2]),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![1, 2]);
}

// ── Adhoc-BF ──────────────────────────────────────────────────────────────

#[test]
fn adhoc_scores_known_docs_only() {
    // Child: [1,2,3,4,5], source has scores for [2,4] only → yields [2,4].
    let source = MockScoreSource::new(vec![], vec![(2, 1.0), (4, 2.0)], |_, _| {
        BatchStrategy::Continue
    });
    let mut it = ContractChecker::new_unordered(TopKIterator::new_with_mode(
        source,
        Some(make_child(vec![1, 2, 3, 4, 5])),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
        TopKMode::AdhocBF,
    ));
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![2, 4]);
}

#[test]
fn adhoc_early_stop_when_heap_full() {
    // k=2; strategy signals Stop when heap reaches capacity.
    let source = MockScoreSource::new(vec![], vec![(1, 1.0), (2, 2.0), (3, 0.5)], |heap, k| {
        if heap >= k {
            BatchStrategy::Stop
        } else {
            BatchStrategy::Continue
        }
    });
    let mut it = ContractChecker::new_unordered(TopKIterator::new_with_mode(
        source,
        Some(make_child(vec![1, 2, 3])),
        NonZeroUsize::new(2).unwrap(),
        Ascending,
        TopKMode::AdhocBF,
    ));
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids.len(), 2);
}

#[test]
fn adhoc_child_eof_returns_what_was_found() {
    let source = MockScoreSource::new(vec![], vec![(1, 0.1), (2, 0.2)], |_, _| {
        BatchStrategy::Continue
    });
    let mut it = ContractChecker::new_unordered(TopKIterator::new_with_mode(
        source,
        Some(make_child(vec![1, 2])),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
        TopKMode::AdhocBF,
    ));
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![1, 2]);
}

#[test]
fn adhoc_expired_doc_shrinks_results_without_refill() {
    // k=2; the best two scores are docs 1 (0.1) and 2 (0.2), so doc 3 (0.3)
    // never enters the heap. Doc 1 expires after collection: it is dropped at
    // yield without refilling from doc 3, mirroring the C HybridIterator's
    // pop-time check.
    let source = MockScoreSource::new(vec![], vec![(1, 0.1), (2, 0.2), (3, 0.3)], |_, _| {
        BatchStrategy::Continue
    })
    .with_expired([1]);
    let mut it = ContractChecker::new_unordered(TopKIterator::new_with_mode(
        source,
        Some(make_child(vec![1, 2, 3])),
        NonZeroUsize::new(2).unwrap(),
        Ascending,
        TopKMode::AdhocBF,
    ));
    let doc_ids: Vec<_> = std::iter::from_fn(|| it.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![2]);
    assert!(it.at_eof());
}

#[test]
fn adhoc_empty_child_is_eof() {
    let source = MockScoreSource::new(vec![], vec![], |_, _| BatchStrategy::Continue);
    let mut it = ContractChecker::new_unordered(TopKIterator::new_with_mode(
        source,
        Some(make_child(vec![])),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
        TopKMode::AdhocBF,
    ));
    assert!(it.read().unwrap().is_none());
    assert!(it.at_eof());
}

/// An adhoc scan that hits the query deadline mid-walk must abort with
/// [`RQEIteratorError::Stopped`], not return a truncated top-k.
#[test]
fn adhoc_timeout_propagated() {
    // Returns `Stopped` from the second `check_timeout` call, simulating the
    // deadline firing after one document has been scored.
    struct TimingOutAdhocSource {
        adhoc_calls: u32,
    }
    impl_leaf_source_profile!(TimingOutAdhocSource);

    impl ScoreSource for TimingOutAdhocSource {
        fn release_index_handles(&mut self) {
            // Only a call counter; its batches are built in memory.
        }

        fn can_collect_after_lock_release(&self) -> bool {
            // Never crosses a lock release in these tests; `false` is the safe answer.
            false
        }

        type Batch = MockScoreBatch;
        fn next_batch(&mut self) -> Result<Option<Self::Batch>, RQEIteratorError> {
            Ok(None)
        }
        fn lookup_score(&mut self, _: DocId) -> Option<f64> {
            Some(1.0)
        }
        fn num_estimated(&self) -> usize {
            0
        }
        fn rewind(&mut self) {
            self.adhoc_calls = 0;
        }
        fn build_result<'r>(&self, doc_id: DocId, _: f64) -> RSIndexResult<'r>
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
        fn yields_child_record(&self) -> bool {
            true
        }
        fn batch_strategy(&mut self, _: usize, _: usize) -> BatchStrategy {
            BatchStrategy::Continue
        }
        fn check_timeout(&mut self) -> Result<(), RQEIteratorError> {
            self.adhoc_calls += 1;
            if self.adhoc_calls >= 2 {
                Err(RQEIteratorError::Stopped)
            } else {
                Ok(())
            }
        }
        fn iterator_type(&self) -> IteratorType {
            IteratorType::Mock
        }
    }

    let mut it = ContractChecker::new_unordered(TopKIterator::new_with_mode(
        TimingOutAdhocSource { adhoc_calls: 0 },
        Some(make_child(vec![1, 2, 3, 4, 5])),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
        TopKMode::AdhocBF,
    ));
    assert!(matches!(it.read().unwrap_err(), RQEIteratorError::Stopped));
}

// ── ProfileChildren ───────────────────────────────────────────────────────────

#[test]
fn profile_children_wraps_child_in_profile_node() {
    // Verify that `profile_children()` wraps the filter child in a Profile
    // iterator without changing the results produced by the TopKIterator.
    let source = MockScoreSource::new(vec![vec![(1, 1.0), (2, 2.0), (3, 0.5)]], vec![], |_, _| {
        BatchStrategy::Continue
    });
    let child = make_crqe_child(vec![1, 2, 3]);
    let it = TopKIterator::new(source, child, NonZeroUsize::new(10).unwrap(), Ascending);

    let mut profiled = it.profile_children();

    // Child must now be a Profile wrapper.
    assert_eq!(
        profiled.child().map(|c| c.type_),
        Some(IteratorType::Profile),
        "filter child should be wrapped in a Profile node after profile_children()"
    );

    // Results must be unchanged: all three docs, sorted best-first (Ascending).
    let doc_ids: Vec<_> =
        std::iter::from_fn(|| profiled.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![3, 1, 2]);
}

#[test]
fn profile_children_with_no_child_is_identity() {
    // Unfiltered path: profile_children() is a no-op on the child (there is none).
    let source = MockScoreSource::new(vec![vec![(1, 1.0), (2, 2.0)]], vec![], |_, _| {
        BatchStrategy::Continue
    });
    let it = TopKIterator::<_, CRQEIterator>::new_with_mode(
        source,
        None,
        NonZeroUsize::new(10).unwrap(),
        Ascending,
        TopKMode::Unfiltered,
    );

    let mut profiled = it.profile_children();

    assert!(profiled.child().is_none());
    let doc_ids: Vec<_> =
        std::iter::from_fn(|| profiled.read().unwrap().map(|r| r.doc_id)).collect();
    assert_eq!(doc_ids, vec![1, 2]);
}

/// Without trimming, the Batches path yields the child's own record, so a
/// BM25/TFIDF score computed from it is the child's, not zero.
///
/// Regression test for MOD-8142 (Python: `test_mod_8142` in
/// `tests/pytests/test_issues.py`).
#[test]
fn batches_preserves_child_scoring_fields() {
    use rqe_iterators::IdList;

    let child = IdList::<true>::with_result(vec![1, 2], scoring_child_result());

    // Source emits a single batch containing both doc IDs (analogous to
    // the KNN batch returned by VecSim).
    let source = MockScoreSource::new(vec![vec![(1, 0.9), (2, 0.5)]], vec![], |_, _| {
        BatchStrategy::Continue
    });

    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        TypeErasedRQEIterator::new(Box::new(child)),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));

    let emitted = drain_scoring_fields(&mut it);

    // Best-first ASC order, each result carrying the child's scoring fields
    // rather than a freshly rebuilt record.
    assert_eq!(emitted, vec![(2, 7, 0xABC), (1, 7, 0xABC)]);
}

/// Without trimming, each match yields a copy of the child's full term record,
/// query term and offsets included, rather than a metric-only result.
///
/// The child outlives every read here, so this does not check that the copy
/// survives the child's terms; see
/// [`batches_captured_terms_survive_a_union_dropping_an_aborted_child`].
#[test]
fn batches_yield_a_copy_of_the_child_term_record() {
    let source = MockScoreSource::new(vec![vec![(1, 0.9), (2, 0.5)]], vec![], |_, _| {
        BatchStrategy::Continue
    });

    let mut it = ContractChecker::new_unordered(TopKIterator::new(
        source,
        TypeErasedRQEIterator::new(Box::new(TermLeaf::new(vec![1, 2], "foo"))),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    ));

    let mut emitted = Vec::new();
    while let Some(r) = it.read().unwrap() {
        let record = r.as_term().expect("the child's term record is yielded");
        assert!(
            matches!(record, RSTermRecord::Owned { .. }),
            "the yielded record is a copy of the child's",
        );
        let term = record.query_term().and_then(RSQueryTerm::as_bytes);
        emitted.push((
            r.doc_id,
            term.map(<[u8]>::to_vec),
            record.offsets().to_vec(),
        ));
    }

    let foo = Some(b"foo".to_vec());
    let offsets = TermLeaf::OFFSETS.to_vec();
    assert_eq!(
        emitted,
        vec![(2, foo.clone(), offsets.clone()), (1, foo, offsets)]
    );
}

/// A union in the filter drops an aborted child during resume, and with it the query
/// term that child's leaf owns, while the top-k still holds the records it captured from that
/// leaf. Reading their terms afterwards must not touch the freed term; run under miri to
/// check, since outside it a freed term usually still reads back its old values.
#[test]
fn batches_captured_terms_survive_a_union_dropping_an_aborted_child() {
    let mock_ctx = rqe_iterators_test_utils::MockContext::new(0, 0);
    let source = MockScoreSource::new(vec![vec![(1, 0.9), (2, 0.5)]], vec![], |_, _| {
        BatchStrategy::Continue
    });
    // `bar` matches past the batch, so the union is not at EOF when resumed: a union at
    // EOF skips resuming its children.
    let foo = TermLeaf::new(vec![1, 2], "foo").aborting_on_resume();
    let bar = TermLeaf::new(vec![100], "bar");
    let child = Union::new(vec![
        TypeErasedRQEIterator::new(Box::new(foo)),
        TypeErasedRQEIterator::new(Box::new(bar)),
    ]);

    let mut it = TypeErasedRQEIterator::new(Box::new(TopKIterator::new(
        source,
        child,
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    )));

    let mut emitted = Vec::new();
    let mut read_term = |r: &RSIndexResult<'_>| {
        let record = r
            .get(0)
            .and_then(RSIndexResult::as_term)
            .expect("the union's term child is yielded");
        let term = record.query_term().and_then(RSQueryTerm::as_bytes);
        emitted.push((r.doc_id, term.map(<[u8]>::to_vec)));
    };

    // The first read collects every match, capturing `foo`'s records.
    read_term(it.read().unwrap().expect("a first match"));
    // The union survives on `bar`, so the top-k carries on.
    let mut it = revalidate_via_resume(it, &mock_ctx.spec_read())
        .unwrap()
        .expect_ok();
    while let Some(r) = it.read().unwrap() {
        read_term(r);
    }

    let foo = Some(b"foo".to_vec());
    assert_eq!(emitted, vec![(2, foo.clone()), (1, foo)]);
}

/// Same setup as [`batches_preserves_child_scoring_fields`], with deep-result
/// trimming enabled: the child's scoring subtree is never captured, so each
/// match yields a metric-only result carrying the `build_metric` defaults
/// (freq 0, [`RS_FIELDMASK_ALL`]) rather than the child's rich record.
#[test]
fn batches_trim_deep_results_yields_metric_only() {
    use rqe_iterators::IdList;

    let child = IdList::<true>::with_result(vec![1, 2], scoring_child_result());

    let source = MockScoreSource::new(vec![vec![(1, 0.9), (2, 0.5)]], vec![], |_, _| {
        BatchStrategy::Continue
    });

    let mut it = TopKIterator::new(
        source,
        TypeErasedRQEIterator::new(Box::new(child)),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    )
    .with_trim_deep_results(true);

    let emitted = drain_scoring_fields(&mut it);

    // Same doc ids and best-first order as the rich path, but the child's
    // freq/field_mask are dropped — the yielded record carries the metric-only
    // defaults instead.
    assert_eq!(
        emitted,
        vec![(2, 0, RS_FIELDMASK_ALL), (1, 0, RS_FIELDMASK_ALL)]
    );
}

/// Adhoc-BF counterpart of [`batches_trim_deep_results_yields_metric_only`]:
/// the child-driven scan also skips capturing the rich record when results are
/// trimmed.
#[test]
fn adhoc_trim_deep_results_yields_metric_only() {
    use rqe_iterators::IdList;

    let child = IdList::<true>::with_result(vec![1, 2], scoring_child_result());

    let source = MockScoreSource::new(vec![], vec![(1, 0.9), (2, 0.5)], |_, _| {
        BatchStrategy::Continue
    });

    let mut it = TopKIterator::new_with_mode(
        source,
        Some(TypeErasedRQEIterator::new(Box::new(child))),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
        TopKMode::AdhocBF,
    )
    .with_trim_deep_results(true);

    let emitted = drain_scoring_fields(&mut it);

    assert_eq!(
        emitted,
        vec![(2, 0, RS_FIELDMASK_ALL), (1, 0, RS_FIELDMASK_ALL)]
    );
}

/// Trimming skips the child's scoring subtree but must still carry its yielded
/// values (e.g. `AS`-yielded vector distances), which are explicit output/sort
/// fields rather than part of the rich subtree.
#[test]
fn batches_trim_deep_results_preserves_child_yielded_values() {
    use rqe_iterators::IdList;

    // The scoring child, plus a yielded value on top.
    let mut child_result = scoring_child_result();
    child_result.yielded_values_mut().push_without_key(42.0);
    let child = IdList::<true>::with_result(vec![1, 2], child_result);

    let source = MockScoreSource::new(vec![vec![(1, 0.9), (2, 0.5)]], vec![], |_, _| {
        BatchStrategy::Continue
    });

    let mut it = TopKIterator::new(
        source,
        TypeErasedRQEIterator::new(Box::new(child)),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    )
    .with_trim_deep_results(true);

    let mut emitted = Vec::new();
    while let Some(r) = it.read().unwrap() {
        let value = r.yielded_values().get(0).map(|m| m.value());
        emitted.push((r.doc_id, r.freq, r.field_mask, value));
    }

    // Rich subtree is trimmed (freq/field_mask carry the metric-only defaults),
    // but the child's yielded value rides along on every result.
    assert_eq!(
        emitted,
        vec![
            (2, 0, RS_FIELDMASK_ALL, Some(42.0)),
            (1, 0, RS_FIELDMASK_ALL, Some(42.0))
        ]
    );
}

/// A trimmed result stands in for the source's own scored record, so its numeric
/// payload must hold the source score — not the zero the metric-only carrier is
/// built with — for consumers that read the record numerically rather than
/// through a lookup key.
#[test]
fn batches_trim_deep_results_payload_carries_source_score() {
    use index_result::RSIndexResult;
    use rqe_iterators::IdList;

    let child = IdList::<true>::with_result(vec![1, 2], RSIndexResult::build_virt().build());

    let source = MockScoreSource::new(vec![vec![(1, 0.9), (2, 0.5)]], vec![], |_, _| {
        BatchStrategy::Continue
    });

    let mut it = TopKIterator::new(
        source,
        TypeErasedRQEIterator::new(Box::new(child)),
        NonZeroUsize::new(10).unwrap(),
        Ascending,
    )
    .with_trim_deep_results(true);

    let mut emitted = Vec::new();
    while let Some(r) = it.read().unwrap() {
        emitted.push((r.doc_id, r.as_numeric()));
    }

    // Best-first ASC order, each payload holding that document's source score.
    assert_eq!(emitted, vec![(2, Some(0.5)), (1, Some(0.9))]);
}

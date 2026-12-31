/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Tests for [`ContractChecker`] itself: a well-behaved iterator passes every
//! check transparently, and each way an iterator (or its driver) can break the
//! [`RQEIterator`] contract is caught at the operation that commits it.
//!
//! The violations are staged through [`Misbehaving`], a minimal sorted-id-list
//! iterator that misbehaves in exactly one configurable way per instance.

use std::cell::Cell;

use index_result::RSIndexResult;
use rqe_core::DocId;
use rqe_iterators::{
    IteratorType, RQEIterator, RQEIteratorError, SkipToOutcome,
    id_list::{IdListSorted, IdListUnsorted},
    score_bound::{MinCompetitiveScore, can_drop},
};
use rqe_iterators_test_utils::{
    ContractChecker, assert_current_contract, assert_current_contract_via_skip_to,
};

const CONTRACT_DOCS: [DocId; 5] = [10, 20, 30, 50, 80];

#[test]
fn mock_upholds_current_contract() {
    let mut it = crate::utils::Mock::new(CONTRACT_DOCS);
    assert_eq!(assert_current_contract(&mut it), CONTRACT_DOCS);
    assert_current_contract_via_skip_to(&mut it, 81);
}

#[test]
fn mock_vec_upholds_current_contract() {
    let mut it = crate::utils::MockVec::new(CONTRACT_DOCS.to_vec());
    assert_eq!(assert_current_contract(&mut it), CONTRACT_DOCS);
    assert_current_contract_via_skip_to(&mut it, 81);
}

#[test]
fn well_behaved_iterator_passes_transparently() {
    let mut it = ContractChecker::new(IdListSorted::new(vec![10, 20, 30, 50, 80]));

    // The fixed contract drains compose with the checker.
    assert_eq!(assert_current_contract(&mut it), [10, 20, 30, 50, 80]);
    assert_current_contract_via_skip_to(&mut it, 81);

    // A mixed read/skip drive passes every per-operation check.
    assert_eq!(it.read().unwrap().unwrap().doc_id, 10);
    assert!(matches!(it.skip_to(30), Ok(Some(SkipToOutcome::Found(_)))));
    assert!(matches!(
        it.skip_to(40),
        Ok(Some(SkipToOutcome::NotFound(_)))
    ));
    assert_eq!(it.last_doc_id(), 50);
    assert_eq!(it.current().unwrap().doc_id, 50);
    assert!(matches!(it.skip_to(90), Ok(None)));
    assert!(it.at_eof());
}

#[test]
fn unordered_checker_accepts_out_of_order_ids() {
    let mut it = ContractChecker::new_unordered(IdListUnsorted::new(vec![5, 3, 8, 1]));
    assert_eq!(assert_current_contract(&mut it), [5, 3, 8, 1]);
}

#[test]
#[should_panic(expected = "doc ids must strictly ascend")]
fn catches_out_of_order_ids() {
    let mut it = ContractChecker::new(IdListUnsorted::new(vec![5, 3, 8, 1]));
    let _ = assert_current_contract(&mut it);
}

#[test]
#[should_panic(expected = "doc ids must strictly ascend")]
fn catches_repeated_ids_unless_they_are_opted_into() {
    // A repeat is out of contract for the iterators that promise strict ascent,
    // which is all of them bar the ones wrapped with `new_with_duplicates`.
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 1, 2], Fault::Conforming));
    while it.read().expect("read must not fail").is_some() {}
}

#[test]
fn duplicates_checker_accepts_repeated_ids() {
    let mut it =
        ContractChecker::new_with_duplicates(Misbehaving::new(vec![1, 1, 2], Fault::Conforming));
    assert_eq!(assert_current_contract(&mut it), [1, 1, 2]);
}

#[test]
#[should_panic(expected = "must not descend")]
fn catches_descending_ids_even_when_duplicates_are_allowed() {
    // Allowing a repeat does not allow going backwards.
    let mut it =
        ContractChecker::new_with_duplicates(Misbehaving::new(vec![2, 1], Fault::Conforming));
    while it.read().expect("read must not fail").is_some() {}
}

#[test]
#[should_panic(expected = "broke the precondition")]
fn catches_caller_skipping_backwards() {
    let mut it = ContractChecker::new(IdListSorted::new(vec![10, 20, 30]));
    assert!(matches!(it.skip_to(30), Ok(Some(_))));
    // The bug under test sits in the *driver*: `skip_to` requires
    // `last_doc_id() < doc_id`, and the checker enforces it on the caller's
    // behalf before forwarding.
    let _ = it.skip_to(20);
}

/// A single misbehaviour for [`Misbehaving`] to commit; everything else about
/// the iterator stays correct so the checker's panic can be pinned to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// Behave correctly.
    Conforming,
    /// Every fallible operation reports a timeout — benign, and the checker
    /// must hand the error back untouched rather than read it as a violation.
    TimesOut,
    /// `current()` keeps handing out the stale result after running past the
    /// end.
    StaleCurrentPastEnd,
    /// `current()` is `None` while the iterator is positioned on a result.
    NoCurrentWhilePositioned,
    /// `current()` hands back the result once after each yield and answers
    /// `None` from then on.
    ForgetfulCurrent,
    /// `at_eof()` never turns true.
    NeverAtEof,
    /// `last_doc_id()` lags behind the result `read` just yielded.
    LaggingLastDocId,
    /// `last_doc_id()` answers truthfully once after each yield and reports 0
    /// from then on — a stale self-report that must not be able to license a
    /// backward `skip_to`.
    ForgetfulLastDocId,
    /// `at_eof()` is true while unread, which claims the iterator can yield
    /// nothing whatever the data, yet it yields all the same.
    EofWhileUnread,
    /// An exhausted iterator starts yielding results again.
    YieldsAfterExhaustion,
    /// A `skip_to` that found nothing records the probed id as its position.
    ClaimsProbedId,
    /// A `skip_to` that failed records the probed id as its position.
    ClaimsProbedIdOnTimeout,
    /// `skip_to` answers `NotFound` even on an exact match.
    NotFoundOnExactMatch,
    /// `rewind` leaves the exhausted state latched.
    LatchedRewind,
    /// `current()` returns a different result object than `read` yielded.
    ForeignCurrent,
    /// `num_estimated()` under-reports the number of results.
    UnderEstimates,
    /// `num_estimated()` collapses to 0 once the iterator has run dry, below
    /// the number of results it already handed out.
    ShrinkingEstimate,
    /// `read_with_threshold` is a plain `read`, yielding documents whose bound
    /// cannot reach the threshold.
    IgnoresThreshold,
    /// `max_score()` rises as the iterator advances: the number of documents read so far, plus
    /// one.
    RisingListBound,
}

/// A minimal sorted-id-list iterator committing exactly one [`Fault`].
///
/// It reports score bounds, each document bounded by its own id, so that
/// `read_with_threshold` has something to check.
///
/// Position is encoded like `IdList`'s: `offset` is the index of the next id
/// to yield, so `offset == ids.len()` is still a live position (on the last
/// id) and one step further means the iterator ran past its end.
struct Misbehaving<'index> {
    ids: Vec<DocId>,
    offset: usize,
    result: RSIndexResult<'index>,
    /// A second result object, handed out by [`Fault::ForeignCurrent`].
    spare: RSIndexResult<'index>,
    /// Set by every yield, cleared by the next query that consumes it — the
    /// window in which [`Fault::ForgetfulLastDocId`] and
    /// [`Fault::ForgetfulCurrent`] still tell the truth.
    just_yielded: Cell<bool>,
    fault: Fault,
}

impl Misbehaving<'_> {
    fn new(ids: Vec<DocId>, fault: Fault) -> Self {
        Self {
            ids,
            offset: 0,
            result: RSIndexResult::build_virt().build(),
            spare: RSIndexResult::build_virt().build(),
            just_yielded: Cell::new(false),
            fault,
        }
    }

    fn past_end(&self) -> bool {
        self.offset > self.ids.len()
    }
}

impl rqe_iterators::profile_print::ProfilePrint for Misbehaving<'_> {
    fn print_profile(
        &self,
        map: &mut redis_reply::MapBuilder<'_>,
        _ctx: &mut rqe_iterators::profile_print::ProfilePrintCtx<'_>,
    ) {
        map.kv_simple_string(c"Type", c"MISBEHAVING");
    }
}

impl<'index> RQEIterator<'index> for Misbehaving<'index> {
    // The checker is only driven through the read surface here, so the stub is
    // never suspended; any `RQESuspendedIterator` satisfies the associated type.
    type Suspended = rqe_iterators::Empty;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        unreachable!("this stub is never suspended")
    }

    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        if self.past_end() {
            let stale = self.fault == Fault::StaleCurrentPastEnd;
            return stale.then_some(&mut self.result);
        }
        match self.fault {
            Fault::NoCurrentWhilePositioned => None,
            Fault::ForgetfulCurrent if !self.just_yielded.replace(false) => None,
            Fault::ForeignCurrent => {
                self.spare.doc_id = self.result.doc_id;
                Some(&mut self.spare)
            }
            _ => Some(&mut self.result),
        }
    }

    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        if self.fault == Fault::TimesOut {
            return Err(RQEIteratorError::Stopped);
        }
        if self.past_end() {
            if self.fault == Fault::YieldsAfterExhaustion {
                self.result.doc_id = self.ids[0];
                return Ok(Some(&mut self.result));
            }
            return Ok(None);
        }
        let Some(&id) = self.ids.get(self.offset) else {
            self.offset = self.ids.len() + 1;
            return Ok(None);
        };
        self.offset += 1;
        self.result.doc_id = id;
        self.just_yielded.set(true);
        Ok(Some(&mut self.result))
    }

    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        if self.fault == Fault::TimesOut {
            return Err(RQEIteratorError::Stopped);
        }
        if self.fault == Fault::ClaimsProbedIdOnTimeout {
            self.result.doc_id = doc_id;
            return Err(RQEIteratorError::Stopped);
        }
        while let Some(&id) = self.ids.get(self.offset) {
            self.offset += 1;
            if id >= doc_id {
                self.result.doc_id = id;
                self.just_yielded.set(true);
                let found = id == doc_id && self.fault != Fault::NotFoundOnExactMatch;
                return Ok(Some(if found {
                    SkipToOutcome::Found(&mut self.result)
                } else {
                    SkipToOutcome::NotFound(&mut self.result)
                }));
            }
        }
        self.offset = self.ids.len() + 1;
        if self.fault == Fault::ClaimsProbedId {
            self.result.doc_id = doc_id;
        }
        Ok(None)
    }

    fn rewind(&mut self) {
        if self.fault == Fault::LatchedRewind && self.past_end() {
            return;
        }
        self.offset = 0;
        self.result.doc_id = 0;
    }

    fn num_estimated(&self) -> usize {
        match self.fault {
            Fault::UnderEstimates => self.ids.len() - 1,
            Fault::ShrinkingEstimate if self.past_end() => 0,
            _ => self.ids.len(),
        }
    }

    fn last_doc_id(&self) -> DocId {
        match self.fault {
            Fault::LaggingLastDocId if self.offset > 0 => self.result.doc_id.saturating_sub(1),
            Fault::ForgetfulLastDocId if !self.just_yielded.replace(false) => 0,
            _ => self.result.doc_id,
        }
    }

    fn at_eof(&self) -> bool {
        match self.fault {
            Fault::NeverAtEof => false,
            Fault::EofWhileUnread => self.offset == 0 || self.past_end(),
            _ => self.past_end(),
        }
    }

    fn type_(&self) -> IteratorType {
        IteratorType::IdListSorted
    }

    fn intersection_sort_weight(&self, _prioritize_union_children: bool) -> f64 {
        1.0
    }

    fn reports_score_bounds(&self) -> bool {
        true
    }

    fn current_max_score(&self) -> f64 {
        if self.offset == 0 || self.past_end() {
            return f64::INFINITY;
        }
        self.result.doc_id as f64
    }

    fn max_score(&self) -> f64 {
        if self.fault == Fault::RisingListBound {
            return self.offset as f64 + 1.0;
        }
        f64::INFINITY
    }

    fn read_with_threshold(
        &mut self,
        min_competitive_score: MinCompetitiveScore,
    ) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        if self.fault == Fault::IgnoresThreshold {
            return self.read();
        }
        while self.read()?.is_some() {
            if !can_drop(self.current_max_score(), min_competitive_score) {
                return Ok(Some(&mut self.result));
            }
        }
        Ok(None)
    }
}

/// Wrap a [`Misbehaving`] iterator and drain it through the checker.
fn drain(fault: Fault) -> ContractChecker<Misbehaving<'static>> {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], fault));
    while it.read().expect("read must not fail").is_some() {}
    it
}

#[test]
fn misbehaving_without_fault_passes() {
    // `Conforming` is the benign configuration: it proves the mock
    // itself upholds the contract, so the `catches_*` panics below can only
    // come from each test's single fault.
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::Conforming));
    assert_eq!(assert_current_contract(&mut it), [1, 2]);
    assert_current_contract_via_skip_to(&mut it, 3);
}

#[test]
fn errors_are_handed_back_untouched() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::TimesOut));

    // A failed operation is not a contract violation: the checker forwards the
    // error and leaves its record of the position alone.
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
    assert!(matches!(it.skip_to(5), Err(RQEIteratorError::Stopped)));
}

#[test]
#[should_panic(expected = "current() must be None")]
fn catches_stale_current_past_end() {
    drain(Fault::StaleCurrentPastEnd);
}

#[test]
#[should_panic(expected = "at_eof() must be true")]
fn catches_eof_never_reported() {
    drain(Fault::NeverAtEof);
}

#[test]
#[should_panic(expected = "last_doc_id() must track")]
fn catches_lagging_last_doc_id() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::LaggingLastDocId));
    let _ = it.read();
}

#[test]
#[should_panic(expected = "must keep returning None")]
fn catches_yield_after_exhaustion() {
    let mut it = drain(Fault::YieldsAfterExhaustion);
    let _ = it.read();
}

#[test]
#[should_panic(expected = "broke the precondition")]
fn catches_backward_skip_licensed_by_a_stale_last_doc_id() {
    let mut it = ContractChecker::new(Misbehaving::new(
        vec![10, 20, 30],
        Fault::ForgetfulLastDocId,
    ));
    assert!(matches!(it.skip_to(30), Ok(Some(SkipToOutcome::Found(_)))));
    // The iterator now under-reports `last_doc_id()` as 0, which would license
    // this backward probe if the checker took its word for where it stands. It
    // tracks doc 30 itself, so the probe is rejected regardless.
    let _ = it.skip_to(20);
}

#[test]
#[should_panic(expected = "last_doc_id() must still report")]
fn catches_stale_last_doc_id_before_a_forward_skip() {
    let mut it = ContractChecker::new(Misbehaving::new(
        vec![10, 20, 30],
        Fault::ForgetfulLastDocId,
    ));
    assert!(matches!(it.skip_to(30), Ok(Some(SkipToOutcome::Found(_)))));
    // The probe itself is well-formed; the iterator having forgotten its
    // position is the violation.
    let _ = it.skip_to(40);
}

#[test]
#[should_panic(expected = "cannot yield anything by construction")]
fn catches_read_from_an_iterator_that_reports_eof_while_unread() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::EofWhileUnread));
    let _ = it.read();
}

#[test]
#[should_panic(expected = "cannot yield anything by construction")]
fn catches_skip_from_an_iterator_that_reports_eof_while_unread() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::EofWhileUnread));
    let _ = it.skip_to(2);
}

#[test]
#[should_panic(expected = "current: must be None on an iterator that reports at_eof()")]
fn catches_current_on_an_iterator_that_reports_eof_while_unread() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::EofWhileUnread));
    // Nothing has been read yet, so the only result the iterator could be
    // holding is one it promised it does not have.
    let _ = it.current();
}

#[test]
#[should_panic(expected = "must not claim the probed id")]
fn catches_skip_claiming_probed_id() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::ClaimsProbedId));
    let _ = it.skip_to(5);
}

#[test]
#[should_panic(expected = "must not claim the probed id")]
fn catches_failed_skip_claiming_probed_id() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::ClaimsProbedIdOnTimeout));
    // A skip that fails carries no result either, so it is under the same
    // obligation not to leave the probed id behind as its position.
    let _ = it.skip_to(5);
}

#[test]
#[should_panic(expected = "NotFound promises")]
fn catches_not_found_on_exact_match() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::NotFoundOnExactMatch));
    let _ = it.skip_to(2);
}

#[test]
#[should_panic(expected = "an exhausted state must not latch")]
fn catches_latched_rewind() {
    let mut it = drain(Fault::LatchedRewind);
    it.rewind();
}

#[test]
#[should_panic(expected = "same result object")]
fn catches_foreign_current() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::ForeignCurrent));
    let _ = it.read();
}

#[test]
#[should_panic(expected = "read: current() must be Some")]
fn catches_missing_current_on_a_yield() {
    let mut it = ContractChecker::new(Misbehaving::new(
        vec![1, 2],
        Fault::NoCurrentWhilePositioned,
    ));
    let _ = it.read();
}

#[test]
#[should_panic(expected = "current: must be Some")]
fn catches_current_dropped_after_a_yield() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::ForgetfulCurrent));
    // The result was there when `read` handed it out, so it takes a second
    // query to catch the iterator letting go of it.
    assert_eq!(it.read().unwrap().unwrap().doc_id, 1);
    let _ = it.current();
}

#[test]
#[should_panic(expected = "must be an upper bound")]
fn catches_underestimating_num_estimated() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2, 3], Fault::UnderEstimates));
    for _ in 0..3 {
        let _ = it.read();
    }
}

#[test]
#[should_panic(expected = "must be an upper bound")]
fn catches_estimate_shrinking_below_the_results_already_yielded() {
    // The estimate is a valid upper bound at every yield and only collapses
    // afterwards, so it takes reading it to catch this.
    let it = drain(Fault::ShrinkingEstimate);
    let _ = it.num_estimated();
}

/// [`revalidate_via_resume`](rqe_iterators_test_utils::revalidate_via_resume)
/// checks the resume contract that [`ContractChecker`] cannot see across a
/// suspend/resume cycle.
mod via_resume {
    use crate::utils::{Mock, MockResumeResult, ResumeFault};
    use rqe_iterators::{RQEIterator, TypeErasedRQEIterator};
    use rqe_iterators_test_utils::{MockContext, revalidate_via_resume};

    /// Read `reads` documents from a [`Mock`] over `[1, 2, 3]`, then resume it
    /// reporting `outcome` and committing `fault`. A fourth read runs it past
    /// the end.
    fn resume_with_fault(reads: usize, outcome: MockResumeResult, fault: ResumeFault) {
        let ctx = MockContext::new(0, 0);
        let guard = ctx.spec_read();
        let mut mock = Mock::new([1, 2, 3]);
        mock.data()
            .set_resume_result(outcome)
            .set_resume_fault(fault);
        for _ in 0..reads {
            let _ = mock.read().unwrap();
        }
        let _ = revalidate_via_resume(TypeErasedRQEIterator::new(Box::new(mock)), &guard);
    }

    #[test]
    #[should_panic(expected = "had run past its last result cannot come back")]
    fn catches_a_resume_that_revives_an_exhausted_iterator() {
        resume_with_fault(4, MockResumeResult::Ok, ResumeFault::LandsOn(3));
    }

    #[test]
    #[should_panic(expected = "must not move the position backwards")]
    fn catches_a_resume_that_moves_backwards() {
        resume_with_fault(2, MockResumeResult::Move, ResumeFault::LandsOn(1));
    }

    #[test]
    #[should_panic(expected = "Ok promises the same position, but last_doc_id() changed")]
    fn catches_an_ok_resume_that_moves() {
        resume_with_fault(1, MockResumeResult::Ok, ResumeFault::LandsOn(2));
    }

    #[test]
    #[should_panic(expected = "Ok promises the same position, but at_eof() changed")]
    fn catches_an_ok_resume_that_runs_out() {
        resume_with_fault(3, MockResumeResult::Ok, ResumeFault::RunsOut);
    }

    #[test]
    #[should_panic(
        expected = "an unpositioned (unread or exhausted) iterator came back with a current result"
    )]
    fn catches_an_ok_resume_that_invents_a_current_result() {
        resume_with_fault(4, MockResumeResult::Ok, ResumeFault::InventsCurrent);
    }

    #[test]
    #[should_panic(expected = "current() is not on last_doc_id()")]
    fn catches_an_ok_resume_that_misplaces_current() {
        resume_with_fault(1, MockResumeResult::Ok, ResumeFault::MisplacesCurrent);
    }

    #[test]
    #[should_panic(expected = "current() lost its result")]
    fn catches_an_ok_resume_that_loses_current() {
        resume_with_fault(1, MockResumeResult::Ok, ResumeFault::ForgetsCurrent);
    }

    #[test]
    #[should_panic(expected = "Moved past the last result, but current() still returns a result")]
    fn catches_a_moved_resume_past_the_end_that_keeps_current() {
        resume_with_fault(3, MockResumeResult::Move, ResumeFault::InventsCurrent);
    }

    #[test]
    #[should_panic(expected = "but current() is None")]
    fn catches_a_moved_resume_that_loses_current() {
        resume_with_fault(1, MockResumeResult::Move, ResumeFault::ForgetsCurrent);
    }

    #[test]
    #[should_panic(expected = "current() and last_doc_id() disagree on the position")]
    fn catches_a_moved_resume_that_misplaces_current() {
        resume_with_fault(1, MockResumeResult::Move, ResumeFault::MisplacesCurrent);
    }
}

fn min_score(value: f64) -> MinCompetitiveScore {
    MinCompetitiveScore::new(value).expect("a positive threshold")
}

#[test]
fn threshold_read_passes_competitive_results_and_eof() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2, 3, 4], Fault::Conforming));
    let mut yielded = Vec::new();
    while let Some(r) = it.read_with_threshold(min_score(3.0)).unwrap() {
        yielded.push(r.doc_id);
    }
    assert_eq!(yielded, [3, 4]);
    assert!(it.read_with_threshold(min_score(3.0)).unwrap().is_none());
}

#[test]
#[should_panic(expected = "read_with_threshold: yielded doc 1 whose bound 1 cannot reach")]
fn catches_threshold_read_yielding_below_the_threshold() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::IgnoresThreshold));
    let _ = it.read_with_threshold(min_score(2.0));
}

#[test]
#[should_panic(expected = "max_score: rose from 2 to 3 without a rewind or resume")]
fn catches_a_list_bound_that_rises() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::RisingListBound));
    let _ = it.read();
    let _ = it.max_score();
    let _ = it.read();
    let _ = it.max_score();
}

#[test]
fn a_rewind_lets_the_list_bound_rise_again() {
    let mut it = ContractChecker::new(Misbehaving::new(vec![1, 2], Fault::RisingListBound));
    let _ = it.read();
    assert_eq!(it.max_score(), 2.0);
    it.rewind();
    let _ = it.read();
    let _ = it.read();
    assert_eq!(it.max_score(), 3.0);
}

/// The [`FieldMaskMock`](crate::utils::FieldMaskMock) test helper survives a
/// suspend/resume cycle unchanged.
mod field_mask_mock {
    use crate::utils::FieldMaskMock;
    use rqe_iterators::{RQEIterator, RQESuspendedIterator, ResumeOutcome, TypeErasedRQEIterator};
    use rqe_iterators_test_utils::{MockContext, ResumeOutcomeExt, revalidate_via_resume};

    #[test]
    fn resumes_in_place() {
        let ctx = MockContext::new(0, 0);
        let guard = ctx.spec_read();
        let mut mock = Box::new(FieldMaskMock::new(vec![10, 20], 0x4));
        assert_eq!(mock.read().unwrap().unwrap().doc_id, 10);

        let suspended = mock.suspend();
        assert_eq!(suspended.last_doc_id(), 10);
        assert_eq!(suspended.num_estimated(), 2);
        let ResumeOutcome::Ok(mut mock) = suspended.resume(&guard).expect("resume failed") else {
            panic!("nothing changed, so the mock must resume in place");
        };

        let r = mock.read().unwrap().unwrap();
        assert_eq!((r.doc_id, r.field_mask), (20, 0x4));
    }

    #[test]
    fn stays_at_eof_across_resume() {
        let ctx = MockContext::new(0, 0);
        let guard = ctx.spec_read();
        let mut mock = TypeErasedRQEIterator::boxed(FieldMaskMock::new(vec![10], 0x4));
        assert_eq!(mock.read().unwrap().unwrap().doc_id, 10);
        assert!(matches!(mock.read(), Ok(None)));

        let mut mock = revalidate_via_resume(mock, &guard)
            .expect("resume failed")
            .expect_ok();
        assert!(mock.at_eof());
        assert!(matches!(mock.read(), Ok(None)));
    }

    #[cfg(not(miri))]
    #[test]
    fn suspended_prints_as_active() {
        rqe_iterators_test_utils::assert_suspended_prints_as_active(Box::new(FieldMaskMock::new(
            vec![10],
            0x1,
        )));
    }
}

/// A [`ContractChecker`] suspends and resumes its wrapped iterator in place,
/// and keeps checking it afterwards.
mod suspend_resume {
    use crate::utils::{Mock, MockResumeResult};
    use rqe_iterators::{RQEIterator, RQESuspendedIterator, ResumeOutcome};
    use rqe_iterators_test_utils::{ContractChecker, MockContext};

    /// Read `reads` documents from a checked [`Mock`] over `[1, 2, 3]`, then
    /// suspend it and resume it under `ctx`'s read lock reporting `outcome`.
    fn cycle(
        ctx: &MockContext,
        reads: usize,
        outcome: MockResumeResult,
    ) -> ResumeOutcome<Box<ContractChecker<Mock<'_, 3>>>> {
        let guard = ctx.spec_read();
        let mock = Mock::new([1, 2, 3]);
        mock.data().set_resume_result(outcome);
        let mut it = Box::new(ContractChecker::new(mock));
        for _ in 0..reads {
            let _ = it.read().unwrap();
        }
        let address = std::ptr::from_ref(it.inner()).addr();

        let outcome = it.suspend().resume(&guard).expect("resume failed");
        if let ResumeOutcome::Ok(it) | ResumeOutcome::Moved(it) = &outcome {
            assert_eq!(
                std::ptr::from_ref(it.inner()).addr(),
                address,
                "the wrapped iterator must keep its address across the cycle",
            );
        }
        outcome
    }

    #[test]
    fn ok_resume_keeps_the_position() {
        let ctx = MockContext::new(0, 0);
        let ResumeOutcome::Ok(mut it) = cycle(&ctx, 1, MockResumeResult::Ok) else {
            panic!("expected an Ok resume");
        };
        assert_eq!(it.current().unwrap().doc_id, 1);
        assert_eq!(it.read().unwrap().unwrap().doc_id, 2);
    }

    #[test]
    fn moved_resume_reanchors_on_the_new_position() {
        let ctx = MockContext::new(0, 0);
        let ResumeOutcome::Moved(mut it) = cycle(&ctx, 1, MockResumeResult::Move) else {
            panic!("expected a Moved resume");
        };
        // Without re-anchoring, the checker would still expect doc 1.
        assert_eq!(it.current().unwrap().doc_id, 2);
        assert_eq!(it.read().unwrap().unwrap().doc_id, 3);
    }

    #[test]
    fn moved_resume_past_the_end_reanchors_at_eof() {
        let ctx = MockContext::new(0, 0);
        let ResumeOutcome::Moved(mut it) = cycle(&ctx, 3, MockResumeResult::Move) else {
            panic!("expected a Moved resume");
        };
        // Without re-anchoring, the checker would still expect doc 3.
        assert!(it.current().is_none());
        assert!(it.read().unwrap().is_none());
    }

    #[test]
    fn aborted_resume_yields_nothing() {
        let ctx = MockContext::new(0, 0);
        assert!(matches!(
            cycle(&ctx, 1, MockResumeResult::Abort),
            ResumeOutcome::Aborted
        ));
    }

    #[test]
    fn a_resume_lets_the_list_bound_rise_again() {
        use crate::utils::blocked::{Block, Blocked};

        let ctx = MockContext::new(0, 0);
        let guard = ctx.spec_read();
        let leaf = Blocked::new(vec![Block::uniform(1..=4, 3.0)])
            .with_list_bound(0.0)
            .with_list_bound_until_resume(1.0);
        let it = Box::new(ContractChecker::new(leaf));
        assert_eq!(it.max_score(), 1.0);
        let ResumeOutcome::Ok(it) = it.suspend().resume(&guard).expect("resume failed") else {
            panic!("expected an Ok resume");
        };
        assert_eq!(it.max_score(), 3.0);
    }
}

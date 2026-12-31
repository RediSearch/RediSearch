/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! A wrapper that verifies the [`RQEIterator`] contract on every operation.
//!
//! [`assert_current_contract`](crate::assert_current_contract) and friends
//! drive an iterator through a *fixed* scenario and assert the contract along
//! the way. [`ContractChecker`] turns that inside out: it sits between the
//! test and the iterator under test, so *whatever* scenario the test drives —
//! including scenarios the fixed drains never reach — is checked on every
//! single operation, at the operation that commits the violation.

use std::{cell::Cell, ptr::NonNull};

use index_result::RSIndexResult;
use index_spec::IndexSpecReadGuard;
use rqe_core::DocId;
use rqe_iterators::{
    IteratorType, RQEIterator, RQEIteratorError, RQESuspendedIterator, ResumeOutcome,
    SkipToOutcome,
    boxed::{
        assert_layout_compatible, finish_resume_in_place, resume_child_slot_in_place,
        suspend_child_slot_in_place,
    },
};

/// Where the checker believes the wrapped iterator stands, updated on every
/// operation that can move it.
///
/// This is the checker's independent copy of the one piece of state the
/// [`RQEIterator`] contract revolves around; each subsequent operation is
/// checked against it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Position {
    /// No [`read`](RQEIterator::read)/[`skip_to`](RQEIterator::skip_to)
    /// outcome observed since construction or the last
    /// [`rewind`](RQEIterator::rewind).
    Unread,
    /// The last operation yielded a result with this doc id.
    On(DocId),
    /// An operation found nothing: the iterator ran past its last result.
    PastEnd,
}

/// How the doc ids a wrapped iterator yields between rewinds may progress.
///
/// The strict case is what composites rely on; the looser ones exist for the
/// leaves whose data source cannot promise it, and are opted into at
/// construction so the divergence is visible at the call site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ordering {
    /// Strictly ascending, the normal case.
    Strict,
    /// Ascending, but the same doc id may come out more than once: the index
    /// behind the iterator does not guarantee unique matches.
    NonDecreasing,
    /// Any order at all.
    Unordered,
}

/// An [`RQEIterator`] wrapper that forwards every operation to the wrapped
/// iterator and panics on the first contract violation.
///
/// Wrap the iterator under test right after constructing it, then drive the
/// wrapper exactly as you would have driven the iterator — the checks are a
/// side effect of normal use, so the test's assertions stay about *behaviour*
/// (which doc ids come out) while the wrapper owns the *contract* (how the
/// accessors must agree along the way).
///
/// # What is checked
///
/// Every rule below comes from the [`RQEIterator`] method contracts; the
/// wrapper holds its own [`Position`] record and checks each operation against
/// it.
///
/// - [`read`](RQEIterator::read)/[`skip_to`](RQEIterator::skip_to) yielding a
///   result: [`last_doc_id`](RQEIterator::last_doc_id) tracks it,
///   [`at_eof`](RQEIterator::at_eof) is `false`, and
///   [`current`](RQEIterator::current) returns the *same* result object.
/// - [`read`](RQEIterator::read)/[`skip_to`](RQEIterator::skip_to) finding
///   nothing: [`at_eof`](RQEIterator::at_eof) is `true`,
///   [`current`](RQEIterator::current) is `None` (not the stale last result),
///   and the exhausted state holds until [`rewind`](RQEIterator::rewind) — an
///   exhausted iterator must keep returning `None`.
/// - An iterator that reports [`at_eof`](RQEIterator::at_eof) while unread
///   cannot yield anything *by construction*, so it must never produce a
///   result before a [`rewind`](RQEIterator::rewind) — or after one.
/// - [`skip_to`](RQEIterator::skip_to): `Found` carries the requested id,
///   `NotFound` carries a strictly greater one, and a skip that found nothing
///   must not claim the probed id as its position. The *caller* precondition
///   `last_doc_id() < doc_id` is asserted too, so a misbehaving driver (e.g. a
///   parent iterator skipping backwards) is caught as well — against the
///   checker's own [`Position`] record, so an iterator that under-reports
///   [`last_doc_id`](RQEIterator::last_doc_id) cannot license a backward probe.
/// - [`rewind`](RQEIterator::rewind) restores the
///   [`at_eof`](RQEIterator::at_eof) answer observed at construction: the
///   exhausted state must not latch.
/// - Doc ids strictly ascend between rewinds — weakened to "never backwards"
///   by [`new_with_duplicates`](Self::new_with_duplicates), for a leaf whose
///   index does not promise unique matches, and dropped entirely by
///   [`new_unordered`](Self::new_unordered).
/// - The number of results yielded between rewinds never exceeds
///   [`num_estimated`](RQEIterator::num_estimated), which is documented as an
///   upper bound — checked both as results come out and whenever a caller reads
///   the estimate, since an estimate that shrinks below the count already
///   handed out breaks the bound just as much.
///
/// # Assumptions
///
/// - The iterator is wrapped *before* its first operation; the checker
///   calibrates its unread-state expectations at construction.
/// - The test does not change `doc_id` through the `&mut RSIndexResult`
///   references handed out; the checker records yielded ids and would
///   misattribute such a mutation to the iterator.
///
/// # Limitations
///
/// The checker verifies the read surface only; the suspend/resume guarantees
/// are asserted by [`revalidate_via_resume`](crate::revalidate_via_resume).
///
/// # Invariants
///
/// 1. `ContractChecker<I>` and
///    `ContractChecker<`[`I::Suspended`](RQEIterator::Suspended)`>` are
///    layout-compatible: the struct is `#[repr(C)]` and only `inner` changes
///    type.
#[expect(rustdoc::private_intra_doc_links)]
#[repr(C)]
pub struct ContractChecker<I> {
    inner: I,
    position: Position,
    /// The [`at_eof`](RQEIterator::at_eof) answer observed at construction.
    /// [`rewind`](RQEIterator::rewind) must restore it, and it must not drift
    /// while [`Position::Unread`]: `false` for almost every iterator, `true`
    /// only for those that cannot yield anything *by construction* (e.g.
    /// [`Empty`](rqe_iterators::Empty)).
    at_eof_when_unread: bool,
    /// Results yielded since construction or the last
    /// [`rewind`](RQEIterator::rewind), to check against
    /// [`num_estimated`](RQEIterator::num_estimated).
    yielded: usize,
    /// How yielded doc ids may progress between rewinds.
    ordering: Ordering,
    /// The lowest [`max_score`](RQEIterator::max_score) reported since construction or the last
    /// [`rewind`](RQEIterator::rewind) or resume, which a later report must not exceed.
    max_score: Cell<f64>,
}

impl<'index, I: RQEIterator<'index>> ContractChecker<I> {
    /// Run `read` or `read_with_threshold` on the inner iterator, checking the same contract for
    /// both.
    fn checked_read(
        &mut self,
        op: &'static str,
        read: impl FnOnce(&mut I) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError>,
    ) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        let previous = self.position;
        let outcome = read(&mut self.inner)?
            .map(|result| (result.doc_id, result as *const RSIndexResult<'index>));
        match outcome {
            None => {
                self.after_exhaustion(op);
                Ok(None)
            }
            Some((id, yielded)) => {
                assert_ne!(
                    previous,
                    Position::PastEnd,
                    "{op}: an exhausted iterator must keep returning None, but it yielded doc \
                     {id}",
                );
                self.assert_may_yield_while_unread(op, previous, id);
                if let Position::On(previous_id) = previous {
                    match self.ordering {
                        Ordering::Strict => assert!(
                            id > previous_id,
                            "{op}: doc ids must strictly ascend between rewinds, but {id} follows \
                             {previous_id} — wrap an iterator that repeats a doc id with \
                             `ContractChecker::new_with_duplicates`, or a deliberately unordered \
                             one with `new_unordered`",
                        ),
                        Ordering::NonDecreasing => assert!(
                            id >= previous_id,
                            "{op}: doc ids must not descend between rewinds, but {id} follows \
                             {previous_id}",
                        ),
                        Ordering::Unordered => {}
                    }
                }
                Ok(Some(self.after_yield(op, id, yielded)))
            }
        }
    }

    /// Wrap a freshly-constructed iterator whose doc ids ascend strictly
    /// between rewinds — the normal case, relied upon by every composite.
    pub fn new(inner: I) -> Self {
        Self::with_ordering(inner, Ordering::Strict)
    }

    /// Wrap a freshly-constructed iterator that walks its doc ids in ascending
    /// order but may yield the same one more than once, because the index
    /// behind it does not guarantee unique matches (e.g.
    /// [`GeoShape`](rqe_iterators::geo_shape::GeoShape) over the R-tree).
    ///
    /// The ordering check weakens to "never backwards"; everything else is
    /// checked as for [`new`](Self::new).
    pub fn new_with_duplicates(inner: I) -> Self {
        Self::with_ordering(inner, Ordering::NonDecreasing)
    }

    /// Wrap a freshly-constructed iterator that legitimately yields doc ids
    /// out of order (e.g.
    /// [`IdListUnsorted`](rqe_iterators::id_list::IdListUnsorted)), skipping
    /// the ordering check entirely.
    pub fn new_unordered(inner: I) -> Self {
        Self::with_ordering(inner, Ordering::Unordered)
    }

    fn with_ordering(inner: I, ordering: Ordering) -> Self {
        let at_eof_when_unread = inner.at_eof();
        Self {
            inner,
            position: Position::Unread,
            at_eof_when_unread,
            yielded: 0,
            ordering,
            max_score: Cell::new(f64::INFINITY),
        }
    }

    /// Consume the checker, returning the wrapped iterator.
    pub fn into_inner(self) -> I {
        self.inner
    }

    /// Borrow the wrapped iterator, for a test that asserts on API beyond
    /// [`RQEIterator`] while driving it — e.g. a
    /// [`Profile`](rqe_iterators::profile::Profile)'s counters.
    ///
    /// Read-only on purpose: there is no `inner_mut`, because a mutation the
    /// checker cannot observe would leave its [`Position`] record describing an
    /// iterator that has since moved, and the panic would land on the next
    /// innocent operation.
    pub const fn inner(&self) -> &I {
        &self.inner
    }

    /// Checks shared by every operation that lands the iterator on a result:
    /// the position accessors must agree with the doc id just handed out, and
    /// [`current`](RQEIterator::current) must return the very same result
    /// object (`yielded` is its address). Returns that result, re-borrowed,
    /// for the caller to hand out.
    #[track_caller]
    fn assert_positioned_on(
        &mut self,
        op: &str,
        id: DocId,
        yielded: *const RSIndexResult<'index>,
    ) -> &mut RSIndexResult<'index> {
        assert_eq!(
            self.inner.last_doc_id(),
            id,
            "{op}: last_doc_id() must track the result just handed out (doc {id})",
        );
        assert!(
            !self.inner.at_eof(),
            "{op}: at_eof() must be false while positioned on doc {id}, including on the last \
             result",
        );
        self.position = Position::On(id);
        let current = self
            .inner
            .current()
            .unwrap_or_else(|| panic!("{op}: current() must be Some while positioned on doc {id}"));
        assert_eq!(
            current.doc_id, id,
            "{op}: current() must agree with the result just handed out (doc {id})",
        );
        assert!(
            std::ptr::eq(yielded, current),
            "{op}: current() must hand back the same result object the operation returned, not a \
             different one",
        );
        current
    }

    /// [`assert_positioned_on`](Self::assert_positioned_on) plus the
    /// yield-count bound, for operations that yield a *new* result rather
    /// than re-report the current one.
    #[track_caller]
    fn after_yield(
        &mut self,
        op: &str,
        id: DocId,
        yielded: *const RSIndexResult<'index>,
    ) -> &mut RSIndexResult<'index> {
        self.yielded += 1;
        self.assert_estimate_bounds_yields(op);
        self.assert_positioned_on(op, id, yielded)
    }

    /// The yield-count bound: results handed out since the last
    /// [`rewind`](RQEIterator::rewind) may never exceed
    /// [`num_estimated`](RQEIterator::num_estimated), documented as an upper
    /// bound. Checked as each result comes out *and* whenever a caller reads
    /// the estimate — an estimate that shrinks below the count already handed
    /// out breaks the bound wherever it is observed.
    #[track_caller]
    fn assert_estimate_bounds_yields(&self, op: &str) -> usize {
        let estimated = self.inner.num_estimated();
        assert!(
            self.yielded <= estimated,
            "{op}: {} results yielded since the last rewind exceeds num_estimated() = \
             {estimated}, which must be an upper bound",
            self.yielded,
        );
        estimated
    }

    /// Panic if an iterator that reported [`at_eof`](RQEIterator::at_eof) while
    /// unread produced a result anyway. That answer is reserved for iterators
    /// that cannot yield anything *by construction*, whatever the data, so it
    /// is a promise about every position — not a state a read can talk its way
    /// out of.
    #[track_caller]
    fn assert_may_yield_while_unread(&self, op: &str, previous: Position, id: DocId) {
        if previous == Position::Unread {
            assert!(
                !self.at_eof_when_unread,
                "{op}: an iterator that reports at_eof() while unread cannot yield anything by \
                 construction, but it produced doc {id}",
            );
        }
    }

    /// Checks shared by every operation that ran the iterator past its last
    /// result: both EOF oracles must report it.
    #[track_caller]
    fn after_exhaustion(&mut self, op: &str) {
        assert!(
            self.inner.at_eof(),
            "{op}: at_eof() must be true once the operation has found nothing",
        );
        assert!(
            self.inner.current().is_none(),
            "{op}: current() must be None once the iterator has run past its last result — not \
             the stale last result",
        );
        self.position = Position::PastEnd;
    }
}

impl<I: rqe_iterators::profile_print::ProfilePrint> rqe_iterators::profile_print::ProfilePrint
    for ContractChecker<I>
{
    fn print_profile(
        &self,
        map: &mut redis_reply::MapBuilder<'_>,
        ctx: &mut rqe_iterators::profile_print::ProfilePrintCtx<'_>,
    ) {
        self.inner.print_profile(map, ctx);
    }
}

impl<'index, I: RQEIterator<'index>> RQEIterator<'index> for ContractChecker<I> {
    type Suspended = ContractChecker<I::Suspended>;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        const { assert_layout_compatible::<Self, Self::Suspended>() };
        let raw = NonNull::new(Box::into_raw(self)).expect("Box pointers are non-null");
        // SAFETY: `raw` came from `Box::into_raw`, so the projection stays within
        // the allocation and creates no reference.
        let inner = unsafe { &raw mut (*raw.as_ptr()).inner };
        let inner = NonNull::new(inner).expect("a field of a non-null allocation is non-null");
        // SAFETY: `inner` points at the valid, exclusively-owned wrapped
        // iterator, and the allocation is only read as `Self::Suspended` below.
        unsafe { suspend_child_slot_in_place(inner) };
        // SAFETY: `inner` now holds `I::Suspended`, so by invariant 1 the
        // allocation is a valid `ContractChecker<I::Suspended>`.
        unsafe { Box::from_raw(raw.cast::<Self::Suspended>().as_ptr()) }
    }

    #[track_caller]
    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        match self.position {
            Position::Unread => {
                let at_eof = self.inner.at_eof();
                assert_eq!(
                    at_eof, self.at_eof_when_unread,
                    "current: at_eof() changed from {} to {at_eof} without any read or skip_to",
                    self.at_eof_when_unread,
                );
                let current = self.inner.current();
                if at_eof {
                    // Only an iterator that is empty by construction is at EOF
                    // while unread, and such an iterator has nothing current.
                    assert!(
                        current.is_none(),
                        "current: must be None on an iterator that reports at_eof() while unread",
                    );
                }
                current
            }
            Position::On(id) => {
                assert!(
                    !self.inner.at_eof(),
                    "current: at_eof() must be false while positioned on doc {id}",
                );
                let current = self.inner.current().unwrap_or_else(|| {
                    panic!("current: must be Some while positioned on doc {id}")
                });
                assert_eq!(
                    current.doc_id, id,
                    "current: must still return the result last yielded (doc {id})",
                );
                Some(current)
            }
            Position::PastEnd => {
                assert!(
                    self.inner.at_eof(),
                    "current: at_eof() must be true once the iterator has run past its last \
                     result",
                );
                assert!(
                    self.inner.current().is_none(),
                    "current: must be None once the iterator has run past its last result — not \
                     the stale last result",
                );
                None
            }
        }
    }

    #[track_caller]
    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        self.checked_read("read", |inner| inner.read())
    }

    #[track_caller]
    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        let previous = self.position;
        // The precondition is checked against the checker's own record of where
        // the iterator stands, not the iterator's self-report: an implementation
        // that under-reports `last_doc_id()` must not be able to license a probe
        // that walks the position backwards, which would then let a lower
        // document through every downstream check.
        let last = match previous {
            Position::On(id) => id,
            Position::Unread | Position::PastEnd => self.inner.last_doc_id(),
        };
        assert!(
            last < doc_id,
            "skip_to({doc_id}): the caller broke the precondition last_doc_id() < doc_id — \
             last_doc_id() is {last}",
        );
        if let Position::On(id) = previous {
            assert_eq!(
                self.inner.last_doc_id(),
                id,
                "skip_to({doc_id}): last_doc_id() must still report the result last yielded (doc \
                 {id})",
            );
        }
        let outcome = match self.inner.skip_to(doc_id) {
            Ok(outcome) => outcome,
            Err(error) => {
                assert_ne!(
                    self.inner.last_doc_id(),
                    doc_id,
                    "skip_to({doc_id}): a skip that carries no result must not claim the probed \
                     id as its position",
                );
                return Err(error);
            }
        };
        let summary = outcome.map(|outcome| match outcome {
            SkipToOutcome::Found(result) => {
                (true, result.doc_id, result as *const RSIndexResult<'index>)
            }
            SkipToOutcome::NotFound(result) => {
                (false, result.doc_id, result as *const RSIndexResult<'index>)
            }
        });
        match summary {
            None => {
                assert_ne!(
                    self.inner.last_doc_id(),
                    doc_id,
                    "skip_to({doc_id}): a skip that found nothing must not claim the probed id \
                     as its position — a parent reads that as \"the child holds this document\"",
                );
                self.after_exhaustion("skip_to");
                Ok(None)
            }
            Some((found, id, yielded)) => {
                assert_ne!(
                    previous,
                    Position::PastEnd,
                    "skip_to({doc_id}): an iterator that had run past its last result must keep \
                     finding nothing, but it produced doc {id}",
                );
                self.assert_may_yield_while_unread("skip_to", previous, id);
                if found {
                    assert_eq!(
                        id, doc_id,
                        "skip_to({doc_id}): Found promises a result at the requested id, got \
                         {id}",
                    );
                } else {
                    assert!(
                        id > doc_id,
                        "skip_to({doc_id}): NotFound promises the first result *greater* than \
                         the requested id, got {id}",
                    );
                }
                let current = self.after_yield("skip_to", id, yielded);
                Ok(Some(if found {
                    SkipToOutcome::Found(current)
                } else {
                    SkipToOutcome::NotFound(current)
                }))
            }
        }
    }

    #[track_caller]
    fn rewind(&mut self) {
        self.inner.rewind();
        self.position = Position::Unread;
        self.yielded = 0;
        self.max_score.set(f64::INFINITY);
        assert_eq!(
            self.inner.at_eof(),
            self.at_eof_when_unread,
            "rewind: must restore the at_eof() answer the iterator gave when freshly constructed \
             ({}) — an exhausted state must not latch",
            self.at_eof_when_unread,
        );
    }

    #[track_caller]
    fn num_estimated(&self) -> usize {
        self.assert_estimate_bounds_yields("num_estimated")
    }

    #[track_caller]
    fn last_doc_id(&self) -> DocId {
        let last = self.inner.last_doc_id();
        if let Position::On(id) = self.position {
            assert_eq!(
                last, id,
                "last_doc_id: must report the id of the result last yielded",
            );
        }
        last
    }

    #[track_caller]
    fn at_eof(&self) -> bool {
        let at_eof = self.inner.at_eof();
        match self.position {
            Position::Unread => assert_eq!(
                at_eof, self.at_eof_when_unread,
                "at_eof: changed from {} to {at_eof} without any read or skip_to",
                self.at_eof_when_unread,
            ),
            Position::On(id) => assert!(
                !at_eof,
                "at_eof: must be false while positioned on doc {id}, including on the last \
                 result",
            ),
            Position::PastEnd => assert!(
                at_eof,
                "at_eof: must be true once the iterator has run past its last result",
            ),
        }
        at_eof
    }

    fn type_(&self) -> IteratorType {
        self.inner.type_()
    }

    fn intersection_sort_weight(&self, prioritize_union_children: bool) -> f64 {
        self.inner
            .intersection_sort_weight(prioritize_union_children)
    }

    fn reports_score_bounds(&self) -> bool {
        self.inner.reports_score_bounds()
    }

    fn current_max_score(&self) -> f64 {
        self.inner.current_max_score()
    }

    fn current_block_bound(&self) -> Option<rqe_iterators::score_bound::BlockBound> {
        self.inner.current_block_bound()
    }

    #[track_caller]
    fn max_score(&self) -> f64 {
        let bound = self.inner.max_score();
        let lowest = self.max_score.get();
        assert!(
            bound <= lowest,
            "max_score: rose from {lowest} to {bound} without a rewind or resume",
        );
        if bound < lowest {
            self.max_score.set(bound);
        }
        bound
    }

    fn read_with_threshold(
        &mut self,
        min_competitive_score: rqe_iterators::score_bound::MinCompetitiveScore,
    ) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        let yielded = self
            .checked_read("read_with_threshold", |inner| {
                inner.read_with_threshold(min_competitive_score)
            })?
            .is_some();
        if !yielded {
            return Ok(None);
        }
        let bound = self.inner.current_max_score();
        // Not `!can_drop`, which a NaN bound passes: this is the result processor's own check.
        assert!(
            bound >= min_competitive_score.get(),
            "read_with_threshold: yielded doc {} whose bound {bound} cannot reach \
             {min_competitive_score:?}",
            self.inner.last_doc_id(),
        );
        Ok(self.inner.current())
    }
}

impl<'query, S: RQESuspendedIterator<'query>> RQESuspendedIterator<'query> for ContractChecker<S> {
    type Resumed<'index>
        = ContractChecker<S::Resumed<'index>>
    where
        'query: 'index;

    /// A resume that moves the wrapped iterator re-anchors the checker's
    /// position record where it landed.
    fn resume<'index>(
        self: Box<Self>,
        guard: &IndexSpecReadGuard<'index>,
    ) -> Result<ResumeOutcome<Box<Self::Resumed<'index>>>, RQEIteratorError>
    where
        'query: 'index,
    {
        let raw = Box::into_raw(self);
        // SAFETY: `raw` came from `Box::into_raw`, so the projection stays within
        // the allocation and creates no reference.
        let inner = unsafe { &raw mut (*raw).inner };
        let inner = NonNull::new(inner).expect("a field of a non-null allocation is non-null");
        // SAFETY: `inner` points at the valid, exclusively-owned suspended
        // iterator; `finish_resume_in_place` handles each outcome's slot state.
        let outcome = unsafe { resume_child_slot_in_place(inner, guard) };
        // SAFETY: 1. `raw` came from `Box::into_raw` and nothing borrows it.
        // 2. `outcome` is the payload's; no other field needs dropping.
        // 3. By invariant 1, a resumed `inner` makes the allocation a valid
        // `ContractChecker<S::Resumed<'index>>`.
        let outcome = unsafe { finish_resume_in_place::<_, Self::Resumed<'index>>(raw, outcome) }?;
        // A resumed iterator may bound more than before: its index may have gained documents.
        if let ResumeOutcome::Ok(checker) | ResumeOutcome::Moved(checker) = &outcome {
            checker.max_score.set(f64::INFINITY);
        }
        Ok(match outcome {
            ResumeOutcome::Moved(mut checker) => {
                checker.position = if checker.inner.at_eof() {
                    Position::PastEnd
                } else {
                    Position::On(checker.inner.last_doc_id())
                };
                ResumeOutcome::Moved(checker)
            }
            outcome => outcome,
        })
    }

    fn last_doc_id(&self) -> DocId {
        self.inner.last_doc_id()
    }

    fn num_estimated(&self) -> usize {
        self.inner.num_estimated()
    }
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{cell::RefCell, rc::Rc, time::Duration};

use index_result::{RSIndexResult, RSOffsetSlice};
use rqe_core::{DocId, RS_FIELDMASK_ALL};

use super::past_end_cursor;
use rqe_iterators::{IteratorType, RQEIterator, WildcardIterator};

/// Test iterator used in unit tests that expect an [`RQEIterator`]
/// child which produces a fixed sequence of document identifiers.
///
/// `Mock` simulates a very small posting list:
///
/// * It owns a fixed array of document ids that must be sorted in
///   increasing order.
/// * Calls to [`RQEIterator::read`] walk that array from left to right
///   and copy the current id into a reusable [`RSIndexResult`] that is
///   stored inside the iterator.
/// * Calls to [`RQEIterator::skip_to`] advance `next_index` until it
///   reaches the requested id or the first id that is greater than it.
///
/// The iterator is intentionally simple and deterministic so that
/// higher level iterators can be tested without depending on the
/// actual inverted index implementation.  For example it is used as
/// the child iterator in the `Optional` iterator tests to verify
/// interaction between real and virtual results, end of input handling
/// and validation.
///
/// The iterator also owns a [`MockData`] value that is stored inside a
/// reference counted cell.  Test code can obtain a handle to this
/// state through [`Mock::data`] in order to:
///
/// * Inspect how many times [`RQEIterator::revalidate`] was called.
/// * Inspect how many times [`RQEIterator::read`] was called.
/// * Configure what [`RQEIterator::revalidate`] will return through
///   [`MockData::set_revalidate_result`].
/// * Configure an error that will be returned once the iterator
///   reaches the end of the document ids through
///   [`MockData::set_error_at_done`].
///
/// Taken from the C++tests in
/// `tests/cpptests/iterator_util.h`.
///
/// `#[repr(C)]` so that `Mock<'index, N>` and [`MockSuspended<N>`] are
/// layout-compatible: `suspend`/`resume` relabel the same heap allocation
/// between the two via [`Box::from_raw`], which is only sound if both have a
/// fixed, matching field layout (default repr may order distinct types
/// differently even when their fields match).
#[repr(C)]
pub struct Mock<'index, const N: usize> {
    result: RSIndexResult<'index>,
    doc_ids: [DocId; N],
    /// One term position per document, or `None` for a virtual (non-term) result.
    ///
    /// Each value must be in the range `1..=127`: values in that range are their own
    /// single-byte LEB128 varint encoding, so the byte can be passed directly to
    /// [`RSOffsetSlice::from_slice`] without a separate encoding step.
    positions: Option<[u8; N]>,
    /// One numeric value per document, or `None` for a virtual (non-numeric) result.
    values: Option<[f64; N]>,
    /// Index of the next document to serve, [`past_end_cursor`] once a
    /// `read`/`skip_to` ran past the last one.
    next_index: usize,
    data: MockData,
}

/// Error that can be injected into a [`Mock`] from tests.
///
/// This type is intentionally small and is translated into the
/// public [`rqe_iterators::RQEIteratorError`] type through
/// [`MockIteratorError::as_rqe_iterator_error`].
///
/// This allows tests to
/// express expectations in terms of the real error type while still
/// using a simple local enum to control behaviour.
#[derive(Debug, Clone, Copy)]
pub(crate) enum MockIteratorError {
    /// Simulate a timeout in the child iterator.
    ///
    /// Optionally introduce an actual delay of the specified [`Duration`].
    /// Note that this blocks the current thread. This delay is happening
    /// right before the error is returned for the `skip_to` / `read` call.
    TimeoutError(Option<Duration>),
}

impl MockIteratorError {
    /// Convert this mock error into the public [`rqe_iterators::RQEIteratorError`] type.
    ///
    /// This helper keeps the mock specific error type private to the
    /// test utilities while still surfacing the correct error value to
    /// production code and test assertions.
    fn into_rqe_iterator_error(self) -> rqe_iterators::RQEIteratorError {
        match self {
            Self::TimeoutError(opt_delay) => {
                if let Some(delay) = opt_delay {
                    std::thread::sleep(delay);
                }
                rqe_iterators::RQEIteratorError::Stopped
            }
        }
    }
}

/// Shared mutable test state that belongs to a [`Mock`].
///
/// The value is reference counted so that:
///
/// * The iterator can own it.
/// * Tests can keep their own handle obtained through
///   [`Mock::data`] and observe or mutate the state while the
///   iterator is in use.
///
/// Most tests treat `MockData` as a light weight handle that can be
/// cloned cheaply and passed around by value.
pub struct MockData(Rc<RefCell<MockDataInternal>>);

impl MockData {
    /// Create a new [`MockData`] instance with default behaviour.
    ///
    /// The initial state is:
    ///
    /// * `revalidate_result` set to [`MockRevalidateResult::Ok`].
    /// * `validation_count` equal to zero.
    /// * `read_count` equal to zero.
    /// * `error_at_done` set to `None` which means no error will be
    ///   raised at end of input.
    fn new() -> Self {
        Self(Rc::new(RefCell::new(MockDataInternal {
            revalidate_result: MockRevalidateResult::default(),
            validation_count: 0,
            read_count: 0,
            error_at_done: None,
            error_on_skip_to: None,
            resume_error: None,
            delays: Vec::new(),
            force_read_none: false,
            resume_reseeks_past_end: false,
            revalidate_reseeks_to: None,
            revalidate_moves_in_place: false,
            profile_label: c"MOCK",
            resume_relocates: false,
            drop_count: 0,
            suspended_drop_count: 0,
        })))
    }

    /// Make `resume` reproduce an inverted-index re-seek that runs off the end.
    ///
    /// A plain [`MockRevalidateResult::Move`] models a resume that lands on a
    /// later document. The real inverted-index iterators have a second, quite
    /// different `Moved` shape that no mock could express: when GC invalidates
    /// the cached block offset, `RawInvIndIterator::resume_in_place` *rewinds*
    /// and then re-seeks to the last doc id. If that seek finds nothing, the
    /// iterator ends up at EOF with `last_doc_id()` reset to `0` — its
    /// pre-suspend position is gone rather than advanced.
    ///
    /// That matters because a composite cannot recognise this case by comparing
    /// the child's pre- and post-resume `last_doc_id`: the cached id went
    /// backwards, not forwards. Only [`RQEIterator::current`] returning `None`
    /// identifies it.
    ///
    /// When set, `resume` ignores the configured [`MockRevalidateResult`] and
    /// reports `Moved` with the iterator rewound and past its end.
    pub fn set_resume_reseeks_past_end(&mut self, reseeks_past_end: bool) -> &mut Self {
        self.0.borrow_mut().resume_reseeks_past_end = reseeks_past_end;
        self
    }

    /// Make `revalidate` reproduce an inverted-index re-seek after a GC cycle.
    ///
    /// A plain [`MockRevalidateResult::Move`] models a revalidation that steps to
    /// the next document. The inverted-index iterators do something else: when the
    /// cached block offset may have been invalidated, `revalidate` *rewinds* and
    /// then seeks back to the position it held. `rewind` clears the past-the-end
    /// state, so this resurrects an *exhausted* iterator — it comes back live on
    /// whatever the seek lands on. That landing is at or after the child's own old
    /// position, but says nothing about where the parent composite moved to
    /// meanwhile, which is what makes the state impossible to express with `Move`.
    ///
    /// `doc_id` is the document the seek lands on and must be one the mock holds.
    /// Landing back on the pre-revalidation position reports `Ok` (the seek found
    /// it); any other landing reports `Moved`.
    pub fn set_revalidate_reseeks_to(&mut self, doc_id: Option<DocId>) -> &mut Self {
        self.0.borrow_mut().revalidate_reseeks_to = doc_id;
        self
    }

    /// Make `revalidate` and `resume` report a move onto the position the mock
    /// already holds, as an iterator may to hand back a republished result
    /// object.
    pub fn set_revalidate_moves_in_place(&mut self, in_place: bool) -> &mut Self {
        self.0.borrow_mut().revalidate_moves_in_place = in_place;
        self
    }

    /// Set the `Type` the mock prints in a profile, so a test can tell mocks apart.
    pub fn set_profile_label(&mut self, label: &'static std::ffi::CStr) -> &mut Self {
        self.0.borrow_mut().profile_label = label;
        self
    }

    /// Make `resume` hand back the resumed mock in a new allocation, breaking
    /// the in-place contract, to check that the contract is enforced.
    pub fn set_resume_relocates(&mut self, relocates: bool) -> &mut Self {
        self.0.borrow_mut().resume_relocates = relocates;
        self
    }

    /// Configure the result that [`Mock::revalidate`] will report.
    ///
    /// This value is read on every call to `revalidate` of the owning
    /// iterator.  Tests can update it at any time to change how the
    /// iterator reacts to validation requests.
    pub fn set_revalidate_result(&mut self, result: MockRevalidateResult) -> &mut Self {
        self.0.borrow_mut().revalidate_result = result;
        self
    }

    /// Configure the error that is returned once the iterator reaches
    /// end of input.
    ///
    /// If `maybe_err` is `Some`, the next call to [`RQEIterator::read`]
    /// or [`RQEIterator::skip_to`] that reaches end of the document id
    /// array will immediately return that error instead of `Ok(None)`.
    ///
    /// If `maybe_err` is `None`, end of input is reported as `Ok(None)`.
    pub fn set_error_at_done(&mut self, maybe_err: Option<MockIteratorError>) -> &mut Self {
        self.0.borrow_mut().error_at_done = maybe_err;
        self
    }

    /// Configure an error that [`RQEIterator::skip_to`] returns in place of
    /// seeking, while the iterator still holds documents at or past the target.
    ///
    /// [`set_error_at_done`](Self::set_error_at_done) only fires once the
    /// documents run out, which is the case where a caller guessing "not here"
    /// happens to be right. This one models the interesting failure — a leaf
    /// hitting the query deadline or an IO error mid-seek — so a parent that
    /// swallows the error is caught guessing about a document that *is* present.
    ///
    /// The position is left untouched, as the contract requires of a skip that
    /// carries no result.
    pub fn set_error_on_skip_to(&mut self, maybe_err: Option<MockIteratorError>) -> &mut Self {
        self.0.borrow_mut().error_on_skip_to = maybe_err;
        self
    }

    /// Configure an error that the suspended counterpart's
    /// [`RQESuspendedIterator::resume`](rqe_iterators::RQESuspendedIterator::resume)
    /// will return instead of resuming.
    ///
    /// This simulates a child whose revalidation-via-resume fails (rather than
    /// aborts or moves), so tests can exercise the error-propagation branch of
    /// iterators that wrap a child across the suspend/resume cycle.
    pub fn set_error_on_resume(&mut self, maybe_err: Option<MockIteratorError>) -> &mut Self {
        self.0.borrow_mut().resume_error = maybe_err;
        self
    }

    /// Configure a delay that should be introduced since the given index,
    /// either in a [`RQEIterator::read`] or [`RQEIterator::skip_to`] call
    /// for the [`Mock`] iterator.
    pub fn add_delay_since_index(&mut self, index: DocId, delay: Duration) -> &mut Self {
        {
            let mut data = self.0.borrow_mut();
            data.delays.push((index, delay));
            data.delays.sort_by_cached_key(|(idx, _delay)| *idx);
        }

        self
    }

    /// Number of times [`Mock::revalidate`] was called.
    ///
    /// This counter is incremented whenever the owning iterator calls
    /// `revalidate` on its child.  Tests use this to assert that a
    /// particular code path triggers the expected number of validation
    /// attempts.
    pub fn revalidate_count(&self) -> usize {
        self.0.borrow().validation_count
    }

    /// Number of times the mock has been dropped, active or suspended, to check
    /// that an iterator is freed exactly once.
    pub fn drop_count(&self) -> usize {
        self.0.borrow().drop_count
    }

    /// Number of those drops that happened while suspended, as a [`MockSuspended`].
    pub fn suspended_drop_count(&self) -> usize {
        self.0.borrow().suspended_drop_count
    }

    /// Force the next call to `read()` to return `None` even if not at EOF.
    ///
    /// This simulates an iterator that reports `None` from `read()` while it still
    /// holds documents. The `None` is fabricated rather than a genuine end, so the
    /// mock's past-the-end bookkeeping is deliberately left untouched.
    ///
    /// The flag is automatically cleared after one use.
    pub fn set_force_read_none(&mut self, force: bool) -> &mut Self {
        self.0.borrow_mut().force_read_none = force;
        self
    }

    /// Number of times [`Mock::read`] was called.
    ///
    /// This counter is incremented whenever the owning iterator calls
    /// `read` or performs a `skip_to` that internally delegates to
    /// `read`.  It is useful when tests need to verify how often a
    /// child iterator was advanced.
    pub fn read_count(&self) -> usize {
        self.0.borrow().read_count
    }
}

struct MockDataInternal {
    revalidate_result: MockRevalidateResult,
    validation_count: usize,
    read_count: usize,
    error_at_done: Option<MockIteratorError>,
    /// Error returned by `skip_to` in place of seeking, *without* running out
    /// of documents. See [`MockData::set_error_on_skip_to`].
    error_on_skip_to: Option<MockIteratorError>,
    /// Error returned by the suspended counterpart's `resume` instead of
    /// resuming. See [`MockData::set_error_on_resume`].
    resume_error: Option<MockIteratorError>,
    delays: Vec<(DocId, Duration)>,
    /// If true, the next call to `read()` will return `None` even if not at EOF.
    /// Simulates Inverted Index iterators that discover EOF only when `read()` is called.
    force_read_none: bool,
    /// If true, `resume` rewinds and reports `Moved` past the end — see
    /// [`MockData::set_resume_reseeks_past_end`].
    resume_reseeks_past_end: bool,
    /// Document `revalidate` rewinds and re-seeks onto — see
    /// [`MockData::set_revalidate_reseeks_to`].
    revalidate_reseeks_to: Option<DocId>,
    /// If true, `revalidate` reports `Moved` without moving — see
    /// [`MockData::set_revalidate_moves_in_place`].
    revalidate_moves_in_place: bool,
    /// See [`MockData::set_profile_label`].
    profile_label: &'static std::ffi::CStr,
    /// See [`MockData::set_resume_relocates`].
    resume_relocates: bool,
    /// See [`MockData::drop_count`].
    drop_count: usize,
    /// See [`MockData::suspended_drop_count`].
    suspended_drop_count: usize,
}

impl MockDataInternal {
    fn delay_if_index_limit_reached(&mut self, idx: DocId) {
        // assumes that these delays are sorted in ascending order,
        // as guaranteed by the [`MockData::add_delay_since_index`] method.

        if let Some((limit, delay)) = self.delays.get(0).copied()
            && idx >= limit
        {
            self.delays.remove(0);
            std::thread::sleep(delay);
        }
    }
}

/// Result configured through [`MockData`] that controls what
/// [`Mock::revalidate`] reports.
///
/// The enum mirrors the conceptual outcomes of validation that are
/// relevant for the higher level iterators under test.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MockRevalidateResult {
    #[default]
    Ok,
    Abort,
    Move,
    /// Revalidation ran out of time, e.g. while re-seeking the index after a GC cycle.
    TimedOut,
    /// Revalidation failed to read from the index.
    IoError,
}

impl MockRevalidateResult {
    /// The error this outcome stands for, or `None` if it is one of the successful ones.
    ///
    /// Both revalidation and resume report a failure the same way — as an `Err` that leaves the
    /// iterator unusable — so both paths funnel their failing outcomes through here.
    fn as_error(self) -> Option<rqe_iterators::RQEIteratorError> {
        match self {
            Self::TimedOut => Some(rqe_iterators::RQEIteratorError::Stopped),
            Self::IoError => Some(rqe_iterators::RQEIteratorError::IoError(
                std::io::Error::other("mock revalidation failure"),
            )),
            Self::Ok | Self::Abort | Self::Move => None,
        }
    }
}

impl<'index, const N: usize> Mock<'index, N> {
    /// Create a new [`Mock`] over a fixed array of document ids.
    ///
    /// The ids in `doc_ids` must be sorted in increasing order because
    /// the iterator assumes monotonic forward progress when serving
    /// `read` and `skip_to` calls.
    ///
    /// The internal [`RSIndexResult`] is created as a virtual result
    /// with weight equal to `1.0` and field mask set to
    /// `RS_FIELDMASK_ALL`.  Each call to `read` or `skip_to` overwrites
    /// `doc_id` in that single result instance.
    pub fn new(doc_ids: [DocId; N]) -> Self {
        debug_assert!(doc_ids.is_sorted(), "Mock Iterator API assumes sorted list");
        Self {
            result: RSIndexResult::build_virt()
                .weight(1.)
                .field_mask(RS_FIELDMASK_ALL)
                .build(),
            doc_ids,
            positions: None,
            values: None,
            next_index: 0,
            data: MockData::new(),
        }
    }

    /// Like [`Mock::new`], but each document carries a term position (valid range `1..=127`).
    /// The result produced for each document will be a `Term` record instead of a virtual one,
    pub fn new_with_positions(doc_ids: [DocId; N], positions: [u8; N]) -> Self {
        debug_assert!(
            positions.iter().all(|&p| (1..=127).contains(&p)),
            "positions must be in 1..=127 (single-byte varint range)"
        );
        // Written as a mutation rather than `..Self::new(doc_ids)`: struct update syntax moves the
        // remaining fields out of the base value, which `Drop for Mock` forbids.
        let mut mock = Self::new(doc_ids);
        mock.positions = Some(positions);
        mock
    }

    /// Like [`Mock::new`], but each document carries a numeric value. The result produced for
    /// each document will be a numeric record instead of a virtual one.
    pub fn new_with_values(doc_ids: [DocId; N], values: [f64; N]) -> Self {
        let mut mock = Self::new(doc_ids);
        mock.values = Some(values);
        mock
    }

    /// Return a handle to the shared [`MockData`] of this iterator.
    ///
    /// The returned value clones the underlying `Rc` so it is cheap to
    /// copy and can outlive any particular borrow of the iterator.
    /// Mutations performed through this handle are immediately visible
    /// to the iterator and to other handles that were cloned from it.
    pub fn data(&self) -> MockData {
        MockData(self.data.0.clone())
    }

    /// Replace `self.result` with the appropriate result for the document at `index`.
    ///
    /// If positions are configured, builds a term result with owned offsets for
    /// that document. With values configured, updates the numeric result in
    /// place, as real readers do. Otherwise updates the virtual result's doc id.
    fn set_result(&mut self, index: usize) {
        let doc_id = self.doc_ids[index];
        if let Some(positions) = self.positions {
            let pos_byte = [positions[index]];
            let offsets = RSOffsetSlice::from_slice(&pos_byte).to_owned();
            self.result = RSIndexResult::build_term()
                .doc_id(doc_id)
                .weight(1.)
                .field_mask(RS_FIELDMASK_ALL)
                .owned_record(None, offsets)
                .build();
        } else if let Some(values) = self.values {
            set_numeric_result(&mut self.result, doc_id, values[index]);
        } else {
            self.result.doc_id = doc_id;
        }
    }

    /// Whether a `read`/`skip_to` has already run past the last document — the
    /// state behind [`RQEIterator::current`] and [`RQEIterator::at_eof`].
    fn past_end(&self) -> bool {
        self.next_index == past_end_cursor(N)
    }

    /// Whether the next `read` would find nothing, which is what the internal
    /// `read`/`skip_to` decisions turn on.
    ///
    /// Already true while the mock sits on its final document, hence separate
    /// from [`Self::past_end`].
    fn no_more_docs(&self) -> bool {
        self.next_index >= N
    }
}

impl<const N: usize> Drop for Mock<'_, N> {
    fn drop(&mut self) {
        self.data.0.borrow_mut().drop_count += 1;
    }
}

impl<'index, const N: usize> RQEIterator<'index> for Mock<'index, N> {
    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        if self.past_end() {
            return None;
        }
        Some(&mut self.result)
    }

    fn read(
        &mut self,
    ) -> Result<Option<&mut RSIndexResult<'index>>, rqe_iterators::RQEIteratorError> {
        {
            let mut data = self.data.0.borrow_mut();
            data.read_count += 1;

            // Check if we should force return None (simulating misbehaving iterator)
            if data.force_read_none {
                data.force_read_none = false; // Clear after one use
                // Deliberately not recorded as past the end: only the `None` is
                // fabricated, the mock still has documents to serve.
                return Ok(None);
            }

            if self.no_more_docs() {
                return if let Some(err) = data.error_at_done {
                    Err(err.into_rqe_iterator_error())
                } else {
                    self.next_index = past_end_cursor(N);
                    Ok(None)
                };
            }
        }

        self.set_result(self.next_index);
        self.next_index += 1;

        self.data
            .0
            .borrow_mut()
            .delay_if_index_limit_reached(self.result.doc_id);

        Ok(Some(&mut self.result))
    }

    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<rqe_iterators::SkipToOutcome<'_, 'index>>, rqe_iterators::RQEIteratorError>
    {
        let mut data = self.data.0.borrow_mut();

        data.read_count += 1;

        // `skip_to` must be called with a target strictly past the current
        // position; re-skipping to (or below) `last_doc_id()` is a contract
        // violation, mirroring the real iterator's
        // `debug_assert!(self.last_doc_id() < doc_id)` (see
        // `rqe_iterators::inverted_index::core`). Resume-driven re-skips
        // `rewind()` first — exactly like the real `revalidate` path — so they
        // never target the current position.
        debug_assert!(
            self.last_doc_id() < doc_id,
            "skip_to called with a target at or below the current position"
        );

        // Fails the seek without moving: the documents are still there, the
        // iterator just could not reach them. See
        // [`MockData::set_error_on_skip_to`].
        if let Some(err) = data.error_on_skip_to {
            return Err(err.into_rqe_iterator_error());
        }

        if self.no_more_docs() {
            return if let Some(err) = data.error_at_done {
                Err(err.into_rqe_iterator_error())
            } else {
                self.next_index = past_end_cursor(N);
                Ok(None)
            };
        }

        while self.next_index < N && self.doc_ids[self.next_index] < doc_id {
            data.delay_if_index_limit_reached(self.doc_ids[self.next_index]);
            self.next_index += 1;
        }

        data.read_count -= 1; // Decrement the read count before calling Read
        drop(data);

        Ok(self.read()?.map(|result| {
            if result.doc_id == doc_id {
                rqe_iterators::SkipToOutcome::Found(result)
            } else {
                rqe_iterators::SkipToOutcome::NotFound(result)
            }
        }))
    }

    fn revalidate(
        &mut self,
        _spec: &index_spec::IndexSpecReadGuard,
    ) -> Result<rqe_iterators::RQEValidateStatus<'_, 'index>, rqe_iterators::RQEIteratorError> {
        let (revalidate_result, reseeks_to, moves_in_place) = {
            let mut data = self.data.0.borrow_mut();
            data.validation_count += 1;
            (
                data.revalidate_result,
                data.revalidate_reseeks_to,
                data.revalidate_moves_in_place,
            )
        };

        // A failing outcome ends the call before any of the repositioning below: it leaves the
        // iterator indeterminate, which is exactly what the caller is told by the `Err`.
        if let Some(err) = revalidate_result.as_error() {
            return Err(err);
        }

        if moves_in_place && !self.past_end() {
            return Ok(rqe_iterators::RQEValidateStatus::Moved {
                current: Some(&mut self.result),
            });
        }

        // Rewind-and-re-seek takes precedence: it describes the whole outcome,
        // including where the mock ends up. See
        // [`MockData::set_revalidate_reseeks_to`].
        if let Some(target) = reseeks_to {
            let index = self
                .doc_ids
                .iter()
                .position(|&id| id == target)
                .expect("the re-seek target must be one of the mock's documents");
            let was_at = self.last_doc_id();
            self.set_result(index);
            self.next_index = index + 1;

            return Ok(if target == was_at {
                rqe_iterators::RQEValidateStatus::Ok
            } else {
                rqe_iterators::RQEValidateStatus::Moved {
                    current: Some(&mut self.result),
                }
            });
        }

        Ok(match revalidate_result {
            MockRevalidateResult::Ok => rqe_iterators::RQEValidateStatus::Ok,
            MockRevalidateResult::Abort => rqe_iterators::RQEValidateStatus::Aborted,
            MockRevalidateResult::Move => {
                if self.next_index < N {
                    // Simulate a move by incrementing nextIndex
                    self.set_result(self.next_index);
                    self.next_index += 1;
                    rqe_iterators::RQEValidateStatus::Moved {
                        current: Some(&mut self.result),
                    }
                } else {
                    // The move ran off the end, leaving the iterator unpositioned.
                    self.next_index = past_end_cursor(N);
                    rqe_iterators::RQEValidateStatus::Moved { current: None }
                }
            }
            MockRevalidateResult::TimedOut | MockRevalidateResult::IoError => {
                unreachable!("failing outcomes returned above")
            }
        })
    }

    fn rewind(&mut self) {
        self.next_index = 0;
        self.result.doc_id = 0;

        let mut data = self.data.0.borrow_mut();
        data.read_count = 0;
    }

    fn num_estimated(&self) -> usize {
        N
    }

    fn last_doc_id(&self) -> DocId {
        self.result.doc_id
    }

    fn at_eof(&self) -> bool {
        self.past_end()
    }

    #[inline(always)]
    fn type_(&self) -> IteratorType {
        IteratorType::Mock
    }

    fn intersection_sort_weight(&self, _prioritize_union_children: bool) -> f64 {
        1.0
    }
}

impl<'index, const N: usize> WildcardIterator<'index> for Mock<'index, N> {}

impl<const N: usize> rqe_iterators::profile_print::ProfilePrint for Mock<'_, N> {
    fn print_profile(
        &self,
        map: &mut redis_reply::MapBuilder<'_>,
        _ctx: &mut rqe_iterators::profile_print::ProfilePrintCtx<'_>,
    ) {
        map.kv_simple_string(c"Type", self.data.0.borrow().profile_label);
    }
}

/// Suspended counterpart of [`Mock`].
///
/// Tests that drive the suspend/resume cycle need the inner iterator type to
/// implement [`rqe_iterators::RQEIteratorBoxed`]. The Mock holds no real index
/// borrows (its `result` is a freshly-built [`RSIndexResult`] over owned data),
/// so the suspended counterpart is byte-identical to the active form at any
/// lifetime.
///
/// `#[repr(C)]` so the layout matches [`Mock`] for the `suspend`/`resume`
/// pointer relabel (see [`Mock`]).
#[repr(C)]
pub struct MockSuspended<const N: usize> {
    result: RSIndexResult<'static>,
    doc_ids: [DocId; N],
    positions: Option<[u8; N]>,
    values: Option<[f64; N]>,
    next_index: usize,
    data: MockData,
}

// A wrapper that is suspended when C frees it drops this form, not `Mock`, so it has to count too.
impl<const N: usize> Drop for MockSuspended<N> {
    fn drop(&mut self) {
        let mut data = self.data.0.borrow_mut();
        data.drop_count += 1;
        data.suspended_drop_count += 1;
    }
}

// Compile-time proof that the `Mock` and `MockSuspended` are layout-identical.
const _: () = {
    use std::mem::offset_of;

    const SIZE: usize = 5;
    type A<'a> = Mock<'a, SIZE>;
    type S = MockSuspended<SIZE>;

    // Every field starts at the same offset.
    assert!(offset_of!(A, result) == offset_of!(S, result));
    assert!(offset_of!(A, doc_ids) == offset_of!(S, doc_ids));
    assert!(offset_of!(A, positions) == offset_of!(S, positions));
    assert!(offset_of!(A, values) == offset_of!(S, values));
    assert!(offset_of!(A, next_index) == offset_of!(S, next_index));
    assert!(offset_of!(A, data) == offset_of!(S, data));

    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

impl<'index, const N: usize> rqe_iterators::RQEIteratorBoxed<'index> for Mock<'index, N> {
    type Suspended = MockSuspended<N>;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        let raw = Box::into_raw(self);
        // SAFETY: `Mock<'index, N>` and `MockSuspended<N>` have identical layout
        // (lifetime parameter is phantom in this test helper). Box::from_raw
        // reuses the same heap allocation.
        unsafe { Box::from_raw(raw as *mut MockSuspended<N>) }
    }
}

impl<'query, const N: usize> rqe_iterators::RQESuspendedIterator<'query> for MockSuspended<N> {
    type Resumed<'a>
        = Mock<'a, N>
    where
        'query: 'a;

    fn resume<'a>(
        mut self: Box<Self>,
        _guard: &index_spec::IndexSpecReadGuard<'a>,
    ) -> Result<rqe_iterators::ResumeOutcome<Box<Mock<'a, N>>>, rqe_iterators::RQEIteratorError>
    where
        'query: 'a,
    {
        // Honour the [`MockRevalidateResult`] configured on the mock's
        // [`MockData`] — mirrors what `Mock::revalidate` does on the legacy
        // path, so tests driving suspend/resume see the same per-mock
        // outcomes as before.
        let (revalidate_result, resume_error, reseeks_past_end, moves_in_place, relocates) = {
            let mut data = self.data.0.borrow_mut();
            data.validation_count += 1;
            (
                data.revalidate_result,
                data.resume_error,
                data.resume_reseeks_past_end,
                data.revalidate_moves_in_place,
                data.resume_relocates,
            )
        };
        // Injected resume failure (see `MockData::set_error_on_resume`): drop the
        // suspended mock and surface the error, mirroring a real child whose
        // revalidation-via-resume fails.
        if let Some(err) = resume_error {
            return Err(err.into_rqe_iterator_error());
        }
        // A failing revalidation outcome means the same thing on this path: consume the suspended
        // mock and report the error, materializing no active iterator.
        if let Some(err) = revalidate_result.as_error() {
            return Err(err);
        }
        if reseeks_past_end {
            // Reproduce `RawInvIndIterator::resume_in_place` on a GC-invalidated
            // offset whose re-seek finds nothing: rewind, then end up at EOF with
            // the cached doc id reset to 0 rather than advanced. See
            // `MockData::set_resume_reseeks_past_end`.
            self.result.doc_id = 0;
            self.next_index = past_end_cursor(N);
            let raw = Box::into_raw(self);
            // SAFETY: `MockSuspended<N>` and `Mock<'a, N>` are layout-identical,
            // which the `const _: ()` block above [`Mock::suspend`] proves by
            // asserting that every field offset, the size and the alignment agree
            // (the lifetime is phantom in this helper, so it cannot affect layout).
            // This `from_raw` re-takes ownership of the allocation the `into_raw`
            // above just released, so the box is neither aliased nor leaked.
            let active = unsafe { Box::from_raw(raw as *mut Mock<'a, N>) };
            return Ok(rqe_iterators::ResumeOutcome::Moved(active));
        }
        let moved = match revalidate_result {
            // See `MockData::set_revalidate_moves_in_place`.
            _ if moves_in_place && self.next_index != past_end_cursor(N) => true,
            MockRevalidateResult::Ok => false,
            MockRevalidateResult::Move => {
                if self.next_index < N {
                    // Rebuild the full result (doc_id + offsets for positioned
                    // mocks), mirroring `Mock::set_result` on the legacy
                    // `revalidate` path. Without this, positioned mocks would
                    // carry stale offsets after a resume-driven move.
                    let index = self.next_index;
                    let doc_id = self.doc_ids[index];
                    if let Some(positions) = self.positions {
                        let pos_byte = [positions[index]];
                        let offsets = RSOffsetSlice::from_slice(&pos_byte).to_owned();
                        self.result = RSIndexResult::build_term()
                            .doc_id(doc_id)
                            .weight(1.)
                            .field_mask(RS_FIELDMASK_ALL)
                            .owned_record(None, offsets)
                            .build();
                    } else if let Some(values) = self.values {
                        set_numeric_result(&mut self.result, doc_id, values[index]);
                    } else {
                        self.result.doc_id = doc_id;
                    }
                    self.next_index += 1;
                } else {
                    // The move ran off the end, leaving the resumed iterator
                    // unpositioned.
                    self.next_index = past_end_cursor(N);
                }
                true
            }
            // Unrecoverable: drop the suspended mock, materialize no active iterator.
            MockRevalidateResult::Abort => return Ok(rqe_iterators::ResumeOutcome::Aborted),
            MockRevalidateResult::TimedOut | MockRevalidateResult::IoError => {
                unreachable!("failing outcomes returned above")
            }
        };
        let raw = Box::into_raw(self);
        // SAFETY: layout-identical (see [`Mock::suspend`]).
        let mut active = unsafe { Box::from_raw(raw as *mut Mock<'a, N>) };
        if relocates {
            active = Box::new(*active);
        }
        Ok(if moved {
            rqe_iterators::ResumeOutcome::Moved(active)
        } else {
            rqe_iterators::ResumeOutcome::Ok(active)
        })
    }

    fn last_doc_id(&self) -> DocId {
        // Mirror the active `Mock::last_doc_id`, which returns `result.doc_id`.
        // Suspend copies `result` into `_result`, so this matches exactly;
        // composite resume compares children via this value.
        self.result.doc_id
    }

    fn num_estimated(&self) -> usize {
        self.doc_ids.len()
    }
}

/// The numeric record a [`Mock`] built by [`Mock::new_with_values`] yields.
/// Point `result` at `(doc_id, value)`, reusing it when it is already numeric
/// so that whatever a caller left on it, such as metrics, carries over.
fn set_numeric_result(result: &mut RSIndexResult<'_>, doc_id: DocId, value: f64) {
    match result.as_numeric_mut() {
        Some(number) => *number = value,
        None => *result = numeric_result(doc_id, value),
    }
    result.doc_id = doc_id;
}

fn numeric_result<'index>(doc_id: DocId, value: f64) -> RSIndexResult<'index> {
    RSIndexResult::build_numeric(value)
        .doc_id(doc_id)
        .weight(1.)
        .field_mask(RS_FIELDMASK_ALL)
        .build()
}

/// Dynamic-size variant of [`Mock`] that uses a [`Vec`] instead of a fixed array.
///
/// This is useful when the document IDs are determined at runtime.
///
/// `#[repr(C)]` so that `MockVec<'index>` and [`MockVecSuspended`] are
/// layout-compatible for the `suspend`/`resume` pointer relabel (see [`Mock`]).
#[repr(C)]
pub struct MockVec<'index> {
    result: RSIndexResult<'index>,
    doc_ids: Vec<DocId>,
    /// Index of the next document to serve, [`past_end_cursor`] once a
    /// `read`/`skip_to` ran past the last one.
    next_index: usize,
    data: MockData,
}

impl<'index> MockVec<'index> {
    /// Create a new [`MockVec`] from a vector of document ids.
    ///
    /// The ids must be sorted in increasing order.
    pub fn new(doc_ids: Vec<DocId>) -> Self {
        debug_assert!(doc_ids.is_sorted(), "MockVec API assumes sorted list");
        Self {
            result: RSIndexResult::build_virt()
                .weight(1.)
                .field_mask(RS_FIELDMASK_ALL)
                .build(),
            doc_ids,
            next_index: 0,
            data: MockData::new(),
        }
    }

    /// Create a boxed [`MockVec`] as a trait object.
    pub fn new_boxed(doc_ids: Vec<DocId>) -> Box<dyn RQEIterator<'index> + 'index> {
        Box::new(Self::new(doc_ids))
    }

    /// Whether a `read`/`skip_to` has already run past the last document — the
    /// state behind [`RQEIterator::current`] and [`RQEIterator::at_eof`].
    fn past_end(&self) -> bool {
        self.next_index == past_end_cursor(self.doc_ids.len())
    }

    /// Whether the next `read` would find nothing, which is what the internal
    /// `read`/`skip_to` decisions turn on.
    ///
    /// Already true while the mock sits on its final document, hence separate
    /// from [`Self::past_end`].
    fn no_more_docs(&self) -> bool {
        self.next_index >= self.doc_ids.len()
    }
}

impl<'index> RQEIterator<'index> for MockVec<'index> {
    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        if self.past_end() {
            return None;
        }
        Some(&mut self.result)
    }

    fn read(
        &mut self,
    ) -> Result<Option<&mut RSIndexResult<'index>>, rqe_iterators::RQEIteratorError> {
        {
            let mut data = self.data.0.borrow_mut();
            data.read_count += 1;

            if data.force_read_none {
                data.force_read_none = false;
                return Ok(None);
            }

            if self.no_more_docs() {
                return if let Some(err) = data.error_at_done {
                    Err(err.into_rqe_iterator_error())
                } else {
                    self.next_index = past_end_cursor(self.doc_ids.len());
                    Ok(None)
                };
            }
        }

        self.result.doc_id = self.doc_ids[self.next_index];
        self.next_index += 1;

        self.data
            .0
            .borrow_mut()
            .delay_if_index_limit_reached(self.result.doc_id);

        Ok(Some(&mut self.result))
    }

    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<rqe_iterators::SkipToOutcome<'_, 'index>>, rqe_iterators::RQEIteratorError>
    {
        let mut data = self.data.0.borrow_mut();

        data.read_count += 1;

        // See `Mock::skip_to` — the target must be strictly past the current
        // position, mirroring the real iterator's
        // `debug_assert!(self.last_doc_id() < doc_id)`.
        debug_assert!(
            self.last_doc_id() < doc_id,
            "skip_to called with a target at or below the current position"
        );

        // See `Mock::skip_to` and [`MockData::set_error_on_skip_to`].
        if let Some(err) = data.error_on_skip_to {
            return Err(err.into_rqe_iterator_error());
        }

        let n = self.doc_ids.len();
        if self.no_more_docs() {
            return if let Some(err) = data.error_at_done {
                Err(err.into_rqe_iterator_error())
            } else {
                self.next_index = past_end_cursor(n);
                Ok(None)
            };
        }

        while self.next_index < n && self.doc_ids[self.next_index] < doc_id {
            data.delay_if_index_limit_reached(self.doc_ids[self.next_index]);
            self.next_index += 1;
        }

        data.read_count -= 1;
        drop(data);

        Ok(self.read()?.map(|result| {
            if result.doc_id == doc_id {
                rqe_iterators::SkipToOutcome::Found(result)
            } else {
                rqe_iterators::SkipToOutcome::NotFound(result)
            }
        }))
    }

    fn revalidate(
        &mut self,
        _spec: &index_spec::IndexSpecReadGuard,
    ) -> Result<rqe_iterators::RQEValidateStatus<'_, 'index>, rqe_iterators::RQEIteratorError> {
        let revalidate_result = {
            let mut data = self.data.0.borrow_mut();
            data.validation_count += 1;
            data.revalidate_result
        };

        // See `Mock::revalidate`: a failing outcome ends the call, leaving the iterator
        // indeterminate.
        if let Some(err) = revalidate_result.as_error() {
            return Err(err);
        }

        let n = self.doc_ids.len();
        Ok(match revalidate_result {
            MockRevalidateResult::Ok => rqe_iterators::RQEValidateStatus::Ok,
            MockRevalidateResult::Abort => rqe_iterators::RQEValidateStatus::Aborted,
            MockRevalidateResult::Move => {
                if self.next_index < n {
                    self.result.doc_id = self.doc_ids[self.next_index];
                    self.next_index += 1;
                    rqe_iterators::RQEValidateStatus::Moved {
                        current: Some(&mut self.result),
                    }
                } else {
                    // The move ran off the end, leaving the iterator unpositioned.
                    self.next_index = past_end_cursor(n);
                    rqe_iterators::RQEValidateStatus::Moved { current: None }
                }
            }
            MockRevalidateResult::TimedOut | MockRevalidateResult::IoError => {
                unreachable!("failing outcomes returned above")
            }
        })
    }

    fn rewind(&mut self) {
        self.next_index = 0;
        self.result.doc_id = 0;

        let mut data = self.data.0.borrow_mut();
        data.read_count = 0;
    }

    fn num_estimated(&self) -> usize {
        self.doc_ids.len()
    }

    fn last_doc_id(&self) -> DocId {
        self.result.doc_id
    }

    fn at_eof(&self) -> bool {
        self.past_end()
    }

    #[inline(always)]
    fn type_(&self) -> IteratorType {
        IteratorType::Mock
    }

    fn intersection_sort_weight(&self, _prioritize_union_children: bool) -> f64 {
        1.0
    }
}

/// Suspended counterpart of [`MockVec`].
///
/// Layout-identical to [`MockVec`] (the lifetime parameter is purely phantom
/// in this test helper: `result` is a freshly-built [`RSIndexResult`] over
/// owned data).
///
/// `#[repr(C)]` so the layout matches [`MockVec`] for the `suspend`/`resume`
/// pointer relabel (see [`Mock`]).
#[repr(C)]
pub struct MockVecSuspended {
    result: RSIndexResult<'static>,
    doc_ids: Vec<DocId>,
    next_index: usize,
    data: MockData,
}

// Compile-time proof that the `MockVec` and `MockVecSuspended` are layout-identical.
const _: () = {
    use std::mem::offset_of;

    type A<'a> = MockVec<'a>;
    type S = MockVecSuspended;

    // Every field starts at the same offset.
    assert!(offset_of!(A, result) == offset_of!(S, result));
    assert!(offset_of!(A, doc_ids) == offset_of!(S, doc_ids));
    assert!(offset_of!(A, next_index) == offset_of!(S, next_index));
    assert!(offset_of!(A, data) == offset_of!(S, data));

    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

impl<'index> rqe_iterators::RQEIteratorBoxed<'index> for MockVec<'index> {
    type Suspended = MockVecSuspended;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        let raw = Box::into_raw(self);
        // SAFETY: `MockVec<'index>` and `MockVecSuspended` have identical layout
        // (lifetime parameter is phantom in this test helper).
        unsafe { Box::from_raw(raw as *mut MockVecSuspended) }
    }
}

impl<'query> rqe_iterators::RQESuspendedIterator<'query> for MockVecSuspended {
    type Resumed<'a>
        = MockVec<'a>
    where
        'query: 'a;

    fn resume<'a>(
        mut self: Box<Self>,
        _guard: &index_spec::IndexSpecReadGuard<'a>,
    ) -> Result<rqe_iterators::ResumeOutcome<Box<MockVec<'a>>>, rqe_iterators::RQEIteratorError>
    where
        'query: 'a,
    {
        // Honour the [`MockRevalidateResult`] configured on the mock's
        // [`MockData`] — mirrors what `MockVec::revalidate` does on the legacy
        // path, so tests driving suspend/resume see the same per-mock
        // outcomes as before.
        let (revalidate_result, resume_error) = {
            let mut data = self.data.0.borrow_mut();
            data.validation_count += 1;
            (data.revalidate_result, data.resume_error)
        };
        // Injected resume failure (see `MockData::set_error_on_resume`): drop the
        // suspended mock and surface the error, mirroring a real child whose
        // revalidation-via-resume fails.
        if let Some(err) = resume_error {
            return Err(err.into_rqe_iterator_error());
        }
        // A failing revalidation outcome means the same thing on this path: consume the suspended
        // mock and report the error, materializing no active iterator.
        if let Some(err) = revalidate_result.as_error() {
            return Err(err);
        }
        let moved = match revalidate_result {
            MockRevalidateResult::Ok => false,
            MockRevalidateResult::Move => {
                if self.next_index < self.doc_ids.len() {
                    // Mirror `MockVec::revalidate`'s Move path: advance to the
                    // next doc id. `MockVec` results are always virtual (no
                    // offsets), so setting `doc_id` alone is sufficient.
                    self.result.doc_id = self.doc_ids[self.next_index];
                    self.next_index += 1;
                } else {
                    // The move ran off the end, leaving the resumed iterator
                    // unpositioned.
                    self.next_index = past_end_cursor(self.doc_ids.len());
                }
                true
            }
            // Unrecoverable: drop the suspended mock, materialize no active iterator.
            MockRevalidateResult::Abort => return Ok(rqe_iterators::ResumeOutcome::Aborted),
            MockRevalidateResult::TimedOut | MockRevalidateResult::IoError => {
                unreachable!("failing outcomes returned above")
            }
        };
        let raw = Box::into_raw(self);
        // SAFETY: layout-identical (see [`MockVec::suspend`]).
        let active = unsafe { Box::from_raw(raw as *mut MockVec<'a>) };
        Ok(if moved {
            rqe_iterators::ResumeOutcome::Moved(active)
        } else {
            rqe_iterators::ResumeOutcome::Ok(active)
        })
    }

    fn last_doc_id(&self) -> DocId {
        // Mirror the active `MockVec::last_doc_id`, which returns `result.doc_id`.
        self.result.doc_id
    }

    fn num_estimated(&self) -> usize {
        self.doc_ids.len()
    }
}

const CONTRACT_DOCS: [DocId; 5] = [10, 20, 30, 50, 80];

#[test]
fn mock_upholds_current_contract() {
    use rqe_iterators_test_utils::{assert_current_contract, assert_current_contract_via_skip_to};
    let mut it = Mock::new(CONTRACT_DOCS);
    assert_eq!(assert_current_contract(&mut it), CONTRACT_DOCS);
    assert_current_contract_via_skip_to(&mut it, 81);
}

#[test]
fn mock_vec_upholds_current_contract() {
    use rqe_iterators_test_utils::{assert_current_contract, assert_current_contract_via_skip_to};
    let mut it = MockVec::new(CONTRACT_DOCS.to_vec());
    assert_eq!(assert_current_contract(&mut it), CONTRACT_DOCS);
    assert_current_contract_via_skip_to(&mut it, 81);
}

impl<const N: usize> rqe_iterators::profile_print::ProfilePrint for MockSuspended<N> {
    fn print_profile(
        &self,
        map: &mut redis_reply::MapBuilder<'_>,
        _ctx: &mut rqe_iterators::profile_print::ProfilePrintCtx<'_>,
    ) {
        map.kv_simple_string(c"Type", self.data.0.borrow().profile_label);
    }
}

impl rqe_iterators::profile_print::ProfilePrint for MockVec<'_> {
    fn print_profile(
        &self,
        map: &mut redis_reply::MapBuilder<'_>,
        _ctx: &mut rqe_iterators::profile_print::ProfilePrintCtx<'_>,
    ) {
        map.kv_simple_string(c"Type", c"MOCK VEC");
    }
}

impl rqe_iterators::profile_print::ProfilePrint for MockVecSuspended {
    fn print_profile(
        &self,
        map: &mut redis_reply::MapBuilder<'_>,
        _ctx: &mut rqe_iterators::profile_print::ProfilePrintCtx<'_>,
    ) {
        map.kv_simple_string(c"Type", c"MOCK VEC");
    }
}

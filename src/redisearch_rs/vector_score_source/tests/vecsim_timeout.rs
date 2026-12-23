/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Timeout-propagation tests for [`VectorScoreSource`], ported from
//! `test_vecsim.py::TestTimeoutReached`.
//!
//! These live in their **own test binary** (hence their own process) on
//! purpose. They install a *process-global* VecSim timeout callback
//! (`VecSim_SetStopCallbackFunction`) set to always-timed-out, which any
//! concurrent VecSim query in the same process would observe. The rest of the
//! suite (`tests/integration/*`) is full of VecSim query tests; keeping the
//! timeout tests out of that binary means the global mutation can never reach a
//! query test, regardless of the harness — `cargo nextest` (process-per-test),
//! `cargo test`, or the coverage lane's `cargo llvm-cov test` (multithreaded
//! libtest, one process). See MOD-16948 / PR #10493: relying on nextest's
//! process isolation alone left the coverage lane racy.
//!
//! Within this binary the two tests are still serialized against each other,
//! because one test's teardown (restoring the no-op callback) would otherwise
//! clear the always-timed-out callback another test is still asserting on.

use std::{
    num::NonZeroUsize,
    sync::{Mutex, MutexGuard, PoisonError},
};

use rqe_core::DocId;
use rqe_iterators::{RQEIterator, RQEIteratorError};
use top_k::{ScoreSource as _, TopKIterator, TopKMode};
use vector_score_source::new_vector_top_k_unfiltered;
use vector_score_source::test_utils::{MockTimeout, TestIndex, asc, make_child, uniform_blob};

// Provide stubs for C symbols that the linked C archive references but that
// these tests never exercise (Redis module API surface).
redis_mock::mock_or_stub_missing_redis_c_symbols!();
extern crate redisearch_rs;

/// Serializes the two timeout tests against each other: both install a
/// process-global always-timed-out callback and restore the no-op on drop, so
/// running them concurrently could let one test's teardown clear the callback
/// while the other is still asserting on it.
static TIMEOUT_TEST_LOCK: Mutex<()> = Mutex::new(());

/// Acquire [`TIMEOUT_TEST_LOCK`] for the caller's scope, recovering from a
/// poisoned lock so a genuinely failing test surfaces its own panic instead of
/// cascading into the sibling test.
#[must_use]
fn serialize() -> MutexGuard<'static, ()> {
    TIMEOUT_TEST_LOCK
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// From `test_vecsim.py::TestTimeoutReached` (KNN branch).
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn unfiltered_propagates_timeout() {
    // Acquire before enable() so the global-callback mutation stays exclusive;
    // released after `_mock` restores the callback (reverse drop order).
    let _serial = serialize();
    let (n, k, dim) = (100, 10, 4);
    let index = TestIndex::hnsw(n, dim);
    let _mock = MockTimeout::enable();

    let source = index.source(uniform_blob(n as f32, dim), n, k, n);
    let mut it = new_vector_top_k_unfiltered(source, NonZeroUsize::new(k).unwrap());

    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
}

/// From `test_vecsim.py::TestTimeoutReached` (hybrid BATCHES branch).
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn batches_propagates_timeout() {
    // Acquire before enable() so the global-callback mutation stays exclusive;
    // released after `_mock` restores the callback (reverse drop order).
    let _serial = serialize();
    let (n, k, dim) = (100, 10, 4);
    let index = TestIndex::hnsw(n, dim);
    let _mock = MockTimeout::enable();

    let source = index.source(uniform_blob(n as f32, dim), n, k, n);
    let mut it = TopKIterator::new_with_mode(
        source,
        Some(make_child((1..=n as DocId).collect())),
        NonZeroUsize::new(k).unwrap(),
        asc(),
        TopKMode::Batches,
    );

    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
}

/// A timed-out unfiltered query must not consume the single-shot budget: the
/// source is probed directly (no iterator rewind in between) so that re-issuing
/// the query after the timeout clears returns the real top-k rather than EOF.
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn unfiltered_timeout_does_not_mark_consumed() {
    // Acquire before enable() so the global-callback mutation stays exclusive;
    // released after `_mock` restores the callback (reverse drop order).
    let _serial = serialize();
    let (n, k, dim) = (100, 10, 4);
    let index = TestIndex::hnsw(n, dim);

    let mut source = index.source(uniform_blob(n as f32, dim), n, k, n);

    {
        let _mock = MockTimeout::enable();
        assert!(matches!(
            source.all_results_unfiltered_batch(),
            Err(RQEIteratorError::Stopped)
        ));
    }

    // The timeout left the single-shot flag clear, so this re-issues the query.
    assert!(
        source.all_results_unfiltered_batch().unwrap().is_some(),
        "retry after a timed-out query must re-run it, not short-circuit to EOF"
    );
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn filtered_scan_reports_stop_instead_of_no_matches() {
    let _serial = serialize();
    let index = TestIndex::flat(3, 1);
    let _mock = MockTimeout::enable();
    // SAFETY: the test fixture owns the index until the query is dropped.
    let handle =
        unsafe { vecsim::IndexRef::from_raw(std::ptr::NonNull::new(index.as_ptr()).unwrap()) };
    // SAFETY: (1) the fixture takes exactly one FLOAT32.
    // (2) Both calls below use the handle that owns this query's index.
    let query = unsafe { vecsim::QueryVector::new(handle, uniform_blob(0.0, 1)) };
    // SAFETY: (1, 2) the private fixture and query agree. (3) the installed
    // mock ignores its context. (4) the predicate is pure and cannot unwind.
    let result = unsafe {
        handle.filtered_knn(&query, 1, 3, index.timeout_ptr().cast(), false, |_| false)
    };
    assert!(matches!(result, Err(vecsim::QueryError::Stopped)));

    // SAFETY: zero selects the default parameters with no raw arguments.
    let mut params: ffi::VecSimQueryParams = unsafe { std::mem::zeroed() };
    params.stopCtx = index.timeout_ptr().cast();
    // SAFETY: the fixture outlives the iterator and its initialized stop context.
    let mut batch = unsafe { handle.batch_iterator_unchecked(&query, &mut params) }.unwrap();
    // SAFETY: (1) the predicate is pure and cannot unwind.
    let result = unsafe {
        batch.next_filtered(NonZeroUsize::MIN, vecsim::ReplyOrder::ById, |_| true)
    };
    assert!(matches!(result, Err(vecsim::QueryError::Stopped)));
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn stopped_flat_auto_scan_does_not_open_a_batch() {
    let _serial = serialize();
    let index = TestIndex::flat(8, 4);
    let mut source = index.source(uniform_blob(0.0, 4), 8, 1, 8);
    // SAFETY: (1) all eight documents match and yield no child values.
    // (2) The fixture is private and the predicate is pure.
    unsafe { source.set_label_predicate(|_| true) };
    let _mock = MockTimeout::enable();
    assert!(matches!(
        source.try_filtered_top_k(TopKMode::Batches),
        Err(RQEIteratorError::Stopped)
    ));
    assert_eq!(source.num_iterations, 0);
}

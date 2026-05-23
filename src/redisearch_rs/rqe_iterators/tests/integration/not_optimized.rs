/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::time::Duration;

use index_result::RSIndexResult;
use rqe_core::DocId;
use rqe_iterators::{
    RQEIterator, RQEIteratorError, SkipToOutcome,
    not_optimized::NotOptimized,
    utils::{DeadlineTimeoutChecker, NoTimeoutChecker},
};

/// Granularity used by the production reducer; tests reuse it for parity.
const CLOCK_CHECK_GRANULARITY: u32 = 5_000;

use rqe_iterators_test_utils::ContractChecker;

use crate::utils::{Mock, MockIteratorError, MockVec, WildcardHelper};

/// Helper: compute the expected result set for a NOT-optimized iterator.
///
/// Returns all doc IDs in `wc_ids` that are NOT in `child_ids` and are at
/// most `max_doc_id` (inclusive).
fn compute_result_set(wc_ids: &[DocId], child_ids: &[DocId], max_doc_id: DocId) -> Vec<u64> {
    wc_ids
        .iter()
        .copied()
        .filter(|id| *id <= max_doc_id && !child_ids.contains(id))
        .collect()
}

// ---------------------------------------------------------------------------
// Basic read tests
// ---------------------------------------------------------------------------

/// Read all results from the NOT-optimized iterator and compare against
/// expected complement.
fn read_test(wc_ids: Vec<DocId>, child_ids: Vec<DocId>, max_doc_id: DocId) {
    let expected = compute_result_set(&wc_ids, &child_ids, max_doc_id);
    let wc_helper = WildcardHelper::new(&wc_ids);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(child_ids);
    let mut it = ContractChecker::new(NotOptimized::new(
        wcii,
        child,
        max_doc_id,
        1.0,
        NoTimeoutChecker,
    ));

    let mut actual = Vec::new();
    while let Ok(Some(doc)) = it.read() {
        let doc_id = doc.doc_id;
        actual.push(doc_id);
        assert_eq!(it.last_doc_id(), doc_id);
        // Including when `doc_id` is `max_doc_id`: the iterator still owes that
        // result to its caller, so the read that runs off the end is the one
        // that reports EOF.
        assert!(!it.at_eof());
    }
    assert!(it.at_eof());
    // Reading after EOF should return None.
    assert!(it.read().unwrap().is_none());
    assert_eq!(actual, expected, "Read results mismatch");
}

#[test]
fn read_continuous_child_continuous_wc() {
    read_test(
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        15,
    );
}

#[test]
fn read_continuous_child_sparse_wc() {
    read_test(
        vec![500, 600, 700, 800, 900, 1000],
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        1005,
    );
}

#[test]
fn read_continuous_child_empty_wc() {
    // Empty wildcard: NOT should produce nothing.
    let wc_helper = WildcardHelper::new(&[]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![1, 2, 3]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));
    assert!(it.read().unwrap().is_none());
    assert!(it.at_eof());
}

#[test]
fn read_sparse_child_continuous_wc() {
    read_test(
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        vec![500, 600, 700, 800, 900, 1000],
        1005,
    );
}

#[test]
fn read_sparse_child_sparse_wc() {
    read_test(
        vec![500, 600, 700, 800, 900, 1000],
        vec![500, 600, 700, 800, 900, 1000],
        1005,
    );
}

#[test]
fn read_no_overlap() {
    // Wildcard and child have no common IDs.
    read_test(vec![1, 3, 5, 7, 9], vec![2, 4, 6, 8, 10], 15);
}

#[test]
fn read_partial_overlap() {
    read_test(
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        vec![2, 4, 6, 8, 10],
        15,
    );
}

#[test]
fn read_child_beyond_wc() {
    // Child has IDs beyond the wildcard range.
    read_test(vec![1, 2, 3, 4, 5], vec![10, 20, 30], 35);
}

#[test]
fn read_wc_at_max_doc_id() {
    // Wildcard contains a document at exactly max_doc_id.
    // max_doc_id is inclusive, so this document should be yielded.
    read_test(vec![1, 5, 10], vec![5], 10);
}

/// A wildcard document beyond `max_doc_id` is out of this iterator's range, so
/// reaching one ends the iteration — the answer `skip_to` already gives for a
/// target past the bound.
///
/// The bound is only ever tested against the *current* position, so without this
/// the wildcard jumping over it in one step would yield an out-of-range document.
#[test]
fn read_stops_when_wc_jumps_past_max_doc_id() {
    read_test(vec![5, 150], vec![7], 100);
}

/// The same, checking what the iterator reports once it stops: the out-of-range
/// id must not be left behind as the position, since it was never yielded.
#[test]
fn read_past_max_doc_id_leaves_the_last_yielded_position() {
    let wc_helper = WildcardHelper::new(&[5, 150]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![7]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 100, 1.0, NoTimeoutChecker));

    let doc = it
        .read()
        .expect("read must not fail")
        .expect("doc 5 is in range");
    assert_eq!(doc.doc_id, 5);

    assert!(
        it.read().expect("read must not fail").is_none(),
        "150 is past max_doc_id, so nothing the wildcard has left is in range",
    );
    assert!(it.at_eof());
    assert!(it.current().is_none());
    assert_eq!(
        it.last_doc_id(),
        5,
        "the out-of-range id was never yielded, so it must not become the position",
    );
}

// ---------------------------------------------------------------------------
// SkipTo tests
// ---------------------------------------------------------------------------

/// SkipTo beyond max_doc_id should return EOF.
#[test]
fn skip_to_beyond_max_returns_eof() {
    let wc_helper = WildcardHelper::new(&[1, 2, 3, 4, 5]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![2, 4]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));

    assert!(it.skip_to(11).unwrap().is_none());
    assert!(it.at_eof());
    // After EOF, skip_to should still return None.
    assert!(it.skip_to(12).unwrap().is_none());
}

/// SkipTo a doc that exists in wildcard but NOT in child → Found.
#[test]
fn skip_to_found_in_wc_not_in_child() {
    let wc_helper = WildcardHelper::new(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![2, 4, 6, 8, 10]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 15, 1.0, NoTimeoutChecker));

    let outcome = it.skip_to(3).unwrap();
    match outcome {
        Some(SkipToOutcome::Found(doc)) => {
            assert_eq!(doc.doc_id, 3);
            assert_eq!(it.last_doc_id(), 3);
        }
        other => panic!("Expected Found(3), got {:?}", other),
    }
}

/// SkipTo a doc that is in both wildcard and child → NotFound (advances to next valid).
#[test]
fn skip_to_in_child_returns_not_found() {
    let wc_helper = WildcardHelper::new(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![2, 4, 6, 8, 10]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 15, 1.0, NoTimeoutChecker));

    let outcome = it.skip_to(2).unwrap();
    match outcome {
        Some(SkipToOutcome::NotFound(doc)) => {
            assert!(doc.doc_id > 2);
            assert_eq!(doc.doc_id, 3); // Next valid: 3 is in wc but not in child.
        }
        other => panic!("Expected NotFound, got {:?}", other),
    }
}

/// SkipTo a doc not in wildcard → NotFound with next valid doc from wildcard.
#[test]
fn skip_to_not_in_wc_returns_not_found() {
    let wc_helper = WildcardHelper::new(&[5, 10, 15, 20]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![10]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 25, 1.0, NoTimeoutChecker));

    // Skip to 7: not in wcii, wcii advances to 10. 10 is in child, so advance
    // further to 15 which is valid.
    let outcome = it.skip_to(7).unwrap();
    match outcome {
        Some(SkipToOutcome::NotFound(doc)) => {
            assert!(doc.doc_id > 7);
            assert_eq!(doc.doc_id, 15);
        }
        other => panic!("Expected NotFound, got {:?}", other),
    }
}

/// SkipTo all doc IDs from 1 to max, checking Found/NotFound/EOF.
fn skip_to_all_test(wc_ids: Vec<DocId>, child_ids: Vec<DocId>, max_doc_id: DocId) {
    let expected = compute_result_set(&wc_ids, &child_ids, max_doc_id);

    for id in 1..max_doc_id {
        let wc_helper = WildcardHelper::new(&wc_ids);
        let wcii = wc_helper.create_wildcard();
        let child = MockVec::new(child_ids.clone());
        let mut it = ContractChecker::new(NotOptimized::new(
            wcii,
            child,
            max_doc_id,
            1.0,
            NoTimeoutChecker,
        ));

        let expected_id = expected.iter().find(|&&eid| eid >= id);
        let is_exact = expected.contains(&id);

        let rc = it.skip_to(id).unwrap();
        match rc {
            Some(SkipToOutcome::Found(doc)) => {
                assert!(is_exact, "Expected Found for id {id}");
                assert_eq!(doc.doc_id, id);
            }
            Some(SkipToOutcome::NotFound(doc)) => {
                assert!(!is_exact, "Expected NotFound for id {id}");
                assert_eq!(doc.doc_id, *expected_id.unwrap());
                assert!(doc.doc_id > id);
            }
            None => {
                assert!(
                    expected_id.is_none(),
                    "Expected EOF for id {id} but expected_id = {expected_id:?}"
                );
                assert!(it.at_eof());
            }
        }
    }
}

#[test]
fn skip_to_all_continuous() {
    skip_to_all_test(
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        vec![2, 4, 6, 8, 10],
        15,
    );
}

#[test]
fn skip_to_all_sparse() {
    skip_to_all_test(vec![5, 10, 15, 20, 25], vec![10, 20], 30);
}

#[test]
fn skip_to_all_no_overlap() {
    skip_to_all_test(vec![1, 3, 5, 7, 9], vec![2, 4, 6, 8, 10], 15);
}

/// Sequential skip_to calls with increasing IDs (from intermediate results).
#[test]
fn skip_to_sequential() {
    let wc_ids = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    let child_ids = vec![2, 4, 6, 8, 10];
    let expected = compute_result_set(&wc_ids, &child_ids, 15);

    let wc_helper = WildcardHelper::new(&wc_ids);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(child_ids);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 15, 1.0, NoTimeoutChecker));

    // Skip to each expected result sequentially.
    for &eid in &expected {
        if eid <= it.last_doc_id() {
            continue;
        }
        let rc = it.skip_to(eid).unwrap();
        match rc {
            Some(SkipToOutcome::Found(doc)) => {
                assert_eq!(doc.doc_id, eid);
            }
            other => panic!("Expected Found({eid}), got {other:?}"),
        }
    }
}

#[test]
fn num_estimated_returns_wcii_estimate() {
    let wc_helper = WildcardHelper::new(&[1, 2, 3, 4, 5]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![2, 4]);
    let it = ContractChecker::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));
    assert_eq!(it.num_estimated(), 5);
}

#[test]
fn rewind_resets_state() {
    let wc_ids = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    let child_ids = vec![2, 4, 6, 8, 10];
    let expected = compute_result_set(&wc_ids, &child_ids, 15);

    let wc_helper = WildcardHelper::new(&wc_ids);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(child_ids);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 15, 1.0, NoTimeoutChecker));

    for pass in 0..5 {
        for j in 0..=pass.min(expected.len() - 1) {
            let doc = it.read().unwrap().unwrap();
            assert_eq!(doc.doc_id, expected[j]);
        }
        it.rewind();
        assert_eq!(it.last_doc_id(), 0);
        assert!(!it.at_eof());
    }
}

#[test]
fn initial_state() {
    let wc_helper = WildcardHelper::new(&[1, 2, 3, 4, 5]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![2, 4]);
    let it = ContractChecker::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));

    assert_eq!(it.last_doc_id(), 0);
    assert!(!it.at_eof());
    assert_eq!(it.num_estimated(), 5);
}

/// `current()` is a has-current oracle: it tracks reads and reports `None` once
/// the iterator has run past its last result.
///
/// This test previously asserted the opposite — that `current()` is always
/// `Some` — which is what let a resuming parent mistake "moved off the end" for
/// "moved to a new document".
#[test]
fn current_is_a_has_current_oracle() {
    let wc_helper = WildcardHelper::new(&[1, 2, 3]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![2]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));

    // Before any read: the reset sentinel, not yet meaningful but present.
    assert!(it.current().is_some());
    // Positioned on a result.
    it.read().unwrap();
    assert!(it.current().is_some());
    // Run past the last result.
    while it.read().unwrap().is_some() {}
    assert!(it.at_eof());
    assert!(
        it.current().is_none(),
        "no current result once the iterator has run past the end",
    );
    // Rewind clears it.
    it.rewind();
    assert!(it.current().is_some());
}

#[test]
fn skip_to_case2_eof() {
    // wc=[1, 2, 3], child=[1, 2, 3]. skip_to(1): wcii lands on 1, child at 1
    // (Case 2). read_inner tries to find a doc not in child but all remaining
    // docs are also in child, so it returns EOF.
    let wc_helper = WildcardHelper::new(&[1, 2, 3]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![1, 2, 3]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));

    let outcome = it.skip_to(1).unwrap();
    assert!(outcome.is_none());
    assert!(it.at_eof());
}

/// skip_to hits Case 2 (wcii and child already at same position) and
/// read_inner finds a subsequent valid result → NotFound.
#[test]
fn skip_to_case2_not_found() {
    // wc=[1, 3, 5, 7], child=[3, 5]. After read() → 1, child is at 3.
    // skip_to(3): wcii lands on 3, child already at 3 → Case 2.
    // read_inner advances past 5 (also in child) and finds 7 → NotFound(7).
    let wc_helper = WildcardHelper::new(&[1, 3, 5, 7]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![3, 5]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));

    let doc = it.read().unwrap().unwrap();
    assert_eq!(doc.doc_id, 1);

    let outcome = it.skip_to(3).unwrap();
    match outcome {
        Some(SkipToOutcome::NotFound(doc)) => {
            assert_eq!(doc.doc_id, 7);
        }
        other => panic!("Expected NotFound(7), got {other:?}"),
    }
}

/// skip_to hits Case 2 (wcii and child at same position) and read_inner
/// exhausts all remaining docs → EOF (None).
#[test]
fn skip_to_case2_exhausted() {
    // wc=[1, 3, 5], child=[3, 5]. After read() → 1, child is at 3.
    // skip_to(3): wcii lands on 3, child at 3 → Case 2.
    // read_inner advances: wcii→5, child→5 → Case 2 again, both exhausted → EOF.
    let wc_helper = WildcardHelper::new(&[1, 3, 5]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![3, 5]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));

    let doc = it.read().unwrap().unwrap();
    assert_eq!(doc.doc_id, 1);

    let outcome = it.skip_to(3).unwrap();
    assert!(outcome.is_none());
    assert!(it.at_eof());
}

/// skip_to hits Case 1 when the child is exhausted (at EOF) and the
/// wildcard lands on a document beyond the child's last position.
#[test]
fn skip_to_case1_child_exhausted() {
    // wc=[1, 3, 5], child=[2, 4]. After two reads, child is exhausted
    // (at_eof=true, last_doc_id=4). skip_to(5): wcii lands on 5,
    // child_does_not_have(5) is true because child is at EOF and 5 > 4.
    let wc_helper = WildcardHelper::new(&[1, 3, 5]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![2, 4]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));

    // Consume docs to exhaust the child iterator.
    let doc = it.read().unwrap().unwrap();
    assert_eq!(doc.doc_id, 1);
    let doc = it.read().unwrap().unwrap();
    assert_eq!(doc.doc_id, 3);

    // skip_to(5): child exhausted, wcii finds 5 → Case 1 → Found.
    let outcome = it.skip_to(5).unwrap();
    match outcome {
        Some(SkipToOutcome::Found(doc)) => {
            assert_eq!(doc.doc_id, 5);
        }
        other => panic!("Expected Found(5), got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Child timeout tests
// ---------------------------------------------------------------------------

/// Child timeout during read: child has IDs overlapping with wildcard,
/// and times out when exhausted. The NOT iterator must propagate the error.
#[test]
fn child_timeout_on_first_read() {
    // Child [1] overlaps with wc [1, 2, 3]. When NOT reads:
    // wcii→1, child behind (last_doc_id=0)→advance child→read()→1.
    // Now wcii=1, child=1→case 2: child.read()→timeout.
    let wc_helper = WildcardHelper::new(&[1, 2, 3]);
    let wcii = wc_helper.create_wildcard();
    let child = Mock::new([1]);
    let mut child_data = child.data();
    child_data.set_error_at_done(Some(MockIteratorError::TimeoutError(None)));

    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));
    let rc = it.read();
    assert!(
        matches!(rc, Err(RQEIteratorError::Stopped)),
        "Expected timeout on first read, got {rc:?}"
    );
}

#[test]
fn child_timeout_on_subsequent_read() {
    // wc=[1,2,3,4,5,6], child=[2,4,6]. First read returns 1 (not in child).
    // Then set child to timeout on exhaustion.
    let wc_helper = WildcardHelper::new(&[1, 2, 3, 4, 5, 6]);
    let wcii = wc_helper.create_wildcard();
    let child = Mock::new([2, 4, 6]);
    let mut child_data = child.data();
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));

    // Read first result: 1 (not in child).
    let doc = it.read().unwrap().unwrap();
    assert_eq!(doc.doc_id, 1);

    // Now make child timeout when exhausted.
    child_data.set_error_at_done(Some(MockIteratorError::TimeoutError(None)));

    // Continue reading until timeout.
    let mut rc = it.read();
    while matches!(rc, Ok(Some(_))) {
        rc = it.read();
    }
    assert!(
        matches!(rc, Err(RQEIteratorError::Stopped)),
        "Expected timeout, got {rc:?}"
    );
}

#[test]
fn child_timeout_on_skip_to() {
    // wc=[1..10], child=[1..9] with timeout on exhaustion.
    // skip_to(1): wcii→Found(1), child behind→skip to 1→Found.
    // Child has 1. read_inner: wcii→2, child→2→case 2, continue...
    // Eventually child.read()→timeout.
    let wc_helper = WildcardHelper::new(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    let wcii = wc_helper.create_wildcard();
    let child = Mock::new([1, 2, 3, 4, 5, 6, 7, 8, 9]);
    let mut child_data = child.data();
    child_data.set_error_at_done(Some(MockIteratorError::TimeoutError(None)));

    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 15, 1.0, NoTimeoutChecker));

    let rc = it.skip_to(1);
    assert!(
        matches!(rc, Err(RQEIteratorError::Stopped)),
        "Expected timeout on skip_to, got {rc:?}"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Too slow to be run under miri.")]
fn read_timeout_via_timeout_ctx() {
    // Create child and wildcard with the same IDs so the loop runs many times
    // (every doc in wc matches child, so read_inner loops without returning).
    let ids: Vec<DocId> = (1..=5500).collect();
    let wc_helper = WildcardHelper::new(&ids);
    let wcii = wc_helper.create_wildcard();

    let child_ids: [DocId; 5500] = std::array::from_fn(|i| (i + 1) as DocId);
    let child = Mock::new(child_ids);
    let mut child_data = child.data();
    child_data.add_delay_since_index(1, Duration::from_micros(100));

    let mut it = ContractChecker::new(NotOptimized::new(
        wcii,
        child,
        10_000,
        1.0,
        DeadlineTimeoutChecker::new(Duration::from_micros(50), CLOCK_CHECK_GRANULARITY),
    ));

    let result = it.read();
    assert!(
        matches!(result, Err(RQEIteratorError::Stopped)),
        "expected timeout, got {result:?}"
    );
}

/// Suspend/resume transitions over a real wildcard inverted index, which is
/// what lets a GC actually move the wildcard; the mock-only resume coverage is
/// in `resume_over_mocks`.
///
/// `ContractChecker` does not implement the suspend/resume surface, so the
/// iterator is unwrapped to cross the cycle and re-wrapped on the other side.
/// That keeps the reads *after* the resume checked — which is where a resume
/// that published a position the iterator does not actually hold shows up.
#[cfg(not(miri))] // TestContext relies on ffi calls
mod revalidate {
    use super::*;
    use crate::utils::MockRevalidateResult;
    use ffi::IndexFlags_Index_DocIdsOnly;
    use inverted_index::{InvertedIndex, doc_ids_only::DocIdsOnly, opaque::OpaqueEncoding};
    use rqe_iterators::{ResumeOutcome, TypeErasedRQEIterator};
    use rqe_iterators_test_utils::{
        GlobalGuard, ResumeOutcomeExt, TestContext, revalidate_via_resume,
    };

    /// Wildcard doc IDs used by the revalidate tests.
    const WC_IDS: [DocId; 20] = [
        1, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55, 60, 65, 70, 75, 80, 85, 90, 95,
    ];

    /// Child doc IDs used by the revalidate tests.
    const CHILD_IDS: [DocId; 4] = [10, 30, 50, 70];

    /// Create the context and guard for revalidate tests.
    fn make_revalidate_context() -> (GlobalGuard, TestContext) {
        (
            GlobalGuard::default(),
            TestContext::wildcard(WC_IDS.iter().copied()),
        )
    }

    /// Create a NOT-optimized iterator backed by a real wildcard from the
    /// given [`TestContext`].
    fn create_not_optimized(
        context: &TestContext,
    ) -> (
        ContractChecker<
            NotOptimized<
                '_,
                rqe_iterators::inverted_index::Wildcard<'_, DocIdsOnly>,
                Mock<'_, { CHILD_IDS.len() }>,
                NoTimeoutChecker,
            >,
        >,
        crate::utils::MockData,
    ) {
        let ii = DocIdsOnly::from_opaque(context.wildcard_inverted_index());
        let wcii = rqe_iterators::inverted_index::Wildcard::new(ii.reader(), 1.0);
        let child = Mock::new(CHILD_IDS);
        let child_data = child.data();
        let it = ContractChecker::new(NotOptimized::new(wcii, child, 100, 1.0, NoTimeoutChecker));
        (it, child_data)
    }

    /// Helper: GC `doc_id` from the wildcard inverted index.
    fn gc_document(context: &TestContext, doc_id: DocId) {
        let ii = DocIdsOnly::from_mut_opaque(context.wildcard_inverted_index());
        let scan_delta = ii
            .scan_gc(
                |d| d != doc_id,
                None::<fn(&RSIndexResult, &inverted_index::RepairContext<'_>)>,
            )
            .expect("scan GC failed")
            .expect("no GC scan delta");
        ii.apply_gc(scan_delta);
    }

    /// Catching the child up to the wildcard's new position is what makes
    /// the membership test that follows it mean anything, and the contract
    /// keeps a failed skip from parking the child on the probed id. Swallow
    /// the failure and that test reads "undecided" as "absent", publishing a
    /// document this iterator exists to exclude.
    #[test]
    fn resume_child_skip_error_propagates() {
        let (_guard, context) = (
            GlobalGuard::default(),
            TestContext::wildcard([1, 50].iter().copied()),
        );
        let ii = DocIdsOnly::from_opaque(context.wildcard_inverted_index());
        let wcii = rqe_iterators::inverted_index::Wildcard::new(ii.reader(), 1.0);
        // The child holds 50 — the id the wildcard lands on below — so the
        // membership that cannot be decided is one where the answer is
        // "present".
        let child = Mock::<2>::new([3, 50]);
        let mut child_data = child.data();
        child_data.set_revalidate_result(MockRevalidateResult::Ok);
        let mut it = NotOptimized::new(wcii, child, 100, 1.0, NoTimeoutChecker);

        // Doc 1. Catching the child up to it stops on 3, behind the
        // wildcard's remaining document.
        assert_eq!(it.read().unwrap().unwrap().doc_id, 1);

        // From here the child cannot be caught up.
        child_data.set_error_on_skip_to(Some(MockIteratorError::TimeoutError(None)));

        // GC doc 1, so the wildcard moves onto 50, past the child at 3.
        gc_document(&context, 1);

        let guard = context.spec_read();
        match revalidate_via_resume(TypeErasedRQEIterator::new(Box::new(it)), &guard) {
            Err(RQEIteratorError::Stopped) => {}
            Err(other) => {
                panic!("the child's error must be propagated as it stands: {other:?}")
            }
            Ok(_) => panic!("a child that cannot be caught up must reach the caller"),
        }
    }

    /// A failing scan leaves no position to report, and neither outcome the
    /// resume could return would be true: `Moved` with no position says
    /// "exhausted", which every composite acts on, so a later `read` finding
    /// a document would resurrect this iterator behind a parent that has
    /// already written it off.
    #[test]
    fn resume_scan_error_propagates() {
        let (_guard, context) = make_revalidate_context();
        let ii = DocIdsOnly::from_opaque(context.wildcard_inverted_index());
        let wcii = rqe_iterators::inverted_index::Wildcard::new(ii.reader(), 1.0);
        // A single child document, at the id the wildcard moves onto below —
        // so the scan that move triggers reads the child past its end, which
        // is where the failure is injected.
        let child = Mock::<1>::new([10]);
        let mut child_data = child.data();
        child_data.set_revalidate_result(MockRevalidateResult::Ok);
        let mut it = NotOptimized::new(wcii, child, 100, 1.0, NoTimeoutChecker);

        it.read().unwrap().unwrap(); // doc 1
        it.read().unwrap().unwrap(); // doc 5, pulling the child forward to 10
        assert_eq!(it.last_doc_id(), 5);

        child_data.set_error_at_done(Some(MockIteratorError::TimeoutError(None)));

        // GC doc 5, so the wildcard moves onto 10 — which the child holds, so
        // the iterator scans for the next valid result and the scan fails.
        gc_document(&context, 5);

        let guard = context.spec_read();
        match revalidate_via_resume(TypeErasedRQEIterator::new(Box::new(it)), &guard) {
            Err(RQEIteratorError::Stopped) => {}
            Err(other) => {
                panic!("the child's error must be propagated as it stands: {other:?}")
            }
            Ok(_) => panic!("a failing resume scan must reach the caller"),
        }
    }

    #[test]
    fn revalidate_child_ok_wc_ok() {
        let (_guard, context) = make_revalidate_context();
        let (mut it, mut child_data) = create_not_optimized(&context);
        child_data.set_revalidate_result(MockRevalidateResult::Ok);

        it.read().unwrap().unwrap();
        it.read().unwrap().unwrap();
        let original = it.last_doc_id();

        let guard = context.spec_read();
        let mut it = ContractChecker::new(
            revalidate_via_resume(
                TypeErasedRQEIterator::new(Box::new(it.into_inner())),
                &guard,
            )
            .expect("resume failed")
            .expect_ok(),
        );
        assert_eq!(child_data.revalidate_count(), 1);
        assert_eq!(it.last_doc_id(), original);
        it.read().unwrap().unwrap();
    }

    #[test]
    fn revalidate_child_aborted_wc_ok() {
        let (_guard, context) = make_revalidate_context();
        let (mut it, mut child_data) = create_not_optimized(&context);
        child_data.set_revalidate_result(MockRevalidateResult::Abort);

        it.read().unwrap().unwrap();
        let original = it.last_doc_id();

        let guard = context.spec_read();
        let mut it = ContractChecker::new(
            revalidate_via_resume(
                TypeErasedRQEIterator::new(Box::new(it.into_inner())),
                &guard,
            )
            .expect("resume failed")
            .expect_ok(),
        );
        assert_eq!(it.last_doc_id(), original);
        it.read().unwrap().unwrap();
    }

    #[test]
    fn revalidate_child_moved_wc_ok() {
        let (_guard, context) = make_revalidate_context();
        let (mut it, mut child_data) = create_not_optimized(&context);
        child_data.set_revalidate_result(MockRevalidateResult::Move);

        it.read().unwrap().unwrap();
        let original = it.last_doc_id();

        let guard = context.spec_read();
        let mut it = ContractChecker::new(
            revalidate_via_resume(
                TypeErasedRQEIterator::new(Box::new(it.into_inner())),
                &guard,
            )
            .expect("resume failed")
            .expect_ok(),
        );
        assert_eq!(child_data.revalidate_count(), 1);
        assert_eq!(it.last_doc_id(), original);
        it.read().unwrap().unwrap();
    }

    #[test]
    fn revalidate_wc_aborted() {
        let (_guard, context) = make_revalidate_context();
        let (mut it, _child_data) = create_not_optimized(&context);

        it.read().unwrap().unwrap();

        let new_ii = Box::into_raw(Box::new(inverted_index::opaque::InvertedIndex::DocIdsOnly(
            InvertedIndex::<DocIdsOnly>::new(IndexFlags_Index_DocIdsOnly),
        )));
        let old_existing_docs = context.spec_read().existing_docs_ptr();
        context.spec_write().set_existing_docs_ptr(new_ii.cast());

        let guard = context.spec_read();
        let outcome = revalidate_via_resume(
            TypeErasedRQEIterator::new(Box::new(it.into_inner())),
            &guard,
        )
        .expect("resume failed");
        assert!(matches!(outcome, ResumeOutcome::Aborted));

        context
            .spec_write()
            .set_existing_docs_ptr(old_existing_docs);
        // SAFETY: Dropping Box from raw pointer.
        unsafe {
            drop(Box::from_raw(new_ii));
        }
    }

    #[test]
    fn revalidate_child_ok_wc_moved() {
        let (_guard, context) = make_revalidate_context();
        let (mut it, mut child_data) = create_not_optimized(&context);
        child_data.set_revalidate_result(MockRevalidateResult::Ok);

        it.read().unwrap().unwrap();
        let original = it.last_doc_id();
        assert_eq!(original, 1);

        gc_document(&context, 1);

        let guard = context.spec_read();
        let it = ContractChecker::new(
            revalidate_via_resume(
                TypeErasedRQEIterator::new(Box::new(it.into_inner())),
                &guard,
            )
            .expect("resume failed")
            .expect_moved(),
        );
        assert!(it.last_doc_id() > original);
    }

    #[test]
    fn revalidate_child_aborted_wc_moved() {
        let (_guard, context) = make_revalidate_context();
        let (mut it, mut child_data) = create_not_optimized(&context);
        child_data.set_revalidate_result(MockRevalidateResult::Abort);

        it.read().unwrap().unwrap();
        let original = it.last_doc_id();
        assert_eq!(original, 1);

        gc_document(&context, 1);

        let guard = context.spec_read();
        let it = ContractChecker::new(
            revalidate_via_resume(
                TypeErasedRQEIterator::new(Box::new(it.into_inner())),
                &guard,
            )
            .expect("resume failed")
            .expect_moved(),
        );
        assert!(it.last_doc_id() > original);
    }

    #[test]
    fn revalidate_child_moved_wc_moved() {
        let (_guard, context) = make_revalidate_context();
        let (mut it, mut child_data) = create_not_optimized(&context);
        child_data.set_revalidate_result(MockRevalidateResult::Move);

        it.read().unwrap().unwrap();
        let original = it.last_doc_id();
        assert_eq!(original, 1);

        gc_document(&context, 1);

        let guard = context.spec_read();
        let mut it = ContractChecker::new(
            revalidate_via_resume(
                TypeErasedRQEIterator::new(Box::new(it.into_inner())),
                &guard,
            )
            .expect("resume failed")
            .expect_moved(),
        );
        assert!(it.last_doc_id() > original);
        it.read().unwrap().unwrap();
    }

    #[test]
    fn revalidate_wc_moves_to_same_id_as_child() {
        let (_guard, context) = make_revalidate_context();
        let (mut it, mut child_data) = create_not_optimized(&context);
        child_data.set_revalidate_result(MockRevalidateResult::Ok);

        it.read().unwrap().unwrap();
        it.read().unwrap().unwrap();
        assert_eq!(it.last_doc_id(), 5);

        gc_document(&context, 5);

        let guard = context.spec_read();
        let mut it = ContractChecker::new(
            revalidate_via_resume(
                TypeErasedRQEIterator::new(Box::new(it.into_inner())),
                &guard,
            )
            .expect("resume failed")
            .expect_moved(),
        );
        assert!(!it.at_eof());
        assert_eq!(it.last_doc_id(), 15);
        it.read().unwrap().unwrap();
    }

    #[test]
    fn revalidate_wc_moved_to_eof() {
        let (_guard, context) = (
            GlobalGuard::default(),
            TestContext::wildcard([1].iter().copied()),
        );
        let ii = DocIdsOnly::from_opaque(context.wildcard_inverted_index());
        let wcii = rqe_iterators::inverted_index::Wildcard::new(ii.reader(), 1.0);
        let child = Mock::<1>::new([100]);
        let mut child_data = child.data();
        child_data.set_revalidate_result(MockRevalidateResult::Ok);
        let mut it = NotOptimized::new(wcii, child, 200, 1.0, NoTimeoutChecker);

        let doc = it.read().unwrap().unwrap();
        assert_eq!(doc.doc_id, 1);

        gc_document(&context, 1);

        let guard = context.spec_read();
        let it = ContractChecker::new(
            revalidate_via_resume(TypeErasedRQEIterator::new(Box::new(it)), &guard)
                .expect("resume failed")
                .expect_moved(),
        );
        assert!(it.at_eof());
    }
}

/// Suspend/resume coverage that needs no real index: both sub-iterators are
/// mocks and the lock comes from `MockContext`, so — unlike
/// the `revalidate` module — nothing here calls into FFI and miri runs all of
/// it. That matters more for this iterator than for its siblings: its resume is
/// the stack's only bespoke two-slot `ptr::read`/`ptr::write`/`dealloc`
/// teardown, and miri is what validates it.
mod resume_over_mocks {
    use super::*;
    use crate::utils::MockRevalidateResult;
    use rqe_iterators::{
        RQEIteratorBoxed, RQESuspendedIterator, ResumeOutcome, TypeErasedRQEIterator,
    };

    /// The lock guard every test here resumes under.
    fn mock_context() -> rqe_iterators_test_utils::MockContext {
        rqe_iterators_test_utils::MockContext::new(0, 0)
    }

    /// The suspend/resume cycle must reuse the allocation: the FFI wrapper
    /// and delegating parents cache raw pointers into the iterator's
    /// storage, and a rebuilt box would dangle them.
    #[test]
    fn resume_preserves_box_address() {
        let mock_ctx = mock_context();
        let guard = mock_ctx.spec_read();
        let wcii = Mock::new([1u64, 2, 3, 4, 5]);
        let child = Mock::new([2u64, 4]);
        let mut it = Box::new(NotOptimized::new(wcii, child, 5, 1.0, NoTimeoutChecker));
        let doc = it.read().expect("read failed").expect("expected doc");
        assert_eq!(doc.doc_id, 1);
        let addr_before = &*it as *const _ as usize;

        let suspended = it.suspend();
        assert_eq!(
            &*suspended as *const _ as usize, addr_before,
            "suspend must reuse the allocation",
        );
        let mut active = match suspended.resume(&guard).expect("resume failed") {
            ResumeOutcome::Ok(a) => a,
            ResumeOutcome::Moved(_) => panic!("expected Ok, got Moved"),
            ResumeOutcome::Aborted => panic!("expected Ok, got Aborted"),
        };
        assert_eq!(
            &*active as *const _ as usize, addr_before,
            "resume must reuse the allocation",
        );

        let doc = active.read().expect("read failed").expect("expected doc");
        assert_eq!(doc.doc_id, 3, "the exclusion set survives the cycle");
    }

    /// Type-erased sub-iterators cross the suspend boundary through vtable
    /// swaps, not byte casts — the active and suspended erased forms are
    /// different `dyn` types. Erases both the wildcard base and the child.
    #[test]
    fn suspend_resume_with_type_erased_children_survives() {
        let mock_ctx = mock_context();
        let guard = mock_ctx.spec_read();
        let wcii = TypeErasedRQEIterator::new(Box::new(Mock::new([1u64, 2, 3, 4, 5])));
        let child = TypeErasedRQEIterator::new(Box::new(Mock::new([2u64, 4])));
        let mut it = Box::new(NotOptimized::new(wcii, child, 5, 1.0, NoTimeoutChecker));
        let doc = it.read().expect("read failed").expect("expected doc");
        assert_eq!(doc.doc_id, 1);

        let mut active = match it.suspend().resume(&guard).expect("resume failed") {
            ResumeOutcome::Ok(a) => a,
            ResumeOutcome::Moved(_) => panic!("expected Ok, got Moved"),
            ResumeOutcome::Aborted => panic!("expected Ok, got Aborted"),
        };

        let mut seen = vec![1];
        while let Some(doc) = active.read().expect("read failed") {
            seen.push(doc.doc_id);
        }
        assert_eq!(seen, vec![1, 3, 5]);
    }

    /// If the virtual sentinel is no longer virtual — a consumer replaced it
    /// via the mutable `current()`/`read()`/`skip_to` handout — resume cannot
    /// re-validate it, so it aborts the whole iterator (returns `Aborted`,
    /// not an error), mirroring `Optional::resume`.
    #[test]
    fn resume_aborts_when_result_no_longer_virtual() {
        let mock_ctx = mock_context();
        let guard = mock_ctx.spec_read();
        let wcii = Mock::new([1u64, 2, 3]);
        let child = Mock::new([2u64]);
        let mut it = Box::new(NotOptimized::new(wcii, child, 3, 1.0, NoTimeoutChecker));
        let doc = it.read().expect("read failed").expect("expected doc");
        assert_eq!(doc.doc_id, 1);
        // Simulate a consumer swapping the sentinel for a real payload.
        *doc = index_result::RSIndexResult::build_numeric(1.0).build();

        let outcome = it
            .suspend()
            .resume(&guard)
            .expect("resume must not surface an error");
        assert!(
            matches!(outcome, ResumeOutcome::Aborted),
            "a non-virtual sentinel cannot be re-validated, so resume aborts",
        );
    }

    /// A wildcard that resumes onto a document past `max_doc_id` is out of this
    /// iterator's range, so the move carries no position — the same answer the
    /// read loop and `skip_to` give when the wildcard steps
    /// over the bound. Without the check the resumed iterator would publish that
    /// out-of-range id as its current result.
    #[test]
    fn resume_wc_moved_past_max_doc_id_reports_no_position() {
        let mock_ctx = mock_context();
        let guard = mock_ctx.spec_read();
        // The wildcard holds 1 and 50; `max_doc_id` is 10, so 50 is out of range.
        let wcii = Mock::new([1u64, 50]);
        wcii.data()
            .set_revalidate_result(MockRevalidateResult::Move);
        let child = Mock::new([100u64]); // never matches
        let mut it = Box::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));

        let doc = it.read().expect("read failed").expect("1 is in range");
        assert_eq!(doc.doc_id, 1);

        let mut active = match it.suspend().resume(&guard).expect("resume failed") {
            ResumeOutcome::Moved(a) => a,
            ResumeOutcome::Ok(_) => panic!("the wildcard moved, so the resume must report Moved"),
            ResumeOutcome::Aborted => panic!("expected Moved, got Aborted"),
        };
        assert!(
            active.at_eof(),
            "50 is past max_doc_id, so there is nothing left in range",
        );
        assert!(active.current().is_none());
        assert_eq!(
            active.last_doc_id(),
            1,
            "the out-of-range id was never yielded, so it must not become the position",
        );
    }

    /// A failing child resume leaves the child slot gone while the wildcard has
    /// already been resumed into an owned local — the only shape in which
    /// `FreeSuspendedShell` has to free the allocation with exactly one slot
    /// live. A teardown that dropped a moved-from slot, or leaked the fields it
    /// still owns, shows up here and only under miri.
    #[test]
    fn resume_propagates_child_error() {
        let mock_ctx = mock_context();
        let guard = mock_ctx.spec_read();
        let wcii = Mock::new([1u64, 2, 3, 4, 5]);
        let child = Mock::new([2u64, 4]);
        child
            .data()
            .set_error_on_resume(Some(MockIteratorError::TimeoutError(None)));
        let mut it = Box::new(NotOptimized::new(wcii, child, 5, 1.0, NoTimeoutChecker));

        let doc = it.read().expect("read failed").expect("expected doc");
        assert_eq!(doc.doc_id, 1);

        assert!(
            matches!(it.suspend().resume(&guard), Err(RQEIteratorError::Stopped)),
            "a child resume error must propagate out of NotOptimized::resume",
        );
    }

    /// The mirror image: the wildcard fails first, so the child is still
    /// suspended when the shell is torn down and has to be dropped in its
    /// suspended form.
    #[test]
    fn resume_propagates_wildcard_error() {
        let mock_ctx = mock_context();
        let guard = mock_ctx.spec_read();
        let wcii = Mock::new([1u64, 2, 3, 4, 5]);
        wcii.data()
            .set_error_on_resume(Some(MockIteratorError::TimeoutError(None)));
        let child = Mock::new([2u64, 4]);
        let mut it = Box::new(NotOptimized::new(wcii, child, 5, 1.0, NoTimeoutChecker));

        let doc = it.read().expect("read failed").expect("expected doc");
        assert_eq!(doc.doc_id, 1);

        assert!(
            matches!(it.suspend().resume(&guard), Err(RQEIteratorError::Stopped)),
            "a wildcard resume error must propagate out of NotOptimized::resume",
        );
    }

    /// An aborting wildcard is the base going away, so the whole iterator aborts
    /// — and that decision is taken before the child is touched at all. It is also the abort path through `FreeSuspendedShell`,
    /// which frees the allocation with both slots gone.
    #[test]
    fn resume_aborts_when_wildcard_aborts_without_touching_the_child() {
        let mock_ctx = mock_context();
        let guard = mock_ctx.spec_read();
        let wcii = Mock::new([1u64, 2, 3, 4, 5]);
        wcii.data()
            .set_revalidate_result(MockRevalidateResult::Abort);
        let child = Mock::new([2u64, 4]);
        let child_data = child.data();
        let mut it = Box::new(NotOptimized::new(wcii, child, 5, 1.0, NoTimeoutChecker));

        let doc = it.read().expect("read failed").expect("expected doc");
        assert_eq!(doc.doc_id, 1);

        let outcome = it
            .suspend()
            .resume(&guard)
            .expect("an aborting wildcard is not an error");
        assert!(matches!(outcome, ResumeOutcome::Aborted));
        assert_eq!(
            child_data.revalidate_count(),
            0,
            "the wildcard abort must short-circuit before the child is driven",
        );
    }

    /// FFI profile printing reads the suspended form's position and estimate
    /// without resuming it, so those accessors must report what the active form
    /// held rather than a default or a sub-iterator's own view.
    #[test]
    fn suspended_accessors_report_the_pre_suspend_position_and_estimate() {
        let mock_ctx = mock_context();
        let guard = mock_ctx.spec_read();
        let wcii = Mock::new([1u64, 2, 3, 4, 5]);
        let child = Mock::new([2u64, 4]);
        let mut it = Box::new(NotOptimized::new(wcii, child, 5, 1.0, NoTimeoutChecker));

        let doc = it.read().expect("read failed").expect("expected doc");
        assert_eq!(doc.doc_id, 1);
        assert_eq!(it.last_doc_id(), 1);
        assert_eq!(it.num_estimated(), 5);

        let suspended = it.suspend();
        assert_eq!(
            RQESuspendedIterator::last_doc_id(&*suspended),
            1,
            "the suspended form keeps NOT's own cursor, not a sub-iterator's",
        );
        assert_eq!(
            RQESuspendedIterator::num_estimated(&*suspended),
            5,
            "the estimate still comes from the wildcard base",
        );

        let mut active = match suspended.resume(&guard).expect("resume failed") {
            ResumeOutcome::Ok(a) => a,
            ResumeOutcome::Moved(_) => panic!("expected Ok, got Moved"),
            ResumeOutcome::Aborted => panic!("expected Ok, got Aborted"),
        };
        assert_eq!(active.last_doc_id(), 1);
        let doc = active.read().expect("read failed").expect("expected doc");
        assert_eq!(doc.doc_id, 3);
    }

    /// How a resume came out, errors included.
    #[derive(Debug, PartialEq, Eq)]
    enum Outcome {
        Ok,
        Moved,
        Aborted,
        Failed,
    }

    /// How a resume came out, the document it published, and everything read
    /// afterwards.
    #[derive(Debug, PartialEq, Eq)]
    struct Resumed {
        outcome: Outcome,
        current: Option<DocId>,
        tail: Vec<DocId>,
    }

    impl Resumed {
        fn new(outcome: Outcome, current: Option<DocId>, tail: &[DocId]) -> Self {
            Self {
                outcome,
                current,
                tail: tail.to_vec(),
            }
        }

        /// An aborted or failed resume leaves no iterator to read from.
        fn gone(outcome: Outcome) -> Self {
            Self::new(outcome, None, &[])
        }
    }

    /// Suspend and resume `it`, then report the outcome, the published
    /// document and the rest of the documents, contract-checking the reads.
    fn resume_and_drain<'index, W, I>(
        guard: &index_spec::IndexSpecReadGuard<'index>,
        it: Box<NotOptimized<'index, W, I, NoTimeoutChecker>>,
    ) -> Resumed
    where
        W: RQEIteratorBoxed<'index>,
        I: RQEIteratorBoxed<'index>,
    {
        let (outcome, active) = match it.suspend().resume(guard) {
            Ok(ResumeOutcome::Ok(active)) => (Outcome::Ok, active),
            Ok(ResumeOutcome::Moved(active)) => (Outcome::Moved, active),
            Ok(ResumeOutcome::Aborted) => return Resumed::gone(Outcome::Aborted),
            Err(_) => return Resumed::gone(Outcome::Failed),
        };
        let mut active = ContractChecker::new(active);
        let current = active.current().map(|r| r.doc_id);
        let mut tail = Vec::new();
        while let Some(doc) = active.read().expect("read failed") {
            tail.push(doc.doc_id);
        }
        Resumed {
            outcome,
            current,
            tail,
        }
    }

    /// Every wildcard × child outcome pair, error outcomes included. NOT sits
    /// on doc 1 with the child pulled ahead to 3, so a wildcard move lands on a
    /// document the child already holds: the shape that exercises the child
    /// catch-up and the re-scan for the next valid document.
    #[test]
    fn resume_handles_every_outcome_pair() {
        use MockRevalidateResult::{Abort, Move, Ok as Stay, TimedOut};
        let cases = [
            // The wildcard is resumed first; an unrecoverable base ends the
            // iterator before the child is driven at all.
            (TimedOut, Stay, Resumed::gone(Outcome::Failed)),
            (TimedOut, TimedOut, Resumed::gone(Outcome::Failed)),
            (Abort, Stay, Resumed::gone(Outcome::Aborted)),
            (Abort, TimedOut, Resumed::gone(Outcome::Aborted)),
            // A still wildcard keeps NOT on 1, whatever the child does.
            (Stay, Stay, Resumed::new(Outcome::Ok, Some(1), &[5])),
            // The child moving to 7 dropped 3 from the exclusion set.
            (Stay, Move, Resumed::new(Outcome::Ok, Some(1), &[3, 5])),
            // An aborted child excludes nothing.
            (Stay, Abort, Resumed::new(Outcome::Ok, Some(1), &[3, 5, 7])),
            (Stay, TimedOut, Resumed::gone(Outcome::Failed)),
            // The wildcard moves onto 3, which the child holds, so the re-scan
            // settles on 5.
            (Move, Stay, Resumed::new(Outcome::Moved, Some(5), &[])),
            // The child moved off 3, so the wildcard's 3 is a valid result.
            (Move, Move, Resumed::new(Outcome::Moved, Some(3), &[5])),
            (Move, Abort, Resumed::new(Outcome::Moved, Some(3), &[5, 7])),
            (Move, TimedOut, Resumed::gone(Outcome::Failed)),
        ];
        for (wc_outcome, child_outcome, expected) in cases {
            let mock_ctx = mock_context();
            let guard = mock_ctx.spec_read();
            let wcii = Mock::new([1u64, 3, 5, 7]);
            wcii.data().set_revalidate_result(wc_outcome);
            let child = Mock::new([3u64, 7]);
            child.data().set_revalidate_result(child_outcome);
            let mut it = Box::new(NotOptimized::new(wcii, child, 10, 1.0, NoTimeoutChecker));
            assert_eq!(it.read().expect("read failed").expect("doc 1").doc_id, 1);

            assert_eq!(
                resume_and_drain(&guard, it),
                expected,
                "wildcard {wc_outcome:?}, child {child_outcome:?}",
            );
        }
    }

    /// After a wildcard move, the child must catch up before membership can be
    /// decided. A failing catch-up leaves membership undecided, so the error
    /// reaches the caller rather than NOT publishing a document it exists to
    /// exclude: the child does hold 50.
    #[test]
    fn resume_surfaces_a_failing_catch_up_after_a_wildcard_move() {
        let mock_ctx = mock_context();
        let guard = mock_ctx.spec_read();
        // The wildcard's move jumps to 50, leaving the child behind on 3.
        let wcii = Mock::new([1u64, 50]);
        wcii.data()
            .set_revalidate_result(MockRevalidateResult::Move);
        let child = Mock::new([3u64, 50]);
        child
            .data()
            .set_error_on_skip_to(Some(MockIteratorError::TimeoutError(None)));
        let mut it = Box::new(NotOptimized::new(wcii, child, 100, 1.0, NoTimeoutChecker));
        assert_eq!(it.read().expect("read failed").expect("doc 1").doc_id, 1);

        assert_eq!(resume_and_drain(&guard, it), Resumed::gone(Outcome::Failed));
    }

    /// A wildcard move onto the child's position re-scans for the next valid
    /// document. A failing re-scan has no truthful answer — `Moved` with no
    /// position would say "exhausted" to a parent that acts on it — so the
    /// error reaches the caller.
    #[test]
    fn resume_surfaces_a_failing_re_scan_after_a_wildcard_move() {
        let mock_ctx = mock_context();
        let guard = mock_ctx.spec_read();
        // The wildcard moves onto 5, where the child sits; the re-scan reads the
        // child past its end, where the failure is injected.
        let wcii = Mock::new([1u64, 5, 10]);
        wcii.data()
            .set_revalidate_result(MockRevalidateResult::Move);
        let child = Mock::new([5u64]);
        child
            .data()
            .set_error_at_done(Some(MockIteratorError::TimeoutError(None)));
        let mut it = Box::new(NotOptimized::new(wcii, child, 100, 1.0, NoTimeoutChecker));
        assert_eq!(it.read().expect("read failed").expect("doc 1").doc_id, 1);

        assert_eq!(resume_and_drain(&guard, it), Resumed::gone(Outcome::Failed));
    }

    /// Exhaustion has to survive the cycle, and a *conforming* wildcard reaches
    /// this: `skip_to` past `max_doc_id` ends the iterator without touching the
    /// wildcard, which is left live on a document rather than at EOF. The wildcard
    /// then moving forward under GC is all any conforming iterator does — but
    /// assigning `past_end` from `wcii.at_eof()` reads that as "not at EOF" and
    /// clears a flag set for an unrelated reason, handing back a resumed iterator
    /// that had already reported it was done.
    #[test]
    fn resume_after_skip_past_max_doc_id_does_not_revive_the_iterator() {
        let mock_ctx = mock_context();
        let guard = mock_ctx.spec_read();
        let wcii = Mock::new([5u64, 10, 50, 60]);
        wcii.data()
            .set_revalidate_result(MockRevalidateResult::Move);
        // Out of range of the wildcard, so every wildcard document is a NOT result.
        let child = Mock::new([1000u64]);
        let mut it = Box::new(NotOptimized::new(wcii, child, 100, 1.0, NoTimeoutChecker));

        assert_eq!(
            it.read()
                .expect("read failed")
                .expect("5 is in range")
                .doc_id,
            5
        );
        assert_eq!(
            it.read()
                .expect("read failed")
                .expect("10 is in range")
                .doc_id,
            10
        );

        // Past the bound: this ends the iterator, and returns before the wildcard is
        // asked anything — so the wildcard is still sitting on doc 10, not at EOF.
        assert!(it.skip_to(101).expect("skip_to failed").is_none());
        assert!(it.at_eof());

        let mut active = match it.suspend().resume(&guard).expect("resume failed") {
            ResumeOutcome::Moved(a) => a,
            ResumeOutcome::Ok(_) => panic!("the wildcard moved, so the resume must report Moved"),
            ResumeOutcome::Aborted => panic!("expected Moved, got Aborted"),
        };
        assert!(
            active.at_eof(),
            "a skip past max_doc_id ends the iterator for good, whatever the wildcard \
             recovers afterwards",
        );
        // 60 is still in range and absent from the child, so it is only the latch
        // that keeps it from being yielded by an iterator that is done.
        assert!(
            active.read().expect("read failed").is_none(),
            "the resumed iterator must stay exhausted",
        );
        assert!(active.at_eof());
    }
}

/// `skip_to` bounds its *target* against `max_doc_id`, but the wildcard can land
/// on a document well past it — an in-range target over a sparse stretch. That
/// landing is out of this iterator's range, so it ends the iteration, exactly as
/// the read path does.
#[test]
fn skip_to_landing_past_max_doc_id_returns_eof() {
    let wc_helper = WildcardHelper::new(&[5, 150]);
    let wcii = wc_helper.create_wildcard();
    let child = MockVec::new(vec![7]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 100, 1.0, NoTimeoutChecker));

    let doc = it
        .read()
        .expect("read must not fail")
        .expect("5 is in range");
    assert_eq!(doc.doc_id, 5);

    // 10 is a legal target (<= max_doc_id), but the wildcard's next document is
    // 150, which is not.
    let rc = it.skip_to(10).expect("skip_to must not fail");
    assert!(
        rc.is_none(),
        "the wildcard landed past max_doc_id, so nothing in range is left: {rc:?}",
    );
    assert!(it.at_eof());
    assert!(it.current().is_none());
    assert_eq!(
        it.last_doc_id(),
        5,
        "the out-of-range landing was never yielded, so it is not the position",
    );
}

/// The same landing, but with the child sitting on the out-of-range document, so
/// control reaches the scan for the next valid result rather than the direct
/// assignment.
///
/// This route was already bounded, because the scan applies the check itself; the
/// test is here so the two routes are pinned to the same answer rather than one
/// of them relying on the other's guard.
#[test]
fn skip_to_landing_past_max_doc_id_with_child_there_returns_eof() {
    let wc_helper = WildcardHelper::new(&[5, 150]);
    let wcii = wc_helper.create_wildcard();
    // The child holds 150 too, so `skip_to` would take the "document is in the
    // child, scan onwards" path.
    let child = MockVec::new(vec![150]);
    let mut it = ContractChecker::new(NotOptimized::new(wcii, child, 100, 1.0, NoTimeoutChecker));

    let doc = it
        .read()
        .expect("read must not fail")
        .expect("5 is in range");
    assert_eq!(doc.doc_id, 5);

    let rc = it.skip_to(10).expect("skip_to must not fail");
    assert!(
        rc.is_none(),
        "the wildcard landed past max_doc_id, so nothing in range is left: {rc:?}",
    );
    assert!(it.at_eof());
    assert_eq!(it.last_doc_id(), 5);
}

#[test]
fn not_optimized_upholds_current_contract() {
    use rqe_iterators_test_utils::{assert_current_contract, assert_current_contract_via_skip_to};
    let mut it = ContractChecker::new(rqe_iterators::not_optimized::NotOptimized::new(
        crate::utils::Mock::new([1u64, 2, 3, 4, 5]),
        crate::utils::Mock::new([2u64, 4]),
        5,
        1.0,
        timeout::NoTimeoutChecker,
    ));
    assert_eq!(assert_current_contract(&mut it), [1, 3, 5]);
    assert_current_contract_via_skip_to(&mut it, 6);
}

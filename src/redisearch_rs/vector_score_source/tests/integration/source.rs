/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! End-to-end tests for [`VectorScoreSource`] driving a *real* VecSim index.
//!
//! Data model (mirrors the C++ `testHybridVector` reference in
//! `tests/cpptests/test_cpp_index.cpp`): document `i` is stored as the vector
//! `[i, i, i, i]` and the query vector is `[max_id; d]` under the L2 metric.
//! Distance therefore decreases monotonically with the doc id, so the nearest
//! neighbours are simply the highest ids — making every expected ordering
//! trivially predictable.

use std::{collections::HashSet, num::NonZeroUsize, ptr, ptr::NonNull};

use ffi::{RLookupKey, t_docId};
use index_result::{RSIndexResult, RSResultKind};
use rqe_iterators::{
    Empty, ExpirationChecker, IdList, NoOpChecker, RQEIterator, RQESuspendedIterator, ResumeOutcome,
};
use rqe_iterators_test_utils::{MockContext, MockExpirationChecker};
use top_k::{ScoreSource, TopKIterator, TopKMode};
use vecsim::{IndexRef, QueryVector};
use vector_score_source::test_utils::{TestIndex, asc, collect_ids, make_child, uniform_blob};
use vector_score_source::{
    VectorScoreSource, new_vector_top_k_filtered, new_vector_top_k_unfiltered,
};

const DIM: usize = 4;

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn raw_query_blob_is_borrowed_only_if_the_index_can_preprocess_it() {
    let blob = uniform_blob(1.0, DIM);
    for (index, borrows) in [
        (TestIndex::flat_cosine(1, DIM), true),
        (TestIndex::flat(1, DIM), false),
    ] {
        // SAFETY: The fixture owns the live index until `query` is dropped.
        let index_ref = unsafe { IndexRef::from_raw(NonNull::new(index.as_ptr()).unwrap()) };
        // SAFETY: The blob matches this FLOAT32 index and is not passed to another index.
        let query = unsafe { QueryVector::new(index_ref, blob.as_slice()) };
        assert_eq!(query.as_bytes(), blob);
        assert_eq!(ptr::eq(query.as_bytes().as_ptr(), blob.as_ptr()), borrows);
    }
}

/// HNSW index of `n` vectors `[i; DIM]` at this suite's fixed dimensionality.
fn build_hnsw_index(n: usize) -> TestIndex {
    TestIndex::hnsw(n, DIM)
}

/// Queries the corner `[n; DIM]` with `efRuntime = n`. `child_est` seeds the
/// batch-size heuristic — production passes `child.num_estimated()`.
fn make_source(
    index: &TestIndex,
    n: usize,
    k: usize,
    child_est: usize,
) -> VectorScoreSource<'_, NoOpChecker> {
    make_source_with_expiration(index, n, k, child_est, NoOpChecker)
}

/// Same as [`make_source`], but installs a field-expiration filter, consulted
/// at yield time.
fn make_source_with_expiration<E: ExpirationChecker>(
    index: &TestIndex,
    n: usize,
    k: usize,
    child_est: usize,
    expiration: E,
) -> VectorScoreSource<'_, E> {
    index.source_with_expiration(uniform_blob(n as f32, DIM), n, k, child_est, expiration)
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn unfiltered_returns_top_k_nearest_by_score() {
    let n = 100;
    let k = 10;
    let index = build_hnsw_index(n);

    let source = make_source(&index, n, k, n);
    let mut it = new_vector_top_k_unfiltered(source, NonZeroUsize::new(k).unwrap());

    // The unfiltered path streams VecSim's reply ordered by score, so the k
    // nearest neighbours come out best-first.
    let ids = collect_ids(&mut it);
    assert_eq!(ids, (91..=100).rev().collect::<Vec<_>>());
    assert!(it.at_eof());
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn unfiltered_results_are_metric_kind_with_exact_distance() {
    let n = 100;
    let k = 10;
    let index = build_hnsw_index(n);

    let source = make_source(&index, n, k, n);
    let mut it = new_vector_top_k_unfiltered(source, NonZeroUsize::new(k).unwrap());

    // Estimate is capped at k (k < index size here).
    assert_eq!(it.num_estimated(), k);

    // Unfiltered streams by score, so results come out best-first. Each result
    // is a Metric carrying the exact squared-L2 distance DIM*(n-id)^2.
    let mut expected_id = n as t_docId;
    while let Some(res) = it.read().unwrap() {
        assert_eq!(res.kind(), RSResultKind::Metric);
        assert_eq!(res.doc_id, expected_id);
        let dist = res
            .as_numeric()
            .expect("metric result carries a numeric value");
        let want = DIM as f64 * (n as f64 - expected_id as f64).powi(2);
        assert!(
            (dist - want).abs() < 1e-3,
            "id {expected_id}: distance {dist}, expected {want}"
        );
        expected_id -= 1;
    }
    assert_eq!(expected_id, n as t_docId - k as t_docId);
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn first_result_after_rewind_is_best() {
    let n = 100;
    let k = 10;
    let index = build_hnsw_index(n);

    let source = make_source(&index, n, k, n);
    let child = make_child((1..=n as t_docId).collect());
    // Batches drains the heap best-first, so after a rewind the first read must
    // again be the single best (lowest-distance) doc: the highest id at distance 0.
    let mut it = TopKIterator::new_with_mode(
        source,
        Some(child),
        NonZeroUsize::new(k).unwrap(),
        asc(),
        TopKMode::Batches,
    );

    let _ = collect_ids(&mut it);
    it.rewind();

    assert_eq!(it.num_estimated(), k);
    let res = it.read().unwrap().expect("a result after rewind");
    assert_eq!(res.doc_id, n as t_docId);
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn filtered_full_child_yields_best_first() {
    let n = 100;
    let k = 10;
    let index = build_hnsw_index(n);

    let source = make_source(&index, n, k, n);
    let child = make_child((1..=n as t_docId).collect());
    // Public constructor auto-selects batches vs adhoc; either way the heap is
    // drained best-first, so ordering is deterministic.
    let mut it = new_vector_top_k_filtered(source, child, NonZeroUsize::new(k).unwrap(), false);

    // Best (lowest distance) first → highest ids first.
    let ids = collect_ids(&mut it);
    assert_eq!(ids, (91..=100).rev().collect::<Vec<_>>());
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn filtered_batches_partial_child_intersects() {
    let n = 100;
    let k = 10;
    let step = 4;
    let index = build_hnsw_index(n);

    let child_ids: Vec<t_docId> = (1..=n)
        .filter(|i| i % step == 0)
        .map(|i| i as t_docId)
        .collect();
    // Seed the heuristic with the real child size so the heap fills within the
    // first (large) batch — mirroring how production sizes batches. Passing a
    // too-large estimate would shrink batches and force many passes, where
    // VecSim's approximate batch iterator can re-surface high-scoring docs.
    let source = make_source(&index, n, k, child_ids.len());
    let mut it = TopKIterator::new_with_mode(
        source,
        Some(make_child(child_ids)),
        NonZeroUsize::new(k).unwrap(),
        asc(),
        TopKMode::Batches,
    );

    // Only multiples of `step` pass the filter; best-first gives the top-k of
    // those.
    let ids = collect_ids(&mut it);
    let expected: Vec<t_docId> = (0..k).map(|c| (n - step * c) as t_docId).collect();
    assert_eq!(ids, expected);
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn filtered_adhoc_matches_batches() {
    let n = 100;
    let k = 10;
    let index = build_hnsw_index(n);

    let source = make_source(&index, n, k, n);
    let child = make_child((1..=n as t_docId).collect());
    // Force the adhoc-BF path (RAM lookups under shared locks) and verify it
    // produces the same ranking as the batches path.
    let mut it = TopKIterator::new_with_mode(
        source,
        Some(child),
        NonZeroUsize::new(k).unwrap(),
        asc(),
        TopKMode::AdhocBF,
    );

    let ids = collect_ids(&mut it);
    assert_eq!(ids, (91..=100).rev().collect::<Vec<_>>());
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn filtered_adhoc_drops_nan_distance_docs() {
    let n = 100;
    let k = 10;
    let index = build_hnsw_index(n);

    // The adhoc-BF path looks up a distance per child id. Ids that were never
    // added to the vector index have no label, so VecSim returns NaN — the
    // source must drop them. Mixing real ids with phantom ids (> n) exercises
    // that filter against a real index, no mock needed.
    let real: Vec<t_docId> = (91..=100).collect();
    let phantom: Vec<t_docId> = vec![201, 202, 203];
    let mut child_ids = real.clone();
    child_ids.extend(&phantom);
    child_ids.sort_unstable();

    let source = make_source(&index, n, k, child_ids.len());
    // AdhocBF drives per-id lookups; the NaN drop lives only on this path
    // (Batches intersects against VecSim's real-id stream, so phantom ids
    // never reach the distance lookup).
    let mut it = TopKIterator::new_with_mode(
        source,
        Some(make_child(child_ids)),
        NonZeroUsize::new(k).unwrap(),
        asc(),
        TopKMode::AdhocBF,
    );

    let ids = collect_ids(&mut it);
    assert_eq!(ids, real.iter().rev().copied().collect::<Vec<_>>());
    for p in phantom {
        assert!(
            !ids.contains(&p),
            "phantom id {p} with NaN distance must be filtered"
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn rewind_replays_same_results() {
    let n = 100;
    let k = 10;
    let index = build_hnsw_index(n);

    let source = make_source(&index, n, k, n);
    let child = make_child((1..=n as t_docId).collect());
    let mut it = TopKIterator::new_with_mode(
        source,
        Some(child),
        NonZeroUsize::new(k).unwrap(),
        asc(),
        TopKMode::Batches,
    );

    let first = collect_ids(&mut it);
    assert!(it.at_eof());

    it.rewind();
    assert!(!it.at_eof());

    let second = collect_ids(&mut it);
    assert_eq!(first, second);
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn disjoint_child_yields_nothing() {
    let n = 100;
    let k = 10;
    let index = build_hnsw_index(n);

    // No filter id exists in the index, so the intersection is empty.
    let child_ids = vec![1000, 2000, 3000];
    let source = make_source(&index, n, k, child_ids.len());
    let child = make_child(child_ids);
    let mut it = TopKIterator::new_with_mode(
        source,
        Some(child),
        NonZeroUsize::new(k).unwrap(),
        asc(),
        TopKMode::Batches,
    );

    assert!(it.read().unwrap().is_none());
    assert!(it.at_eof());
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn unfiltered_skips_expired_docs() {
    let n = 100;
    let k = 10;
    let index = build_hnsw_index(n);

    // Mark the two nearest neighbours expired.
    let checker = MockExpirationChecker::new(HashSet::from([100, 99]));
    let source = make_source_with_expiration(&index, n, k, n, checker);
    let mut it = new_vector_top_k_unfiltered(source, NonZeroUsize::new(k).unwrap());

    // The two expired nearest neighbours are
    // dropped without refill.
    let ids = collect_ids(&mut it);
    assert_eq!(ids, (91..=98).rev().collect::<Vec<_>>());
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn filtered_batches_drops_expired_without_refill() {
    let n = 100;
    let k = 3;
    let index = build_hnsw_index(n);

    // Child filter passes the candidates, so the best k are the closest
    // neighbours. The nearest is expired: it still occupies its heap slot during
    // collection (stopping batch refill), and is dropped at yield — leaving the
    // count short, not refilled from the next-best doc.
    let child_ids: Vec<t_docId> = (90..=100).collect();
    let checker = MockExpirationChecker::new(HashSet::from([100]));
    let source = make_source_with_expiration(&index, n, k, child_ids.len(), checker);
    let child = make_child(child_ids);
    let mut it = TopKIterator::new_with_mode(
        source,
        Some(child),
        NonZeroUsize::new(k).unwrap(),
        asc(),
        TopKMode::ForcedBatches,
    );

    let ids = collect_ids(&mut it);
    assert_eq!(ids, vec![99, 98]);
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn filtered_adhoc_drops_expired_without_refill() {
    let n = 100;
    let k = 3;
    let index = build_hnsw_index(n);

    // Same shape as the batches test, on the adhoc-BF path: the expired nearest
    // claims a heap slot during the child scan and is dropped at yield, so the
    // count shrinks instead of refilling from the next-best doc.
    let child_ids: Vec<t_docId> = (90..=100).collect();
    let checker = MockExpirationChecker::new(HashSet::from([100]));
    let source = make_source_with_expiration(&index, n, k, child_ids.len(), checker);
    let child = make_child(child_ids);
    let mut it = TopKIterator::new_with_mode(
        source,
        Some(child),
        NonZeroUsize::new(k).unwrap(),
        asc(),
        TopKMode::AdhocBF,
    );

    let ids = collect_ids(&mut it);
    assert_eq!(ids, vec![99, 98]);
}

/// Runs a filtered top-3 over `90..=100` with the bound at 97 in `mode`. The
/// three nearest documents are above the bound.
fn filtered_ids_with_max_doc_id(mode: TopKMode) -> Vec<t_docId> {
    let n = 100;
    let k = 3;
    let index = build_hnsw_index(n);
    let child_ids: Vec<t_docId> = (90..=100).collect();
    let source = make_source(&index, n, k, child_ids.len()).with_max_doc_id(97);
    let mut it = TopKIterator::new_with_mode(
        source,
        Some(make_child(child_ids)),
        NonZeroUsize::new(k).unwrap(),
        asc(),
        mode,
    );
    collect_ids(&mut it)
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn filtered_batches_refills_k_below_max_doc_id() {
    assert_eq!(
        filtered_ids_with_max_doc_id(TopKMode::ForcedBatches),
        vec![97, 96, 95]
    );
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn filtered_adhoc_refills_k_below_max_doc_id() {
    assert_eq!(
        filtered_ids_with_max_doc_id(TopKMode::AdhocBF),
        vec![97, 96, 95]
    );
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn unfiltered_drops_above_max_doc_id_without_refill() {
    let n = 100;
    let k = 3;
    let index = build_hnsw_index(n);
    // VecSim picks the k results itself, so the ones above the bound are not replaced.
    let source = make_source(&index, n, k, 0).with_max_doc_id(98);
    let mut it = new_vector_top_k_unfiltered(source, NonZeroUsize::new(k).unwrap());
    assert_eq!(collect_ids(&mut it), vec![98]);
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn index_size_reflects_added_vectors() {
    let n = 42;
    let index = build_hnsw_index(n);

    let source = make_source(&index, n, 10, n);
    assert_eq!(source.index_size(), n);
}

/// A zero-filled lookup key. The yielded values code only compares the key's
/// address, so the fields are never read.
const fn make_key() -> RLookupKey {
    RLookupKey {
        dstidx: 0,
        svidx: 0,
        flags: 0,
        path: ptr::null(),
        name: ptr::null(),
        name_len: 0,
    }
}

/// The first yield on fresh storage: with no entry yet under the source's
/// output key, the score is appended without disturbing values the child
/// attached under other keys.
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn attach_yielded_score_appends_when_absent() {
    // Arrange: a keyed source and a result holding only the child's own yielded value.
    let index = build_hnsw_index(3);
    let mut source = make_source(&index, 3, 3, 3);
    let mut own = make_key();
    *source.key_mut_ref() = (&mut own as *mut RLookupKey).cast();

    let foreign = make_key();
    let mut result = RSIndexResult::build_virt().doc_id(1).build();
    result.yielded_values.push_with_key(&foreign, 7.0);

    // Act.
    source.attach_yielded_score(&mut result, 42.0);

    // Assert: appended alongside the untouched foreign yielded value.
    assert_eq!(result.yielded_values.len(), 2);
    assert_eq!(
        result.yielded_values.find_by_key_mut(&own).unwrap().value(),
        42.0
    );
    assert_eq!(
        result
            .yielded_values
            .find_by_key_mut(&foreign)
            .unwrap()
            .value(),
        7.0
    );
}

/// Repeated yields reuse one child storage slot, so the source overwrites its
/// own score entry in place rather than appending — otherwise a stale score
/// from an earlier document would leak onto a later one.
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn attach_yielded_score_overwrites_in_place() {
    // Arrange: a result already carrying a stale score under our key, as if left
    // by a previous yield on the same storage.
    let index = build_hnsw_index(3);
    let mut source = make_source(&index, 3, 3, 3);
    let mut own = make_key();
    *source.key_mut_ref() = (&mut own as *mut RLookupKey).cast();

    let mut result = RSIndexResult::build_virt().doc_id(1).build();
    result.yielded_values.push_with_key(&own, 1.0);

    // Act.
    source.attach_yielded_score(&mut result, 99.0);

    // Assert: updated in place, not duplicated.
    assert_eq!(result.yielded_values.len(), 1);
    assert_eq!(
        result.yielded_values.find_by_key_mut(&own).unwrap().value(),
        99.0
    );
}

/// With no output key wired up (the yielded values loader never ran), attaching a
/// score must be a no-op rather than pushing a keyless entry.
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn attach_yielded_score_without_key_is_noop() {
    let index = build_hnsw_index(3);
    let mut source = make_source(&index, 3, 3, 3);
    assert!(source.key_mut_ref().is_null(), "no key wired by default");

    let mut result = RSIndexResult::build_virt().doc_id(1).build();
    source.attach_yielded_score(&mut result, 42.0);
    assert_eq!(
        result.yielded_values.len(),
        0,
        "no key means no yielded value attached"
    );
}

/// Value the child writes under the shared key, distinct from every distance
/// this suite's index can produce.
const STALE_CHILD_SCORE: f64 = 777.0;

/// Drives a trimmed filtered query in `mode` whose child yields a value under
/// the source's own output key, and returns `(doc id, value under that key,
/// numeric payload)` per result, asserting along the way that no second entry
/// appeared for the key.
fn trimmed_shared_key_yields(mode: TopKMode) -> Vec<(t_docId, f64, Option<f64>)> {
    let n = 10;
    let k = 3;
    let index = build_hnsw_index(n);
    let lookup_key = make_key();

    let mut source = make_source(&index, n, k, n);
    *source.key_mut_ref() = (&lookup_key as *const RLookupKey).cast_mut().cast();

    let mut child_result = RSIndexResult::build_metric(0.0).doc_id(0).build();
    child_result
        .yielded_values
        .push_with_key(&lookup_key, STALE_CHILD_SCORE);
    // Ids below `n` only: doc `n` sits on the query vector, so its distance is 0
    // and would be indistinguishable from the payload the carrier zeroes.
    let child = IdList::<true>::with_result(vec![7, 8, 9], child_result);

    let mut it = TopKIterator::new_with_mode(
        source,
        Some(child),
        NonZeroUsize::new(k).unwrap(),
        asc(),
        mode,
    )
    .with_trim_deep_results(true);

    let mut emitted = Vec::new();
    while let Some(result) = it.read().unwrap() {
        assert_eq!(
            result.yielded_values.len(),
            1,
            "the score must land on the child's entry, not beside it"
        );
        let payload = result.as_numeric();
        let value = result
            .yielded_values
            .find_by_key_mut(&lookup_key)
            .unwrap()
            .value();
        emitted.push((result.doc_id, value, payload));
    }

    emitted
}

/// A nested KNN reusing the outer `AS` alias makes the child yield a value
/// under this source's own key: the distance must overwrite that entry and the
/// numeric payload, leaving nothing of the child's value.
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn batches_trimmed_shared_yield_key_carries_vector_score() {
    // Squared-L2 distance DIM*(n-id)^2 per child id, best-first.
    assert_eq!(
        trimmed_shared_key_yields(TopKMode::Batches),
        vec![
            (9, 4.0, Some(4.0)),
            (8, 16.0, Some(16.0)),
            (7, 36.0, Some(36.0))
        ]
    );
}

/// Adhoc-BF counterpart of
/// [`batches_trimmed_shared_yield_key_carries_vector_score`]: the child-driven
/// scan captures the child's yielded values on its own path, so it needs its own check.
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn adhoc_trimmed_shared_yield_key_carries_vector_score() {
    assert_eq!(
        trimmed_shared_key_yields(TopKMode::AdhocBF),
        vec![
            (9, 4.0, Some(4.0)),
            (8, 16.0, Some(16.0)),
            (7, 36.0, Some(36.0))
        ]
    );
}

/// Doc id added while a top-k is suspended. Its vector sits between the two
/// nearest neighbours of [`make_source`]'s query, so it can only show up in the
/// results if collection reads the index as it is *after* the lock release.
const LATE_DOC: t_docId = 1000;

/// Add [`LATE_DOC`] at distance 1 from the `[n; DIM]` query: closer than doc
/// `n - 1` (distance `DIM`), farther than doc `n` (distance 0).
fn add_late_doc(index: &TestIndex, n: usize) {
    index.add(LATE_DOC, &[n as f32 - 0.5; DIM]);
}

/// Resume `suspended` under a fresh read guard, expecting it to carry on.
fn resume_ok<'index, I: RQESuspendedIterator<'index>>(
    suspended: Box<I>,
    ctx: &'index MockContext,
) -> Box<I::Resumed<'index>> {
    match suspended.resume(&ctx.spec_read()).expect("resume failed") {
        ResumeOutcome::Ok(it) => it,
        ResumeOutcome::Moved(_) => panic!("expected ResumeOutcome::Ok, got Moved"),
        ResumeOutcome::Aborted => panic!("expected ResumeOutcome::Ok, got Aborted"),
    }
}

/// The vector source can collect after a lock release, so a top-k suspended
/// before its first read resumes rather than aborting, and its collection then
/// queries the real index as it stands after the release — including a vector
/// added meanwhile — through a batch iterator rebuilt from scratch.
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn unfiltered_suspended_before_first_read_collects_after_resume() {
    let n = 100;
    let k = 3;
    let index = build_hnsw_index(n);
    let ctx = MockContext::new(0, 0);

    let it = Box::new(TopKIterator::<_, Empty>::new_with_mode(
        make_source(&index, n, k, n),
        None,
        NonZeroUsize::new(k).unwrap(),
        asc(),
        TopKMode::Unfiltered,
    ));
    let suspended = it.suspend();
    add_late_doc(&index, n);
    let mut it = resume_ok(suspended, &ctx);

    assert_eq!(collect_ids(&mut *it), vec![100, LATE_DOC, 99]);
}

/// Same as [`unfiltered_suspended_before_first_read_collects_after_resume`] on
/// the batched path, where suspension also passes through the child and the
/// source's batch iterator is created lazily by the first collection.
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn batches_suspended_before_first_read_collects_after_resume() {
    let n = 100;
    let k = 3;
    let index = build_hnsw_index(n);
    let ctx = MockContext::new(0, 0);

    let child_ids: Vec<_> = (1..=n as t_docId).chain([LATE_DOC]).collect();
    let it = Box::new(TopKIterator::new_with_mode(
        make_source(&index, n, k, n),
        Some(IdList::<true>::new(child_ids)),
        NonZeroUsize::new(k).unwrap(),
        asc(),
        TopKMode::Batches,
    ));
    let suspended = it.suspend();
    add_late_doc(&index, n);
    let mut it = resume_ok(suspended, &ctx);

    assert_eq!(collect_ids(&mut *it), vec![100, LATE_DOC, 99]);
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn label_filter_preserves_batch_order_scores_and_progress() {
    let index = TestIndex::flat(5, DIM);
    // SAFETY: the fixture owns the index for the entire query.
    let handle = unsafe { IndexRef::from_raw(NonNull::new(index.as_ptr()).unwrap()) };
    assert!(handle.supports_label_filter());
    // SAFETY: (1) this query has DIM FLOAT32 components for the fixture.
    // (2) Only this fixture's batch iterator will use the query.
    let query = unsafe { QueryVector::new(handle, uniform_blob(0.0, DIM)) };
    // SAFETY: zero selects the default VecSim parameters, including no raw arguments.
    let mut params: ffi::VecSimQueryParams = unsafe { std::mem::zeroed() };
    params.stopCtx = index.timeout_ptr().cast();
    // SAFETY: params is initialized and the fixture outlives the batch and its stop context.
    let mut batch = unsafe { handle.batch_iterator_unchecked(&query, &mut params) }.unwrap();
    let mut seen = Vec::new();
    // SAFETY: (1) the closure records labels locally without accessing the index or timeout.
    let reply = unsafe {
        batch.next_filtered(
            NonZeroUsize::new(4).unwrap(),
            vecsim::ReplyOrder::ById,
            |id| {
                seen.push(id);
                id % 2 == 0
            },
        )
    }
    .unwrap()
    .unwrap();
    assert_eq!(seen, [1, 2, 3, 4]);
    let rows: Vec<_> = reply.into_results().unwrap().collect();
    assert_eq!(rows, [(2, 16.0), (4, 64.0)]);
    let next = batch
        .next(NonZeroUsize::MIN, vecsim::ReplyOrder::ById)
        .unwrap()
        .unwrap();
    assert_eq!(next.into_results().unwrap().next(), Some((5, 100.0)));
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn filtered_scan_normalizes_a_borrowed_cosine_query() {
    let index = TestIndex::flat_cosine(4, DIM);
    // SAFETY: the private fixture keeps the index alive for this whole test.
    let handle = unsafe { IndexRef::from_raw(NonNull::new(index.as_ptr()).unwrap()) };
    let mut bytes = vec![0];
    bytes.extend(uniform_blob(3.0, DIM));
    // SAFETY: (1) the suffix holds DIM native FLOAT32 values. (2) Only the
    // same handle uses this query, and cosine preprocessing accepts bytes.
    let query = unsafe { QueryVector::new(handle, &bytes[1..]) };
    // SAFETY: (1, 2) the private index cannot change and owns the compatible
    // query. (3) Its initialized timeout is exclusive to this call. (4) The
    // predicate is pure and cannot unwind.
    let reply = unsafe {
        handle.filtered_knn(&query, 1, 4, index.timeout_ptr().cast(), false, |id| {
            id % 2 == 0
        })
    }
    .unwrap()
    .unwrap();
    let mut rows = reply.into_results().unwrap();
    let (id, score) = rows.next().unwrap();
    assert_eq!(id, 4);
    assert!(score.abs() < 1e-6);
    assert_eq!(rows.next(), None);
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn filtered_scan_distinguishes_empty_reply_from_unsupported_index() {
    for (index, supported) in [
        (TestIndex::flat(3, DIM), true),
        (TestIndex::hnsw(3, DIM), false),
    ] {
        // SAFETY: the fixture owns the index for the entire query.
        let handle = unsafe { IndexRef::from_raw(NonNull::new(index.as_ptr()).unwrap()) };
        assert_eq!(handle.supports_label_filter(), supported);
        // SAFETY: (1) the fixture and blob have the same dimensionality and type.
        // (2) Only this iteration's handle will use the query.
        let query = unsafe { QueryVector::new(handle, uniform_blob(0.0, DIM)) };
        let mut calls = 0;
        // SAFETY: (1, 2) the fixture is private and owns the compatible query.
        // (3) its initialized timeout has no concurrent access. (4) the closure
        // touches only the local counter.
        let reply = unsafe {
            handle.filtered_knn(&query, 1, 2, index.timeout_ptr().cast(), false, |_| {
                calls += 1;
                false
            })
        }
        .unwrap();
        assert_eq!(reply.map(|r| r.len()), supported.then_some(0));
        assert_eq!(calls, if supported { 2 } else { 0 });
    }
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn suspend_drops_the_document_predicate_before_collection() {
    use std::sync::Arc;

    let index = TestIndex::flat(5, DIM);
    let ctx = MockContext::new(0, 0);
    let mut source = make_source(&index, 5, 2, 2);
    let binding = Arc::new([2usize, 4]);
    let observer = Arc::downgrade(&binding);
    // SAFETY: (1) the predicate covers the ID list exactly. (2) only this test
    // accesses the fixture and the closure reads its own immutable array.
    unsafe { source.set_label_predicate(move |id| binding.contains(&id)) };
    let it = Box::new(
        TopKIterator::new_with_mode(
            source,
            Some(IdList::<true>::new(vec![2, 4])),
            NonZeroUsize::new(2).unwrap(),
            asc(),
            TopKMode::ForcedBatches,
        )
        .with_trim_deep_results(true),
    );
    let suspended = it.suspend();
    assert!(observer.upgrade().is_none());
    index.add(6, &[5.0; DIM]);
    let mut resumed = resume_ok(suspended, &ctx);
    assert_eq!(collect_ids(&mut *resumed), vec![4, 2]);
    resumed.rewind();
    assert_eq!(collect_ids(&mut *resumed), vec![4, 2]);
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn suspend_after_first_filtered_scan_hit_keeps_only_the_remaining_reply() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let index = TestIndex::flat(5, DIM);
    let ctx = MockContext::new(0, 0);
    let mut source = make_source(&index, 5, 2, 2);
    let binding = Arc::new(AtomicBool::new(false));
    let observer = Arc::downgrade(&binding);
    // SAFETY: (1) The predicate matches the plain IdList exactly. Its virtual
    // records have no scores or yielded values. (2) This test owns the fixture.
    // The callback only records a probe and compares IDs.
    unsafe {
        source.set_label_predicate(move |id| {
            binding.store(true, Ordering::Relaxed);
            matches!(id, 2 | 4)
        })
    };
    let mut it = Box::new(
        TopKIterator::new_with_mode(
            source,
            Some(IdList::<true>::new(vec![2, 4])),
            NonZeroUsize::new(2).unwrap(),
            asc(),
            TopKMode::AdhocBF,
        )
        .with_trim_deep_results(true),
    );
    assert_eq!(it.read().unwrap().unwrap().doc_id, 4);
    assert!(observer.upgrade().unwrap().load(Ordering::Relaxed));

    let suspended = it.suspend();
    assert!(observer.upgrade().is_none());
    // Move the second hit onto the query vector. Resume must still yield
    // its original squared L2 distance from the buffered reply.
    index.add(2, &[5.0; DIM]);
    let mut resumed = resume_ok(suspended, &ctx);
    let remaining = resumed.read().unwrap().unwrap();
    assert_eq!(remaining.doc_id, 2);
    assert_eq!(remaining.as_numeric(), Some(9.0 * DIM as f64));
    assert!(resumed.read().unwrap().is_none());

    // Rewind re-scores the child against the updated index.
    resumed.rewind();
    assert_eq!(collect_ids(&mut *resumed), vec![2, 4]);
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (VecSim)")]
fn filtered_scan_declines_inside_an_active_adhoc_scope() {
    let index = TestIndex::flat(5, DIM);
    let mut source = make_source(&index, 5, 2, 5);
    // SAFETY: (1) All five fixture documents match and yield no child values.
    // (2) The private fixture outlives the source. The predicate is pure.
    unsafe { source.set_label_predicate(|_| true) };
    source.begin_adhoc();
    assert!(
        source
            .try_filtered_top_k(TopKMode::AdhocBF)
            .unwrap()
            .is_none()
    );
    assert!(source.lookup_score(1).is_some());
    source.end_adhoc();
    assert!(
        source
            .try_filtered_top_k(TopKMode::AdhocBF)
            .unwrap()
            .is_some()
    );
}

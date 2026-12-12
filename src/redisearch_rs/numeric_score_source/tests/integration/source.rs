/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Tests for [`NumericScoreSource`], driven by real [`NumericRangeTree`]
//! fixtures.

use std::cell::{Cell, UnsafeCell};
use std::collections::HashSet;
use std::rc::Rc;
use std::time::Duration;
use std::{iter, num::NonZeroUsize, ptr::NonNull};

use index_result::RSIndexResult;
use inverted_index::NumericFilter;
use numeric_range_tree::test_utils::build_tree;
use numeric_range_tree::{NumericRangeTree, RangeWindow};
use numeric_score_source::{
    AllValid, DocValidity, FilteredTree, NumericOptimizerMode, NumericScoreSource,
    NumericTopKIterator, new_numeric_top_k, new_numeric_top_k_filtered,
    new_numeric_top_k_unfiltered,
    range_iterator::{NumericRangeIterator, NumericTreeRef},
};
use redis_mock::reply::{ReplyValue, capture_replies};
use redis_reply::{RedisModuleCtx, Replier};
use rqe_core::DocId;
use rqe_iterators::{
    Empty, ExpirationChecker, IdList, NoOpChecker, RQEIterator, RQEIteratorError,
    RQESuspendedIterator, ResumeOutcome, Wildcard,
    c2rust::CRQEIterator,
    profile_print::{ProfilePrint, ProfilePrintCtx},
    utils::{DeadlineTimeoutChecker, NoTimeoutChecker, TimeoutContext},
};
use rqe_iterators_test_utils::MockContext;
use top_k::{ScoreBatch, ScoreSource};

/// A validity oracle backed by an explicit set of deleted doc ids, standing in
/// for a doc table with entries flagged deleted but not yet reclaimed by GC.
struct DeletedDocs(HashSet<DocId>);

impl DocValidity for DeletedDocs {
    fn is_valid(&self, doc_id: DocId) -> bool {
        !self.0.contains(&doc_id)
    }
}

impl FromIterator<DocId> for DeletedDocs {
    fn from_iter<I: IntoIterator<Item = DocId>>(ids: I) -> Self {
        Self(ids.into_iter().collect())
    }
}

/// A field-TTL checker backed by an explicit set of doc ids, standing in for a
/// TTL table whose entries have lapsed but not yet been reclaimed by GC.
struct ExpiredDocs(HashSet<DocId>);

impl ExpirationChecker for ExpiredDocs {
    fn has_expiration(&self) -> bool {
        !self.0.is_empty()
    }

    fn is_expired(&self, result: &RSIndexResult) -> bool {
        self.0.contains(&result.doc_id)
    }
}

impl FromIterator<DocId> for ExpiredDocs {
    fn from_iter<I: IntoIterator<Item = DocId>>(ids: I) -> Self {
        Self(ids.into_iter().collect())
    }
}

/// Build a numeric tree from `(doc_id, value)` pairs (added in the given order).
///
/// Few distinct values stay a single leaf; use [`build_tree`] for a multi-leaf
/// tree with `doc_id == value == i`.
fn tree_from(pairs: &[(u64, f64)]) -> NumericRangeTree {
    let mut tree = NumericRangeTree::new(false);
    for &(id, value) in pairs {
        tree.add(id, value, false, false, 0);
    }
    tree
}

/// Documents in each leaf of [`split_tree`].
const SPLIT_LEAF_DOCS: usize = 8;

/// Build a tree that splits into two value-disjoint leaves of
/// [`SPLIT_LEAF_DOCS`] documents each, with `doc_id == value == i`.
///
/// An unfiltered window sized from `k == SPLIT_LEAF_DOCS` covers the
/// best-scored leaf exactly, leaving no slack: whatever that leaf fails to
/// deliver can only be made up by expanding into the other one.
fn split_tree() -> NumericRangeTree {
    let tree = build_tree(2 * SPLIT_LEAF_DOCS as u64, false, 0);
    let leaves = tree.find_windowed(&full_range(true), RangeWindow::UNBOUNDED);
    assert_eq!(leaves.len(), 2, "fixture must split into two leaves");
    assert!(
        leaves
            .iter()
            .all(|leaf| leaf.num_docs() as usize == SPLIT_LEAF_DOCS),
        "fixture leaves must be evenly sized"
    );
    tree
}

/// Whole-field filter: matches every value, in the given sort order.
///
/// `NumericFilter::default()` bounds the window at `0.0..f64::MAX`, which drops
/// negatives and `+inf`; the `±inf` bounds here match the true whole-field span.
fn full_range(ascending: bool) -> NumericFilter {
    NumericFilter {
        min: f64::NEG_INFINITY,
        max: f64::INFINITY,
        ascending,
        ..NumericFilter::default()
    }
}

/// Drain the next batch's accepted candidates into a `Vec`.
fn drain<S: ScoreSource>(source: &mut S) -> Option<Vec<(DocId, f64)>> {
    let mut batch = source.next_batch().unwrap()?;
    Some(
        iter::from_fn(|| batch.next().unwrap())
            .filter(|&(doc_id, score)| source.accept_candidate(doc_id, score).unwrap())
            .collect(),
    )
}

/// Drive an unfiltered top-k iterator to exhaustion, collecting the yielded
/// `(doc_id, score)` pairs.
fn run_unfiltered(pairs: &[(u64, f64)], k: usize, ascending: bool) -> Vec<(DocId, f64)> {
    let tree = tree_from(pairs);
    let source = NumericScoreSource::unfiltered(&tree, full_range(ascending));
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(k).unwrap());
    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    got
}

/// Drive an unfiltered top-k iterator to exhaustion, returning the yielded pairs
/// alongside the number of window expansions it took to produce them.
///
/// This source never asks for the adhoc strategy, so every strategy switch the
/// iterator counts is an expansion.
fn drain_with_expansions<'index, V: DocValidity + 'index, E: ExpirationChecker + 'index>(
    source: NumericScoreSource<'index, V, E>,
    k: usize,
) -> (Vec<(DocId, f64)>, usize) {
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(k).unwrap());
    let got = drain_top_k(&mut it);
    let expansions = it.metrics().strategy_switches;
    (got, expansions)
}

/// Drive a filtered top-k iterator to exhaustion. The child filter passes
/// exactly `child_ids`.
fn run_filtered(
    pairs: &[(u64, f64)],
    child_ids: Vec<DocId>,
    range_batch_size: usize,
    k: usize,
    ascending: bool,
) -> Vec<(DocId, f64)> {
    let tree = tree_from(pairs);
    let source = NumericScoreSource::filtered(
        &tree,
        full_range(ascending),
        RangeWindow::UNBOUNDED,
        pairs.len(),
    )
    .with_range_batch_size(range_batch_size);
    let mut it = new_numeric_top_k_filtered(
        source,
        IdList::<true>::new(child_ids),
        NonZeroUsize::new(k).unwrap(),
    );
    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    got
}

#[test]
fn batch_exhausts_after_the_maximum_doc_id() {
    for (name, multivalued, seek) in [
        ("single-valued next", false, false),
        ("single-valued skip", false, true),
        ("multivalued next", true, false),
        ("multivalued skip", true, true),
    ] {
        let mut tree = NumericRangeTree::new(false);
        tree.add(DocId::MAX - 1, 1.0, false, false, 0);
        tree.add(DocId::MAX, 2.0, false, multivalued, 0);
        if multivalued {
            tree.add(DocId::MAX, 3.0, false, true, 0);
        }
        let mut ranges: NumericRangeIterator = NumericRangeIterator::new(
            FilteredTree::new(&tree, full_range(true)),
            RangeWindow::UNBOUNDED,
        );
        let mut batch = ranges.next_n(8).unwrap().expect("nonempty tree");
        let last = if seek {
            batch.skip_to(DocId::MAX).unwrap()
        } else {
            assert_eq!(batch.next().unwrap(), Some((DocId::MAX - 1, 1.0)), "{name}");
            batch.next().unwrap()
        };
        assert_eq!(last, Some((DocId::MAX, 2.0)), "{name}");
        assert_eq!(batch.next().unwrap(), None, "{name}");
        assert_eq!(batch.next().unwrap(), None, "{name}");
    }
}

#[test]
fn single_valued_ranges_do_not_track_emitted_doc_ids() {
    for (name, multivalued, tracked) in
        [("single-valued", false, false), ("multivalued", true, true)]
    {
        let mut tree = NumericRangeTree::new(false);
        tree.add(1, 1.0, false, multivalued, 0);
        if multivalued {
            tree.add(1, 2.0, false, true, 0);
        }
        let mut ranges: NumericRangeIterator = NumericRangeIterator::new(
            FilteredTree::new(&tree, full_range(true)),
            RangeWindow::UNBOUNDED,
        );
        let mut batch = ranges.next_n(8).unwrap().expect("nonempty tree");
        let (doc_id, _) = batch.next().unwrap().expect("one document");
        assert!(!ranges.is_retained(doc_id), "{name}");
        ranges.record_admission(doc_id, None);
        assert_eq!(ranges.is_retained(doc_id), tracked, "{name}");
        ranges.record_admission(2, Some(doc_id));
        assert!(!ranges.is_retained(doc_id), "{name}: evicted");
    }
}

#[test]
fn unfiltered_caps_at_k_descending() {
    // More records than k: LIMIT k returns the k highest values (DESC),
    // best-first.
    let got = run_unfiltered(
        &[(1, 5.0), (2, 1.0), (3, 4.0), (4, 2.0), (5, 3.0)],
        3,
        false,
    );
    assert_eq!(got, vec![(1, 5.0), (3, 4.0), (5, 3.0)]);
}

#[test]
fn unfiltered_caps_at_k_ascending() {
    // Same records, ASC: the k lowest values, best-first.
    let got = run_unfiltered(&[(1, 5.0), (2, 1.0), (3, 4.0), (4, 2.0), (5, 3.0)], 3, true);
    assert_eq!(got, vec![(2, 1.0), (4, 2.0), (5, 3.0)]);
}

#[test]
fn unfiltered_includes_negative_values() {
    // A whole-field sort must score values below zero; the `0.0..f64::MAX`
    // default bounds would drop them before the heap.
    let got = run_unfiltered(&[(1, -5.0), (2, 2.0), (3, -1.0), (4, 0.0)], 4, true);
    assert_eq!(got, vec![(1, -5.0), (3, -1.0), (4, 0.0), (2, 2.0)]);
}

#[test]
fn unfiltered_fewer_than_k_yields_all() {
    let got = run_unfiltered(&[(1, 3.0), (2, 1.0)], 5, false);
    assert_eq!(got, vec![(1, 3.0), (2, 1.0)]);
}

#[test]
fn empty_source_yields_no_batch() {
    let tree = tree_from(&[]);
    let mut source = NumericScoreSource::unfiltered(&tree, full_range(false));
    assert!(source.next_batch().unwrap().is_none());
}

#[test]
fn filtered_top_k_finds_high_score_among_matches() {
    // The best-scoring match (doc 4) must win even though lower-scored docs also
    // pass the filter. A premature stop would wrongly return doc 2.
    let pairs = [(1, 1.0), (2, 2.0), (3, 3.0), (4, 100.0), (5, 5.0)];
    let got = run_filtered(&pairs, vec![2, 4], 1, 1, false);
    assert_eq!(got, vec![(4, 100.0)]);
}

/// The best `k` of `pairs` for the sort direction, best first.
fn top_k_by_score(mut pairs: Vec<(DocId, f64)>, k: usize, ascending: bool) -> Vec<(DocId, f64)> {
    pairs.sort_by(|a, b| a.1.total_cmp(&b.1));
    if !ascending {
        pairs.reverse();
    }
    pairs.truncate(k);
    pairs
}

#[test]
fn filtered_top_k_over_interleaved_ranges_matches_brute_force() {
    // Odd ids take high values and even ids low ones, so ranges interleave.
    let pairs: Vec<(u64, f64)> = (1..=40)
        .map(|id| (id, (id % 2 * 100 + id) as f64))
        .collect();
    assert!(tree_from(&pairs).find(&full_range(true)).len() >= 2);
    let child_ids: Vec<DocId> = (1..=50).filter(|id| id % 3 == 0).collect();
    for ascending in [true, false] {
        let matching = pairs
            .iter()
            .copied()
            .filter(|(id, _)| child_ids.contains(id));
        let expected = top_k_by_score(matching.collect(), 5, ascending);
        assert_eq!(
            run_filtered(&pairs, child_ids.clone(), 8, 5, ascending),
            expected
        );
    }
}

#[test]
fn filtered_top_k_on_a_multivalue_field_matches_brute_force() {
    // Each doc's two values sit in different ranges.
    let mut tree = NumericRangeTree::new(false);
    for id in 1..=60 {
        tree.add(id, id as f64, false, true, 0);
        tree.add(id, 200.0 - id as f64, false, true, 0);
    }
    assert!(tree.find(&full_range(true)).len() >= 2);
    let child_ids: Vec<DocId> = (1..=70).filter(|id| id % 3 == 0).collect();
    for range_batch_size in [1, 8] {
        for ascending in [true, false] {
            let best = |id: DocId| {
                let (a, b) = (id as f64, 200.0 - id as f64);
                if ascending { a.min(b) } else { a.max(b) }
            };
            let matching = child_ids
                .iter()
                .filter(|&&id| id <= 60)
                .map(|&id| (id, best(id)));
            let expected = top_k_by_score(matching.collect(), 5, ascending);
            let source = NumericScoreSource::filtered(
                &tree,
                full_range(ascending),
                RangeWindow::UNBOUNDED,
                60,
            )
            .with_range_batch_size(range_batch_size);
            let k = NonZeroUsize::new(5).unwrap();
            let mut it =
                new_numeric_top_k_filtered(source, IdList::<true>::new(child_ids.clone()), k);
            assert_eq!(drain_top_k(&mut it), expected);
        }
    }
}

#[test]
fn next_batch_yields_ranges_best_score_first_descending() {
    // 20 distinct values produce a multi-leaf tree; doc_id == value == i.
    let tree = build_tree(20, false, 0);
    assert!(tree.num_leaves() > 1, "fixture must split into many ranges");

    // One range per batch, descending: each batch's scores must all be >= the
    // next batch's, and be doc-id-sorted within the batch.
    let mut source =
        NumericScoreSource::unfiltered(&tree, full_range(false)).with_range_batch_size(1);
    let b1 = drain(&mut source).expect("first batch");
    let b2 = drain(&mut source).expect("second batch");

    let min1 = b1.iter().map(|&(_, s)| s).fold(f64::MAX, f64::min);
    let max2 = b2.iter().map(|&(_, s)| s).fold(f64::MIN, f64::max);
    assert!(
        min1 >= max2,
        "DESC: batch1 scores must all be >= batch2 scores"
    );
    assert!(
        b1.windows(2).all(|w| w[0].0 < w[1].0),
        "doc ids within a batch must be strictly increasing"
    );
}

#[test]
fn filtered_retry_expands_window_to_reach_low_scored_match() {
    // Multi-leaf tree, doc_id == value == i. DESC, k=1, and the child matches
    // only the lowest-valued doc — which sits in the last (worst-scored) range.
    // A tiny initial window can't reach it, so the source must expand and retry.
    let tree = build_tree(20, false, 0);
    assert!(tree.num_leaves() > 1, "fixture must split into many ranges");

    let window = RangeWindow {
        offset: 0,
        limit: 1,
    };
    let source =
        NumericScoreSource::filtered(&tree, full_range(false), window, 20).with_range_batch_size(1);
    let mut it = new_numeric_top_k_filtered(
        source,
        IdList::<true>::new(vec![1u64]),
        NonZeroUsize::new(1).unwrap(),
    );

    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    assert_eq!(got, vec![(1, 1.0)]);
}

#[test]
fn filtered_retry_reaches_match_past_multivalue_inflated_ranges() {
    // Numeric top-k over a multivalue field keeps a low-valued match when a
    // selective filter forces the window to expand into low ranges.
    //
    // A multivalue field indexes one entry per value, so the per-range count
    // `find` totals over a window exceeds the unique document count. Four filler
    // docs interleave values across the whole high span, landing each in every
    // high leaf; the summed count runs well past the five unique docs. DESC,
    // k=1, and the only child match sits alone in the lowest leaf.
    let mut tree = NumericRangeTree::new(false);
    for d in 1..=4u64 {
        for j in 0..100u64 {
            tree.add(d, 1000.0 + (j as f64) * 100.0 + (d as f64), false, true, 0);
        }
    }
    let match_id = 99999u64;
    tree.add(match_id, 0.5, false, false, 0);
    assert!(
        tree.num_leaves() >= 3,
        "fixture needs several high leaves to inflate the per-range total"
    );

    let num_docs = 5; // docs 1..=4 plus the match doc
    let window = RangeWindow {
        offset: 0,
        limit: 1,
    };
    let source = NumericScoreSource::filtered(&tree, full_range(false), window, num_docs)
        .with_range_batch_size(1);
    let mut it = new_numeric_top_k_filtered(
        source,
        IdList::<true>::new(vec![match_id]),
        NonZeroUsize::new(1).unwrap(),
    );

    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    assert_eq!(got, vec![(match_id, 0.5)]);
}

#[test]
fn rewind_restarts_iteration() {
    let tree = build_tree(20, false, 0);
    let mut source =
        NumericScoreSource::unfiltered(&tree, full_range(false)).with_range_batch_size(1);

    let drain_all = |source: &mut NumericScoreSource| {
        let mut all = Vec::new();
        while let Some(batch) = drain(source) {
            all.extend(batch);
        }
        all
    };

    let first = drain_all(&mut source);
    assert!(!first.is_empty());
    source.rewind();
    let second = drain_all(&mut source);
    assert_eq!(first, second);
}

#[test]
fn filtered_retry_keeps_high_match_across_windows() {
    // Multi-leaf tree, doc_id == value == i. DESC, k=2, and the child matches the
    // highest- and lowest-valued docs, which fall in different value-windows. The
    // high match (doc 20) is collected in the first window; it must survive the
    // expansion that reaches the low match (doc 1), so the heap accumulates
    // across windows rather than restarting on each retry.
    let tree = build_tree(20, false, 0);
    assert!(tree.num_leaves() > 1, "fixture must split into many ranges");

    let window = RangeWindow {
        offset: 0,
        limit: 1,
    };
    let source =
        NumericScoreSource::filtered(&tree, full_range(false), window, 20).with_range_batch_size(1);
    let mut it = new_numeric_top_k_filtered(
        source,
        IdList::<true>::new(vec![1u64, 20u64]),
        NonZeroUsize::new(2).unwrap(),
    );

    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    assert_eq!(got, vec![(20, 20.0), (1, 1.0)]);
}

#[test]
fn filtered_rewind_after_expansion_repeats_results() {
    // Driving to completion forces at least one window expansion; an outer rewind
    // must reset to the initial window and reproduce the same results.
    let tree = build_tree(20, false, 0);
    let child = vec![1u64, 20u64];

    let window = RangeWindow {
        offset: 0,
        limit: 1,
    };
    let source =
        NumericScoreSource::filtered(&tree, full_range(false), window, 20).with_range_batch_size(1);
    let mut it = new_numeric_top_k_filtered(
        source,
        IdList::<true>::new(child),
        NonZeroUsize::new(2).unwrap(),
    );

    let mut first = Vec::new();
    while let Some(result) = it.read().unwrap() {
        first.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }

    it.rewind();

    let mut second = Vec::new();
    while let Some(result) = it.read().unwrap() {
        second.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }

    assert_eq!(first, second);
    assert_eq!(first, vec![(20, 20.0), (1, 1.0)]);
}

#[test]
fn unfiltered_excludes_deleted_docs() {
    // Doc 1 holds the top value but has been deleted; its numeric-index entry
    // survives until GC. Top-k must skip it and return the next-best live docs.
    let tree = tree_from(&[(1, 5.0), (2, 1.0), (3, 4.0), (4, 2.0), (5, 3.0)]);
    let deleted = DeletedDocs::from_iter([1]);
    let source = NumericScoreSource::unfiltered(&tree, full_range(false)).with_validity(deleted);
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(3).unwrap());

    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    assert_eq!(got, vec![(3, 4.0), (5, 3.0), (4, 2.0)]);
}

#[test]
fn filtered_excludes_deleted_docs() {
    // The child passes docs 2 and 4, and doc 4 has the higher value — but it is
    // deleted, so only the live match survives the liveness filter.
    let tree = tree_from(&[(1, 1.0), (2, 2.0), (3, 3.0), (4, 100.0), (5, 5.0)]);
    let deleted = DeletedDocs::from_iter([4]);
    let child_ids = vec![2u64, 4u64];
    let source = NumericScoreSource::filtered(&tree, full_range(false), RangeWindow::UNBOUNDED, 5)
        .with_range_batch_size(1)
        .with_validity(deleted);
    let mut it = new_numeric_top_k_filtered(
        source,
        IdList::<true>::new(child_ids),
        NonZeroUsize::new(2).unwrap(),
    );

    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    assert_eq!(got, vec![(2, 2.0)]);
}

#[test]
fn unfiltered_excludes_field_expired_docs() {
    // Doc 1 holds the top value but its sort field has expired; the numeric-index
    // entry survives until GC. Pre-heap filtering must drop it so the heap still
    // fills k live results, best-first — the same fill-to-k the optimizer's field
    // predicate gives.
    let tree = tree_from(&[(1, 5.0), (2, 1.0), (3, 4.0), (4, 2.0), (5, 3.0)]);
    let expired = ExpiredDocs::from_iter([1]);
    let source = NumericScoreSource::unfiltered(&tree, full_range(false)).with_expiration(expired);
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(3).unwrap());

    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    assert_eq!(got, vec![(3, 4.0), (5, 3.0), (4, 2.0)]);
}

#[test]
fn validity_and_expiration_compose() {
    // Deletion and field-TTL are independent oracles applied together: doc 1 is
    // deleted and doc 3 is field-expired, so both drop and the heap fills from
    // the remaining live docs.
    let tree = tree_from(&[(1, 5.0), (2, 1.0), (3, 4.0), (4, 2.0), (5, 3.0)]);
    let source = NumericScoreSource::unfiltered(&tree, full_range(false))
        .with_validity(DeletedDocs::from_iter([1]))
        .with_expiration(ExpiredDocs::from_iter([3]));
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(3).unwrap());

    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    assert_eq!(got, vec![(5, 3.0), (4, 2.0), (2, 1.0)]);
}

#[test]
fn unfiltered_window_sized_for_k_needs_no_expansion() {
    // k matches the best-scored leaf's document count, so the initial window
    // fills the heap on its own. An undersized window would surface here as an
    // expansion.
    let tree = split_tree();
    let source = NumericScoreSource::unfiltered(&tree, full_range(false));

    let (got, expansions) = drain_with_expansions(source, SPLIT_LEAF_DOCS);

    assert_eq!(expansions, 0);
    assert_eq!(
        got,
        vec![
            (16, 16.0),
            (15, 15.0),
            (14, 14.0),
            (13, 13.0),
            (12, 12.0),
            (11, 11.0),
            (10, 10.0),
            (9, 9.0),
        ]
    );
}

#[test]
fn unfiltered_retry_expands_window_past_deleted_docs() {
    // The top-valued doc is deleted but still indexed, so the window covering
    // the best-scored leaf leaves the heap one short of k. Only an expansion
    // into the next leaf can supply the missing result.
    let tree = split_tree();
    let source = NumericScoreSource::unfiltered(&tree, full_range(false))
        .with_validity(DeletedDocs::from_iter([16]));

    let (got, expansions) = drain_with_expansions(source, SPLIT_LEAF_DOCS);

    assert_eq!(expansions, 1);
    assert_eq!(
        got,
        vec![
            (15, 15.0),
            (14, 14.0),
            (13, 13.0),
            (12, 12.0),
            (11, 11.0),
            (10, 10.0),
            (9, 9.0),
            (8, 8.0),
        ]
    );
}

#[test]
fn unfiltered_retry_expands_window_past_field_expired_docs() {
    // Field-level TTL drops records after the window was sized — the same
    // shortfall a deletion causes — so the expansion has to cover it too.
    let tree = split_tree();
    let source = NumericScoreSource::unfiltered(&tree, full_range(false))
        .with_expiration(ExpiredDocs::from_iter([16, 15]));

    let (got, expansions) = drain_with_expansions(source, SPLIT_LEAF_DOCS);

    assert_eq!(expansions, 1);
    assert_eq!(
        got,
        vec![
            (14, 14.0),
            (13, 13.0),
            (12, 12.0),
            (11, 11.0),
            (10, 10.0),
            (9, 9.0),
            (8, 8.0),
            (7, 7.0),
        ]
    );
}

#[test]
fn unfiltered_retry_keeps_multivalue_doc_on_its_best_value() {
    // A multivalue doc carries one value in each leaf, so the expanded window
    // meets it again on its worse value. Windows are strictly worse-scored than
    // their predecessors, so that second occurrence must stay suppressed and the
    // doc keep the score it was collected on.
    let mut tree = split_tree();
    let multivalue_doc = 100;
    tree.add(multivalue_doc, 12.5, false, true, 0);
    tree.add(multivalue_doc, 2.5, false, true, 0);

    // The extra value lifts the leaf's count by one; deleting the top-valued doc
    // then makes the window fall short and expand.
    let source = NumericScoreSource::unfiltered(&tree, full_range(false))
        .with_validity(DeletedDocs::from_iter([16]));

    let (got, expansions) = drain_with_expansions(source, SPLIT_LEAF_DOCS + 1);

    assert_eq!(expansions, 1);
    assert_eq!(
        got,
        vec![
            (15, 15.0),
            (14, 14.0),
            (13, 13.0),
            (multivalue_doc, 12.5),
            (12, 12.0),
            (11, 11.0),
            (10, 10.0),
            (9, 9.0),
            (8, 8.0),
        ]
    );
}

#[test]
fn unfiltered_retry_yields_fewer_than_k_once_the_tree_is_exhausted() {
    // Every doc of the first window and half of the second are deleted, so no
    // window can fill the heap. The retry must run the tree out and yield the
    // survivors rather than spinning on empty expansions.
    let tree = split_tree();
    let deleted = DeletedDocs::from_iter([9, 10, 11, 12, 13, 14, 15, 16, 1, 2, 3, 4]);
    let source = NumericScoreSource::unfiltered(&tree, full_range(false)).with_validity(deleted);

    let (got, expansions) = drain_with_expansions(source, SPLIT_LEAF_DOCS);

    assert_eq!(expansions, 1);
    assert_eq!(got, vec![(8, 8.0), (7, 7.0), (6, 6.0), (5, 5.0)]);
}

/// A clock context whose deadline is already in the past.
fn expired_clock() -> DeadlineTimeoutChecker {
    DeadlineTimeoutChecker::new(Duration::from_nanos(1), 1)
}

/// Counts `check_timeout` calls and never times out. The shared counter is
/// readable after the source has taken ownership of the context, so a test can
/// assert exactly how many polls a phase performed.
#[derive(Clone, Default)]
struct CountingTimeout(Rc<Cell<u32>>);

impl CountingTimeout {
    fn calls(&self) -> u32 {
        self.0.get()
    }
}

impl TimeoutContext for CountingTimeout {
    fn check_timeout(&mut self) -> Result<(), RQEIteratorError> {
        self.0.set(self.0.get() + 1);
        Ok(())
    }

    fn reset_counter(&mut self) {
        // Every call is counted, so there is no amortization state to reset.
    }
}

#[test]
fn iterator_read_propagates_timeout() {
    // Eager collection runs inside the first `read()`, so the timeout surfaces
    // there rather than being swallowed.
    let tree = build_tree(20, false, 0);
    let source =
        NumericScoreSource::unfiltered(&tree, full_range(false)).with_timeout(expired_clock());
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(3).unwrap());

    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
}

#[test]
fn every_candidate_polls_the_deadline() {
    // Rejected candidates poll too, so a run of stale records cannot outlast it.
    let pairs = [(1u64, 4.0), (2, 3.0), (3, 2.0), (4, 1.0)];
    let tree = tree_from(&pairs);
    let counter = CountingTimeout::default();
    let mut source = NumericScoreSource::unfiltered(&tree, full_range(false))
        .with_validity(DeletedDocs::from_iter([1, 2, 3]))
        .with_timeout(counter.clone());

    assert_eq!(drain(&mut source), Some(vec![(4, 1.0)]));
    assert_eq!(counter.calls(), pairs.len() as u32);
}

#[test]
fn timeout_mid_batch_serves_the_records_already_read() {
    let pairs: Vec<(u64, f64)> = (1..=10).map(|id| (id, id as f64)).collect();
    let tree = tree_from(&pairs);
    let source =
        NumericScoreSource::unfiltered(&tree, full_range(true)).with_timeout(TimeoutOnce::new(5));
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(10).unwrap());

    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    assert_eq!(got, pairs[..5]);
}

#[test]
fn filtered_timeout_mid_batch_serves_only_already_intersected_matches() {
    let pairs: Vec<(DocId, f64)> = (1..=10).map(|id| (id, id as f64)).collect();
    let tree = tree_from(&pairs);
    let source =
        NumericScoreSource::filtered(&tree, full_range(true), RangeWindow::UNBOUNDED, pairs.len())
            .with_range_batch_size(8)
            .with_timeout(TimeoutOnce::new(1));
    // Sparse matches force seeking within the batch before the timeout.
    let child = IdList::<true>::new(vec![2, 6, 9]);
    let mut it = new_numeric_top_k_filtered(source, child, NonZeroUsize::new(3).unwrap());

    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
    assert_eq!(drain_top_k(&mut it), vec![(2, 2.0)]);
    assert!(it.read().unwrap().is_none());
}

#[test]
fn amortized_check_does_not_probe_below_granularity() {
    // Deadline is in the past, but with a granularity far above the record count
    // the clock is never probed, so the batch is produced without timing out.
    let tree = build_tree(20, false, 0);
    let never_probes = DeadlineTimeoutChecker::new(Duration::from_nanos(1), 1_000_000);
    let mut source =
        NumericScoreSource::unfiltered(&tree, full_range(false)).with_timeout(never_probes);

    assert!(drain(&mut source).is_some());
}

#[test]
fn no_timeout_default_never_times_out() {
    // The explicit `NoTimeoutChecker` context (the struct default) yields the full
    // result set, matching the behavior of every other test's default source.
    let tree = tree_from(&[(1, 5.0), (2, 1.0), (3, 4.0)]);
    let source =
        NumericScoreSource::unfiltered(&tree, full_range(false)).with_timeout(NoTimeoutChecker);
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(3).unwrap());

    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    assert_eq!(got, vec![(1, 5.0), (3, 4.0), (2, 1.0)]);
}

/// Times out exactly once, after `succeed_first` probes, then never again.
///
/// A test double for the rewind-after-timeout recovery path: a real absolute
/// deadline keeps firing, but a one-shot lets the rewound pass run to completion
/// so its results can be checked. Rewinding the source does not touch the
/// timeout context, so the fired state persists across the rewind, exactly as an
/// absolute deadline would.
struct TimeoutOnce {
    succeed_first: u32,
    fired: bool,
}

impl TimeoutOnce {
    fn new(succeed_first: u32) -> Self {
        Self {
            succeed_first,
            fired: false,
        }
    }
}

impl TimeoutContext for TimeoutOnce {
    fn check_timeout(&mut self) -> Result<(), RQEIteratorError> {
        if self.fired {
            return Ok(());
        }
        if self.succeed_first == 0 {
            self.fired = true;
            return Err(RQEIteratorError::Stopped);
        }
        self.succeed_first -= 1;
        Ok(())
    }

    fn reset_counter(&mut self) {
        // The probe budget is fixed for the whole run, not amortized.
    }
}

/// Collect a top-k iterator to exhaustion into `(doc_id, score)`.
fn drain_top_k<'a, V, E, T, I>(
    it: &mut numeric_score_source::NumericTopKIterator<'a, V, E, T, I>,
) -> Vec<(DocId, f64)>
where
    V: DocValidity + 'a,
    E: ExpirationChecker + 'a,
    T: TimeoutContext + 'a,
    I: RQEIterator<'a> + 'a,
{
    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    got
}

/// Build a descending numeric top-k through [`new_numeric_top_k`].
fn build_top_k<'t, V, E, T>(
    tree: &'t NumericRangeTree,
    k: usize,
    num_docs: usize,
    validity: V,
    expiration: E,
    timeout: T,
    child: Option<CRQEIterator>,
) -> Option<NumericTopKIterator<'t, V, E, T>>
where
    V: DocValidity + 't,
    E: ExpirationChecker + 't,
    T: TimeoutContext + 't,
{
    new_numeric_top_k(
        tree,
        full_range(false),
        k,
        num_docs,
        NumericOptimizerMode::PartialRange,
        validity,
        expiration,
        timeout,
        child,
    )
    .expect("k fits the heap")
}

#[test]
fn factory_unfiltered_drops_deleted_and_field_expired_docs() {
    // No child and a wildcard child both scan the range alone. Docs 1 and 3 hold
    // the two highest values, but doc 1 is deleted and doc 3's field has expired.
    let tree = tree_from(&[(1, 5.0), (2, 1.0), (3, 4.0), (4, 2.0), (5, 3.0)]);
    for child in [
        None,
        Some(CRQEIterator::from_rust_leaf(Wildcard::new(5, 1.0))),
    ] {
        let deleted = DeletedDocs::from_iter([1]);
        let expired = ExpiredDocs::from_iter([3]);
        let built = build_top_k(&tree, 3, 5, deleted, expired, NoTimeoutChecker, child);
        let mut it = built.expect("non-empty top-k");
        assert_eq!(drain_top_k(&mut it), vec![(5, 3.0), (4, 2.0), (2, 1.0)]);
    }
}

#[test]
fn factory_filtered_sizes_window_and_drops_deleted_and_field_expired_docs() {
    // The child matches 4 of 16 docs, all in the low leaf, so the initial window
    // must cover k * 16 / 4 + 1 = 9 docs: both leaves, reached without an
    // expansion. Of the two best matches, doc 4 is deleted and doc 3's field has
    // expired.
    let tree = split_tree();
    let child = Some(CRQEIterator::from_rust_leaf(IdList::<true>::new(vec![
        1u64, 2, 3, 4,
    ])));
    let deleted = DeletedDocs::from_iter([4]);
    let expired = ExpiredDocs::from_iter([3]);
    let num_docs = 2 * SPLIT_LEAF_DOCS;
    let built = build_top_k(
        &tree,
        2,
        num_docs,
        deleted,
        expired,
        NoTimeoutChecker,
        child,
    );
    let mut it = built.expect("non-empty top-k");
    assert_eq!(drain_top_k(&mut it), vec![(2, 2.0), (1, 1.0)]);
    assert_eq!(it.metrics().strategy_switches, 0);
}

#[test]
fn factory_empty_child_or_zero_k_reduces_to_empty() {
    let tree = tree_from(&[(1, 5.0), (2, 1.0)]);
    let empty = Some(CRQEIterator::from_rust_leaf(Empty));
    let built = build_top_k(&tree, 2, 2, AllValid, NoOpChecker, NoTimeoutChecker, empty);
    assert!(built.is_none());

    let child = Some(CRQEIterator::from_rust_leaf(IdList::<true>::new(vec![
        1u64, 2,
    ])));
    let built = build_top_k(&tree, 0, 2, AllValid, NoOpChecker, NoTimeoutChecker, child);
    assert!(built.is_none());
}

#[test]
fn factory_accepts_huge_k() {
    let tree = tree_from(&[(1, 5.0), (2, 1.0), (3, 4.0)]);
    let child = Some(CRQEIterator::from_rust_leaf(IdList::<true>::new(vec![
        1u64, 3,
    ])));
    for child in [None, child] {
        let built = new_numeric_top_k(
            &tree,
            full_range(false),
            usize::MAX,
            3,
            NumericOptimizerMode::PartialRange,
            AllValid,
            NoOpChecker,
            NoTimeoutChecker,
            child,
        );
        assert!(
            built.is_ok(),
            "the heap grows on demand, so K alone cannot fail the build"
        );
    }
}

#[test]
fn factory_passes_the_query_deadline_to_both_constructions() {
    let tree = tree_from(&[(1, 5.0), (2, 1.0), (3, 4.0)]);
    let child = Some(CRQEIterator::from_rust_leaf(IdList::<true>::new(vec![
        1u64, 3,
    ])));
    for child in [None, child] {
        let built = build_top_k(&tree, 2, 3, AllValid, NoOpChecker, expired_clock(), child);
        let mut it = built.expect("non-empty top-k");
        assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
    }
}

#[test]
fn factory_filtered_expands_window_to_reach_matches() {
    // A real (non-wildcard) child routes through the filtered reduction, lowered
    // to the C ABI as production passes it. Multi-leaf tree, doc_id == value == i,
    // DESC: the child's selectivity sizes an initial window that stops inside the
    // highest-valued leaf, while every match sits below it — so the source must
    // expand before the heap can fill, and the drained results are the child's
    // two best matches rather than the window's.
    let tree = build_tree(20, false, 0);
    assert!(tree.num_leaves() > 1, "fixture must split into many ranges");
    let child = CRQEIterator::from_rust_leaf(IdList::<true>::new(vec![1u64, 2, 3, 4]));

    let mut it = new_numeric_top_k(
        &tree,
        full_range(false),
        2,
        20,
        NumericOptimizerMode::Hybrid,
        AllValid,
        NoOpChecker,
        NoTimeoutChecker,
        Some(child),
    )
    .expect("k fits the heap")
    .expect("an id-list child is not reduced away");
    assert!(
        it.child().is_some(),
        "expected filtered reduction for an id-list child"
    );

    assert_eq!(drain_top_k(&mut it), vec![(4, 4.0), (3, 3.0)]);
    assert!(
        it.metrics().strategy_switches >= 1,
        "the estimate-sized initial window could not hold k matches"
    );
}

#[test]
fn rewind_after_timeout_reproduces_full_results() {
    // k == doc count forces the whole index to be read (the heap never fills, so
    // no early `Stop`), guaranteeing the one-shot timeout fires mid-collection.
    let tree = build_tree(20, false, 0);
    let k = NonZeroUsize::new(20).unwrap();

    let reference = {
        let source =
            NumericScoreSource::unfiltered(&tree, full_range(false)).with_range_batch_size(1);
        drain_top_k(&mut new_numeric_top_k_unfiltered(source, k))
    };

    // Time out partway through the first collection; earlier batches have already
    // landed in the heap when the deadline fires.
    let source = NumericScoreSource::unfiltered(&tree, full_range(false))
        .with_range_batch_size(1)
        .with_timeout(TimeoutOnce::new(8));
    let mut it = new_numeric_top_k_unfiltered(source, k);
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));

    // Rewind discards the partial heap and re-resolves the ranges from the start;
    // the one-shot deadline has fired, so the second pass runs clean and must
    // reproduce the reference exactly — no dropped, duplicated, or reordered docs.
    it.rewind();
    assert_eq!(drain_top_k(&mut it), reference);
}

#[test]
fn rewind_after_persistent_timeout_times_out_again() {
    // A deadline already in the past keeps firing. Rewinding after a timeout must
    // leave the iterator in a clean, re-runnable state (no stale collecting phase,
    // no panic) and time out again, since the deadline is absolute and rewind
    // does not extend it.
    let tree = build_tree(20, false, 0);
    let source = NumericScoreSource::unfiltered(&tree, full_range(false))
        .with_range_batch_size(1)
        .with_timeout(expired_clock());
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(5).unwrap());

    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
    it.rewind();
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
}

#[test]
fn timeout_during_streamed_missing_value_collection_stops_early_and_recovers_on_rewind() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    // 2 scored docs plus 98 unscored live docs; k = 5 requires streaming unscored docs.
    let tree = tree_from(&[(1, 10.0), (2, 20.0)]);
    let visited = Arc::new(AtomicUsize::new(0));
    let visited_cb = Arc::clone(&visited);
    let live_ids: Vec<DocId> = [1, 2].into_iter().chain(10..=107).collect();

    // Budget = 1 (batch entry) + 2 (scored docs) + 2 (unscored docs 10, 11) = 5; fires on doc 12.
    let source = NumericScoreSource::unfiltered(&tree, full_range(true))
        .with_timeout(TimeoutOnce::new(5))
        .with_collect_missing(Box::new(move |_heap_count, visit| {
            for &id in &live_ids {
                visited_cb.fetch_add(1, Ordering::Relaxed);
                if !visit(id) {
                    break;
                }
            }
        }));
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(5).unwrap());

    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
    // Must stop at doc 12 (5th live ID: 1, 2, 10, 11, 12), not scan all 100 live docs.
    assert_eq!(visited.load(Ordering::Relaxed), 5);

    // Already-accepted results (scored + unscored accepted before timeout) are preserved.
    let partial_ids: Vec<DocId> = drain_top_k(&mut it).into_iter().map(|(id, _)| id).collect();
    assert_eq!(partial_ids, vec![1, 2, 10, 11]);

    // Rewind restores a runnable iterator; the one-shot deadline has fired so the
    // second pass completes and returns the 2 scored docs followed by the 3 lowest unscored IDs.
    visited.store(0, Ordering::Relaxed);
    it.rewind();
    let rewound_ids: Vec<DocId> = drain_top_k(&mut it).into_iter().map(|(id, _)| id).collect();
    assert_eq!(rewound_ids, vec![1, 2, 10, 11, 12]);
    assert_eq!(visited.load(Ordering::Relaxed), 100);
}

/// Look up a string-keyed entry in a captured map reply.
fn map_get<'a>(reply: &'a ReplyValue, key: &str) -> Option<&'a ReplyValue> {
    let ReplyValue::Map(entries) = reply else {
        return None;
    };
    entries.iter().find_map(|(k, v)| match k {
        ReplyValue::SimpleString(s) | ReplyValue::StringBuffer(s) if s == key => Some(v),
        _ => None,
    })
}

fn map_keys(reply: &ReplyValue) -> Vec<String> {
    let ReplyValue::Map(entries) = reply else {
        return Vec::new();
    };
    entries
        .iter()
        .map(|(k, _)| match k {
            ReplyValue::SimpleString(s) | ReplyValue::StringBuffer(s) => s.clone(),
            other => panic!("non-string profile key: {other:?}"),
        })
        .collect()
}

/// Render an iterator's [`ProfilePrint`] entry through the normal FT.PROFILE
/// wrapping path and return the captured reply.
fn render_profile(it: &dyn ProfilePrint) -> ReplyValue {
    redis_mock::init_redis_module_mock();
    // SAFETY: the mock replaces every `RedisModule_Reply*` pointer with an
    // implementation that records replies without dereferencing the ctx.
    let mut replier = unsafe { Replier::new(std::ptr::NonNull::<RedisModuleCtx>::dangling()) };
    let mut replies = capture_replies(|| {
        let mut ctx = ProfilePrintCtx::new(false, false);
        let mut map = replier.map();
        it.print_profile(&mut map, &mut ctx);
    });
    assert_eq!(replies.len(), 1, "expected a single map reply");
    replies.pop().unwrap()
}

#[test]
fn metrics_count_batches_without_switches() {
    // Multi-leaf tree read one range per batch; `k` above the doc count keeps the
    // heap from filling, so no early `Stop` truncates the batch count.
    let tree = build_tree(20, false, 0);
    assert!(tree.num_leaves() > 1, "fixture must split into many ranges");
    let source = NumericScoreSource::unfiltered(&tree, full_range(false)).with_range_batch_size(1);
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(100).unwrap());
    drain_top_k(&mut it);

    let metrics = it.metrics();
    assert!(
        metrics.num_batches > 1,
        "multiple range batches materialized"
    );
    assert_eq!(
        metrics.strategy_switches, 0,
        "the unfiltered path never expands windows"
    );
}

#[test]
fn metrics_count_window_expansions() {
    // The child matches only the lowest-valued doc, sitting in the last range, so
    // the source must expand its window past the tiny initial one to reach it.
    let tree = build_tree(20, false, 0);
    let window = RangeWindow {
        offset: 0,
        limit: 1,
    };
    let source =
        NumericScoreSource::filtered(&tree, full_range(false), window, 20).with_range_batch_size(1);
    let mut it = new_numeric_top_k_filtered(
        source,
        IdList::<true>::new(vec![1u64]),
        NonZeroUsize::new(1).unwrap(),
    );
    drain_top_k(&mut it);

    let metrics = it.metrics();
    assert!(
        metrics.strategy_switches >= 1,
        "a window expansion is recorded as a strategy switch"
    );
    assert!(metrics.num_batches >= 1);
}

#[test]
fn metrics_reset_on_rewind() {
    let tree = build_tree(20, false, 0);
    let source = NumericScoreSource::unfiltered(&tree, full_range(false)).with_range_batch_size(1);
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(100).unwrap());
    drain_top_k(&mut it);
    assert!(it.metrics().num_batches > 0);

    it.rewind();
    // A re-run's profile must reflect only the new collection, so every counter
    // restarts from zero.
    assert_eq!(it.metrics().num_batches, 0);
    assert_eq!(it.metrics().strategy_switches, 0);
}

#[test]
#[cfg_attr(miri, ignore = "requires C FFI (RedisModule reply API)")]
fn profile_reply_is_the_optimizer_contract() {
    // The key set and its order are part of the `FT.PROFILE` reply that clients
    // consume, so runtime counters must not leak into the entry. The read counter
    // is contributed by the profile wrapper, absent from this bare context.
    let tree = tree_from(&[(1, 5.0), (2, 1.0), (3, 4.0)]);
    let k = NonZeroUsize::new(100).unwrap();
    for (mode, expected_mode, with_child) in [
        (
            NumericOptimizerMode::PartialRange,
            "Query partial range",
            false,
        ),
        (NumericOptimizerMode::Hybrid, "Hybrid", false),
        (NumericOptimizerMode::Hybrid, "Hybrid", true),
    ] {
        let source =
            NumericScoreSource::unfiltered(&tree, full_range(false)).with_optimizer_mode(mode);
        let reply = if with_child {
            let mut it =
                new_numeric_top_k_filtered(source, IdList::<true>::new(vec![1u64, 2, 3]), k);
            drain_top_k(&mut it);
            render_profile(&it)
        } else {
            let mut it = new_numeric_top_k_unfiltered(source, k);
            drain_top_k(&mut it);
            render_profile(&it)
        };

        let mut keys = vec!["Type", "Optimizer mode"];
        if with_child {
            keys.push("Child iterator");
        }
        assert_eq!(map_keys(&reply), keys, "{mode:?}");
        assert_eq!(
            map_get(&reply, "Type"),
            Some(&ReplyValue::SimpleString("OPTIMIZER".into()))
        );
        assert_eq!(
            map_get(&reply, "Optimizer mode"),
            Some(&ReplyValue::SimpleString(expected_mode.into())),
            "{mode:?}"
        );
        if with_child {
            assert!(
                matches!(map_get(&reply, "Child iterator"), Some(ReplyValue::Map(_))),
                "child iterator profile is a nested map"
            );
        }
    }
}

#[test]
fn metrics_retain_batches_read_before_a_timeout() {
    // The abort path resets the source so the query can be retried; the metrics
    // must still account for the batches that were read, since a source-local
    // counter cannot answer for the whole evaluation.
    let tree = build_tree(20, false, 0);
    // The probe budget must outlast the first batch's materialization yet fall
    // short of the whole scan, so the abort lands with batches already counted.
    let source = NumericScoreSource::unfiltered(&tree, full_range(false))
        .with_range_batch_size(1)
        .with_timeout(TimeoutOnce::new(20));
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(20).unwrap());
    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));

    assert!(it.metrics().num_batches > 0, "timeout fired mid-collection");
}

fn mutable_top_k(owner: &UnsafeCell<NumericRangeTree>, k: usize) -> Box<NumericTopKIterator<'_>> {
    let tree = NonNull::new(owner.get()).unwrap();
    // SAFETY: (1) the returned iterator borrows `owner`; (2) the pointer comes
    // from its cell; (3) tests mutate only while idle and revalidate before reuse.
    let tree_ref = unsafe { NumericTreeRef::from_raw(tree) };
    let source = NumericScoreSource::unfiltered(tree_ref, full_range(true));
    Box::new(new_numeric_top_k_unfiltered(
        source,
        NonZeroUsize::new(k).unwrap(),
    ))
}

#[test]
fn revalidate_aborts_once_the_tree_changes() {
    let mock_ctx = MockContext::new(0, 0);
    let owner = UnsafeCell::new(tree_from(&[(1, 1.0), (2, 2.0)]));
    let it = mutable_top_k(&owner, 2);
    let suspended = it.suspend();

    // SAFETY: stands in for GC restructuring the tree while the query is suspended.
    unsafe { (*owner.get()).increment_revision() };
    assert!(matches!(
        suspended.resume(&mock_ctx.spec_read()).unwrap(),
        ResumeOutcome::Aborted
    ));
}

#[test]
fn revalidate_picks_up_docs_that_turned_multivalued_while_suspended() {
    let mock_ctx = MockContext::new(0, 0);
    let owner = UnsafeCell::new(tree_from(&[(1, 1.0), (2, 2.0)]));
    let it = mutable_top_k(&owner, 3);
    let suspended = it.suspend();

    // SAFETY: stands in for indexing a multivalue document while the query is
    // suspended, before its first read.
    unsafe {
        let tree = &mut *owner.get();
        let revision = tree.revision_id();
        tree.add(3, 3.0, false, true, 0);
        tree.add(3, 0.5, false, true, 0);
        assert!(tree.has_multivalued_docs());
        assert_eq!(tree.revision_id(), revision);
    }
    let ResumeOutcome::Ok(mut it) = suspended.resume(&mock_ctx.spec_read()).unwrap() else {
        panic!("unchanged tree structure should permit collection");
    };
    assert_eq!(drain_top_k(&mut it), vec![(3, 0.5), (1, 1.0), (2, 2.0)]);
}

#[test]
fn resume_before_collection_and_rewind_keep_numeric_results() {
    let mock_ctx = MockContext::new(0, 0);
    let tree = tree_from(&[(1, 1.0), (2, 2.0), (3, 3.0)]);
    let source = NumericScoreSource::unfiltered(&tree, full_range(true));
    let it = Box::new(new_numeric_top_k_unfiltered(
        source,
        NonZeroUsize::new(3).unwrap(),
    ));
    let guard = mock_ctx.spec_read();

    let ResumeOutcome::Ok(mut it) = it.suspend().resume(&guard).unwrap() else {
        panic!("unchanged tree should permit collection");
    };
    assert_eq!(it.read().unwrap().unwrap().doc_id, 1);
    let ResumeOutcome::Ok(mut it) = it.suspend().resume(&guard).unwrap() else {
        panic!("buffered results should survive suspension");
    };
    assert_eq!(drain_top_k(&mut it), vec![(2, 2.0), (3, 3.0)]);
    it.rewind();
    assert_eq!(drain_top_k(&mut it), vec![(1, 1.0), (2, 2.0), (3, 3.0)]);
}

#[test]
fn changed_tree_preserves_buffered_results_but_prevents_recollection() {
    let mock_ctx = MockContext::new(0, 0);
    let owner = UnsafeCell::new(tree_from(&[(1, 1.0), (2, 2.0)]));
    let mut it = mutable_top_k(&owner, 2);
    assert_eq!(it.read().unwrap().unwrap().doc_id, 1);
    let suspended = it.suspend();

    // SAFETY: suspension released the ranges borrowed from `tree`.
    unsafe { (*owner.get()).increment_revision() };
    let ResumeOutcome::Ok(mut it) = suspended.resume(&mock_ctx.spec_read()).unwrap() else {
        panic!("buffered results should survive a tree revision change");
    };
    assert_eq!(drain_top_k(&mut it), vec![(2, 2.0)]);
    it.rewind();
    assert!(it.read().unwrap().is_none());
}

fn lifted_union_top_k(tree: &NumericRangeTree, k: usize) -> NumericTopKIterator<'_> {
    use numeric_score_source::NumericRangeBound;

    let unconditional = Box::new([NumericRangeBound {
        min: 10.0,
        max: f64::INFINITY,
        min_inclusive: false,
        max_inclusive: true,
    }]);
    let boundary = Some(CRQEIterator::from_rust_leaf(IdList::<true>::new(vec![
        1u64,
    ])));
    let source = NumericScoreSource::unfiltered(tree, full_range(true))
        .with_union_filter(unconditional, boundary);
    new_numeric_top_k_unfiltered(source, NonZeroUsize::new(k).unwrap())
}

#[test]
fn union_filter_preserves_boundary_across_rewind() {
    // Doc 1 and doc 2 both sit on the boundary (score 10.0), but only doc 1 matches
    // the boundary filter; docs 3 and 4 sit in the unconditional tail (10.0, +inf].
    let tree = tree_from(&[(1, 10.0), (2, 10.0), (3, 20.0), (4, 30.0)]);
    let mut it = lifted_union_top_k(&tree, 4);

    let expected = vec![(1, 10.0), (3, 20.0), (4, 30.0)];
    assert_eq!(drain_top_k(&mut it), expected);

    // Rewind after finish_collection() must still find the conditional boundary doc 1.
    it.rewind();
    assert_eq!(drain_top_k(&mut it), expected);
}

#[test]
fn union_filter_aborts_resume_after_suspend_before_collection() {
    let mock_ctx = MockContext::new(0, 0);
    let tree = tree_from(&[(1, 10.0), (2, 10.0), (3, 20.0), (4, 30.0)]);
    let it = Box::new(lifted_union_top_k(&tree, 4));
    let guard = mock_ctx.spec_read();

    // Suspending before the first read releases the boundary iterator; even though the
    // numeric tree itself is unchanged, resume must abort rather than silently dropping
    // conditional boundary matches.
    assert!(matches!(
        it.suspend().resume(&guard).unwrap(),
        ResumeOutcome::Aborted
    ));
}

#[test]
fn union_filter_preserves_buffered_results_across_suspend_but_prevents_recollection() {
    let mock_ctx = MockContext::new(0, 0);
    let tree = tree_from(&[(1, 10.0), (2, 10.0), (3, 20.0), (4, 30.0)]);
    let mut it = Box::new(lifted_union_top_k(&tree, 4));
    let guard = mock_ctx.spec_read();

    assert_eq!(it.read().unwrap().unwrap().doc_id, 1);
    let ResumeOutcome::Ok(mut it) = it.suspend().resume(&guard).unwrap() else {
        panic!("buffered results should survive suspension");
    };
    assert_eq!(drain_top_k(&mut it), vec![(3, 20.0), (4, 30.0)]);

    // After suspension released the boundary iterator, rewinding must not re-collect
    // without it.
    it.rewind();
    assert!(it.read().unwrap().is_none());
}

#[test]
fn numeric_range_bound_contains_handles_nan_infinity_and_endpoints() {
    use numeric_score_source::NumericRangeBound;

    let open = NumericRangeBound {
        min: 10.0,
        max: 20.0,
        min_inclusive: false,
        max_inclusive: false,
    };
    assert!(!open.contains(10.0));
    assert!(open.contains(15.0));
    assert!(!open.contains(20.0));
    assert!(!open.contains(f64::NAN));
    assert!(!open.contains(f64::NEG_INFINITY));
    assert!(!open.contains(f64::INFINITY));

    let closed_zero = NumericRangeBound {
        min: -0.0,
        max: 0.0,
        min_inclusive: true,
        max_inclusive: true,
    };
    assert!(closed_zero.contains(0.0));
    assert!(closed_zero.contains(-0.0));

    let unbounded_hi = NumericRangeBound {
        min: 10.0,
        max: f64::INFINITY,
        min_inclusive: false,
        max_inclusive: true,
    };
    assert!(unbounded_hi.contains(f64::INFINITY));
    assert!(!unbounded_hi.contains(10.0));
    assert!(!unbounded_hi.contains(f64::NAN));

    // A NaN endpoint must never match any finite or infinite value.
    for bound in [
        NumericRangeBound {
            min: f64::NAN,
            max: f64::INFINITY,
            min_inclusive: true,
            max_inclusive: true,
        },
        NumericRangeBound {
            min: f64::NEG_INFINITY,
            max: f64::NAN,
            min_inclusive: true,
            max_inclusive: true,
        },
    ] {
        for v in [f64::NEG_INFINITY, -1.0, 0.0, 1.0, f64::INFINITY, f64::NAN] {
            assert!(!bound.contains(v), "bound={bound:?} v={v}");
        }
    }
}

#[test]
fn union_filter_queries_boundary_for_doc_id_zero() {
    use numeric_score_source::NumericRangeBound;

    // Doc 0 sits on the boundary (score 10.0) and is NOT in the boundary iterator.
    // Starting in `BeforeStart` (instead of comparing against `boundary.last_doc_id() == 0`)
    // ensures doc 0 is checked against `boundary` rather than falsely admitted.
    let tree = tree_from(&[(0, 10.0), (1, 10.0), (2, 20.0)]);
    let unconditional = Box::new([NumericRangeBound {
        min: 10.0,
        max: f64::INFINITY,
        min_inclusive: false,
        max_inclusive: true,
    }]);
    let boundary = Some(CRQEIterator::from_rust_leaf(IdList::<true>::new(vec![
        1u64,
    ])));
    let source = NumericScoreSource::unfiltered(&tree, full_range(true))
        .with_union_filter(unconditional, boundary);
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(4).unwrap());

    assert_eq!(drain_top_k(&mut it), vec![(1, 10.0), (2, 20.0)]);
}

#[test]
fn union_filter_expands_unfiltered_window_past_rejected_boundary_leaf() {
    use numeric_score_source::NumericRangeBound;

    // 40 docs at the boundary score (10.0) followed by 30 unconditional tail docs (11.0..=40.0)
    // force multiple leaves; only doc 5 passes the boundary filter, so the initial k=5 window
    // under-delivers and must expand into the unconditional tail without skipping or duplicating.
    let mut pairs: Vec<(DocId, f64)> = (1..=40).map(|id| (id, 10.0)).collect();
    pairs.extend((41..=70).map(|id| (id, (id - 30) as f64)));
    let tree = tree_from(&pairs);
    assert!(
        tree.find(&full_range(true)).len() >= 2,
        "expected boundary and tail to span multiple leaves"
    );

    let unconditional = Box::new([NumericRangeBound {
        min: 10.0,
        max: f64::INFINITY,
        min_inclusive: false,
        max_inclusive: true,
    }]);
    let boundary = Some(CRQEIterator::from_rust_leaf(IdList::<true>::new(vec![
        5u64,
    ])));
    let source = NumericScoreSource::unfiltered(&tree, full_range(true))
        .with_union_filter(unconditional, boundary);

    let (got, expansions) = drain_with_expansions(source, 5);
    assert!(expansions >= 1, "expected window expansion into tail");
    assert_eq!(
        got,
        vec![(5, 10.0), (41, 11.0), (42, 12.0), (43, 13.0), (44, 14.0)]
    );
}

#[test]
fn union_filter_with_empty_boundary_remains_resumable_before_collection() {
    use numeric_score_source::NumericRangeBound;
    use rqe_iterators::Empty;

    let mock_ctx = MockContext::new(0, 0);
    let tree = tree_from(&[(1, 10.0), (2, 20.0), (3, 30.0)]);
    let unconditional = Box::new([NumericRangeBound {
        min: 10.0,
        max: f64::INFINITY,
        min_inclusive: false,
        max_inclusive: true,
    }]);
    let source = NumericScoreSource::unfiltered(&tree, full_range(true))
        .with_union_filter(unconditional, Some(CRQEIterator::from_rust_leaf(Empty)));
    let it = Box::new(new_numeric_top_k_unfiltered(
        source,
        NonZeroUsize::new(3).unwrap(),
    ));
    let guard = mock_ctx.spec_read();

    // An Empty boundary holds no index handles, so suspending before collection
    // does not invalidate the union filter.
    let ResumeOutcome::Ok(mut it) = it.suspend().resume(&guard).unwrap() else {
        panic!("empty boundary should remain resumable before collection");
    };
    assert_eq!(drain_top_k(&mut it), vec![(2, 20.0), (3, 30.0)]);
}

#[test]
fn union_filter_propagates_stopped_from_boundary_skip_to() {
    use numeric_score_source::NumericRangeBound;
    use rqe_iterators::not::Not;

    let tree = tree_from(&[(1, 10.0), (2, 20.0)]);
    let unconditional = Box::new([NumericRangeBound {
        min: 10.0,
        max: f64::INFINITY,
        min_inclusive: false,
        max_inclusive: true,
    }]);
    let boundary = Not::new(IdList::<true>::new(vec![]), 10, 1.0, TimeoutOnce::new(0));
    let source = NumericScoreSource::unfiltered(&tree, full_range(true))
        .with_union_filter(unconditional, Some(CRQEIterator::from_rust_leaf(boundary)));
    let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(2).unwrap());

    assert!(matches!(it.read(), Err(RQEIteratorError::Stopped)));
}

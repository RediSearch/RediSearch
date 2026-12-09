/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`BoundComposition`]: composites combine their children's bounds as the query's scorer
//! combines their scores, which skips where the scorer-agnostic composition cannot.

use proptest::prelude::*;
use query_types::scorers::BuiltInScorer;
use rqe_core::DocId;
use rqe_iterators::{
    Intersection, RQEIterator, TypeErasedRQEIterator, UnionFullFlat, UnionFullHeap, UnionQuickFlat,
    UnionQuickHeap,
    score_bound::{BoundComposition, MinCompetitiveScore},
};

use crate::{
    score_bound_windows::{check_thresholded_reads_with, thresholds},
    utils::blocked::{Block, Blocked, drain_above, tree},
};

fn min_competitive(theta: f64) -> MinCompetitiveScore {
    MinCompetitiveScore::new(theta).expect("a positive threshold")
}

#[test]
fn each_bounded_scorer_maps_to_its_composition() {
    use BoundComposition::*;
    for (scorer, expected) in [
        (BuiltInScorer::TfIdf, WeightedSum),
        (BuiltInScorer::TfIdfDocNorm, WeightedSum),
        (BuiltInScorer::Bm25, WeightedSum),
        (BuiltInScorer::Bm25Std, WeightedSum),
        (BuiltInScorer::DocScore, DocumentScore),
        (BuiltInScorer::DisMax, Conservative),
        (BuiltInScorer::Bm25StdTanh, Conservative),
        (BuiltInScorer::Bm25StdNorm, Conservative),
        (BuiltInScorer::Hamming, Conservative),
        (BuiltInScorer::Sparse, Conservative),
    ] {
        assert_eq!(
            BoundComposition::for_scorer(Some(scorer)),
            expected,
            "{scorer:?}"
        );
    }
    assert_eq!(BoundComposition::for_scorer(None), Conservative);
}

type UnionBuilder = fn(Vec<Blocked<'static>>, BoundComposition) -> TypeErasedRQEIterator<'static>;

const UNIONS: [(&str, UnionBuilder); 4] = [
    ("full flat", |c, b| {
        TypeErasedRQEIterator::boxed(UnionFullFlat::new(c).with_bound_composition(b))
    }),
    ("full heap", |c, b| {
        TypeErasedRQEIterator::boxed(UnionFullHeap::new(c).with_bound_composition(b))
    }),
    ("quick flat", |c, b| {
        TypeErasedRQEIterator::boxed(UnionQuickFlat::new(c).with_bound_composition(b))
    }),
    ("quick heap", |c, b| {
        TypeErasedRQEIterator::boxed(UnionQuickHeap::new(c).with_bound_composition(b))
    }),
];

/// Drains `it` under `theta`, returning the documents and how many documents its leaves visited.
fn drain_and_count(
    it: &mut impl RQEIterator<'static>,
    theta: f64,
    visited: &[std::rc::Rc<std::cell::RefCell<crate::utils::blocked::BlockedLog>>],
) -> (Vec<DocId>, usize) {
    let docs = drain_above(it, min_competitive(theta));
    (
        docs,
        visited.iter().map(|log| log.borrow().visited.len()).sum(),
    )
}

/// Two leaves agreeing on every document's score, as under `DOCSCORE`: weak on 1 to 4, strong on
/// 5 to 8.
fn document_scored_leaves() -> Vec<Blocked<'static>> {
    (0..2)
        .map(|_| Blocked::new(vec![Block::uniform(1..=4, 1.0), Block::uniform(5..=8, 3.0)]))
        .collect()
}

/// Under `DOCSCORE` a union's window is bounded by its children's largest bound, not their sum:
/// two weak children summing to the threshold no longer hold the union back. A quick-exit union
/// positions only the first child that matches, so only a full one has both blocks to compare.
#[test]
fn a_document_score_union_bounds_a_window_by_its_largest_child() {
    for (name, build) in UNIONS {
        let mut results = Vec::new();
        for composition in [
            BoundComposition::Conservative,
            BoundComposition::DocumentScore,
        ] {
            let leaves = document_scored_leaves();
            let logs: Vec<_> = leaves.iter().map(Blocked::log).collect();
            let mut it = build(leaves, composition);
            results.push(drain_and_count(&mut it, 2.0, &logs));
        }
        let [
            (conservative, conservative_visits),
            (document, document_visits),
        ] = results.try_into().unwrap();
        // Documents 1 to 4 score 1: the conservative composition keeps them by their bound, for
        // the ranking to discard later, where the document-score one never reads them.
        assert_eq!(document, (5..=8).collect::<Vec<_>>(), "{name}");
        assert!(
            document.iter().all(|doc| conservative.contains(doc)),
            "{name}"
        );
        assert!(
            name.starts_with("quick") || document_visits < conservative_visits,
            "{name}: {document_visits} >= {conservative_visits}"
        );
    }
}

/// Under `DOCSCORE` an intersection's window is bounded by its children's smallest bound: every
/// child bounds the same document score.
#[test]
fn a_document_score_intersection_bounds_a_window_by_its_smallest_child() {
    let mut results = Vec::new();
    for composition in [
        BoundComposition::Conservative,
        BoundComposition::DocumentScore,
    ] {
        let a = Blocked::new(vec![Block::uniform(1..=4, 1.0), Block::uniform(5..=8, 3.0)]);
        let b = Blocked::new(vec![Block::loose(
            &[
                (1, 1.0),
                (2, 1.0),
                (3, 1.0),
                (4, 1.0),
                (5, 3.0),
                (6, 3.0),
                (7, 3.0),
                (8, 3.0),
            ],
            3.0,
        )]);
        let logs = [a.log(), b.log()];
        let mut it = Intersection::new(vec![a, b], 1.0, false).with_bound_composition(composition);
        results.push(drain_and_count(&mut it, 2.0, &logs));
    }
    let [
        (conservative, conservative_visits),
        (document, document_visits),
    ] = results.try_into().unwrap();
    assert_eq!(document, (5..=8).collect::<Vec<_>>());
    assert!(document.iter().all(|doc| conservative.contains(doc)));
    assert!(
        document_visits < conservative_visits,
        "{document_visits} >= {conservative_visits}"
    );
}

/// Under a summing scorer a union's weight scales its bound as it scales its score, below 1 too.
#[test]
fn a_weighted_sum_union_scales_its_bound_by_a_weight_below_one() {
    for (name, build) in UNIONS {
        let mut results = Vec::new();
        for composition in [
            BoundComposition::Conservative,
            BoundComposition::WeightedSum,
        ] {
            // The far leaf makes every variant position both on its first read.
            let leaves = vec![
                Blocked::new(vec![Block::uniform(9..=12, 1.0)]),
                Blocked::new(vec![Block::uniform(1..=4, 2.0), Block::uniform(5..=8, 8.0)]),
            ];
            let logs: Vec<_> = leaves.iter().map(Blocked::log).collect();
            let mut it = build(leaves, composition);
            it.current().expect("an unread union holds a result").weight = 0.5;
            results.push(drain_and_count(&mut it, 2.0, &logs));
        }
        let [
            (conservative, conservative_visits),
            (weighted, weighted_visits),
        ] = results.try_into().unwrap();
        // At weight 0.5, documents 1 to 4 score 1 and 9 to 12 score 0.5, below the threshold,
        // and 5 to 8 score 4.
        assert_eq!(weighted, (5..=8).collect::<Vec<_>>(), "{name}");
        assert!(
            weighted.iter().all(|doc| conservative.contains(doc)),
            "{name}"
        );
        assert!(
            weighted_visits < conservative_visits,
            "{name}: {weighted_visits} >= {conservative_visits}"
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]

    /// Every leaf scores a document alike, as under `DOCSCORE`, and the composites combine
    /// bounds as [`BoundComposition::DocumentScore`] does: no competitive document is skipped.
    #[test]
    #[cfg_attr(miri, ignore = "Hundreds of random trees: too slow under Miri")]
    fn document_score_composites_keep_every_competitive_document(
        tree in tree(40, 30, true),
        thresholds in thresholds(),
    ) {
        let tree = tree.with_document_scores();
        check_thresholded_reads_with(
            &tree,
            &tree.document_scores(),
            BoundComposition::DocumentScore,
            &thresholds,
        )?;
    }

    /// Intersections and unions weighted below and above 1, their scores scaled by their weight
    /// as a summing scorer scales them: the summing composition keeps every competitive document.
    #[test]
    #[cfg_attr(miri, ignore = "Hundreds of random trees: too slow under Miri")]
    fn weighted_sum_composites_keep_every_competitive_document(
        tree in tree(40, 30, true),
        seed in any::<u64>(),
        thresholds in thresholds(),
    ) {
        let tree = tree.with_weights(seed);
        check_thresholded_reads_with(
            &tree,
            &tree.scores(),
            BoundComposition::WeightedSum,
            &thresholds,
        )?;
    }
}

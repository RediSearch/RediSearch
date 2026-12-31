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
        // A quick-exit union reads plainly, so it visits the same documents either way.
        assert!(
            name.starts_with("quick") || weighted_visits < conservative_visits,
            "{name}: {weighted_visits} >= {conservative_visits}"
        );
    }
}

const COMPOSITIONS: [BoundComposition; 3] = [
    BoundComposition::Conservative,
    BoundComposition::WeightedSum,
    BoundComposition::DocumentScore,
];

/// A leaf over `docs` reporting `bound` for each, NaN included, which [`Block::loose`] refuses.
fn reporting(docs: std::ops::RangeInclusive<DocId>, bound: f64) -> Blocked<'static> {
    Blocked::new(vec![Block {
        docs: docs.map(|doc| (doc, bound)).collect(),
        max_score: bound,
    }])
}

/// A child with no bound, or a NaN one, holds a union's window open under every composition,
/// `DOCSCORE`'s largest-child bound included. An intersection's document matches every child, so
/// under `DOCSCORE` another child's bound still closes it.
#[test]
fn an_unbounded_child_holds_a_union_open_but_not_a_document_score_intersection() {
    let threshold = min_competitive(1.0);
    for unbounded in [f64::INFINITY, f64::NAN] {
        for composition in COMPOSITIONS {
            let case = format!("{unbounded} child under {composition:?}");
            for (name, build) in UNIONS {
                let leaves = vec![reporting(1..=4, unbounded), reporting(5..=8, 0.5)];
                let mut it = build(leaves, composition);
                assert_eq!(
                    drain_above(&mut it, threshold),
                    vec![1, 2, 3, 4],
                    "{name} union: {case}"
                );
            }
            let leaves = vec![reporting(1..=4, unbounded), reporting(1..=4, 0.5)];
            let mut it = Intersection::new(leaves, 1.0, false).with_bound_composition(composition);
            let expected = if composition == BoundComposition::DocumentScore {
                vec![]
            } else {
                vec![1, 2, 3, 4]
            };
            assert_eq!(
                drain_above(&mut it, threshold),
                expected,
                "intersection: {case}"
            );
        }
    }
}

/// A weight scaling a `0` bound by `+∞`, or a `+∞` one by `0`, gives `+∞` rather than NaN: the
/// result processor asserts that a kept document's bound reaches the threshold, which no NaN
/// does.
#[test]
fn a_non_finite_weight_never_yields_a_nan_bound() {
    for (bound, weight) in [(0.0, f64::INFINITY), (f64::INFINITY, 0.0)] {
        for composition in COMPOSITIONS {
            let case = format!("bound {bound} at weight {weight} under {composition:?}");
            let mut its: Vec<(&str, TypeErasedRQEIterator<'static>)> = UNIONS
                .iter()
                .map(|&(name, build)| {
                    let mut it = build(
                        vec![reporting(1..=4, bound), reporting(1..=4, bound)],
                        composition,
                    );
                    it.current().expect("an unread union holds a result").weight = weight;
                    (name, it)
                })
                .collect();
            its.push((
                "intersection",
                TypeErasedRQEIterator::boxed(
                    Intersection::new(
                        vec![reporting(1..=4, bound), reporting(1..=4, bound)],
                        weight,
                        false,
                    )
                    .with_bound_composition(composition),
                ),
            ));
            for (name, mut it) in its {
                it.read().expect("read failed").expect("a document");
                assert!(!it.current_max_score().is_nan(), "{name}: {case}");
                if let Some(block) = it.current_block_bound() {
                    assert!(!block.max_score.is_nan(), "{name}: {case}");
                }
            }
        }
    }
}

/// Children whose bounds overflow when summed bound their composite by `+∞`, never by less than
/// the score: no competitive document is skipped.
#[test]
fn an_overflowing_weighted_sum_keeps_every_document() {
    // Documents score `(MAX + MAX) * 0.5`: `+∞` in floating point, which no threshold exceeds.
    let threshold = min_competitive(f64::MAX);
    let leaves = || vec![reporting(1..=4, f64::MAX), reporting(1..=4, f64::MAX)];
    for (name, build) in UNIONS {
        if name.starts_with("quick") {
            // A quick-exit union scores a document by one child alone, `MAX * 0.5`, which
            // cannot reach the threshold.
            continue;
        }
        let mut it = build(leaves(), BoundComposition::WeightedSum);
        it.current().expect("an unread union holds a result").weight = 0.5;
        assert_eq!(
            drain_above(&mut it, threshold),
            vec![1, 2, 3, 4],
            "{name} union"
        );
    }
    let mut it = Intersection::new(leaves(), 0.5, false)
        .with_bound_composition(BoundComposition::WeightedSum);
    assert_eq!(
        drain_above(&mut it, threshold),
        vec![1, 2, 3, 4],
        "intersection"
    );
}

/// How far, relative to it, a summed bound may round below the score.
const ROUNDING_TOLERANCE: f64 = 1e-12;

/// The composites that sum every child's score for a document all of them match.
fn summing_composites(
    leaves: impl Fn() -> Vec<Blocked<'static>>,
    weight: f64,
) -> Vec<(&'static str, TypeErasedRQEIterator<'static>)> {
    let mut composites: Vec<_> = UNIONS
        .into_iter()
        // A quick-exit union scores a document by one child alone.
        .filter(|(name, _)| !name.starts_with("quick"))
        .map(|(name, build)| {
            let mut it = build(leaves(), BoundComposition::WeightedSum);
            it.current().expect("an unread union holds a result").weight = weight;
            (name, it)
        })
        .collect();
    composites.push((
        "intersection",
        TypeErasedRQEIterator::boxed(
            Intersection::new(leaves(), weight, false)
                .with_bound_composition(BoundComposition::WeightedSum),
        ),
    ));
    composites
}

/// A summing scorer divides the children's sum by the document's norm once, while each child's
/// bound is already a quotient. The sum of the quotients rounds below the quotient of the sum,
/// by too little to drop a document scoring above the threshold by more than that.
#[test]
fn a_weighted_sum_bound_rounds_within_the_tolerance() {
    let score = (1.0 + 7.0) / 10.0;
    let (first, second) = (1.0 / 10.0, 7.0 / 10.0);
    assert!(first + second < score, "the quotients no longer round down");
    let leaves = || vec![reporting(1..=4, first), reporting(1..=4, second)];
    for (name, mut it) in summing_composites(leaves, 1.0) {
        assert_eq!(
            drain_above(&mut it, min_competitive(score * (1.0 - ROUNDING_TOLERANCE))),
            vec![1, 2, 3, 4],
            "{name}"
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]

    /// `TFIDF` scores a composite as `score * (weight * sum) / norm`, and bounds each child by
    /// `score * term / norm`: a document scoring above the threshold by more than
    /// [`ROUNDING_TOLERANCE`] is kept.
    #[test]
    #[cfg_attr(miri, ignore = "Thousands of iterators: too slow under Miri")]
    fn a_weighted_sum_keeps_every_document_above_the_threshold(
        terms in prop::collection::vec(1u32..10_000, 2..24),
        idf in 0.01f64..20.0,
        document_score in 0.01f64..=1.0,
        norm in 1u32..10_000,
        weight in 0.1f64..8.0,
    ) {
        let norm = f64::from(norm);
        let terms: Vec<f64> = terms.into_iter().map(|freq| f64::from(freq) * idf).collect();
        let score = document_score * (weight * terms.iter().sum::<f64>()) / norm;
        let leaves = || {
            terms
                .iter()
                .map(|term| reporting(1..=4, document_score * term / norm))
                .collect()
        };
        for (name, mut it) in summing_composites(leaves, weight) {
            prop_assert_eq!(
                drain_above(&mut it, min_competitive(score * (1.0 - ROUNDING_TOLERANCE))),
                vec![1, 2, 3, 4],
                "{}", name
            );
        }
    }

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

/// Under [`BoundComposition::DocumentScore`] every child on a document bounds its score, so a
/// thresholded read keeps a candidate on the smallest of their bounds, the one the union reports
/// once it stands there. Here the essential child bounds document 2 by 5 and the weak one already
/// standing on it by 1: below the threshold of 4, the document is dropped.
#[test]
fn a_document_score_union_drops_a_candidate_a_weak_child_bounds_below_the_threshold() {
    for (name, build) in UNIONS {
        let low = Blocked::single([2], 1.0).with_list_bound(0.0);
        let high = Blocked::single([1, 2], 5.0).with_list_bound(0.0);
        let mut it = build(vec![low, high], BoundComposition::DocumentScore);
        assert_eq!(
            it.read().expect("read failed").map(|r| r.doc_id),
            Some(1),
            "{name}"
        );
        let next = it
            .read_with_threshold(min_competitive(4.0))
            .expect("read failed")
            .map(|r| r.doc_id);
        assert_eq!(next, None, "{name}: kept below the threshold");
    }
}

/// The offset of the term record a quick-exit union's result holds: which child backs it.
fn backing_position(result: &index_result::RSIndexResult<'_>) -> u8 {
    let aggregate = result.as_aggregate().expect("a union yields an aggregate");
    assert_eq!(aggregate.len(), 1, "a quick-exit union keeps one record");
    let record = aggregate.get(0).expect("one record");
    record.as_term().expect("a term record").offsets()[0]
}

/// A quick-exit union keeps the record of the first child its plain read finds on a document. A
/// thresholded read keeps the same one: the record decides the score its parent sees.
#[test]
fn a_quick_exit_heap_union_backs_a_document_with_the_child_a_plain_read_picks() {
    let children = || {
        let mut children = vec![
            Blocked::new(vec![Block::tight(&[(1, 4.0), (2, 5.0)])])
                .with_list_bound(0.0)
                .with_positions(&[11, 12]),
            Blocked::single([1, 2], 1.0)
                .with_list_bound(0.0)
                .with_positions(&[21, 22]),
        ];
        // Enough children for the heap, each matching only a later document.
        children.extend((0..30).map(|i| Blocked::single([100 + i], 0.5).with_list_bound(0.0)));
        children
    };
    let next = |threshold: Option<f64>| {
        let mut it = UnionQuickHeap::new(children());
        assert_eq!(it.read().expect("read failed").map(|r| r.doc_id), Some(1));
        let result = match threshold {
            None => it.read(),
            Some(theta) => it.read_with_threshold(min_competitive(theta)),
        }
        .expect("read failed")
        .expect("document 2");
        assert_eq!(result.doc_id, 2);
        backing_position(result)
    };
    let plain = next(None);
    assert_eq!(plain, 12, "the plain read keeps the first child's record");
    assert_eq!(next(Some(4.0)), plain);
}

/// A quick-exit flat union backs a document with the first child on it in slot order, and a
/// MaxScore step that ends children early reorders the slots. A top-1 reader, raising the
/// threshold to the best score kept so far, still gets the plain read's record on each document.
#[test]
fn a_quick_exit_flat_union_backs_a_document_with_the_child_a_plain_read_picks() {
    // Each child's documents and scores; a child marked `true` holds one block per document.
    let spec: [(bool, &[(DocId, f64)]); 6] = [
        (true, &[(1, 0.5), (2, 1.0), (4, 0.25)]),
        (true, &[(3, 0.5), (4, 2.0)]),
        (false, &[(1, 0.75), (2, 0.5), (5, 3.0)]),
        (true, &[(1, 2.0), (3, 3.0)]),
        (true, &[(4, 3.0), (5, 2.0)]),
        (true, &[(3, 0.25), (5, 0.75)]),
    ];
    // A child's record at index `i` of its documents has position `10 * child + i + 11`.
    let score_of = |pos: u8| {
        let pos = usize::from(pos) - 11;
        spec[pos / 10].1[pos % 10].1
    };
    let union = || {
        let children = spec
            .iter()
            .enumerate()
            .map(|(c, &(per_document, docs))| {
                let positions: Vec<u8> = (0..docs.len()).map(|i| (c * 10 + i + 11) as u8).collect();
                let blocks = if per_document {
                    docs.iter().map(|&doc| Block::tight(&[doc])).collect()
                } else {
                    vec![Block::tight(docs)]
                };
                Blocked::new(blocks)
                    .with_list_bound(0.0)
                    .with_positions(&positions)
            })
            .collect::<Vec<_>>();
        let mut union =
            UnionQuickFlat::new(children).with_bound_composition(BoundComposition::WeightedSum);
        // A weight of 0 would bound every document by 0 and end the union at once.
        union
            .current()
            .expect("an unread union holds a result")
            .weight = 1.0;
        union
    };

    let mut plain = std::collections::BTreeMap::new();
    let mut it = union();
    while let Some(result) = it.read().expect("read failed") {
        plain.insert(result.doc_id, backing_position(result));
    }
    assert_eq!(
        plain.get(&5),
        Some(&62),
        "the plain read backs document 5 with the sixth child"
    );

    // The plain read's top document: document 2, backed by the first child at 1.0.
    let (top_doc, top_score) = plain
        .iter()
        .map(|(&doc, &position)| (doc, score_of(position)))
        .max_by(|a, b| a.1.total_cmp(&b.1))
        .expect("the plain read returns documents");
    assert_eq!((top_doc, top_score), (2, 1.0));

    let mut it = union();
    let mut best = 0.0f64;
    let mut returned = Vec::new();
    loop {
        let result = if best > 0.0 {
            it.read_with_threshold(min_competitive(best))
        } else {
            it.read()
        }
        .expect("read failed");
        let Some(result) = result else { break };
        let position = backing_position(result);
        assert_eq!(
            plain.get(&result.doc_id),
            Some(&position),
            "document {} backed by another child under threshold {best}",
            result.doc_id
        );
        returned.push(result.doc_id);
        best = best.max(score_of(position));
    }
    // The thresholded read still finds the plain top-1, so the checks above saw real reads.
    assert!(returned.contains(&top_doc), "{returned:?}");
    assert_eq!(best, top_score);
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The formulas of `term_score_bound`, on values worked out by hand. That the bounds cover the
//! registered C scorers is checked by `query_eval`'s integration tests, which link them.

use query_types::scorers::BuiltInScorer;
use term_score_bound::{
    BM25STD_K1, Extremes, FreqVsNorms, MAX_NORM, TermBound, freq_cap, list_bound,
};

const BOUNDED: [BuiltInScorer; 5] = [
    BuiltInScorer::TfIdf,
    BuiltInScorer::TfIdfDocNorm,
    BuiltInScorer::Bm25,
    BuiltInScorer::Bm25Std,
    BuiltInScorer::DocScore,
];

const UNBOUNDED: [BuiltInScorer; 5] = [
    BuiltInScorer::DisMax,
    BuiltInScorer::Bm25StdTanh,
    BuiltInScorer::Bm25StdNorm,
    BuiltInScorer::Hamming,
    BuiltInScorer::Sparse,
];

const BOTH: [FreqVsNorms; 2] = [FreqVsNorms::AtMost, FreqVsNorms::Unrelated];

fn term(scorer: BuiltInScorer, freq_vs_norms: FreqVsNorms) -> TermBound {
    TermBound::new(scorer, 2.0, 0.5, 10.0, freq_vs_norms).expect("a bounded scorer")
}

const fn extremes(max_freq: u32, min_max_term_freq: u32, min_doc_len: u32) -> Extremes {
    Extremes {
        max_freq,
        min_max_term_freq,
        min_doc_len,
        max_score: 3.0,
    }
}

#[test]
fn list_bound_follows_each_formula() {
    let bm25std = f64::from(BM25STD_K1 + 1.0);
    for freq_vs_norms in BOTH {
        let bound = |scorer| list_bound(scorer, 2.0, 0.5, 3.0, freq_vs_norms);
        assert_eq!(
            bound(BuiltInScorer::Bm25Std),
            Some(3.0 * (0.5 * 2.0 * bm25std))
        );
        assert_eq!(bound(BuiltInScorer::Bm25), Some(3.0));
        assert_eq!(bound(BuiltInScorer::DocScore), Some(3.0));
    }
}

#[test]
fn tfidf_has_a_list_bound_only_when_the_frequency_is_at_most_the_norms() {
    for scorer in [BuiltInScorer::TfIdf, BuiltInScorer::TfIdfDocNorm] {
        assert_eq!(
            list_bound(scorer, 2.0, 0.5, 3.0, FreqVsNorms::AtMost),
            Some(3.0)
        );
        assert_eq!(
            list_bound(scorer, 2.0, 0.5, 3.0, FreqVsNorms::Unrelated),
            Some(f64::INFINITY)
        );
    }
}

#[test]
fn unsupported_scorers_have_no_bound() {
    for scorer in UNBOUNDED {
        for freq_vs_norms in BOTH {
            assert_eq!(list_bound(scorer, 2.0, 0.5, 3.0, freq_vs_norms), None);
            assert_eq!(TermBound::new(scorer, 2.0, 0.5, 10.0, freq_vs_norms), None);
        }
    }
}

#[test]
fn a_nan_list_bound_is_infinite() {
    // An unknown score times a weight of 0.
    for scorer in BOUNDED {
        for freq_vs_norms in BOTH {
            let bound = list_bound(scorer, 2.0, 0.0, f64::INFINITY, freq_vs_norms);
            assert_eq!(bound, Some(f64::INFINITY), "{scorer:?} {freq_vs_norms:?}");
        }
    }
}

#[test]
fn negative_inputs_have_no_bound_computer() {
    for scorer in BOUNDED {
        let new = |idf, weight, avg| TermBound::new(scorer, idf, weight, avg, FreqVsNorms::AtMost);
        assert_eq!(new(-1.0, 1.0, 1.0), None);
        assert_eq!(new(1.0, -1.0, 1.0), None);
        assert_eq!(new(1.0, 1.0, -1.0), None);
        assert!(new(0.0, 0.0, 0.0).is_some());
    }
}

#[test]
fn the_computer_reports_its_inputs() {
    let bound = term(BuiltInScorer::TfIdf, FreqVsNorms::Unrelated);
    assert_eq!(bound.scorer(), BuiltInScorer::TfIdf);
    assert_eq!(bound.freq_vs_norms(), FreqVsNorms::Unrelated);
    assert_eq!(bound.freq_cap(), MAX_NORM);
    assert_eq!(bound.list_bound(3.0), f64::INFINITY);
    assert_eq!(
        term(BuiltInScorer::Bm25, FreqVsNorms::AtMost).list_bound(3.0),
        3.0
    );
}

#[test]
fn freq_cap_applies_to_the_scorers_that_divide_by_a_norm() {
    assert_eq!(freq_cap(Some(BuiltInScorer::TfIdf)), MAX_NORM);
    assert_eq!(freq_cap(Some(BuiltInScorer::TfIdfDocNorm)), MAX_NORM);
    for scorer in [
        BuiltInScorer::Bm25,
        BuiltInScorer::Bm25Std,
        BuiltInScorer::DocScore,
    ] {
        assert_eq!(freq_cap(Some(scorer)), u32::MAX);
    }
    assert_eq!(freq_cap(None), u32::MAX);
}

#[test]
fn tfidf_divides_the_frequency_by_its_norm() {
    for freq_vs_norms in BOTH {
        // 3 · (0.5 · 4 · 2) / 8 and / 16.
        let e = extremes(4, 8, 16);
        assert_eq!(term(BuiltInScorer::TfIdf, freq_vs_norms).bound(e), 1.5);
        assert_eq!(
            term(BuiltInScorer::TfIdfDocNorm, freq_vs_norms).bound(e),
            0.75
        );
    }
}

#[test]
fn tfidf_caps_the_ratio_only_when_the_frequency_is_at_most_the_norms() {
    // A frequency above the norm: 3 · (0.5 · 2) when capped, 3 · (0.5 · 8 · 2) / 2 otherwise.
    let e = extremes(8, 2, 2);
    assert_eq!(
        term(BuiltInScorer::TfIdf, FreqVsNorms::AtMost).bound(e),
        3.0
    );
    assert_eq!(
        term(BuiltInScorer::TfIdf, FreqVsNorms::Unrelated).bound(e),
        12.0
    );
    assert_eq!(
        term(BuiltInScorer::TfIdfDocNorm, FreqVsNorms::Unrelated).bound(e),
        12.0
    );
}

#[test]
fn tfidf_saturates_the_frequency_only_when_the_reader_caps_it() {
    let e = extremes(u32::MAX, MAX_NORM, MAX_NORM);
    assert_eq!(
        term(BuiltInScorer::TfIdf, FreqVsNorms::AtMost).bound(e),
        3.0
    );
    assert!(term(BuiltInScorer::TfIdf, FreqVsNorms::Unrelated).bound(e) > 3.0);
}

#[test]
fn a_zero_frequency_scores_zero_under_tfidf() {
    for freq_vs_norms in BOTH {
        let e = extremes(0, 0, 0);
        assert_eq!(term(BuiltInScorer::TfIdf, freq_vs_norms).bound(e), 0.0);
        assert_eq!(
            term(BuiltInScorer::TfIdfDocNorm, freq_vs_norms).bound(e),
            0.0
        );
    }
}

#[test]
fn a_zero_norm_leaves_an_infinite_bound_when_nothing_caps_the_ratio() {
    let e = extremes(1, 0, 0);
    assert_eq!(
        term(BuiltInScorer::TfIdf, FreqVsNorms::Unrelated).bound(e),
        f64::INFINITY
    );
    assert_eq!(
        term(BuiltInScorer::TfIdf, FreqVsNorms::AtMost).bound(e),
        3.0
    );
}

#[test]
fn bm25_bounds_grow_with_the_frequency_and_fall_with_the_length() {
    for scorer in [BuiltInScorer::Bm25, BuiltInScorer::Bm25Std] {
        let bound = term(scorer, FreqVsNorms::Unrelated);
        let at = |freq, len| bound.bound(extremes(freq, 1, len));
        assert!(at(2, 5) > at(1, 5), "{scorer:?}");
        assert!(
            at(2, 5) < 3.0 * 0.5 * 2.0 * f64::from(BM25STD_K1 + 1.0),
            "{scorer:?}"
        );
    }
    let bm25std = term(BuiltInScorer::Bm25Std, FreqVsNorms::Unrelated);
    assert!(bm25std.bound(extremes(2, 1, 5)) > bm25std.bound(extremes(2, 1, 50)));
}

#[test]
fn docscore_is_the_largest_score() {
    let bound = term(BuiltInScorer::DocScore, FreqVsNorms::Unrelated);
    assert_eq!(bound.bound(extremes(1, 1, 1)), 3.0);
}

#[test]
fn a_negative_score_bounds_as_zero() {
    let e = Extremes {
        max_score: -2.0,
        ..extremes(4, 8, 16)
    };
    for scorer in BOUNDED {
        assert_eq!(
            term(scorer, FreqVsNorms::Unrelated).bound(e),
            0.0,
            "{scorer:?}"
        );
    }
}

#[test]
fn a_nan_bound_is_infinite() {
    // A zero length over a zero average length: 0 / 0 in `BM25STD`'s `k`, with a zero frequency.
    let bound = TermBound::new(
        BuiltInScorer::Bm25Std,
        2.0,
        0.5,
        0.0,
        FreqVsNorms::Unrelated,
    )
    .expect("a bounded scorer");
    assert_eq!(bound.bound(extremes(0, 0, 0)), f64::INFINITY);
}

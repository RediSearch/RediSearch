/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`TermBound::bound`], over the extremes of a few postings as an in-memory reader yields
//! them ([`FreqVsNorms::Unrelated`]), is at least what the registered `ext/default.c` scorers
//! give each of those postings.

use index_result::{RSIndexResult, RSOffsetSlice};
use proptest::prelude::*;
use query_eval::scorers::BuiltInScorer;
use query_term::RSQueryTerm;
use term_score_bound::{Extremes, FreqVsNorms, TermBound};

use crate::constant_leaf_bound::{DefaultScorers, MAX_24_BIT};

const BOUNDED: [BuiltInScorer; 5] = [
    BuiltInScorer::TfIdf,
    BuiltInScorer::TfIdfDocNorm,
    BuiltInScorer::Bm25,
    BuiltInScorer::Bm25Std,
    BuiltInScorer::DocScore,
];

/// A posting and its document, as the scorer reads them.
#[derive(Debug, Clone, Copy)]
struct Posting {
    freq: u32,
    max_term_freq: u32,
    doc_len: u32,
    score: f32,
}

/// The query-wide inputs of a term's score.
#[derive(Debug, Clone, Copy)]
struct Query {
    weight: f64,
    idf: f64,
    bm25_idf: f64,
    avg_doc_len: f64,
}

impl Query {
    /// The IDF `scorer` reads.
    const fn idf(self, scorer: BuiltInScorer) -> f64 {
        if scorer.uses_bm25_idf() {
            self.bm25_idf
        } else {
            self.idf
        }
    }
}

/// The score the registered C scorer gives `p` as the whole result.
fn c_score(scorers: &DefaultScorers, scorer: BuiltInScorer, q: Query, p: Posting) -> f64 {
    const extern "C" fn no_slop(_: *const ffi::RSIndexResult) -> std::ffi::c_int {
        1
    }
    let mut term = RSQueryTerm::new("t", 1, 0);
    term.set_idf(q.idf);
    term.set_bm25_idf(q.bm25_idf);
    let result = RSIndexResult::build_term()
        .borrowed_record(Some(term), RSOffsetSlice::empty())
        .frequency(p.freq)
        .weight(q.weight)
        .build();
    // SAFETY: all-zero is a valid `RSDocumentMetadata` the scorers only read the scoring fields
    // of.
    let mut dmd: ffi::RSDocumentMetadata = unsafe { std::mem::zeroed() };
    dmd.score = p.score;
    dmd.set_maxTermFreq(p.max_term_freq);
    dmd.set_docLen(p.doc_len);
    // SAFETY: as above.
    let mut args: ffi::ScoringFunctionArgs = unsafe { std::mem::zeroed() };
    args.indexStats.avgDocLen = q.avg_doc_len;
    args.GetSlop = Some(no_slop);
    // SAFETY: the scorer reads `args`, `result` and `dmd`, all live for the call, and `scorers`
    // keeps it registered; a minimum score of -inf never cuts the score off.
    unsafe {
        scorers.get(scorer)(
            &args,
            std::ptr::from_ref(&result).cast(),
            &dmd,
            f64::NEG_INFINITY,
        )
    }
}

/// The extremes of `postings`, as a block's statistics keep them.
fn extremes(postings: &[Posting]) -> Extremes {
    Extremes {
        max_freq: postings.iter().map(|p| p.freq).max().unwrap(),
        min_max_term_freq: postings.iter().map(|p| p.max_term_freq).min().unwrap(),
        min_doc_len: postings.iter().map(|p| p.doc_len).min().unwrap(),
        max_score: postings
            .iter()
            .map(|p| p.score)
            .fold(f32::NEG_INFINITY, f32::max),
    }
}

/// Small values, where the formulas move most, and anything a field holds.
fn norm() -> impl Strategy<Value = u32> {
    prop_oneof![0u32..=4, 0..=MAX_24_BIT, Just(MAX_24_BIT)]
}

fn posting() -> impl Strategy<Value = Posting> {
    (
        prop_oneof![0u32..=8, any::<u32>(), Just(u32::MAX)],
        norm(),
        norm(),
        prop_oneof![-1e6f32..1e6, 0.0f32..4.0],
    )
        .prop_map(|(freq, max_term_freq, doc_len, score)| Posting {
            freq,
            max_term_freq,
            doc_len,
            score,
        })
}

fn query() -> impl Strategy<Value = Query> {
    (
        prop_oneof![Just(0.0), Just(1.0), 0.0f64..1e6],
        0.0f64..1e3,
        0.0f64..1e3,
        prop_oneof![0.0f64..4.0, 0.0f64..1e9],
    )
        .prop_map(|(weight, idf, bm25_idf, avg_doc_len)| Query {
            weight,
            idf,
            bm25_idf,
            avg_doc_len,
        })
}

proptest! {
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (the default scorers)")]
    fn block_bound_covers_the_registered_c_scorers(
        scorer in proptest::sample::select(BOUNDED.to_vec()),
        q in query(),
        postings in proptest::collection::vec(posting(), 1..5),
    ) {
        let bound = TermBound::new(scorer, q.idf(scorer), q.weight, q.avg_doc_len, FreqVsNorms::Unrelated)
            .expect("a bounded scorer")
            .bound(extremes(&postings));
        let scorers = DefaultScorers::register();
        for p in &postings {
            let score = c_score(&scorers, scorer, q, *p);
            // A NaN score, from a zero length over a zero average, never reaches a threshold. The
            // bound may round a few ulps below the C score, which orders its operations
            // differently; that gap is accepted.
            let slack = bound.abs() * 4.0 * f64::EPSILON;
            prop_assert!(score.is_nan() || score <= bound + slack, "{scorer:?} {q:?} {p:?}: {score} > {bound}");
        }
    }
}

/// With one posting, the bound is the C score itself, not a looser value.
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (the default scorers)")]
fn a_single_posting_is_bounded_by_its_own_score() {
    let q = Query {
        weight: 1.0,
        idf: 0.5,
        bm25_idf: 2.0,
        avg_doc_len: 10.0,
    };
    let p = Posting {
        freq: 3,
        max_term_freq: 4,
        doc_len: 12,
        score: 0.75,
    };
    let scorers = DefaultScorers::register();
    for scorer in BOUNDED {
        let bound = TermBound::new(
            scorer,
            q.idf(scorer),
            q.weight,
            q.avg_doc_len,
            FreqVsNorms::Unrelated,
        )
        .expect("a bounded scorer")
        .bound(extremes(&[p]));
        let score = c_score(&scorers, scorer, q, p);
        assert!(
            (bound - score).abs() <= bound * 1e-12,
            "{scorer:?}: {score} vs {bound}"
        );
    }
}

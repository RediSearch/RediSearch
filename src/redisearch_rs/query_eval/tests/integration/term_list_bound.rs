/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`term_list_bound`] is at least what the registered `ext/default.c` scorers give any document
//! for a term result.

use index_result::{RSIndexResult, RSOffsetSlice};
use proptest::prelude::*;
use query_eval::{constant_leaf_bound::term_list_bound, scorers::BuiltInScorer};
use query_term::RSQueryTerm;

use crate::constant_leaf_bound::{DefaultScorers, MAX_24_BIT, at_or_below_max};

const BOUNDED: [BuiltInScorer; 5] = [
    BuiltInScorer::TfIdf,
    BuiltInScorer::TfIdfDocNorm,
    BuiltInScorer::Bm25,
    BuiltInScorer::Bm25Std,
    BuiltInScorer::DocScore,
];

/// A term result as an in-memory term reader yields it.
#[derive(Debug, Clone, Copy)]
struct TermResult {
    freq: u32,
    weight: f64,
    idf: f64,
    bm25_idf: f64,
}

/// A document's scoring fields, as the doc table stores them: norms saturated at 24 bits.
#[derive(Debug, Clone, Copy)]
struct Doc {
    score: f32,
    max_term_freq: u32,
    doc_len: u32,
}

impl Doc {
    /// The document holding a term of frequency `freq`, with norms of at least `freq` before
    /// they saturate, as every indexed document has.
    fn holding(freq: u32, score: f32, max_term_freq: u32, doc_len: u32) -> Self {
        Self {
            score,
            max_term_freq: max_term_freq.max(freq).min(MAX_24_BIT),
            doc_len: doc_len.max(freq).min(MAX_24_BIT),
        }
    }
}

/// The score the registered C scorer gives `doc` when `r` is the whole result.
fn c_score(scorer: BuiltInScorer, r: TermResult, doc: Doc, avg_doc_len: f64) -> f64 {
    extern "C" fn no_slop(_: *const ffi::RSIndexResult) -> std::ffi::c_int {
        1
    }
    let mut term = RSQueryTerm::new("t", 1, 0);
    term.set_idf(r.idf);
    term.set_bm25_idf(r.bm25_idf);
    let result = RSIndexResult::build_term()
        .borrowed_record(Some(term), RSOffsetSlice::empty())
        .frequency(r.freq)
        .weight(r.weight)
        .build();
    // SAFETY: all-zero is a valid `RSDocumentMetadata` the scorers only read the scoring fields
    // of.
    let mut dmd: ffi::RSDocumentMetadata = unsafe { std::mem::zeroed() };
    dmd.score = doc.score;
    dmd.set_maxTermFreq(doc.max_term_freq);
    dmd.set_docLen(doc.doc_len);
    // SAFETY: as above.
    let mut args: ffi::ScoringFunctionArgs = unsafe { std::mem::zeroed() };
    args.indexStats.avgDocLen = avg_doc_len;
    args.GetSlop = Some(no_slop);
    let scorers = DefaultScorers::register();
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

/// The IDF `scorer` reads from `r`.
const fn scorer_idf(scorer: BuiltInScorer, r: TermResult) -> f64 {
    if scorer.uses_bm25_idf() {
        r.bm25_idf
    } else {
        r.idf
    }
}

fn bounded_scorer() -> impl Strategy<Value = BuiltInScorer> {
    proptest::sample::select(BOUNDED.to_vec())
}

/// Any frequency a record stores, mostly small or huge: the frequency factor is furthest from
/// its limit at 1 and closest at the largest frequencies.
fn freq() -> impl Strategy<Value = u32> {
    prop_oneof![0u32..=4, any::<u32>(), Just(u32::MAX)]
}

/// Any norm a document counts, mostly small: the bounds are approached at 0.
fn norm() -> impl Strategy<Value = u32> {
    prop_oneof![0u32..=4, 0..=MAX_24_BIT, any::<u32>()]
}

proptest! {
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (the default scorers)")]
    fn bound_covers_the_registered_c_scorers(
        scorer in bounded_scorer(),
        freq in freq(),
        weight in prop_oneof![Just(0.0), Just(1.0), 0.0f64..1e6],
        idf in 0.0f64..1e3,
        bm25_idf in 0.0f64..1e3,
        (score, max_doc_score) in at_or_below_max(),
        max_term_freq in norm(),
        doc_len in norm(),
        avg_doc_len in prop_oneof![0.0f64..4.0, 0.0f64..1e9],
    ) {
        let r = TermResult { freq, weight, idf, bm25_idf };
        let bound = term_list_bound(scorer, scorer_idf(scorer, r), weight, f64::from(max_doc_score))
            .expect("a bounded scorer");
        let doc = Doc::holding(freq, score, max_term_freq, doc_len);
        let score = c_score(scorer, r, doc, avg_doc_len);
        // A NaN score, from a zero length over a zero average, never reaches a threshold. Under
        // `TFIDF` the bound may round a few ulps below the C score, which divides the frequency
        // by an equal norm where the bound takes their ratio as 1; that gap is accepted.
        let slack = bound.abs() * 4.0 * f64::EPSILON;
        prop_assert!(
            score.is_nan() || score <= bound + slack,
            "{scorer:?} {r:?} {doc:?} avg {avg_doc_len}: {score} > {bound}"
        );
    }
}

/// The `BM25STD` bound is the limit its frequency factor approaches, not a looser one.
#[test]
#[cfg_attr(miri, ignore = "requires C FFI (the default scorers)")]
fn bm25std_bound_is_approached_by_the_largest_frequency() {
    let r = TermResult {
        freq: u32::MAX,
        weight: 1.0,
        idf: 0.5,
        bm25_idf: 2.0,
    };
    // A zero length brings `BM25STD`'s `k` closest to its floor; `BM25STD` reads no other norm.
    let doc = Doc {
        score: 1.0,
        max_term_freq: 1,
        doc_len: 0,
    };
    let bound = term_list_bound(BuiltInScorer::Bm25Std, 2.0, 1.0, 1.0).expect("a bounded scorer");
    let score = c_score(BuiltInScorer::Bm25Std, r, doc, 100.0);
    assert!(score <= bound, "{score} > {bound}");
    assert!(score > bound * 0.999_999, "{score} is far below {bound}");
}

#[test]
fn docscore_bound_is_the_maximum_document_score() {
    assert_eq!(
        term_list_bound(BuiltInScorer::DocScore, 3.0, 2.0, 0.75),
        Some(0.75)
    );
}

/// `TFIDF`'s frequency over its norm is at most 1, so its bound is `S · w · idf`.
#[test]
fn tfidf_bound_is_the_weighted_idf() {
    for scorer in [BuiltInScorer::TfIdf, BuiltInScorer::TfIdfDocNorm] {
        assert_eq!(
            term_list_bound(scorer, 2.0, 1.5, 0.5),
            Some(1.5),
            "{scorer:?}"
        );
    }
}

#[test]
fn no_bound_under_unsupported_scorers() {
    for scorer in [
        BuiltInScorer::DisMax,
        BuiltInScorer::Bm25StdTanh,
        BuiltInScorer::Bm25StdNorm,
        BuiltInScorer::Hamming,
        BuiltInScorer::Sparse,
    ] {
        assert_eq!(term_list_bound(scorer, 2.0, 1.0, 1.0), None, "{scorer:?}");
    }
}

#[test]
fn no_bound_from_unusable_inputs() {
    for scorer in BOUNDED {
        for (idf, weight, max_doc_score) in [
            (-1.0, 1.0, 1.0),
            (f64::NAN, 1.0, 1.0),
            (1.0, -1.0, 1.0),
            (1.0, f64::NAN, 1.0),
            (1.0, f64::INFINITY, 1.0),
            (1.0, 1.0, f64::INFINITY),
            (1.0, 1.0, f64::NAN),
        ] {
            assert_eq!(
                term_list_bound(scorer, idf, weight, max_doc_score),
                None,
                "{scorer:?} idf {idf} weight {weight} max {max_doc_score}",
            );
        }
    }
}

#[test]
fn a_negative_max_doc_score_counts_as_zero() {
    for scorer in BOUNDED {
        assert_eq!(
            term_list_bound(scorer, 2.0, 1.0, -1.0),
            Some(0.0),
            "{scorer:?}"
        );
    }
}

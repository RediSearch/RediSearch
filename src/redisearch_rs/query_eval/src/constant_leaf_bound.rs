/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Score bounds that hold for every document a leaf yields, which
//! [`ConstantBound`](rqe_iterators::ConstantBound) reports.
//!
//! A tag, numeric or geo leaf yields results with a fixed frequency and weight, so the most
//! it adds to a document's score under `ext/default.c` is a fixed fraction of the document's
//! score ([`constant_leaf_bound`]). A term's share has a maximum over all its documents under
//! the scorers whose frequency factor saturates ([`term_list_bound`]). Both scale the
//! index-wide maximum document score.

use crate::scorers::BuiltInScorer;

/// A leaf that [`constant_leaf_bound`] can bound, by the results it yields.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConstantLeaf {
    /// A tag value: `Virtual` results of frequency 0, which every text scorer scores 0.
    Tag,
    /// A numeric range or geo radius: `Numeric` results of frequency 1 and weight 1, alone
    /// or under a union. A union of them carries weight 0, so the bound for a single one
    /// covers it too.
    Numeric,
}

/// The legacy `BM25` constants of `bm25Recursive`, with their `float` type.
const BM25_B: f32 = 0.5;
const BM25_K1: f32 = 1.2;

/// The `BM25STD` `k1` of `bm25StdRecursive`, with its `float` type.
const BM25STD_K1: f32 = 1.2;

/// At least what a [`ConstantLeaf`] adds to the score of any document it yields, under
/// `scorer`, or `None` when that cannot be bounded.
///
/// `max_doc_score` is at least every indexed document's score: scores read from
/// `SCORE_FIELD` are not range-checked, so it can exceed 1. `avg_doc_len` is the
/// `RSIndexStats::avgDocLen` the scorer reads.
///
/// Supports the scorers disk term leaves bound: `TFIDF`, `TFIDF.DOCNORM`, `BM25`, `BM25STD`
/// and `DOCSCORE`. Under `DOCSCORE` every leaf gets the whole bound, as it can be the only
/// matching child of a union. A negative `max_doc_score` counts as 0: a negative score
/// divided by a larger norm grows towards 0, never above it.
pub fn constant_leaf_bound(
    scorer: BuiltInScorer,
    leaf: ConstantLeaf,
    max_doc_score: f64,
    avg_doc_len: f64,
) -> Option<f64> {
    if !max_doc_score.is_finite() || avg_doc_len.is_nan() || avg_doc_len < 0.0 {
        return None;
    }
    let max_doc_score = max_doc_score.max(0.0);
    let bound = match (scorer, leaf) {
        (BuiltInScorer::DocScore, _) => max_doc_score,
        (
            BuiltInScorer::TfIdf
            | BuiltInScorer::TfIdfDocNorm
            | BuiltInScorer::Bm25
            | BuiltInScorer::Bm25Std,
            ConstantLeaf::Tag,
        ) => 0.0,
        // `weight · freq = 1`, divided by a norm of at least 1.
        (BuiltInScorer::TfIdf | BuiltInScorer::TfIdfDocNorm, ConstantLeaf::Numeric) => {
            max_doc_score
        }
        (BuiltInScorer::Bm25, ConstantLeaf::Numeric) => {
            let k =
                f64::from(BM25_K1) * (f64::from(1.0f32 - BM25_B) + f64::from(BM25_B) * avg_doc_len);
            max_doc_score * (1.0 / (1.0 + k))
        }
        // `bm25StdRecursive` scores only terms and `Virtual` results of non-zero frequency.
        (BuiltInScorer::Bm25Std, ConstantLeaf::Numeric) => 0.0,
        (
            BuiltInScorer::DisMax
            | BuiltInScorer::Bm25StdTanh
            | BuiltInScorer::Bm25StdNorm
            | BuiltInScorer::Hamming
            | BuiltInScorer::Sparse,
            _,
        ) => return None,
    };
    Some(bound)
}

/// At least the score any one document gets from a term under `scorer`, from the formula alone,
/// or `None` when that cannot be bounded.
///
/// `idf` is the IDF `scorer` reads ([`BuiltInScorer::uses_bm25_idf`]), `weight` the weight of
/// the term's results and `max_doc_score` at least every indexed document's score.
///
/// - `BM25STD`: `S · w · idf · (k1 + 1)`, since `f / (f + k)` stays below 1 for every
///   `k ≥ k1 · (1 − b) > 0`.
/// - Legacy `BM25`: `S · w · idf`, since its `k` depends only on the average document length.
/// - `DOCSCORE`: `S`.
///
/// `TFIDF` and `TFIDF.DOCNORM` divide by a norm that an in-memory index does not keep at least
/// the term's frequency: `docLen` counts only raw tokens, and both norms are stored in 24 bits.
/// They get `None`, as do the scorers [`constant_leaf_bound`] does not support. So does a
/// negative or NaN `idf` or `weight`: composites add their children's bounds, so a bound below a
/// child's real share would let the sum fall below the real score.
pub fn term_list_bound(
    scorer: BuiltInScorer,
    idf: f64,
    weight: f64,
    max_doc_score: f64,
) -> Option<f64> {
    let usable = |value: f64| value >= 0.0 && value.is_finite();
    if !(usable(idf) && usable(weight) && max_doc_score.is_finite()) {
        return None;
    }
    let max_doc_score = max_doc_score.max(0.0);
    let bound = match scorer {
        BuiltInScorer::Bm25Std => max_doc_score * (weight * idf * f64::from(BM25STD_K1 + 1.0)),
        BuiltInScorer::Bm25 => max_doc_score * (weight * idf),
        BuiltInScorer::DocScore => max_doc_score,
        BuiltInScorer::TfIdf
        | BuiltInScorer::TfIdfDocNorm
        | BuiltInScorer::DisMax
        | BuiltInScorer::Bm25StdTanh
        | BuiltInScorer::Bm25StdNorm
        | BuiltInScorer::Hamming
        | BuiltInScorer::Sparse => return None,
    };
    Some(bound)
}

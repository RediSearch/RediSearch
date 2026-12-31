/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Upper bounds on the score a built-in scorer gives a term's postings, shared by the
//! in-memory and the disk term readers.
//!
//! The formulas follow `ext/default.c` operation by operation, including its `float`
//! constants and casts, with extremes in place of a posting's exact inputs. Every supported
//! scorer is non-decreasing in the frequency and the document score, and non-increasing in
//! `maxTermFreq` and the document length, so an upper bound on the first two and a lower
//! bound on the last two give an upper bound on the score ([`TermBound::bound`]).
//! [`list_bound`] bounds every posting of a term from the formula alone.
//!
//! Supported: `TFIDF`, `TFIDF.DOCNORM`, `BM25`, `BM25STD` and `DOCSCORE`. Unsupported:
//! custom scorers, `DISMAX`, the normalized `BM25STD` variants, `HAMMING` and the
//! sparse-vector scorer.

use query_types::scorers::BuiltInScorer;

/// The legacy `BM25` `b` of `bm25Recursive`, with its `float` type.
pub const BM25_B: f32 = 0.5;
/// The legacy `BM25` `k1` of `bm25Recursive`, with its `float` type.
pub const BM25_K1: f32 = 1.2;
/// The `BM25STD` `b` of `bm25StdRecursive`, with its `float` type.
pub const BM25STD_B: f32 = 0.75;
/// The `BM25STD` `k1` of `bm25StdRecursive`, with its `float` type.
pub const BM25STD_K1: f32 = 1.2;

/// The largest `maxTermFreq` and document length a scorer reads: both are stored in 24 bits,
/// and larger values saturate here.
pub const MAX_NORM: u32 = (1 << 24) - 1;

/// The largest term frequency a disk term reader hands `scorer`, the query's scorer:
/// [`MAX_NORM`] under `TFIDF` and `TFIDF.DOCNORM`, else no cap.
///
/// Those two divide the frequency by a norm that saturates at [`MAX_NORM`], so capping the
/// frequency there too keeps `freq / norm` at most 1, as it is for norms that fit. A reader
/// that applies this cap reports [`FreqVsNorms::AtMost`]. It applies the same cap with or
/// without score skipping, so the setting never changes a score.
pub const fn freq_cap(scorer: Option<BuiltInScorer>) -> u32 {
    match scorer {
        Some(BuiltInScorer::TfIdf | BuiltInScorer::TfIdfDocNorm) => MAX_NORM,
        _ => u32::MAX,
    }
}

/// How a posting's frequency, as its reader hands it to the scorer, relates to its
/// document's `maxTermFreq` and length, as the scorer reads them.
///
/// Only `TFIDF` and `TFIDF.DOCNORM` depend on it: they divide the frequency by one of the two.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FreqVsNorms {
    /// The frequency is at most both, so `freq / norm` is at most 1: a disk reader, which
    /// caps the frequency at [`freq_cap`].
    AtMost,
    /// Nothing relates them: an in-memory reader, whose document length counts only raw
    /// tokens and whose frequency is not capped at the norms' saturation.
    Unrelated,
}

/// The scorers a term posting can be bounded under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scorer {
    TfIdf,
    TfIdfDocNorm,
    Bm25,
    Bm25Std,
    DocScore,
}

impl Scorer {
    /// The bounded scorer for `scorer`, or `None` when it cannot be bounded.
    const fn new(scorer: BuiltInScorer) -> Option<Self> {
        match scorer {
            BuiltInScorer::TfIdf => Some(Self::TfIdf),
            BuiltInScorer::TfIdfDocNorm => Some(Self::TfIdfDocNorm),
            BuiltInScorer::Bm25 => Some(Self::Bm25),
            BuiltInScorer::Bm25Std => Some(Self::Bm25Std),
            BuiltInScorer::DocScore => Some(Self::DocScore),
            BuiltInScorer::DisMax
            | BuiltInScorer::Bm25StdTanh
            | BuiltInScorer::Bm25StdNorm
            | BuiltInScorer::Hamming
            | BuiltInScorer::Sparse => None,
        }
    }

    const fn built_in(self) -> BuiltInScorer {
        match self {
            Self::TfIdf => BuiltInScorer::TfIdf,
            Self::TfIdfDocNorm => BuiltInScorer::TfIdfDocNorm,
            Self::Bm25 => BuiltInScorer::Bm25,
            Self::Bm25Std => BuiltInScorer::Bm25Std,
            Self::DocScore => BuiltInScorer::DocScore,
        }
    }
}

/// Upper bound on the score `scorer` gives any posting of a term, from the formula alone, or
/// `None` when `scorer` cannot be bounded.
///
/// `idf` is the IDF `scorer` reads, `weight` the weight of the term's results and
/// `max_doc_score` at least every document's score. Each per-document input takes the value
/// that maximizes the formula:
///
/// - `BM25STD`: `S · w · idf · (k1 + 1)`, since `f / (f + k)` stays below 1 for every
///   `k ≥ k1 · (1 − b) > 0`.
/// - Legacy `BM25`: `S · w · idf`, since its `k` depends only on the average document length.
/// - `DOCSCORE`: `S`.
/// - `TFIDF` and `TFIDF.DOCNORM`: `S · w · idf` under [`FreqVsNorms::AtMost`], else
///   [`f64::INFINITY`], since nothing bounds `freq / norm`.
///
/// A NaN result, from an unknown score times a weight or IDF of 0, is [`f64::INFINITY`].
pub fn list_bound(
    scorer: BuiltInScorer,
    idf: f64,
    weight: f64,
    max_doc_score: f64,
    freq_vs_norms: FreqVsNorms,
) -> Option<f64> {
    let score = max_doc_score;
    let bound = match Scorer::new(scorer)? {
        Scorer::Bm25Std => score * (weight * idf * f64::from(BM25STD_K1 + 1.0)),
        Scorer::TfIdf | Scorer::TfIdfDocNorm if freq_vs_norms == FreqVsNorms::Unrelated => {
            f64::INFINITY
        }
        Scorer::TfIdf | Scorer::TfIdfDocNorm | Scorer::Bm25 => score * (weight * idf),
        Scorer::DocScore => score,
    };
    Some(if bound.is_nan() { f64::INFINITY } else { bound })
}

/// The inputs of a [`TermBound::bound`]: an upper bound on the frequency and the document
/// score, and lower bounds on `maxTermFreq` and the document length, over the postings
/// bounded. Each is the value the scorer reads, saturation included.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Extremes {
    /// At least the frequency of every posting.
    pub max_freq: u32,
    /// At most the `maxTermFreq` of every posting's document.
    pub min_max_term_freq: u32,
    /// At most the length of every posting's document.
    pub min_doc_len: u32,
    /// At least the score of every posting's document.
    pub max_score: f32,
}

/// Computes upper bounds on the score one query's scorer gives a term's postings.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TermBound {
    scorer: Scorer,
    idf: f64,
    weight: f64,
    avg_doc_len: f64,
    /// Legacy `BM25`'s `k`, which depends only on the query's average document length.
    bm25_k: f64,
    freq_vs_norms: FreqVsNorms,
}

impl TermBound {
    /// The bound computer for a term read under `scorer`, with the term's `idf` and `weight`
    /// and the index's `avg_doc_len`, as the scorer reads them. `None` when `scorer` cannot be
    /// bounded, or when a negative input would make the formulas decrease where they are
    /// assumed to grow.
    pub fn new(
        scorer: BuiltInScorer,
        idf: f64,
        weight: f64,
        avg_doc_len: f64,
        freq_vs_norms: FreqVsNorms,
    ) -> Option<Self> {
        let scorer = Scorer::new(scorer)?;
        let usable = |value: f64| value >= 0.0;
        (usable(idf) && usable(weight) && usable(avg_doc_len)).then(|| Self {
            scorer,
            idf,
            weight,
            avg_doc_len,
            bm25_k: f64::from(BM25_K1)
                * (f64::from(1.0f32 - BM25_B) + f64::from(BM25_B) * avg_doc_len),
            freq_vs_norms,
        })
    }

    /// The scorer this computer bounds.
    pub const fn scorer(&self) -> BuiltInScorer {
        self.scorer.built_in()
    }

    /// How the reader's frequencies relate to the norms, as [`new`](Self::new) was told.
    pub const fn freq_vs_norms(&self) -> FreqVsNorms {
        self.freq_vs_norms
    }

    /// [`freq_cap`] under this computer's scorer.
    pub const fn freq_cap(&self) -> u32 {
        freq_cap(Some(self.scorer.built_in()))
    }

    /// [`list_bound`] for this computer's term, with `max_doc_score` at least every
    /// document's score.
    pub fn list_bound(&self, max_doc_score: f64) -> f64 {
        list_bound(
            self.scorer.built_in(),
            self.idf,
            self.weight,
            max_doc_score,
            self.freq_vs_norms,
        )
        .expect("a computer is only built for a bounded scorer")
    }

    /// Upper bound on the score of every posting whose inputs lie within `e`.
    ///
    /// A NaN result is [`f64::INFINITY`]: the scorer computes NaN as well, and NaN never
    /// reaches a threshold, but an unknown bound must still be kept.
    pub fn bound(&self, e: Extremes) -> f64 {
        // A negative score is stored as 0, and scores of 0 give 0.
        let score = f64::from(e.max_score.max(0.0));
        let freq = f64::from(e.max_freq);
        let bound = match self.scorer {
            Scorer::TfIdf => self.tfidf(score, e.max_freq, e.min_max_term_freq),
            Scorer::TfIdfDocNorm => self.tfidf(score, e.max_freq, e.min_doc_len),
            Scorer::Bm25 => score * (self.weight * self.idf * freq / (freq + self.bm25_k)),
            Scorer::Bm25Std => {
                let len_ratio = f64::from(BM25STD_B * e.min_doc_len as f32) / self.avg_doc_len;
                let k = f64::from(BM25STD_K1) * (f64::from(1.0f32 - BM25STD_B) + len_ratio);
                score * (self.weight * self.idf * freq * f64::from(BM25STD_K1 + 1.0) / (freq + k))
            }
            Scorer::DocScore => score,
        };
        if bound.is_nan() { f64::INFINITY } else { bound }
    }

    /// `score · weight · freq · idf / norm`, as `tfIdfInternal` computes it.
    ///
    /// Under [`FreqVsNorms::AtMost`], `freq / norm` is capped at 1 when `max_freq` exceeds
    /// `min_norm`: the scorer sees the frequency and the norm saturated at [`MAX_NORM`], and a
    /// document's norm is at least the frequency of any of its terms. Under
    /// [`FreqVsNorms::Unrelated`] the ratio of the extremes is the bound.
    fn tfidf(&self, score: f64, max_freq: u32, min_norm: u32) -> f64 {
        let max_freq = match self.freq_vs_norms {
            FreqVsNorms::AtMost => max_freq.min(MAX_NORM),
            FreqVsNorms::Unrelated => max_freq,
        };
        if max_freq == 0 {
            return 0.0;
        }
        if max_freq <= min_norm || self.freq_vs_norms == FreqVsNorms::Unrelated {
            score * (self.weight * f64::from(max_freq) * self.idf) / f64::from(min_norm)
        } else {
            score * (self.weight * self.idf)
        }
    }
}

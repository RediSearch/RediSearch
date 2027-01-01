/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Types and the drop rule shared by the score-bound hooks of readers
//! ([`IndexReader`](crate::IndexReader)) and of the query iterators built on them
//! (`rqe_iterators::RQEIterator`, which re-exports this module as its own `score_bound`).

use rqe_core::DocId;

/// A bound on the score of every document an iterator or reader can yield from its current
/// position up to and including [`last_doc_id`](Self::last_doc_id).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BlockBound {
    /// Last document id the bound covers.
    pub last_doc_id: DocId,
    /// Upper bound on the score of each covered document.
    pub max_score: f64,
}

impl BlockBound {
    /// Whether the block reaches `doc_id`, for a caller that stands at or before `doc_id`. A
    /// block that does not bounds nothing at `doc_id`: the iterator's next block is unknown.
    #[inline(always)]
    pub const fn covers(&self, doc_id: DocId) -> bool {
        doc_id <= self.last_doc_id
    }
}

/// A score that a candidate must reach to enter the results, as handed to a thresholded read.
///
/// Always positive, so a value of this type always applies: a caller with no threshold, or with
/// one that could not drop anything, does a plain read instead.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct MinCompetitiveScore(f64);

impl MinCompetitiveScore {
    /// The threshold `value`, or `None` when it is not positive (NaN included).
    ///
    /// Leaves only report bounds under scorers that never score below 0, so a threshold that is
    /// not positive could not drop anything.
    #[inline(always)]
    pub fn new(value: f64) -> Option<Self> {
        (value > 0.0).then_some(Self(value))
    }

    /// The threshold as a plain score.
    #[inline(always)]
    pub const fn get(self) -> f64 {
        self.0
    }
}

/// Whether a document, or a window of them, whose score is at most `bound` cannot reach
/// `min_competitive_score`.
///
/// A plain strict comparison, with no margin: a bound equal to the threshold is kept, so a
/// document tying the heap minimum still reaches the sorter's tie-break. A bound computed
/// separately from the scorer can still round a few ULPs below the score: scores that close count
/// as equal, and such a document may be skipped.
#[inline(always)]
pub fn can_drop(bound: f64, min_competitive_score: MinCompetitiveScore) -> bool {
    bound < min_competitive_score.0
}

/// How a reader over term postings bounds the scores of each storage block from the block's
/// [`BlockStats`](crate::BlockStats), under the query's scorer.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TermBlockScoring {
    /// The bound of a set of postings of the query's term, from their extremes.
    bound: term_score_bound::TermBound,
    /// The bound of every posting of the list: of the scores of every document.
    list_bound: f64,
    /// The highest score raised in place on a document since the reader was built from; see
    /// [`BlockStats::extremes`](crate::BlockStats::extremes).
    raised_score: f32,
}

impl TermBlockScoring {
    /// Bound blocks with `bound`, and no block above `list_bound`, the bound of every posting
    /// of the list. `raised_score` is at least every score raised in place on a document, read
    /// under the lock the reader is built under.
    pub const fn new(
        bound: term_score_bound::TermBound,
        list_bound: f64,
        raised_score: f32,
    ) -> Self {
        Self {
            bound,
            list_bound,
            raised_score,
        }
    }

    /// The bound of every posting of the list.
    pub const fn list_bound(&self) -> f64 {
        self.list_bound
    }

    /// The bound of every posting of a block with `stats`: no more than the list bound, which
    /// also bounds a block whose stats are unknown.
    #[inline]
    pub fn block_bound(&self, stats: &crate::BlockStats) -> f64 {
        self.block_scores(stats).bound
    }

    /// What bounds the postings of a block with `stats`: the block's extremes, and the
    /// [bound](Self::block_bound) they give every one of its postings.
    #[inline]
    pub fn block_scores(&self, stats: &crate::BlockStats) -> BlockScores {
        let extremes = stats.extremes(self.raised_score);
        BlockScores {
            extremes,
            bound: self.bound.bound(extremes).min(self.list_bound),
        }
    }

    /// The bound of a posting with frequency `freq` in a block whose postings `block` bounds:
    /// the block's extremes with the posting's own frequency in place of the block's highest,
    /// and no more than the block's bound.
    ///
    /// A document's length and `maxTermFreq` are both at least the frequency of any of its
    /// terms, saturated alike at [`MAX_NORM`](term_score_bound::MAX_NORM), so the posting's
    /// frequency also raises the block's lower bounds on both.
    #[inline]
    pub fn posting_bound(&self, block: &BlockScores, freq: u32) -> f64 {
        let norm = freq.min(term_score_bound::MAX_NORM);
        let extremes = term_score_bound::Extremes {
            max_freq: freq,
            min_max_term_freq: block.extremes.min_max_term_freq.max(norm),
            min_doc_len: block.extremes.min_doc_len.max(norm),
            max_score: block.extremes.max_score,
        };
        self.bound.bound(extremes).min(block.bound)
    }
}

/// What bounds the postings of one block under a [`TermBlockScoring`], computed once for the
/// block by [`TermBlockScoring::block_scores`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BlockScores {
    /// The extremes of the block's postings.
    extremes: term_score_bound::Extremes,
    /// The bound of every posting of the block.
    bound: f64,
}

impl BlockScores {
    /// The bound of every posting of the block.
    pub const fn bound(&self) -> f64 {
        self.bound
    }
}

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

/// Relative slack [`can_drop`] grants a bound before dropping by it.
///
/// A bound is computed apart from the scorer and can round a few ULPs below the score: a
/// composite sums its children's bounds, each already divided by the document's norm, while a
/// summing scorer divides the sum once. The error of such a sum grows with its number of
/// children, so the margin covers a few thousand of them, plus the factors on either side.
const ROUNDING_MARGIN: f64 = 4096.0 * f64::EPSILON;

/// Whether a document, or a window of them, whose score is at most `bound` cannot reach
/// `min_competitive_score`.
///
/// A bound within [`ROUNDING_MARGIN`] below the threshold is kept, and so is one equal to it:
/// a document tying the heap minimum still reaches the sorter's tie-break, whatever the
/// rounding of its bound.
#[expect(rustdoc::private_intra_doc_links)]
#[inline(always)]
pub fn can_drop(bound: f64, min_competitive_score: MinCompetitiveScore) -> bool {
    bound * (1.0 + ROUNDING_MARGIN) < min_competitive_score.0
}

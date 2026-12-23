/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Types and the drop rule shared by the score-bound hooks of [`RQEIterator`].
//!
//! Defined in [`inverted_index::score_bound`], so that readers apply the same drop rule as the
//! iterators built on them.

#[cfg(doc)]
use crate::RQEIterator;

pub use inverted_index::score_bound::{BlockBound, MinCompetitiveScore, can_drop};
use query_types::scorers::BuiltInScorer;

/// Steps of a [`read_with_threshold`](RQEIterator::read_with_threshold) between two looks at
/// the query's deadline. A step moves a child or passes over a block, which costs far more than
/// the clock read.
pub const THRESHOLDED_READ_TIMEOUT_GRANULARITY: u32 = 100;

/// How a composite combines its children's bounds into its own, which follows how the query's
/// scorer combines their scores (`ext/default.c`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BoundComposition {
    /// The scorer sums the children's scores and scales the sum by the node's weight
    /// (`TFIDF`, `TFIDF.DOCNORM`, `BM25`, `BM25STD`), so the bound is the weight times the sum
    /// of the children's bounds.
    WeightedSum,
    /// The scorer gives every document its own score, whatever the query tree (`DOCSCORE`), so
    /// each child that matches a document already bounds its score: an intersection takes the
    /// smallest of its children's bounds, and a union the largest, since which of its children
    /// match a document it has not reached yet is unknown.
    DocumentScore,
    /// The sum of the children's bounds times the weight, but at least the sum: valid for every
    /// scorer above, for a composite built without knowing the query's.
    #[default]
    Conservative,
}

impl BoundComposition {
    /// The composition matching `scorer`, the built-in scorer ranking the query, or
    /// [`Self::Conservative`] for a custom one or one leaves do not bound.
    pub const fn for_scorer(scorer: Option<BuiltInScorer>) -> Self {
        match scorer {
            Some(
                BuiltInScorer::TfIdf
                | BuiltInScorer::TfIdfDocNorm
                | BuiltInScorer::Bm25
                | BuiltInScorer::Bm25Std,
            ) => Self::WeightedSum,
            Some(BuiltInScorer::DocScore) => Self::DocumentScore,
            _ => Self::Conservative,
        }
    }
}

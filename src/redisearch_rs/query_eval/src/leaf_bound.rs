/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The score bounds leaves report: through [`ConstantBound`], on disk and in-memory indexes
//! alike, or per storage block for in-memory terms ([`with_term_bound`]).
//!
//! Each holds for every document its leaf yields, from the query's scorer and the index's
//! maximum document score. An index reports them only when it was created with
//! `SCORE_SKIPPING YES` ([`ffi::IndexFlags_Index_ScoreSkipping`]): skipping a candidate also
//! leaves it out of the query's total.

use std::ptr::NonNull;

use inverted_index::{IndexReader as _, score_bound::TermBlockScoring};
use query_term::RSQueryTerm;
use rqe_iterators::{
    ConstantBound, FieldExpirationChecker, TypeErasedRQEIterator,
    c2rust::CRQEIterator,
    inverted_index::{Term, TermIndexReader},
};
use search_disk::SearchDiskHandle;

use crate::{
    Config, EvalResult, QueryEvalContext,
    constant_leaf_bound::{ConstantLeaf, constant_leaf_bound, term_list_bound},
    effective_scorer,
    scorers::BuiltInScorer,
};

/// The bound every document of `leaf` gets under the query's scorer, or `None` when the index
/// reports no score bounds or the scorer has none for the leaf.
///
/// Read once per leaf, when it is built: the index's maximum document score only grows, so the
/// value stays valid for as long as the query reads under the lock it was built under. An
/// in-memory query that releases the lock checks that it did not grow, and otherwise stops
/// skipping, in its index result processor.
pub(crate) fn constant_bound_for(
    ctx: &QueryEvalContext,
    config: Config,
    leaf: ConstantLeaf,
) -> Option<f64> {
    leaf_bound(
        ctx.spec().flags,
        effective_scorer(ctx, config),
        leaf,
        || (max_doc_score(ctx), avg_doc_len(ctx.spec())),
    )
}

/// What bounds the readers of an in-memory tag index, under the query's scorer; `None` when the
/// index reports no score bounds or the scorer is a custom one.
///
/// Read once per tag node, as [`constant_bound_for`] is.
pub(crate) fn in_memory_tag_bound(ctx: &QueryEvalContext, config: Config) -> Option<TagValueBound> {
    if ctx.spec().flags & ffi::IndexFlags_Index_ScoreSkipping == 0 {
        return None;
    }
    Some(TagValueBound {
        scorer: effective_scorer(ctx, config)?,
        max_doc_score: ctx.spec().docs.maxDocScore,
        total_docs: ctx.spec().stats.scoring.numDocuments,
    })
}

/// The bound of each reader of an in-memory tag index. Unlike a disk one, whose hits have
/// frequency 0 and add nothing to a summing scorer, an in-memory tag posting scores as a term
/// of frequency 1 with the IDF of its value, so each value is bounded as such a term.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TagValueBound {
    scorer: BuiltInScorer,
    max_doc_score: f64,
    /// The index's document count, which the tag reader's IDFs are computed against.
    total_docs: usize,
}

impl TagValueBound {
    /// The bound of a reader over a value held by `value_docs` documents, whose results carry
    /// `weight`.
    pub(crate) fn bound(self, value_docs: usize, weight: f64) -> Option<f64> {
        // The IDFs the tag reader gives its query term.
        let idf = if self.scorer.uses_bm25_idf() {
            idf::calculate_idf_bm25(self.total_docs, value_docs)
        } else {
            idf::calculate_idf(self.total_docs, value_docs)
        };
        term_list_bound(self.scorer, idf, weight, self.max_doc_score)
    }
}

/// The bound of [`constant_bound_for`], from the index's `flags`, the query's `scorer` (`None` for
/// a custom one) and `stats`, the index's maximum document score and average document length,
/// read only when the index reports score bounds and the scorer is built in.
fn leaf_bound(
    flags: ffi::IndexFlags,
    scorer: Option<BuiltInScorer>,
    leaf: ConstantLeaf,
    stats: impl FnOnce() -> (f64, f64),
) -> Option<f64> {
    if flags & ffi::IndexFlags_Index_ScoreSkipping == 0 {
        return None;
    }
    let scorer = scorer?;
    let (max_doc_score, avg_doc_len) = stats();
    constant_leaf_bound(scorer, leaf, max_doc_score, avg_doc_len)
}

/// `it`, an in-memory term iterator whose results carry `weight`, reporting for each storage
/// block the bound its [`BlockStats`](inverted_index::BlockStats) give under `scorer` (`None`
/// for a custom one), never above the one [`term_list_bound`] gives every document; or `it`
/// unchanged when the index reports no score bounds or there is none.
///
/// An index with several entries per document, such as a JSON array's, gets none: the whole
/// tree's score-bound contract assumes one entry per document and leaf.
///
/// Read once, as [`constant_bound_for`] is. A score raised in place on a document is missing
/// from the stats of the blocks holding its postings, so each block's score is raised to the
/// doc table's highest such score: an in-memory query that releases the lock checks that this
/// did not grow either.
pub(crate) fn with_term_bound<'index>(
    ctx: &QueryEvalContext,
    scorer: Option<BuiltInScorer>,
    mut it: Term<'index, TermIndexReader<'index>, FieldExpirationChecker>,
    weight: f64,
) -> EvalResult<'index> {
    let scoring = it
        .query_term()
        .filter(|_| !it.reader().has_duplicates())
        .and_then(|term| {
            term_block_scoring(ctx.spec().flags, scorer, term, weight, || {
                let docs = &ctx.spec().docs;
                // Exact: the doc table raises it only to scores as documents store them, floats.
                let raised_score = docs.maxRaisedScore as f32;
                (docs.maxDocScore, raised_score, avg_doc_len(ctx.spec()))
            })
        });
    if let Some(scoring) = scoring {
        it.set_block_scoring(scoring);
    }
    TypeErasedRQEIterator::boxed(it)
}

/// The block scoring of [`with_term_bound`], reading `stats`, the index's maximum document
/// score, its highest score raised in place and its average document length, only when the
/// index reports score bounds and the scorer is built in.
fn term_block_scoring(
    flags: ffi::IndexFlags,
    scorer: Option<BuiltInScorer>,
    term: &RSQueryTerm,
    weight: f64,
    stats: impl FnOnce() -> (f64, f32, f64),
) -> Option<TermBlockScoring> {
    if flags & ffi::IndexFlags_Index_ScoreSkipping == 0 {
        return None;
    }
    let scorer = scorer?;
    let idf = scorer_idf(term, scorer);
    let (max_doc_score, raised_score, avg_doc_len) = stats();
    let list_bound = term_list_bound(scorer, idf, weight, max_doc_score)?;
    let bound = term_score_bound::TermBound::new(scorer, idf, weight, avg_doc_len)?;
    Some(TermBlockScoring::new(bound, list_bound, raised_score))
}

/// The IDF of `term` that `scorer` reads.
pub(crate) const fn scorer_idf(term: &RSQueryTerm, scorer: BuiltInScorer) -> f64 {
    if scorer.uses_bm25_idf() {
        term.bm25_idf()
    } else {
        term.idf()
    }
}

/// The index's maximum document score: the disk index keeps it for its own documents, and the
/// in-memory doc table for the rest.
fn max_doc_score(ctx: &QueryEvalContext) -> f64 {
    // SAFETY: `ctx.spec().diskSpec` is either null or a valid disk index spec that stays valid
    // for the query (`QueryEvalContext` invariants 1/2).
    match unsafe { SearchDiskHandle::new(ctx.spec().diskSpec) } {
        Some(disk) => disk.max_doc_score(),
        None => ctx.spec().docs.maxDocScore,
    }
}

/// The average document length the C scorers read, from [`ffi::IndexSpec_GetStats`].
pub(crate) fn avg_doc_len(spec: &ffi::IndexSpec) -> f64 {
    let mut stats = ffi::RSIndexStats {
        numDocs: 0,
        numTerms: 0,
        avgDocLen: 0.0,
    };
    // SAFETY: `spec` is a live spec, read-locked for the query, and `IndexSpec_GetStats` only
    // reads it and writes `stats`.
    unsafe { ffi::IndexSpec_GetStats(std::ptr::from_ref(spec).cast_mut(), &mut stats) };
    stats.avgDocLen
}

/// `leaf`, reporting `max_score` for every document when it is `Some`.
pub(crate) fn with_constant_bound<'index>(
    leaf: EvalResult<'index>,
    max_score: Option<f64>,
) -> EvalResult<'index> {
    match max_score {
        Some(max_score) => TypeErasedRQEIterator::boxed(ConstantBound::new(leaf, max_score)),
        None => leaf,
    }
}

/// [`with_constant_bound`] for a leaf a C constructor built, lowered back to the C ABI.
///
/// # Safety
///
/// `leaf` must be an owning query iterator with all the callbacks [`CRQEIterator::new`]
/// requires.
pub(crate) unsafe fn with_constant_bound_c(
    leaf: NonNull<ffi::QueryIterator>,
    max_score: Option<f64>,
) -> NonNull<ffi::QueryIterator> {
    let Some(max_score) = max_score else {
        return leaf;
    };
    // SAFETY: guaranteed by the caller.
    let leaf = unsafe { CRQEIterator::new(leaf) };
    // With the callback that profiles what it wraps: the leaf may be a union of ranges.
    rqe_iterators::constant_bound::boxed_new(ConstantBound::new(leaf, max_score))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SKIPPING: ffi::IndexFlags = ffi::IndexFlags_Index_ScoreSkipping;

    fn unread() -> (f64, f64) {
        panic!("the stats are only read for an index that keeps score bounds and a built-in scorer")
    }

    fn unread_term_stats() -> (f64, f32, f64) {
        panic!("the stats are only read for an index that keeps score bounds and a built-in scorer")
    }

    fn term() -> Box<RSQueryTerm> {
        let mut term = RSQueryTerm::new("t", 1, 0);
        term.set_idf(2.0);
        term.set_bm25_idf(3.0);
        term
    }

    #[test]
    fn a_leaf_has_no_bound_on_an_index_without_score_skipping() {
        let flags = !SKIPPING;
        assert_eq!(
            leaf_bound(flags, Some(BuiltInScorer::TfIdf), ConstantLeaf::Tag, unread),
            None
        );
    }

    #[test]
    fn a_leaf_has_no_bound_under_a_custom_scorer() {
        assert_eq!(
            leaf_bound(SKIPPING, None, ConstantLeaf::Numeric, unread),
            None
        );
    }

    #[test]
    fn a_leaf_has_no_bound_while_the_maximum_document_score_is_unknown() {
        let stats = || (f64::INFINITY, 4.0);
        assert_eq!(
            leaf_bound(
                SKIPPING,
                Some(BuiltInScorer::DocScore),
                ConstantLeaf::Tag,
                stats
            ),
            None
        );
    }

    #[test]
    fn a_leaf_gets_the_constant_bound_of_its_shape() {
        for scorer in [
            BuiltInScorer::TfIdf,
            BuiltInScorer::Bm25Std,
            BuiltInScorer::DocScore,
        ] {
            for leaf in [ConstantLeaf::Tag, ConstantLeaf::Numeric] {
                assert_eq!(
                    leaf_bound(SKIPPING, Some(scorer), leaf, || (2.5, 4.0)),
                    constant_leaf_bound(scorer, leaf, 2.5, 4.0),
                    "{scorer:?} {leaf:?}",
                );
            }
        }
    }

    #[test]
    fn a_term_has_no_bound_on_an_index_without_score_skipping_or_under_a_custom_scorer() {
        assert_eq!(
            term_block_scoring(
                !SKIPPING,
                Some(BuiltInScorer::Bm25Std),
                &term(),
                1.0,
                unread_term_stats
            ),
            None
        );
        assert_eq!(
            term_block_scoring(SKIPPING, None, &term(), 1.0, unread_term_stats),
            None
        );
    }

    #[test]
    fn a_term_is_bounded_with_the_idf_its_scorer_reads() {
        for (scorer, idf) in [(BuiltInScorer::Bm25Std, 3.0), (BuiltInScorer::Bm25, 2.0)] {
            let scoring =
                term_block_scoring(SKIPPING, Some(scorer), &term(), 0.5, || (2.5, 0.0, 4.0))
                    .expect("a built-in scorer bounds a term");
            assert_eq!(
                Some(scoring.list_bound()),
                term_list_bound(scorer, idf, 0.5, 2.5),
                "{scorer:?}",
            );
            let bound = term_score_bound::TermBound::new(scorer, idf, 0.5, 4.0)
                .expect("the inputs are usable");
            assert_eq!(
                scoring,
                TermBlockScoring::new(bound, scoring.list_bound(), 0.0),
                "{scorer:?}"
            );
        }
    }

    #[test]
    fn a_block_is_bounded_with_the_highest_score_raised_in_place() {
        let raised = term_block_scoring(
            SKIPPING,
            Some(BuiltInScorer::DocScore),
            &term(),
            1.0,
            || (8.0, 5.0, 4.0),
        )
        .expect("DOCSCORE bounds a term");
        let stats = inverted_index::BlockStats {
            max_freq: 1,
            min_doc_len: 1,
            min_max_term_freq: 1,
            max_doc_score: 2.0,
        };
        assert_eq!(raised.block_bound(&stats), 5.0);
        // Never above the bound of the whole list.
        assert_eq!(
            raised.block_bound(&inverted_index::BlockStats::UNKNOWN),
            8.0
        );
    }

    #[test]
    fn bm25std_scorers_read_the_bm25_idf() {
        for scorer in [
            BuiltInScorer::Bm25Std,
            BuiltInScorer::Bm25StdTanh,
            BuiltInScorer::Bm25StdNorm,
        ] {
            assert_eq!(scorer_idf(&term(), scorer), 3.0, "{scorer:?}");
        }
    }

    #[test]
    fn other_scorers_read_the_tfidf_idf() {
        for scorer in [
            BuiltInScorer::TfIdf,
            BuiltInScorer::TfIdfDocNorm,
            BuiltInScorer::Bm25,
            BuiltInScorer::DocScore,
        ] {
            assert_eq!(scorer_idf(&term(), scorer), 2.0, "{scorer:?}");
        }
    }
}

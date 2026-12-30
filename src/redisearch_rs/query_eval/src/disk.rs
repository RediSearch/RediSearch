/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Shared machinery for node types that read from a search-on-disk index.

use std::ptr::NonNull;

use query_error::QueryErrorCode;
use query_term::RSQueryTerm;
use rqe_core::FieldMask;
use rqe_iterators::{
    ConstantBound, TermScoringContext, TypeErasedRQEIterator, c2rust::CRQEIterator,
    interop::RQEIteratorWrapper,
};
use search_disk::SearchDiskHandle;

use crate::{
    Config, EvalResult, QueryEvalContext,
    constant_leaf_bound::{ConstantLeaf, constant_leaf_bound},
    effective_scorer,
    scorers::BuiltInScorer,
};

/// Build a search-on-disk reader for a single term, resolving the query's disk
/// view and turning a failure into a query error.
///
/// `disk` must wrap the spec's own disk index. `term` must already carry its
/// scoring metadata: the document count its IDF is derived from is looked up
/// differently per caller, so computing it stays with the caller. `num_docs` is
/// that count; the iterator reports it as its estimate.
/// `needs_offsets` selects the offset-carrying iterator variant. `scorer` is
/// the query's built-in scorer, passed on in the iterator's
/// [`TermScoringContext`] whether or not the index has score skipping on, so
/// both read the same frequency; without skipping the context carries only the
/// scorer and `weight`.
///
/// Returns `None` — after recording a
/// [`DiskIteratorCreation`](QueryErrorCode::DiskIteratorCreation) error, so the
/// query aborts rather than silently reading fewer results — when the iterator
/// cannot be built.
#[expect(clippy::too_many_arguments)]
pub(crate) fn new_term_iterator<'index>(
    ctx: &'index mut QueryEvalContext,
    disk: SearchDiskHandle,
    term: Box<RSQueryTerm>,
    field_mask: FieldMask,
    weight: f64,
    num_docs: usize,
    needs_offsets: bool,
    scorer: Option<BuiltInScorer>,
) -> Option<crate::EvalResult<'index>> {
    let view = NonNull::new(ctx.sctx().diskQueryView)
        .expect("query.sctx.diskQueryView is null for a disk-backed query");
    let scoring = if ctx.spec().flags & ffi::IndexFlags_Index_DiskScoreSkipping != 0 {
        scoring_context(&term, scorer, weight, avg_doc_len(ctx.spec()))
    } else {
        TermScoringContext::without_bounds(scorer, weight)
    };
    // SAFETY: `disk` wraps the spec's disk index, valid for `'index`
    // (`QueryEvalContext` invariants 1/2), and single-threaded query evaluation
    // gives us the only live reference to it; the enterprise iterators are
    // registered whenever a disk index is in use; `view` is the disk
    // view taken at query start.
    match unsafe {
        disk.new_term_iterator(term, field_mask, scoring, num_docs, needs_offsets, view)
    } {
        Ok(it) => Some(it),
        Err(err) => {
            ctx.status()
                .set_error(QueryErrorCode::DiskIteratorCreation, &err.to_string());
            None
        }
    }
}

/// The bound every document of a disk `leaf` gets under the query's scorer, or `None` when
/// the index keeps no score bounds or the scorer has none for the leaf.
///
/// Read once per leaf, when it is built: the index's maximum document score only grows, so
/// the value stays valid for the whole query.
pub(crate) fn constant_bound_for(
    ctx: &QueryEvalContext,
    config: Config,
    disk: &SearchDiskHandle,
    leaf: ConstantLeaf,
) -> Option<f64> {
    leaf_bound(
        ctx.spec().flags,
        effective_scorer(ctx, config),
        leaf,
        || (disk.max_doc_score(), avg_doc_len(ctx.spec())),
    )
}

/// The bound of [`constant_bound_for`], from the index's `flags`, the query's `scorer` (`None` for
/// a custom one) and `stats`, the index's maximum document score and average document length,
/// read only when the index keeps score bounds and the scorer is built in.
fn leaf_bound(
    flags: ffi::IndexFlags,
    scorer: Option<BuiltInScorer>,
    leaf: ConstantLeaf,
    stats: impl FnOnce() -> (f64, f64),
) -> Option<f64> {
    if flags & ffi::IndexFlags_Index_DiskScoreSkipping == 0 {
        return None;
    }
    let scorer = scorer?;
    let (max_doc_score, avg_doc_len) = stats();
    constant_leaf_bound(scorer, leaf, max_doc_score, avg_doc_len)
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
    let leaf: EvalResult<'_> = TypeErasedRQEIterator::boxed(unsafe { CRQEIterator::new(leaf) });
    // Lowered as a boxed trait object, the shape every disk leaf already has on the C side.
    RQEIteratorWrapper::boxed_new(with_constant_bound(leaf, Some(max_score)))
}

/// The scoring inputs of a term iterator: the IDF `scorer` reads, the node's weight and the
/// index's average document length.
fn scoring_context(
    term: &RSQueryTerm,
    scorer: Option<BuiltInScorer>,
    weight: f64,
    avg_doc_len: f64,
) -> TermScoringContext {
    let idf = if scorer.is_some_and(BuiltInScorer::uses_bm25_idf) {
        term.bm25_idf()
    } else {
        term.idf()
    };
    TermScoringContext {
        scorer,
        idf,
        weight,
        avg_doc_len,
    }
}

/// The average document length the C scorers read, from [`ffi::IndexSpec_GetStats`].
fn avg_doc_len(spec: &ffi::IndexSpec) -> f64 {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn term() -> Box<RSQueryTerm> {
        let mut term = RSQueryTerm::new("t", 1, 0);
        term.set_idf(2.0);
        term.set_bm25_idf(3.0);
        term
    }

    #[test]
    fn bm25std_scorers_read_the_bm25_idf() {
        for scorer in [
            BuiltInScorer::Bm25Std,
            BuiltInScorer::Bm25StdTanh,
            BuiltInScorer::Bm25StdNorm,
        ] {
            let context = scoring_context(&term(), Some(scorer), 1.0, 1.0);
            assert_eq!(context.idf, 3.0, "{scorer:?}");
        }
    }

    #[test]
    fn other_scorers_read_the_tfidf_idf() {
        for scorer in [
            None,
            Some(BuiltInScorer::TfIdf),
            Some(BuiltInScorer::TfIdfDocNorm),
            Some(BuiltInScorer::Bm25),
            Some(BuiltInScorer::DocScore),
        ] {
            let context = scoring_context(&term(), scorer, 1.0, 1.0);
            assert_eq!(context.idf, 2.0, "{scorer:?}");
        }
    }

    const SKIPPING: ffi::IndexFlags = ffi::IndexFlags_Index_DiskScoreSkipping;

    fn unread() -> (f64, f64) {
        panic!("the stats are only read for an index that keeps score bounds and a built-in scorer")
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
    fn context_carries_the_scorer_weight_and_average_length() {
        let context = scoring_context(&term(), Some(BuiltInScorer::TfIdf), 0.5, 2.5);
        assert_eq!(context.scorer, Some(BuiltInScorer::TfIdf));
        assert_eq!(context.weight, 0.5);
        assert_eq!(context.avg_doc_len, 2.5);
    }
}

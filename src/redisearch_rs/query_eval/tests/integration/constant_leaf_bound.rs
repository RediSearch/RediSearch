/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`constant_leaf_bound`] is at least what `ext/default.c` gives a document for the results of
//! a disk tag or numeric leaf.

use std::sync::{Mutex, MutexGuard, PoisonError};

use proptest::prelude::*;
use query_eval::{
    constant_leaf_bound::{ConstantLeaf, constant_leaf_bound},
    scorers::BuiltInScorer,
};

const BOUNDED: [BuiltInScorer; 5] = [
    BuiltInScorer::TfIdf,
    BuiltInScorer::TfIdfDocNorm,
    BuiltInScorer::Bm25,
    BuiltInScorer::Bm25Std,
    BuiltInScorer::DocScore,
];

/// Scores outside [0, 1] included: `SCORE_FIELD` values are not range-checked.
const SCORES: [f32; 9] = [-2.0, -0.5, 0.0, 1e-4, 0.25, 0.5, 1.0, 2.5, 17.0];
/// `maxTermFreq` and `docLen` values, the scorers' norms.
const NORMS: [u32; 5] = [0, 1, 2, 7, 1000];
const AVG_DOC_LENS: [f64; 5] = [0.0, 0.5, 1.0, 4.0, 123.4];
/// The query weight a tag result carries.
const TAG_WEIGHTS: [f64; 4] = [0.0, 0.5, 1.0, 3.0];

/// A result as a disk leaf yields it.
#[derive(Debug, Clone, Copy)]
struct LeafResult {
    is_virtual: bool,
    freq: u32,
    weight: f64,
}

#[derive(Debug, Clone, Copy)]
struct Doc {
    score: f32,
    max_term_freq: u32,
    doc_len: u32,
}

/// The score `ext/default.c` gives `doc` when `r` is the whole result, with slop 1 and no
/// minimum score (both only lower it). Each arm transcribes the scorer's branch for a result
/// that is neither a term nor an aggregate.
fn reference_score(scorer: BuiltInScorer, r: LeafResult, doc: Doc, avg_doc_len: f64) -> f64 {
    let score = f64::from(doc.score);
    let f = f64::from(r.freq);
    match scorer {
        BuiltInScorer::TfIdf | BuiltInScorer::TfIdfDocNorm => {
            let norm = if scorer == BuiltInScorer::TfIdf {
                doc.max_term_freq
            } else {
                doc.doc_len
            };
            if doc.score == 0.0 || norm == 0 {
                return 0.0;
            }
            score * (r.weight * f) / f64::from(norm)
        }
        BuiltInScorer::Bm25 => {
            let (b, k1) = (0.5f32, 1.2f32);
            let ret = if r.freq != 0 {
                r.weight * f
                    / (f + f64::from(k1) * (f64::from(1.0f32 - b) + f64::from(b) * avg_doc_len))
            } else {
                0.0
            };
            score * ret
        }
        BuiltInScorer::Bm25Std => {
            if r.is_virtual && r.freq != 0 && r.weight != 0.0 {
                unreachable!(
                    "no disk leaf bounded here yields a virtual result of non-zero frequency"
                )
            }
            0.0
        }
        BuiltInScorer::DocScore => score,
        _ => unreachable!("not a bounded scorer"),
    }
}

fn docs() -> impl Iterator<Item = Doc> {
    SCORES.into_iter().flat_map(|score| {
        NORMS.into_iter().flat_map(move |max_term_freq| {
            NORMS.into_iter().map(move |doc_len| Doc {
                score,
                max_term_freq,
                doc_len,
            })
        })
    })
}

fn results(leaf: ConstantLeaf) -> Vec<LeafResult> {
    match leaf {
        ConstantLeaf::Tag => TAG_WEIGHTS
            .into_iter()
            .map(|weight| LeafResult {
                is_virtual: true,
                freq: 0,
                weight,
            })
            .collect(),
        ConstantLeaf::Numeric => vec![LeafResult {
            is_virtual: false,
            freq: 1,
            weight: 1.0,
        }],
    }
}

#[test]
#[cfg_attr(miri, ignore = "exhaustive over every case: too slow under Miri")]
fn bound_covers_every_document_the_leaf_can_score() {
    let max_doc_score = SCORES.into_iter().fold(f32::MIN, f32::max);
    for scorer in BOUNDED {
        for leaf in [ConstantLeaf::Tag, ConstantLeaf::Numeric] {
            for avg_doc_len in AVG_DOC_LENS {
                let bound =
                    constant_leaf_bound(scorer, leaf, f64::from(max_doc_score), avg_doc_len)
                        .expect("a bounded scorer");
                for r in results(leaf) {
                    for doc in docs() {
                        let score = reference_score(scorer, r, doc, avg_doc_len);
                        assert!(
                            score <= bound,
                            "{scorer:?} {leaf:?} {r:?} {doc:?} avg {avg_doc_len}: {score} > {bound}"
                        );
                    }
                }
            }
        }
    }
}

fn bounded_scorer() -> impl Strategy<Value = BuiltInScorer> {
    proptest::sample::select(BOUNDED.to_vec())
}

fn leaf_result() -> impl Strategy<Value = (ConstantLeaf, LeafResult)> {
    prop_oneof![
        (0.0f64..1e6).prop_map(|weight| (
            ConstantLeaf::Tag,
            LeafResult {
                is_virtual: true,
                freq: 0,
                weight,
            }
        )),
        Just((
            ConstantLeaf::Numeric,
            LeafResult {
                is_virtual: false,
                freq: 1,
                weight: 1.0,
            }
        )),
    ]
}

/// A finite document score, negative ones included, and a maximum at least as large.
pub(crate) fn score_and_max() -> impl Strategy<Value = (f32, f32)> {
    (-1e6f32..1e6, 0.0f32..1e6).prop_map(|(score, headroom)| (score, score.max(0.0) + headroom))
}

proptest! {
    #[test]
    #[cfg_attr(miri, ignore = "proptest calls getcwd, which Miri forbids")]
    fn bound_covers_generated_documents(
        scorer in bounded_scorer(),
        (leaf, r) in leaf_result(),
        (score, max_doc_score) in score_and_max(),
        max_term_freq in any::<u32>(),
        doc_len in any::<u32>(),
        avg_doc_len in 0.0f64..1e9,
    ) {
        let bound = constant_leaf_bound(scorer, leaf, f64::from(max_doc_score), avg_doc_len)
            .expect("a bounded scorer");
        let doc = Doc { score, max_term_freq, doc_len };
        let reference = reference_score(scorer, r, doc, avg_doc_len);
        prop_assert!(reference <= bound, "{reference} > {bound}");
    }
}

/// The largest `maxTermFreq` and `docLen` an `RSDocumentMetadata` holds: both are 24-bit fields.
pub(crate) const MAX_24_BIT: u32 = (1 << 24) - 1;

/// A C scorer from `ext/default.c`.
pub(crate) type ScoringFunction = unsafe extern "C" fn(
    *const ffi::ScoringFunctionArgs,
    *const ffi::RSIndexResult,
    *const ffi::RSDocumentMetadata,
    f64,
) -> f64;

/// The default scorers, registered in the process-wide extension registry for as long as this
/// lives, and freed with it so no registration outlives the test.
pub(crate) struct DefaultScorers(
    #[expect(dead_code, reason = "held for its lock")] MutexGuard<'static, ()>,
);

impl DefaultScorers {
    pub(crate) fn register() -> Self {
        // The registry is a C global: one registration at a time across the test threads.
        static REGISTRY: Mutex<()> = Mutex::new(());
        let guard = REGISTRY.lock().unwrap_or_else(PoisonError::into_inner);
        // SAFETY: the lock above serializes every use of the registry.
        let status = unsafe {
            ffi::Extensions_Init();
            ffi::Extension_Load(c"DEFAULT".as_ptr(), Some(ffi::DefaultExtensionInit))
        };
        assert_eq!(status, 0, "the default scorers register");
        Self(guard)
    }

    /// The scorer `ext/default.c` registers for `scorer`, valid while `self` lives.
    pub(crate) fn get(&self, scorer: BuiltInScorer) -> ScoringFunction {
        let name = std::ffi::CString::new(scorer.name()).unwrap();
        // SAFETY: all-zero is a valid `ScoringFunctionArgs`: null pointers and no callback.
        let mut args: ffi::ScoringFunctionArgs = unsafe { std::mem::zeroed() };
        // SAFETY: `args` is writable, `name` is NUL-terminated, and `self` holds the registry.
        let registered =
            unsafe { ffi::Extensions_GetScoringFunction(&mut args, name.as_ptr()).as_ref() };
        registered.and_then(|ctx| ctx.sf).expect("a default scorer")
    }
}

impl Drop for DefaultScorers {
    fn drop(&mut self) {
        // SAFETY: the registry was initialized in `register`, and the lock is still held.
        unsafe { ffi::Extensions_Free() };
    }
}

/// The score the registered C scorer gives `doc` when `r` is the whole result.
fn c_score(scorer: BuiltInScorer, r: LeafResult, doc: Doc, avg_doc_len: f64) -> f64 {
    extern "C" fn no_slop(_: *const ffi::RSIndexResult) -> std::ffi::c_int {
        1
    }
    let result = if r.is_virtual {
        index_result::RSIndexResult::build_virt()
    } else {
        index_result::RSIndexResult::build_numeric(1.0)
    }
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

/// How far above the bound the registered C scorers may land: they fold their terms in another
/// order than [`constant_leaf_bound`], so the same score can round a few ulps apart.
const C_SCORER_ROUNDING_ULPS: u32 = 4;

/// `x` raised by `ulps` representable steps.
fn plus_ulps(x: f64, ulps: u32) -> f64 {
    (0..ulps).fold(x, |x, _| x.next_up())
}

/// A norm, mostly small: the bounds are reached at a norm of 1.
fn norm() -> impl Strategy<Value = u32> {
    prop_oneof![0u32..=4, 0..=MAX_24_BIT]
}

/// A document score and a maximum at least as large, often equal: the bounds are reached at the
/// maximum.
pub(crate) fn at_or_below_max() -> impl Strategy<Value = (f32, f32)> {
    prop_oneof![
        score_and_max(),
        (0.0f32..1e6).prop_map(|score| (score, score)),
    ]
}

proptest! {
    /// The bound covers the scores of the registered `ext/default.c` scorers, not only of the
    /// transcription in [`reference_score`], up to [`C_SCORER_ROUNDING_ULPS`].
    #[test]
    #[cfg_attr(miri, ignore = "requires C FFI (the default scorers)")]
    fn bound_covers_the_registered_c_scorers(
        scorer in bounded_scorer(),
        (leaf, r) in leaf_result(),
        (score, max_doc_score) in at_or_below_max(),
        max_term_freq in norm(),
        doc_len in norm(),
        avg_doc_len in prop_oneof![Just(0.0), 0.0f64..4.0, 0.0f64..1e9],
    ) {
        let bound = constant_leaf_bound(scorer, leaf, f64::from(max_doc_score), avg_doc_len)
            .expect("a bounded scorer");
        let doc = Doc { score, max_term_freq, doc_len };
        let score = c_score(scorer, r, doc, avg_doc_len);
        prop_assert!(
            score <= plus_ulps(bound, C_SCORER_ROUNDING_ULPS),
            "{scorer:?} {leaf:?} {r:?} {doc:?}: {score} > {bound}"
        );
    }
}

/// The bound is not looser than it needs to be: some document reaches it exactly.
#[test]
fn bound_is_reached() {
    for scorer in BOUNDED {
        for leaf in [ConstantLeaf::Tag, ConstantLeaf::Numeric] {
            let bound = constant_leaf_bound(scorer, leaf, 2.5, 4.0).expect("a bounded scorer");
            let best = results(leaf)
                .into_iter()
                .flat_map(|r| {
                    docs()
                        .filter(|doc| doc.score <= 2.5)
                        .map(move |doc| reference_score(scorer, r, doc, 4.0))
                })
                .fold(0.0, f64::max);
            assert_eq!(best, bound, "{scorer:?} {leaf:?}");
        }
    }
}

#[test]
fn text_scorers_give_tags_nothing() {
    for scorer in [
        BuiltInScorer::TfIdf,
        BuiltInScorer::TfIdfDocNorm,
        BuiltInScorer::Bm25,
        BuiltInScorer::Bm25Std,
    ] {
        assert_eq!(
            constant_leaf_bound(scorer, ConstantLeaf::Tag, 3.0, 4.0),
            Some(0.0)
        );
    }
}

#[test]
fn a_negative_max_doc_score_counts_as_zero() {
    assert_eq!(
        constant_leaf_bound(BuiltInScorer::TfIdf, ConstantLeaf::Numeric, -1.0, 4.0),
        Some(0.0)
    );
    assert_eq!(
        constant_leaf_bound(BuiltInScorer::DocScore, ConstantLeaf::Tag, -1.0, 4.0),
        Some(0.0)
    );
}

#[test]
fn no_bound_without_a_known_max_doc_score_or_a_bounded_scorer() {
    for max_doc_score in [f64::INFINITY, f64::NAN] {
        assert_eq!(
            constant_leaf_bound(
                BuiltInScorer::DocScore,
                ConstantLeaf::Tag,
                max_doc_score,
                4.0
            ),
            None
        );
    }
    for scorer in [
        BuiltInScorer::DisMax,
        BuiltInScorer::Bm25StdTanh,
        BuiltInScorer::Bm25StdNorm,
        BuiltInScorer::Hamming,
        BuiltInScorer::Sparse,
    ] {
        assert_eq!(
            constant_leaf_bound(scorer, ConstantLeaf::Numeric, 1.0, 4.0),
            None
        );
    }
}

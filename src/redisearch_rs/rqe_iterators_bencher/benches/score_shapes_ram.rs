/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Top-K reads of query shapes over real in-memory term indexes, with and without score
//! skipping: the in-memory counterpart of the disk `score_shapes` bench, with its corpora,
//! queries and scoring.
//!
//! Each corpus profile is written to one in-memory [`FieldMaskTrackingIndex`] per term, in the
//! encoding a `TEXT` field uses, and to a real C document table. Each term is read through the
//! [`Term`] iterator the server builds for a `QN_TOKEN` node, bounded as `with_term_bound`
//! bounds it, under the intersections and unions the server builds. Every candidate's
//! metadata is borrowed from the doc table, as the index result processor does, and the
//! candidate is scored as the scorer result processor scores it.
//!
//! Variants, picked with `SHAPES_VARIANT` (both when unset):
//!
//! - `off`: plain reads of unbounded terms, over postings written as an index created with
//!   `SCORE_SKIPPING NO` writes them.
//! - `threshold`: bounded terms read with the sorter's threshold, over postings written as an
//!   index that skips writes them.
//!
//! Before timing, each query checks that its thresholded top K matches the exact one, and
//! prints `shape <corpus>/<query>/<scorer>/top-<k>: N of M candidates` (the documents the
//! thresholded read yielded, of those matching) and how many of its terms have a list bound
//! below the final threshold.

use std::{cmp::Reverse, collections::BinaryHeap, hint::black_box, time::Duration};

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use ffi::{
    IndexFlags_Index_StoreFieldFlags, IndexFlags_Index_StoreFreqs,
    IndexFlags_Index_StoreTermOffsets,
};
use index_result::{RSIndexResult, RSOffsetSlice};
use inverted_index::{DocStats, FieldMaskTrackingIndex, full::Full, score_bound::TermBlockScoring};
use query_eval::constant_leaf_bound::term_list_bound;
use query_term::RSQueryTerm;
use query_types::scorers::BuiltInScorer;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use rqe_core::DocId;
use rqe_iterators::{
    Intersection, NoOpChecker, RQEIterator, TypeErasedRQEIterator,
    config::IteratorsConfig,
    inverted_index::{Term, TermIndexReader},
    score_bound::{BoundComposition, MinCompetitiveScore},
    union_reducer::{NewUnionIterator, new_union_iterator},
};
use rqe_iterators_test_utils::MockContext;
// Linked for the C symbols the doc table and the iterators call.
use rqe_iterators_bencher as _;

/// The terms of the corpus, each with the share of documents it appears in, as in the disk
/// bench. `early` only appears in the first 30% of the documents, and `hot1` and `hot2` reach
/// their highest frequency only in a few runs of documents. The last [`APART_TERMS`] come in two
/// groups whose terms never share a document: `lead` is only in the first 10% of the documents
/// and `rest1` to `rest3` only in the others; `solo` is only in the last 10% and `pop1` to
/// `pop3` only in the others.
const SCORED_TERMS: [(&str, f64); 62] = [
    ("common", 1.0),
    ("mid", 0.3),
    ("rare", 0.03),
    ("weak1", 0.8),
    ("weak2", 0.8),
    ("weak3", 0.8),
    ("weak4", 0.8),
    ("weak5", 0.8),
    ("weak6", 0.8),
    ("weak7", 0.8),
    ("weak8", 0.8),
    ("early", 0.1),
    ("hot1", 0.6),
    ("hot2", 0.6),
    ("sim1", 0.3),
    ("sim2", 0.3),
    ("sim3", 0.3),
    ("sim4", 0.3),
    ("x1", 0.02),
    ("x2", 0.05),
    ("x3", 0.1),
    ("x4", 0.2),
    ("m0", 0.02),
    ("m1", 0.0225),
    ("m2", 0.025),
    ("m3", 0.0275),
    ("m4", 0.03),
    ("m5", 0.0325),
    ("m6", 0.035),
    ("m7", 0.0375),
    ("m8", 0.04),
    ("m9", 0.0425),
    ("m10", 0.045),
    ("m11", 0.0475),
    ("m12", 0.05),
    ("m13", 0.0525),
    ("m14", 0.055),
    ("m15", 0.0575),
    ("m16", 0.06),
    ("m17", 0.0625),
    ("m18", 0.065),
    ("m19", 0.0675),
    ("m20", 0.07),
    ("m21", 0.0725),
    ("m22", 0.075),
    ("m23", 0.0775),
    ("m24", 0.08),
    ("m25", 0.0825),
    ("m26", 0.085),
    ("m27", 0.0875),
    ("m28", 0.09),
    ("m29", 0.0925),
    ("m30", 0.095),
    ("m31", 0.0975),
    ("solo", 0.2),
    ("pop1", 0.5),
    ("pop2", 0.5),
    ("pop3", 0.5),
    ("lead", 0.2),
    ("rest1", 0.5),
    ("rest2", 0.5),
    ("rest3", 0.5),
];

/// How many of the last [`SCORED_TERMS`] are drawn from their own random stream, with
/// frequency 1.
const APART_TERMS: usize = 8;

/// The documents each corpus holds.
const CORPUS_SIZE: u64 = 100_000;

/// One document of the corpus: its scoring fields, and the frequency of each of
/// [`SCORED_TERMS`] it contains, by index.
struct ScoredDoc {
    max_term_freq: u32,
    doc_len: u32,
    score: f32,
    terms: Vec<(usize, u32)>,
}

/// How a corpus spreads term frequencies.
#[derive(Clone, Copy)]
enum FreqSpread {
    /// `1 + trailing_zeros` of a random number below 64, capped at 7: mostly 1, rarely up to 7.
    Geometric,
    /// Every frequency 1.
    AllOne,
    /// Uniform over 1..=12.
    Heavy,
}

/// The frequency of a `hot` term in its hot blocks.
const HOT_FREQ: u32 = 8;

/// How a corpus spreads document lengths.
#[derive(Clone, Copy)]
enum LenSpread {
    /// Uniform over 20..=500.
    Uniform,
    /// Uniform over 200..=260.
    Narrow,
    /// Log-uniform over 10..5000.
    Wide,
}

/// A corpus of [`SCORED_TERMS`]: whether documents carry their own score, and how its
/// frequencies and lengths spread.
#[derive(Clone, Copy)]
struct CorpusProfile {
    name: &'static str,
    /// Every document keeps the default score of 1, as when no one sets one.
    constant_score: bool,
    freq: FreqSpread,
    len: LenSpread,
}

impl CorpusProfile {
    /// One corpus where document scores vary, and the rest with the default score, which most
    /// indexes have, under several frequency and length spreads.
    const ALL: [Self; 6] = [
        Self {
            name: "varied-score",
            constant_score: false,
            freq: FreqSpread::Geometric,
            len: LenSpread::Uniform,
        },
        Self {
            name: "score-1",
            constant_score: true,
            freq: FreqSpread::Geometric,
            len: LenSpread::Uniform,
        },
        Self {
            name: "score-1-freq-1",
            constant_score: true,
            freq: FreqSpread::AllOne,
            len: LenSpread::Uniform,
        },
        Self {
            name: "score-1-heavy-freq",
            constant_score: true,
            freq: FreqSpread::Heavy,
            len: LenSpread::Uniform,
        },
        Self {
            name: "score-1-narrow-len",
            constant_score: true,
            freq: FreqSpread::Geometric,
            len: LenSpread::Narrow,
        },
        Self {
            name: "score-1-wide-len",
            constant_score: true,
            freq: FreqSpread::Geometric,
            len: LenSpread::Wide,
        },
    ];
}

/// The documents of a corpus, drawn as the disk bench draws them.
fn shaped_corpus(size: u64, profile: CorpusProfile) -> Vec<ScoredDoc> {
    let mut rng = StdRng::seed_from_u64(size);
    let mut apart = StdRng::seed_from_u64(!size);
    let shared = SCORED_TERMS.len() - APART_TERMS;
    (0..size)
        .map(|i| {
            let mut terms = Vec::new();
            for (term, (name, share)) in SCORED_TERMS.iter().enumerate().take(shared) {
                if *name == "early" && i >= size * 3 / 10 {
                    continue;
                }
                if rng.random_bool(*share) {
                    let freq = if name.starts_with("hot") {
                        if (i / 2_000) % 25 == 0 { HOT_FREQ } else { 1 }
                    } else {
                        match profile.freq {
                            FreqSpread::Geometric => {
                                1 + rng.random_range(0..64u32).trailing_zeros().min(6)
                            }
                            FreqSpread::AllOne => 1,
                            FreqSpread::Heavy => rng.random_range(1..=12u32),
                        }
                    };
                    terms.push((term, freq));
                }
            }
            for (term, (name, share)) in SCORED_TERMS.iter().enumerate().skip(shared) {
                let in_range = match *name {
                    "lead" => i < size / 10,
                    "solo" => i >= size * 9 / 10,
                    name if name.starts_with("rest") => i >= size / 10,
                    _ => i < size * 9 / 10,
                };
                if in_range && apart.random_bool(*share) {
                    terms.push((term, 1));
                }
            }
            let max_freq = terms.iter().map(|&(_, freq)| freq).max().unwrap_or(1);
            // A document holds at least the tokens of the terms it indexes.
            let term_tokens: u32 = terms.iter().map(|&(_, freq)| freq).sum();
            let doc_len = match profile.len {
                LenSpread::Uniform => rng.random_range(20..=500),
                LenSpread::Narrow => rng.random_range(200..=260),
                LenSpread::Wide => (10.0 * 500f64.powf(rng.random::<f64>())) as u32,
            };
            ScoredDoc {
                max_term_freq: max_freq.max(rng.random_range(1..=8)),
                doc_len: doc_len.max(term_tokens),
                score: {
                    let score = rng.random::<f32>().powi(3);
                    if profile.constant_score { 1.0 } else { score }
                },
                terms,
            }
        })
        .collect()
}

/// The index of `name` in [`SCORED_TERMS`].
fn term_index(name: &str) -> usize {
    SCORED_TERMS
        .iter()
        .position(|(t, _)| *t == name)
        .expect("a query reads terms of the corpus")
}

/// The [`SCORED_TERMS`] indices of the terms `query` reads, in query order.
fn leaf_terms(query: &Query) -> Vec<usize> {
    match query {
        Query::Term(name) => vec![term_index(name)],
        Query::And(children) | Query::Or(children) => {
            children.iter().flat_map(leaf_terms).collect()
        }
    }
}

/// A query over [`SCORED_TERMS`].
#[derive(Clone)]
enum Query {
    Term(&'static str),
    And(Vec<Query>),
    Or(Vec<Query>),
}

/// The query shapes of the disk bench, with the K each is read under.
fn shaped_queries() -> Vec<(&'static str, usize, Query)> {
    use Query::{And, Or, Term};
    const WEAK: [&str; 8] = [
        "weak1", "weak2", "weak3", "weak4", "weak5", "weak6", "weak7", "weak8",
    ];
    let weak = |n: usize| WEAK[..n].iter().map(|w| Term(w)).collect::<Vec<_>>();
    const M: [&str; 32] = [
        "m0", "m1", "m2", "m3", "m4", "m5", "m6", "m7", "m8", "m9", "m10", "m11", "m12", "m13",
        "m14", "m15", "m16", "m17", "m18", "m19", "m20", "m21", "m22", "m23", "m24", "m25", "m26",
        "m27", "m28", "m29", "m30", "m31",
    ];
    vec![
        (
            "or_rare_and_common",
            10,
            Or([vec![Term("rare"), Term("common")], weak(2)].concat()),
        ),
        (
            "or_rare_ends_early",
            10,
            Or([vec![Term("early"), Term("common")], weak(2)].concat()),
        ),
        (
            "and_rare_and_common",
            10,
            And(vec![Term("rare"), Term("common"), Term("weak1")]),
        ),
        (
            "or_four_terms_mixed_idf",
            100,
            Or(vec![Term("x1"), Term("x2"), Term("x3"), Term("x4")]),
        ),
        (
            "or_similar_idf",
            10,
            Or(vec![Term("sim1"), Term("sim2"), Term("sim3"), Term("sim4")]),
        ),
        (
            "or_32_children",
            10,
            Or(M.iter().map(|m| Term(m)).collect()),
        ),
        (
            "or_32_children_low_threshold",
            1_000,
            Or(M.iter().map(|m| Term(m)).collect()),
        ),
        (
            "or_32_children_mixed_idf",
            10,
            Or([
                "common", "weak1", "weak2", "weak3", "weak4", "weak5", "weak6", "weak7", "weak8",
                "hot1", "hot2", "sim1", "sim2", "sim3", "sim4", "mid", "rare", "x1", "x2", "m0",
                "m1", "m2", "m3", "m4", "m5", "m6", "m7", "m8", "m9", "m10", "m11", "m12",
            ]
            .iter()
            .map(|t| Term(t))
            .collect()),
        ),
        (
            "or_one_strong_many_weak",
            10,
            Or([vec![Term("rare")], weak(8)].concat()),
        ),
        (
            "or_rare_first_decides",
            10,
            Or(vec![
                Term("lead"),
                Term("rest1"),
                Term("rest2"),
                Term("rest3"),
            ]),
        ),
        (
            "or_rare_last_decides",
            10,
            Or(vec![Term("solo"), Term("pop1"), Term("pop2"), Term("pop3")]),
        ),
        ("and_hot_blocks", 10, And(vec![Term("hot1"), Term("hot2")])),
        (
            "or_nested_weak_and",
            10,
            Or(vec![Term("rare"), And(weak(2))]),
        ),
    ]
}

unsafe extern "C" {
    /// Not in the `ffi` crate's allowlist; declared from `doc_table.h`.
    fn DocTable_Borrow(t: *const ffi::DocTable, doc_id: DocId) -> *const ffi::RSDocumentMetadata;
}

/// Releases a reference `DocTable_Borrow` or `DocTable_Put` handed out, as the C `DMD_Return`
/// does.
///
/// # Safety
///
/// `dmd` holds a reference the caller owns.
unsafe fn dmd_return(dmd: *const ffi::RSDocumentMetadata) {
    use std::sync::atomic::{AtomicU16, Ordering, fence};
    // SAFETY: `dmd` is live while the caller's reference is.
    let field = unsafe { &raw mut (*dmd.cast_mut()).ref_count };
    // SAFETY: the field is live, aligned, and C updates it only atomically.
    let ref_count = unsafe { AtomicU16::from_ptr(field) };
    if ref_count.fetch_sub(1, Ordering::Release) == 1 {
        fence(Ordering::Acquire);
        // SAFETY: that was the last reference.
        unsafe { ffi::DMD_Free(dmd) };
    }
}

/// The term offsets a posting carries, one byte per occurrence, as positions a word apart are
/// encoded.
const OFFSETS: [u8; 16] = [1; 16];

/// The in-memory postings of [`SCORED_TERMS`] over a corpus, in the encoding of a `TEXT`
/// field, and the doc table a query borrows each candidate's metadata from.
struct RamIndex {
    terms: Vec<FieldMaskTrackingIndex<Full>>,
    doc_table: ffi::DocTable,
    num_docs: u64,
    term_docs: [u64; SCORED_TERMS.len()],
    avg_doc_len: f64,
    /// The highest document score: the index's `maxDocScore`.
    max_doc_score: f64,
    ctx: MockContext,
}

impl RamIndex {
    /// `skipping`: written as an index that skips writes its postings, or as one created with
    /// `SCORE_SKIPPING NO`.
    fn new(docs: &[ScoredDoc], skipping: bool) -> Self {
        let flags = IndexFlags_Index_StoreFreqs
            | IndexFlags_Index_StoreTermOffsets
            | IndexFlags_Index_StoreFieldFlags;
        let mut terms: Vec<_> = SCORED_TERMS
            .iter()
            .map(|_| FieldMaskTrackingIndex::<Full>::new(flags))
            .collect();
        let mut term_docs = [0; SCORED_TERMS.len()];
        // As `DocTable_New` sizes a spec's table, with the default maximum size.
        // SAFETY: no precondition.
        let mut doc_table = unsafe { ffi::NewDocTable(1_000, 1_000_000, false) };
        for (i, doc) in docs.iter().enumerate() {
            let key = format!("doc:{i}");
            // SAFETY: `doc_table` is live and `key` is valid for its length.
            let dmd = unsafe {
                ffi::DocTable_Put(
                    &mut doc_table,
                    key.as_ptr().cast(),
                    key.len(),
                    f64::from(doc.score),
                    0,
                    std::ptr::null(),
                    0,
                    document::DocumentType::Hash,
                )
            };
            let doc_id = i as DocId + 1;
            // SAFETY: `DocTable_Put` returned a live reference, which nothing else uses yet.
            let metadata = unsafe { &mut *dmd };
            assert_eq!(metadata.id, doc_id, "doc ids follow the corpus order");
            metadata.set_maxTermFreq(doc.max_term_freq);
            metadata.set_docLen(doc.doc_len);
            // SAFETY: the reference `DocTable_Put` handed out.
            unsafe { dmd_return(dmd) };
            for &(term, freq) in &doc.terms {
                term_docs[term] += 1;
                let record = RSIndexResult::build_term()
                    .doc_id(doc_id)
                    .field_mask(1)
                    .frequency(freq)
                    .borrowed_record(None, RSOffsetSlice::from_slice(&OFFSETS[..freq as usize]))
                    .build();
                write_posting(&mut terms[term], &record, doc, skipping);
            }
        }
        let num_docs = docs.len() as u64;
        Self {
            terms,
            doc_table,
            num_docs,
            term_docs,
            avg_doc_len: docs.iter().map(|doc| f64::from(doc.doc_len)).sum::<f64>()
                / num_docs as f64,
            max_doc_score: docs
                .iter()
                .map(|doc| f64::from(doc.score))
                .fold(0.0, f64::max),
            ctx: MockContext::new(num_docs, num_docs as usize),
        }
    }

    /// An iterator over `query`, whose terms report score bounds under `scorer`, or none.
    fn iterator(&self, query: &Query, scorer: Option<BuiltInScorer>) -> TypeErasedRQEIterator<'_> {
        match query {
            Query::Term(name) => {
                let term = term_index(name);
                let reader =
                    TermIndexReader::Full(self.terms[term].reader(rqe_core::RS_FIELDMASK_ALL));
                // SAFETY: the mock context and its spec outlive the iterator.
                let it = unsafe {
                    Term::new(
                        reader,
                        self.ctx.sctx(),
                        RSQueryTerm::new(name, 1, 0),
                        1.0,
                        NoOpChecker,
                    )
                };
                match scorer {
                    Some(scorer) => self.bounded(it, term, scorer),
                    None => TypeErasedRQEIterator::boxed(it),
                }
            }
            Query::And(children) => TypeErasedRQEIterator::boxed(
                Intersection::new(
                    children
                        .iter()
                        .map(|child| self.iterator(child, scorer))
                        .collect(),
                    1.0,
                    false,
                )
                .with_bound_composition(BoundComposition::for_scorer(scorer)),
            ),
            Query::Or(children) => {
                let children = children
                    .iter()
                    .map(|child| self.iterator(child, scorer))
                    .collect();
                let composition = BoundComposition::for_scorer(scorer);
                // The union the server builds: a heap above `min_union_iter_heap` children,
                // at its default.
                let min_union_iter_heap = IteratorsConfig::default().min_union_iter_heap as usize;
                match new_union_iterator(children, false, min_union_iter_heap) {
                    NewUnionIterator::ReducedEmpty(empty) => TypeErasedRQEIterator::boxed(empty),
                    NewUnionIterator::ReducedSingle(child) => child,
                    NewUnionIterator::Flat(union) => TypeErasedRQEIterator::boxed(weighted(
                        union.with_bound_composition(composition),
                    )),
                    NewUnionIterator::Heap(union) => TypeErasedRQEIterator::boxed(weighted(
                        union.with_bound_composition(composition),
                    )),
                    NewUnionIterator::FlatQuick(_) | NewUnionIterator::HeapQuick(_) => {
                        unreachable!("a scored union does not exit early")
                    }
                }
            }
        }
    }

    /// The idf `scorer` gives the term at `term` of [`SCORED_TERMS`].
    fn idf(&self, term: usize, scorer: BuiltInScorer) -> f64 {
        let (total, docs) = (self.num_docs as usize, self.term_docs[term] as usize);
        if scorer.uses_bm25_idf() {
            idf::calculate_idf_bm25(total, docs)
        } else {
            idf::calculate_idf(total, docs)
        }
    }

    /// The bound of every posting of the term at `term` under `scorer`, as `with_term_bound`
    /// gives it from the index's highest document score.
    fn list_bound(&self, term: usize, scorer: BuiltInScorer) -> Option<f64> {
        term_list_bound(scorer, self.idf(term, scorer), 1.0, self.max_doc_score)
    }

    /// Borrows the metadata of the candidate `iterator` last yielded and returns it, as the
    /// index result processor does before the scorer runs.
    fn load_candidate<'index>(&self, iterator: &impl RQEIterator<'index>) {
        // SAFETY: the table is live, and nothing writes to it during a query.
        let dmd = unsafe { DocTable_Borrow(&self.doc_table, iterator.last_doc_id()) };
        assert!(!dmd.is_null(), "every candidate is in the table");
        black_box(dmd);
        // SAFETY: the reference `DocTable_Borrow` handed out.
        unsafe { dmd_return(dmd) };
    }
}

impl Drop for RamIndex {
    fn drop(&mut self) {
        // SAFETY: the table is live and freed once.
        unsafe { ffi::DocTable_Free(&mut self.doc_table) };
    }
}

// The parts of the bench that follow how the branch writes and bounds in-memory terms.

/// Writes `record`, a posting of `doc`, as the indexer writes a term posting on an index that
/// skips or not.
fn write_posting(
    ii: &mut FieldMaskTrackingIndex<Full>,
    record: &RSIndexResult,
    doc: &ScoredDoc,
    skipping: bool,
) {
    if skipping {
        let stats = DocStats {
            doc_len: doc.doc_len,
            max_term_freq: doc.max_term_freq,
            score: doc.score,
        };
        ii.add_term_record(record, &stats)
    } else {
        ii.add_record(record)
    }
    .expect("an in-memory write succeeds");
}

impl RamIndex {
    /// `it`, the iterator of the term at `term`, reporting the score bounds `with_term_bound`
    /// gives it under `scorer`: each block's, from its stats, never above the list bound. No
    /// score is raised in place.
    fn bounded<'index>(
        &self,
        mut it: Term<'index, TermIndexReader<'index>, NoOpChecker>,
        term: usize,
        scorer: BuiltInScorer,
    ) -> TypeErasedRQEIterator<'index> {
        let idf = self.idf(term, scorer);
        let scoring = self.list_bound(term, scorer).and_then(|list_bound| {
            let bound = term_score_bound::TermBound::new(scorer, idf, 1.0, self.avg_doc_len)?;
            Some(TermBlockScoring::new(bound, list_bound, 0.0))
        });
        if let Some(scoring) = scoring {
            it.set_block_scoring(scoring);
        }
        TypeErasedRQEIterator::boxed(it)
    }
}

/// Scores candidates the way the scorer result processor does, from the frequency of each
/// query term in the document and the document's metadata, read from the corpus: the
/// arithmetic, and so the cost, is the same, and the doc table read is timed by
/// [`RamIndex::load_candidate`].
struct CandidateScorer<'a> {
    docs: &'a [ScoredDoc],
    scorer: BuiltInScorer,
    avg_doc_len: f64,
    /// The idf of each term of [`SCORED_TERMS`], by index.
    idfs: [f64; SCORED_TERMS.len()],
    /// The query, so that only the terms of subtrees the document matches count.
    query: Query,
}

impl<'a> CandidateScorer<'a> {
    fn new(index: &RamIndex, docs: &'a [ScoredDoc], query: &Query, scorer: BuiltInScorer) -> Self {
        Self {
            docs,
            scorer,
            avg_doc_len: index.avg_doc_len,
            idfs: std::array::from_fn(|term| index.idf(term, scorer)),
            query: query.clone(),
        }
    }

    /// The score of `doc_id`: `TFIDF` as `tfIdfRecursive` and `BM25STD` as `bm25StdRecursive`
    /// compute it, summing over the query terms the document holds.
    fn score(&self, doc_id: DocId) -> f64 {
        const BM25STD_B: f64 = 0.75;
        const BM25STD_K1: f64 = 1.2;
        let doc = &self.docs[doc_id as usize - 1];
        let contribution = |term: usize| -> Option<f64> {
            let &(_, freq) = doc.terms.iter().find(|&&(t, _)| t == term)?;
            let (freq, idf) = (f64::from(freq), self.idfs[term]);
            Some(match self.scorer {
                BuiltInScorer::Bm25Std => {
                    let norm =
                        1.0 - BM25STD_B + BM25STD_B * f64::from(doc.doc_len) / self.avg_doc_len;
                    idf * freq * (BM25STD_K1 + 1.0) / (freq + BM25STD_K1 * norm)
                }
                _ => freq * idf,
            })
        };
        // A term counts only when every intersection above it matches, as the scorer only
        // sees the results the iterator tree yields.
        fn matched(query: &Query, contribution: &dyn Fn(usize) -> Option<f64>) -> Option<f64> {
            match query {
                Query::Term(name) => contribution(term_index(name)),
                Query::And(children) => children
                    .iter()
                    .map(|child| matched(child, contribution))
                    .sum::<Option<f64>>(),
                Query::Or(children) => children
                    .iter()
                    .filter_map(|child| matched(child, contribution))
                    .fold(None, |acc, x| Some(acc.unwrap_or(0.0) + x)),
            }
        }
        let sum = matched(&self.query, &contribution).unwrap_or(0.0);
        let score = f64::from(doc.score);
        match self.scorer {
            BuiltInScorer::Bm25Std => score * sum,
            _ => score * sum / f64::from(doc.max_term_freq),
        }
    }
}

/// Reads `iterator` to the end the way a top-`k` score sorter drives it, and returns how many
/// candidates it yielded with the kept scores, highest first. `score_candidate` loads and
/// scores each, as the result processors between the iterator and the sorter do. With
/// `use_threshold`, once `k` scores are kept every read carries the lowest of them as the
/// threshold.
fn read_top_k<'index, I: RQEIterator<'index>>(
    iterator: &mut I,
    k: usize,
    use_threshold: bool,
    mut score_candidate: impl FnMut(&I) -> f64,
) -> (usize, Vec<f64>) {
    // Scores are never negative, so their bit patterns order like the values.
    let mut kept: BinaryHeap<Reverse<u64>> = BinaryHeap::with_capacity(k + 1);
    let mut yielded = 0;
    loop {
        let threshold = (use_threshold && kept.len() == k)
            .then(|| kept.peek())
            .flatten()
            .and_then(|Reverse(bits)| MinCompetitiveScore::new(f64::from_bits(*bits)));
        let read = match threshold {
            Some(threshold) => iterator.read_with_threshold(threshold),
            None => iterator.read(),
        }
        .expect("a benchmark iterator failed");
        if read.is_none() {
            let kept = kept.into_sorted_vec().into_iter();
            return (
                yielded,
                kept.map(|Reverse(bits)| f64::from_bits(bits)).collect(),
            );
        }
        yielded += 1;
        kept.push(Reverse(score_candidate(iterator).to_bits()));
        if kept.len() > k {
            kept.pop();
        }
    }
}

/// Counts the documents `iterator` yields.
fn count_all<'index, I: RQEIterator<'index>>(iterator: &mut I) -> usize {
    let mut count = 0;
    while iterator
        .read()
        .expect("a benchmark iterator failed")
        .is_some()
    {
        count += 1;
    }
    count
}

/// `union` with weight 1, as the server sets every union's weight before reading it: a fresh
/// union's result carries weight 0, which a weighted sum would bound every document at.
fn weighted<'index, U: RQEIterator<'index>>(mut union: U) -> U {
    union
        .current()
        .expect("a union holds its result before the first read")
        .weight = 1.0;
    union
}

/// [`shaped_queries`] over each of [`CorpusProfile::ALL`], each candidate's metadata borrowed
/// from the doc table.
fn score_shapes_ram(c: &mut Criterion) {
    redis_mock::init_redis_module_mock();
    let mut group = c.benchmark_group("InvertedIndex::score_shapes_ram");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(2));
    let scorers = [
        ("TFIDF", BuiltInScorer::TfIdf),
        ("BM25STD", BuiltInScorer::Bm25Std),
    ];
    let only = std::env::var("SHAPES_VARIANT").ok();
    for profile in CorpusProfile::ALL {
        let corpus = profile.name;
        let docs = shaped_corpus(CORPUS_SIZE, profile);
        let plain = RamIndex::new(&docs, false);
        let coded = RamIndex::new(&docs, true);
        for (query_label, k, query) in shaped_queries() {
            let matching = count_all(&mut plain.iterator(&query, None));
            for (scorer_label, scorer) in scorers {
                let candidates = CandidateScorer::new(&coded, &docs, &query, scorer);
                let (_, expected) = read_top_k(&mut plain.iterator(&query, None), k, false, |it| {
                    candidates.score(it.last_doc_id())
                });
                let (yielded, kept) =
                    read_top_k(&mut coded.iterator(&query, Some(scorer)), k, true, |it| {
                        candidates.score(it.last_doc_id())
                    });
                assert_eq!(kept, expected, "{corpus}/{query_label}/{scorer_label}");
                // The terms whose list bound is below the final threshold.
                let theta = expected.last().copied().unwrap_or(0.0);
                let leaves = leaf_terms(&query);
                let below = leaves
                    .iter()
                    .filter(|&&term| coded.list_bound(term, scorer).is_some_and(|b| b < theta))
                    .count();
                eprintln!(
                    "bounds {corpus}/{query_label}/{scorer_label}: theta={theta:.4} max_doc_score={} terms below theta: {below} of {}",
                    coded.max_doc_score,
                    leaves.len()
                );
                eprintln!(
                    "shape {corpus}/{query_label}/{scorer_label}/top-{k}: {yielded} of {matching} candidates"
                );
                for (variant, index, with_bounds) in
                    [("off", &plain, false), ("threshold", &coded, true)]
                {
                    match only.as_deref() {
                        Some("off") if with_bounds => continue,
                        Some("threshold") if !with_bounds => continue,
                        _ => {}
                    }
                    let id =
                        BenchmarkId::new(format!("{corpus}/{variant}/{scorer_label}"), query_label);
                    group.bench_function(id, |b| {
                        b.iter(|| {
                            let mut iterator =
                                index.iterator(&query, with_bounds.then_some(scorer));
                            read_top_k(&mut iterator, k, with_bounds, |it| {
                                index.load_candidate(it);
                                candidates.score(it.last_doc_id())
                            })
                        });
                    });
                }
            }
        }
    }
    group.finish();
}

criterion_group!(benches, score_shapes_ram);
criterion_main!(benches);

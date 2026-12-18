/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Benchmark score skipping: a top-K sorter driving a query tree with
//! [`read_with_threshold`](RQEIterator::read_with_threshold), as the index result processor does.
//!
//! The leaves are [`ScoredLeaf`]s, laid out in blocks with per-block score maxima, as the disk
//! term reader is. Each scenario runs twice: with every leaf reporting its list bound
//! ([`RQEIterator::max_score`]), and with every leaf hiding it, which leaves the composites as
//! they were before list bounds existed. Scenarios are named after whether their shape favours
//! score skipping, works against it, or is a typical query that does neither on purpose.
//!
//! Comparing algorithms between branches, run the same scenarios on both, e.g.
//! `cargo bench --bench score_skipping -- --save-baseline before` on the parent branch, then
//! `-- --baseline before` on this one.
//!
//! Before timing, each scenario checks that its thresholded top K matches the one plain reads
//! give, and prints how many documents its leaves positioned on: the work a disk leaf would
//! decode.
//!
//! [`RamBencher`] runs the same scenarios as an in-memory index does: every leaf reports only a
//! [`ConstantBound`] at its list bound, with no block or document bound, and each candidate is
//! scored from the postings, which stands in for the document-table lookup and scorer call an
//! in-memory query pays per candidate. Its baseline reads plainly, as an in-memory index without
//! score bounds does.

use std::{
    cell::Cell, cmp::Reverse, collections::BinaryHeap, hint::black_box, rc::Rc, time::Duration,
};

use criterion::{BatchSize, Criterion};
use index_result::RSIndexResult;
use index_spec::IndexSpecReadGuard;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use rqe_core::DocId;
use rqe_iterators::{
    ConstantBound, Intersection, IteratorType, RQEIterator, RQEIteratorError, RQESuspendedIterator,
    ResumeOutcome, SkipToOutcome, TypeErasedRQEIterator, UnionFullHeap,
    profile_print::{ProfilePrint, ProfilePrintCtx},
    score_bound::{BlockBound, BoundComposition, MinCompetitiveScore, can_drop},
};

/// Documents per block, as the disk term reader writes them.
const BLOCK_SIZE: usize = 128;
/// Size of the doc-id space every term samples from.
const NUM_DOCS: DocId = 1_000_000;
/// Scores are multiples of this, so that sums are exact whatever order a composite folds them in.
const SCORE_STEP: f64 = 1.0 / 64.0;
const RNG_SEED: u64 = 42;

/// A term's posting list: doc ids, exact scores, and the bounds a disk reader keeps for them.
struct Posting {
    ids: Vec<DocId>,
    scores: Vec<f64>,
    /// The largest score in each [`BLOCK_SIZE`] block.
    block_max: Vec<f64>,
    /// At least every score in the list, as a bound derived from the scorer's formula is.
    list_bound: f64,
    /// Documents positioned on, summed over every leaf over this posting.
    visited: Cell<u64>,
}

/// Which of a [`Term`]'s documents score high; the rest score low.
#[derive(Clone, Copy)]
enum Spread {
    /// One document in twenty, as term frequency does.
    Bursty,
    /// Every document of one block in fifty, as a term concentrated in runs of documents does.
    HotBlocks,
}

/// A term to generate: how many documents it matches, from which id range, and its scores.
#[derive(Clone, Copy)]
struct Term {
    df: u64,
    /// The highest score the term gives a document, and its list bound.
    idf: f64,
    ids: (DocId, DocId),
    spread: Spread,
}

impl Term {
    const fn new(df: u64, idf: f64) -> Self {
        Self {
            df,
            idf,
            ids: (1, NUM_DOCS),
            spread: Spread::Bursty,
        }
    }

    const fn in_ids(mut self, first: DocId, last: DocId) -> Self {
        self.ids = (first, last);
        self
    }

    const fn hot_blocks(mut self) -> Self {
        self.spread = Spread::HotBlocks;
        self
    }

    fn generate(self, rng: &mut StdRng) -> Rc<Posting> {
        let (first, last) = self.ids;
        let p = self.df as f64 / (last - first + 1) as f64;
        let ids: Vec<DocId> = (first..=last).filter(|_| rng.random_bool(p)).collect();
        let steps = (self.idf / SCORE_STEP) as u32;
        let scores: Vec<f64> = (0..ids.len())
            .map(|i| {
                let hot = match self.spread {
                    Spread::Bursty => rng.random_bool(0.05),
                    Spread::HotBlocks => (i / BLOCK_SIZE).is_multiple_of(50),
                };
                let fraction = if hot {
                    rng.random_range(0.5..=1.0)
                } else {
                    rng.random_range(0.1..=0.4)
                };
                f64::from(((fraction * f64::from(steps)) as u32).max(1)) * SCORE_STEP
            })
            .collect();
        let block_max = scores
            .chunks(BLOCK_SIZE)
            .map(|block| block.iter().copied().fold(0.0, f64::max))
            .collect();
        Rc::new(Posting {
            ids,
            scores,
            block_max,
            list_bound: self.idf,
            visited: Cell::new(0),
        })
    }
}

/// A leaf over a [`Posting`] that implements every score-bound hook the way the disk term reader
/// does: its document bound is the exact score, its block bound the block maximum, and a
/// thresholded read jumps over whole blocks that cannot reach the threshold.
pub struct ScoredLeaf<'index> {
    posting: Rc<Posting>,
    /// Whether [`RQEIterator::max_score`] reports [`Posting::list_bound`], or
    /// [`f64::INFINITY`] as a leaf without one does.
    list_bound: bool,
    /// Index of the next document to position on.
    next: usize,
    result: RSIndexResult<'index>,
}

impl ScoredLeaf<'_> {
    fn new(posting: Rc<Posting>, list_bound: bool) -> Self {
        Self {
            posting,
            list_bound,
            next: 0,
            result: RSIndexResult::build_virt().build(),
        }
    }

    fn len(&self) -> usize {
        self.posting.ids.len()
    }

    /// The entry the leaf stands on, if it is positioned.
    fn position(&self) -> Option<usize> {
        (self.next > 0 && self.next <= self.len()).then(|| self.next - 1)
    }

    fn block_end(&self, at: usize) -> usize {
        ((at / BLOCK_SIZE + 1) * BLOCK_SIZE).min(self.len())
    }

    /// Positions on entry `at`, or past the end when `at` runs off the list.
    fn land(&mut self, at: usize) -> Option<DocId> {
        if at >= self.len() {
            self.next = self.len() + 1;
            return None;
        }
        self.posting.visited.set(self.posting.visited.get() + 1);
        self.next = at + 1;
        self.result.doc_id = self.posting.ids[at];
        Some(self.result.doc_id)
    }
}

impl<'index> RQEIterator<'index> for ScoredLeaf<'index> {
    type Suspended = ScoredLeafSuspended;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        Box::new(ScoredLeafSuspended {
            posting: self.posting,
            list_bound: self.list_bound,
            next: self.next,
            result: RSIndexResult::build_virt().doc_id(self.result.doc_id).build(),
        })
    }

    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        self.position().map(|_| &mut self.result)
    }

    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        Ok(self.land(self.next).map(|_| &mut self.result))
    }

    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        let from = self.next.min(self.len());
        let at = from + self.posting.ids[from..].partition_point(|&id| id < doc_id);
        Ok(self.land(at).map(|landed| {
            if landed == doc_id {
                SkipToOutcome::Found(&mut self.result)
            } else {
                SkipToOutcome::NotFound(&mut self.result)
            }
        }))
    }

    fn read_with_threshold(
        &mut self,
        min_competitive_score: MinCompetitiveScore,
    ) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        if can_drop(self.max_score(), min_competitive_score) {
            self.next = self.len() + 1;
            return Ok(None);
        }
        let mut at = self.next;
        while at < self.len() {
            if can_drop(
                self.posting.block_max[at / BLOCK_SIZE],
                min_competitive_score,
            ) {
                at = self.block_end(at);
            } else if can_drop(self.posting.scores[at], min_competitive_score) {
                at += 1;
            } else {
                break;
            }
        }
        Ok(self.land(at).map(|_| &mut self.result))
    }

    fn rewind(&mut self) {
        self.next = 0;
        self.result.doc_id = 0;
    }

    fn num_estimated(&self) -> usize {
        self.len()
    }

    fn last_doc_id(&self) -> DocId {
        self.result.doc_id
    }

    fn at_eof(&self) -> bool {
        self.next > self.len()
    }

    fn type_(&self) -> IteratorType {
        IteratorType::Mock
    }

    fn intersection_sort_weight(&self, _prioritize_union_children: bool) -> f64 {
        self.len() as f64
    }

    fn reports_score_bounds(&self) -> bool {
        true
    }

    fn current_max_score(&self) -> f64 {
        self.position()
            .map_or(f64::INFINITY, |at| self.posting.scores[at])
    }

    fn current_block_bound(&self) -> Option<BlockBound> {
        self.position().map(|at| BlockBound {
            last_doc_id: self.posting.ids[self.block_end(at) - 1],
            max_score: self.posting.block_max[at / BLOCK_SIZE],
        })
    }

    fn max_score(&self) -> f64 {
        if self.list_bound {
            self.posting.list_bound
        } else {
            f64::INFINITY
        }
    }
}

/// Suspended counterpart of [`ScoredLeaf`].
///
/// Holds a whole [`RSIndexResult`] rather than its document id, because
/// [`ConstantBound`] suspends its child in place and so needs both forms to
/// share a layout.
pub struct ScoredLeafSuspended {
    posting: Rc<Posting>,
    list_bound: bool,
    next: usize,
    result: RSIndexResult<'static>,
}

impl<'query> RQESuspendedIterator<'query> for ScoredLeafSuspended {
    type Resumed<'index>
        = ScoredLeaf<'index>
    where
        'query: 'index;

    fn resume<'index>(
        self: Box<Self>,
        _guard: &IndexSpecReadGuard<'index>,
    ) -> Result<ResumeOutcome<Box<Self::Resumed<'index>>>, RQEIteratorError>
    where
        'query: 'index,
    {
        let mut leaf = ScoredLeaf::new(self.posting, self.list_bound);
        leaf.next = self.next;
        leaf.result.doc_id = self.result.doc_id;
        Ok(ResumeOutcome::Ok(Box::new(leaf)))
    }

    fn last_doc_id(&self) -> DocId {
        self.result.doc_id
    }

    fn num_estimated(&self) -> usize {
        self.posting.ids.len()
    }
}

impl ProfilePrint for ScoredLeafSuspended {
    fn print_profile(&self, map: &mut redis_reply::MapBuilder<'_>, _ctx: &mut ProfilePrintCtx<'_>) {
        map.kv_simple_string(c"Type", c"MOCK");
    }
}

impl ProfilePrint for ScoredLeaf<'_> {
    fn print_profile(&self, map: &mut redis_reply::MapBuilder<'_>, _ctx: &mut ProfilePrintCtx<'_>) {
        map.kv_simple_string(c"Type", c"MOCK");
    }
}

/// A query tree over generated postings, scored by a summing scorer such as BM25.
enum Query {
    Term(Rc<Posting>),
    And(Vec<Query>),
    Or(Vec<Query>),
}

impl Query {
    fn build(&self, list_bound: bool) -> TypeErasedRQEIterator<'static> {
        let children = |queries: &[Self]| queries.iter().map(|q| q.build(list_bound)).collect();
        match self {
            Self::Term(posting) => {
                TypeErasedRQEIterator::boxed(ScoredLeaf::new(Rc::clone(posting), list_bound))
            }
            Self::And(queries) => TypeErasedRQEIterator::boxed(
                Intersection::new(children(queries), 1.0, false)
                    .with_bound_composition(BoundComposition::WeightedSum),
            ),
            Self::Or(queries) => {
                let mut union = TypeErasedRQEIterator::boxed(
                    UnionFullHeap::new(children(queries))
                        .with_bound_composition(BoundComposition::WeightedSum),
                );
                // The query builder sets every node's weight; a union's result starts at 0.
                union
                    .current()
                    .expect("an unread union over children holds a result")
                    .weight = 1.0;
                union
            }
        }
    }

    /// The tree an in-memory index builds: each leaf a plain reader, wrapped in a
    /// [`ConstantBound`] at its list bound when `bounded`.
    fn build_ram(&self, bounded: bool) -> TypeErasedRQEIterator<'static> {
        let children = |queries: &[Self]| queries.iter().map(|q| q.build_ram(bounded)).collect();
        match self {
            Self::Term(posting) => {
                let leaf = ScoredLeaf::new(Rc::clone(posting), false);
                if bounded {
                    TypeErasedRQEIterator::boxed(ConstantBound::new(leaf, posting.list_bound))
                } else {
                    TypeErasedRQEIterator::boxed(leaf)
                }
            }
            Self::And(queries) => TypeErasedRQEIterator::boxed(
                Intersection::new(children(queries), 1.0, false)
                    .with_bound_composition(BoundComposition::WeightedSum),
            ),
            Self::Or(queries) => {
                let mut union = TypeErasedRQEIterator::boxed(
                    UnionFullHeap::new(children(queries))
                        .with_bound_composition(BoundComposition::WeightedSum),
                );
                union
                    .current()
                    .expect("an unread union over children holds a result")
                    .weight = 1.0;
                union
            }
        }
    }

    /// The score a summing scorer gives `doc`, or `None` when the query does not match it.
    fn score(&self, doc: DocId) -> Option<f64> {
        match self {
            Self::Term(posting) => posting
                .ids
                .binary_search(&doc)
                .ok()
                .map(|at| posting.scores[at]),
            Self::And(queries) => queries.iter().map(|q| q.score(doc)).sum(),
            Self::Or(queries) => queries
                .iter()
                .filter_map(|q| q.score(doc))
                .reduce(|a, b| a + b),
        }
    }

    fn postings(&self, out: &mut Vec<Rc<Posting>>) {
        match self {
            Self::Term(posting) => out.push(Rc::clone(posting)),
            Self::And(queries) | Self::Or(queries) => {
                queries.iter().for_each(|q| q.postings(out));
            }
        }
    }
}

/// A score ordered as the sorter orders candidates: higher first, then the lower doc id.
struct Candidate(f64, Reverse<DocId>);

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Candidate {}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0
            .total_cmp(&other.0)
            .then_with(|| self.1.cmp(&other.1))
    }
}

/// Drains `root` into the best `k` documents, as the score sorter does: plain reads until its
/// heap is full, then reads under the heap minimum. With `thresholds` off it never passes one.
fn top_k(root: &mut TypeErasedRQEIterator<'_>, k: usize, thresholds: bool) -> Vec<(DocId, f64)> {
    top_k_scored(root, k, thresholds, |root, _| root.current_max_score()).0
}

/// [`top_k`], scoring each candidate with `score`, and counting the candidates it scored.
fn top_k_scored(
    root: &mut TypeErasedRQEIterator<'_>,
    k: usize,
    thresholds: bool,
    score: impl Fn(&TypeErasedRQEIterator<'_>, DocId) -> f64,
) -> (Vec<(DocId, f64)>, u64) {
    let mut candidates = 0;
    let mut heap: BinaryHeap<Reverse<Candidate>> = BinaryHeap::with_capacity(k + 1);
    loop {
        let theta = (thresholds && heap.len() == k)
            .then(|| {
                heap.peek()
                    .and_then(|Reverse(c)| MinCompetitiveScore::new(c.0))
            })
            .flatten();
        let read = match theta {
            Some(theta) => root.read_with_threshold(theta),
            None => root.read(),
        };
        let Some(doc) = read.expect("read failed").map(|r| r.doc_id) else {
            break;
        };
        candidates += 1;
        let candidate = Candidate(score(root, doc), Reverse(doc));
        if heap.len() < k {
            heap.push(Reverse(candidate));
        } else if heap.peek().is_some_and(|Reverse(worst)| candidate > *worst) {
            heap.pop();
            heap.push(Reverse(candidate));
        }
    }
    let mut best: Vec<_> = heap
        .into_iter()
        .map(|Reverse(Candidate(score, Reverse(doc)))| (doc, score))
        .collect();
    best.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    (best, candidates)
}

/// A query shape to time, and how many results its sorter keeps.
struct Scenario {
    name: &'static str,
    k: usize,
    query: Query,
}

fn terms(rng: &mut StdRng, terms: &[Term]) -> Vec<Query> {
    terms
        .iter()
        .map(|term| Query::Term(term.generate(rng)))
        .collect()
}

fn scenarios() -> Vec<Scenario> {
    let rng = &mut StdRng::seed_from_u64(RNG_SEED);
    let common = Term::new(200_000, 1.0);
    vec![
        // Favourable: a rare, high-scoring term among common ones. While a common child lags
        // behind the pivot, its list bound, not +INF, counts for it, so the pivot jumps from one
        // rare document to the next.
        Scenario {
            name: "favourable/or_rare_and_common",
            k: 10,
            query: Query::Or(terms(rng, &[Term::new(2_000, 8.0), common, common, common])),
        },
        // Favourable: once the rare term runs out, the common terms left cannot reach the
        // threshold together, and the union ends.
        Scenario {
            name: "favourable/or_rare_ends_early",
            k: 10,
            query: Query::Or(terms(
                rng,
                &[
                    Term::new(2_000, 8.0).in_ids(1, 100_000),
                    common,
                    common,
                    common,
                ],
            )),
        },
        // Favourable: the intersection checks a window without positioning every child, and a
        // child behind the window counts with its list bound.
        Scenario {
            name: "favourable/and_rare_and_common",
            k: 10,
            query: Query::And(terms(
                rng,
                &[
                    Term::new(20_000, 6.0),
                    Term::new(400_000, 1.0),
                    Term::new(400_000, 1.0),
                ],
            )),
        },
        // Typical: four terms whose weights spread from rare to common, as BM25 gives them,
        // under a moderate K. Built to favour neither side; its own seed keeps the other
        // scenarios' data the same.
        Scenario {
            name: "typical/or_four_terms_mixed_idf",
            k: 100,
            query: Query::Or(terms(
                &mut StdRng::seed_from_u64(RNG_SEED + 1),
                &[
                    Term::new(20_000, 3.9),
                    Term::new(50_000, 3.0),
                    Term::new(100_000, 2.3),
                    Term::new(200_000, 1.6),
                ],
            )),
        },
        // Unfavourable: terms of the same weight. Every list bound is about its block maxima, so
        // it only adds work.
        Scenario {
            name: "unfavourable/or_similar_idf",
            k: 10,
            query: Query::Or(terms(rng, &[Term::new(100_000, 2.0); 4])),
        },
        // Unfavourable: many children and a large K, so the threshold stays low and no bound
        // drops anything.
        Scenario {
            name: "unfavourable/or_many_children_low_threshold",
            k: 1_000,
            query: Query::Or(
                (0..32)
                    .map(|i| {
                        Query::Term(Term::new(20_000, 1.0 + f64::from(i) / 32.0).generate(rng))
                    })
                    .collect(),
            ),
        },
        // Favourable: one strong term among many weak ones. The weak children together cannot
        // reach the threshold, so MaxScore rejects a strong document scoring too low without
        // moving them, where Block-Max WAND moves every one onto it first.
        Scenario {
            name: "favourable/or_one_strong_many_weak",
            k: 10,
            query: Query::Or(terms(
                rng,
                &[
                    Term::new(20_000, 6.0),
                    Term::new(200_000, 0.5),
                    Term::new(200_000, 0.5),
                    Term::new(200_000, 0.5),
                    Term::new(200_000, 0.5),
                    Term::new(200_000, 0.5),
                    Term::new(200_000, 0.5),
                    Term::new(200_000, 0.5),
                    Term::new(200_000, 0.5),
                ],
            )),
        },
        // Favourable: terms whose high scores sit in a few blocks. Each child reads with the
        // threshold less what the other can add, so it skips its low blocks itself.
        Scenario {
            name: "favourable/and_hot_blocks",
            k: 10,
            query: Query::And(terms(
                rng,
                &[
                    Term::new(400_000, 1.5).hot_blocks(),
                    Term::new(400_000, 1.5).hot_blocks(),
                ],
            )),
        },
        // Favourable: an intersection that cannot reach the threshold on its own, under a union
        // with a strong term. MaxScore moves it only onto a strong document that could still
        // reach the threshold with it.
        Scenario {
            name: "favourable/or_nested_weak_and",
            k: 10,
            query: Query::Or(vec![
                Query::Term(Term::new(5_000, 6.0).generate(rng)),
                Query::And(terms(
                    rng,
                    &[Term::new(300_000, 1.0), Term::new(300_000, 1.0)],
                )),
            ]),
        },
    ]
}

#[derive(Default)]
pub struct Bencher;

impl Bencher {
    pub fn bench(&self, c: &mut Criterion) {
        let mut group = super::group(
            c,
            "score_skipping",
            Duration::from_secs(3),
            Duration::from_secs(1),
        );
        for scenario in scenarios() {
            let mut postings = Vec::new();
            scenario.query.postings(&mut postings);
            let expected = top_k(&mut scenario.query.build(true), scenario.k, false);
            for list_bound in [false, true] {
                postings.iter().for_each(|p| p.visited.set(0));
                let got = top_k(&mut scenario.query.build(list_bound), scenario.k, true);
                assert_eq!(
                    got, expected,
                    "{}: thresholds changed the top K",
                    scenario.name
                );
                let visited: u64 = postings.iter().map(|p| p.visited.get()).sum();
                let id = format!("{}/list_bounds={}", scenario.name, on_off(list_bound));
                eprintln!("{id}: leaves positioned on {visited} documents");
                group.bench_function(&id, |b| {
                    b.iter_batched(
                        || scenario.query.build(list_bound),
                        |mut root| black_box(top_k(&mut root, scenario.k, true)),
                        BatchSize::SmallInput,
                    );
                });
            }
        }
        group.finish();
    }
}

const fn on_off(on: bool) -> &'static str {
    if on { "on" } else { "off" }
}

/// Score skipping as an in-memory index does it: list bounds only, through [`ConstantBound`].
#[derive(Default)]
pub struct RamBencher;

impl RamBencher {
    pub fn bench(&self, c: &mut Criterion) {
        let mut group = super::group(
            c,
            "score_skipping_ram",
            Duration::from_secs(3),
            Duration::from_secs(1),
        );
        for scenario in scenarios() {
            let mut postings = Vec::new();
            scenario.query.postings(&mut postings);
            let exact = |_: &TypeErasedRQEIterator<'_>, doc| {
                scenario
                    .query
                    .score(doc)
                    .expect("a candidate matches the query")
            };
            let mut expected = None;
            for bounded in [false, true] {
                postings.iter().for_each(|p| p.visited.set(0));
                let (got, candidates) = top_k_scored(
                    &mut scenario.query.build_ram(bounded),
                    scenario.k,
                    bounded,
                    exact,
                );
                let expected = expected.get_or_insert_with(|| got.clone());
                assert_eq!(
                    &got, expected,
                    "{}: list bounds changed the top K",
                    scenario.name
                );
                let visited: u64 = postings.iter().map(|p| p.visited.get()).sum();
                let id = format!("{}/list_bounds={}", scenario.name, on_off(bounded));
                eprintln!(
                    "{id}: leaves positioned on {visited} documents, {candidates} candidates scored"
                );
                group.bench_function(&id, |b| {
                    b.iter_batched(
                        || scenario.query.build_ram(bounded),
                        |mut root| black_box(top_k_scored(&mut root, scenario.k, bounded, exact)),
                        BatchSize::SmallInput,
                    );
                });
            }
        }
        group.finish();
    }
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! A leaf laid out in storage blocks with per-block score maxima, standing in for a disk term
//! leaf when testing score-bound window skipping.

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use index_result::{RSIndexResult, RSOffsetSlice};
use index_spec::IndexSpecReadGuard;
use proptest::prelude::*;
use rqe_core::{DocId, RS_FIELDMASK_ALL};
use rqe_iterators::score_bound::BoundComposition;
use rqe_iterators::{
    Intersection, IteratorType, RQEIterator, RQEIteratorError, RQESuspendedIterator, ResumeOutcome,
    SkipToOutcome, TypeErasedRQEIterator, UnionFullFlat, UnionFullHeap, UnionQuickFlat,
    UnionQuickHeap,
    profile_print::{ProfilePrint, ProfilePrintCtx},
    score_bound::{BlockBound, MinCompetitiveScore, can_drop},
};

use super::past_end_cursor;

/// One storage block of a [`Blocked`] leaf.
#[derive(Debug, Clone)]
pub(crate) struct Block {
    /// Documents in increasing id order, each with its exact score.
    pub(crate) docs: Vec<(DocId, f64)>,
    /// At least every score in [`docs`](Self::docs); looser than the largest one when the
    /// storage quantizes it.
    pub(crate) max_score: f64,
}

impl Block {
    /// A block whose maximum is exactly its largest score.
    pub(crate) fn tight(docs: &[(DocId, f64)]) -> Self {
        let max_score = docs.iter().map(|&(_, score)| score).fold(0.0, f64::max);
        Self::loose(docs, max_score)
    }

    /// A block whose maximum may exceed its largest score.
    pub(crate) fn loose(docs: &[(DocId, f64)], max_score: f64) -> Self {
        assert!(!docs.is_empty(), "a block holds at least one document");
        assert!(
            docs.iter().all(|&(_, score)| score <= max_score),
            "the block maximum must bound every score in it",
        );
        Self {
            docs: docs.to_vec(),
            max_score,
        }
    }

    /// The same score for every id in `ids`.
    pub(crate) fn uniform(ids: impl IntoIterator<Item = DocId>, score: f64) -> Self {
        let docs: Vec<_> = ids.into_iter().map(|id| (id, score)).collect();
        Self::tight(&docs)
    }

    fn last_doc_id(&self) -> DocId {
        self.docs.last().expect("blocks are not empty").0
    }
}

/// What a [`Blocked`] leaf was asked to do, shared with the test that built it.
#[derive(Debug, Default)]
pub(crate) struct BlockedLog {
    pub(crate) reads: usize,
    pub(crate) thresholded_reads: usize,
    /// The threshold of the latest [`read_with_threshold`](RQEIterator::read_with_threshold), or
    /// `None` if the leaf never received one.
    pub(crate) last_threshold: Option<MinCompetitiveScore>,
    pub(crate) skip_tos: usize,
    /// How many times its [`max_score`](RQEIterator::max_score) was asked for.
    pub(crate) list_bound_reads: usize,
    /// Every document the leaf positioned on, in order. A document in a block that a skip jumped
    /// over, or that a skip inside a block stepped over, is not visited.
    pub(crate) visited: Vec<DocId>,
    /// Set by a test to make the leaf's next [`skip_to`](RQEIterator::skip_to) fail with
    /// [`RQEIteratorError::Stopped`] without moving, as a read that hits an error does.
    pub(crate) fail_next_skip: bool,
}

/// A leaf over [`Block`]s that implements every score-bound hook: its document bound is the exact
/// score, its block bound the [`Block::max_score`] of the block it stands in, and its
/// [`read_with_threshold`](RQEIterator::read_with_threshold) jumps over whole blocks whose maximum
/// cannot reach the threshold, then steps over the documents of a kept block that cannot.
///
/// `#[repr(C)]` so the layout matches [`BlockedSuspended`] for the `suspend`/`resume` pointer
/// relabel.
#[repr(C)]
pub(crate) struct Blocked<'index> {
    blocks: Vec<Block>,
    /// `(block index, index in block)` of every document, in id order.
    entries: Vec<(usize, usize)>,
    /// Index into `entries` of the next document to position on, or [`past_end_cursor`].
    next: usize,
    reports_blocks: bool,
    /// [`RQEIterator::max_score`]: [`f64::INFINITY`] unless set by
    /// [`with_list_bound`](Self::with_list_bound).
    list_bound: f64,
    /// The list bound to report once resumed, set by
    /// [`with_list_bound_until_resume`](Self::with_list_bound_until_resume).
    list_bound_after_resume: Option<f64>,
    /// One term position per document, in id order, when the leaf yields term results.
    positions: Option<Vec<u8>>,
    result: RSIndexResult<'index>,
    log: Rc<RefCell<BlockedLog>>,
}

impl Blocked<'_> {
    pub(crate) fn new(blocks: Vec<Block>) -> Self {
        let entries: Vec<_> = blocks
            .iter()
            .enumerate()
            .flat_map(|(b, block)| (0..block.docs.len()).map(move |i| (b, i)))
            .collect();
        let ids: Vec<DocId> = entries.iter().map(|&(b, i)| blocks[b].docs[i].0).collect();
        assert!(
            ids.windows(2).all(|pair| pair[0] < pair[1]),
            "doc ids must strictly ascend across blocks: {ids:?}",
        );
        assert!(ids.first().is_none_or(|&id| id > 0), "doc id 0 is reserved");
        Self {
            blocks,
            entries,
            next: 0,
            reports_blocks: true,
            list_bound: f64::INFINITY,
            list_bound_after_resume: None,
            positions: None,
            result: RSIndexResult::build_virt().build(),
            log: Rc::default(),
        }
    }

    /// A leaf of one block holding `ids`, every one bounded by `bound`.
    pub(crate) fn single(ids: impl IntoIterator<Item = DocId>, bound: f64) -> Self {
        Self::new(vec![Block::uniform(ids, bound)])
    }

    /// The same leaf, but reporting no block boundary, as a leaf without block metadata does.
    pub(crate) const fn without_block_bounds(mut self) -> Self {
        self.reports_blocks = false;
        self
    }

    /// The same leaf, reporting `slack` above its largest block maximum as its
    /// [`max_score`](RQEIterator::max_score), as a bound derived from the scorer's formula is
    /// looser than the leaf's scores.
    pub(crate) fn with_list_bound(mut self, slack: f64) -> Self {
        assert!(
            slack >= 0.0,
            "a list bound never falls below a score it bounds"
        );
        let largest = self
            .blocks
            .iter()
            .map(|block| block.max_score)
            .fold(0.0, f64::max);
        self.list_bound = largest + slack;
        self
    }

    /// The same leaf, reporting `bound` as its [`max_score`](RQEIterator::max_score) until it is
    /// resumed and the list bound it had before from then on, as a disk reader reopened over
    /// documents written while it was suspended may bound more.
    ///
    /// The documents scoring above `bound` stand for those writes: a test must not read them
    /// before the resume.
    pub(crate) fn with_list_bound_until_resume(mut self, bound: f64) -> Self {
        assert!(
            bound <= self.list_bound,
            "the bound rises across the resume, it does not fall"
        );
        self.list_bound_after_resume = Some(self.list_bound);
        self.list_bound = bound;
        self
    }

    /// The same leaf, but yielding a term result carrying `positions[i]` as the only offset of
    /// its `i`-th document, so that a slop or in-order intersection can check it.
    pub(crate) fn with_positions(mut self, positions: &[u8]) -> Self {
        assert_eq!(
            positions.len(),
            self.entries.len(),
            "one position per document"
        );
        assert!(
            positions.iter().all(|&p| (1..=127).contains(&p)),
            "positions must fit a single-byte varint",
        );
        self.positions = Some(positions.to_vec());
        self
    }

    pub(crate) fn log(&self) -> Rc<RefCell<BlockedLog>> {
        Rc::clone(&self.log)
    }

    fn past_end(&self) -> bool {
        self.next == past_end_cursor(self.entries.len())
    }

    /// The entry the leaf stands on, if it is positioned.
    fn position(&self) -> Option<(usize, usize)> {
        (!self.past_end() && self.next > 0).then(|| self.entries[self.next - 1])
    }

    /// Index into `entries` of the first document of the block after the one holding
    /// `entries[from]`.
    fn next_block_start(&self, from: usize) -> usize {
        let block = self.entries[from].0;
        from + self.entries[from..]
            .iter()
            .take_while(|&&(b, _)| b == block)
            .count()
    }

    /// Positions on `entries[at]`, or past the end when `at` runs off it.
    fn land(&mut self, at: usize) -> Option<DocId> {
        if at >= self.entries.len() {
            self.next = past_end_cursor(self.entries.len());
            return None;
        }
        let (b, i) = self.entries[at];
        let doc_id = self.blocks[b].docs[i].0;
        self.next = at + 1;
        if let Some(positions) = &self.positions {
            let offsets = RSOffsetSlice::from_slice(&positions[at..=at]).to_owned();
            self.result = RSIndexResult::build_term()
                .doc_id(doc_id)
                .weight(1.)
                .field_mask(RS_FIELDMASK_ALL)
                .owned_record(None, offsets)
                .build();
        }
        self.result.doc_id = doc_id;
        self.log.borrow_mut().visited.push(doc_id);
        Some(doc_id)
    }
}

impl<'index> RQEIterator<'index> for Blocked<'index> {
    type Suspended = BlockedSuspended;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        let raw = Box::into_raw(self);
        // SAFETY: `Blocked` and `BlockedSuspended` are layout-identical, and the result, virtual
        // or an owned term record without a query term, borrows nothing for `'index`.
        unsafe { Box::from_raw(raw.cast::<BlockedSuspended>()) }
    }

    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        self.position().map(|_| &mut self.result)
    }

    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        self.log.borrow_mut().reads += 1;
        if self.past_end() {
            return Ok(None);
        }
        Ok(self.land(self.next).map(|_| &mut self.result))
    }

    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        {
            let mut log = self.log.borrow_mut();
            log.skip_tos += 1;
            if std::mem::take(&mut log.fail_next_skip) {
                return Err(RQEIteratorError::Stopped);
            }
        }
        assert!(doc_id > self.result.doc_id, "skip_to must move forward");
        if self.past_end() {
            return Ok(None);
        }
        let mut at = self.next;
        // Whole blocks ending before the target are jumped without being visited.
        while at < self.entries.len() && self.blocks[self.entries[at].0].last_doc_id() < doc_id {
            at = self.next_block_start(at);
        }
        while at < self.entries.len() {
            let (b, i) = self.entries[at];
            if self.blocks[b].docs[i].0 >= doc_id {
                break;
            }
            at += 1;
        }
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
        {
            let mut log = self.log.borrow_mut();
            log.thresholded_reads += 1;
            log.last_threshold = Some(min_competitive_score);
        }
        if self.past_end() {
            return Ok(None);
        }
        if can_drop(self.list_bound, min_competitive_score) {
            self.next = past_end_cursor(self.entries.len());
            return Ok(None);
        }
        let mut at = self.next;
        while at < self.entries.len() {
            let (b, i) = self.entries[at];
            if can_drop(self.blocks[b].max_score, min_competitive_score) {
                at = self.next_block_start(at);
            } else if can_drop(self.blocks[b].docs[i].1, min_competitive_score) {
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
        self.entries.len()
    }

    fn last_doc_id(&self) -> DocId {
        self.result.doc_id
    }

    fn at_eof(&self) -> bool {
        self.past_end()
    }

    fn type_(&self) -> IteratorType {
        IteratorType::Mock
    }

    fn intersection_sort_weight(&self, _prioritize_union_children: bool) -> f64 {
        1.0
    }

    fn reports_score_bounds(&self) -> bool {
        true
    }

    fn current_max_score(&self) -> f64 {
        self.position()
            .map_or(f64::INFINITY, |(b, i)| self.blocks[b].docs[i].1)
    }

    fn current_block_bound(&self) -> Option<BlockBound> {
        if !self.reports_blocks {
            return None;
        }
        self.position().map(|(b, _)| BlockBound {
            last_doc_id: self.blocks[b].last_doc_id(),
            max_score: self.blocks[b].max_score,
        })
    }

    fn max_score(&self) -> f64 {
        self.log.borrow_mut().list_bound_reads += 1;
        self.list_bound
    }
}

/// Suspended counterpart of [`Blocked`], layout-identical to it: the leaf holds no index data, so
/// the lifetime only ever names a result over owned data, virtual or an owned term record.
#[repr(C)]
pub(crate) struct BlockedSuspended {
    blocks: Vec<Block>,
    entries: Vec<(usize, usize)>,
    next: usize,
    reports_blocks: bool,
    list_bound: f64,
    list_bound_after_resume: Option<f64>,
    positions: Option<Vec<u8>>,
    result: RSIndexResult<'static>,
    log: Rc<RefCell<BlockedLog>>,
}

// Compile-time proof that `Blocked` and `BlockedSuspended` are layout-identical.
const _: () = {
    use std::mem::offset_of;

    type A<'a> = Blocked<'a>;
    type S = BlockedSuspended;

    assert!(offset_of!(A, blocks) == offset_of!(S, blocks));
    assert!(offset_of!(A, entries) == offset_of!(S, entries));
    assert!(offset_of!(A, next) == offset_of!(S, next));
    assert!(offset_of!(A, reports_blocks) == offset_of!(S, reports_blocks));
    assert!(offset_of!(A, positions) == offset_of!(S, positions));
    assert!(offset_of!(A, result) == offset_of!(S, result));
    assert!(offset_of!(A, log) == offset_of!(S, log));
    assert!(offset_of!(A, list_bound) == offset_of!(S, list_bound));
    assert!(offset_of!(A, list_bound_after_resume) == offset_of!(S, list_bound_after_resume));

    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

impl<'query> RQESuspendedIterator<'query> for BlockedSuspended {
    type Resumed<'index>
        = Blocked<'index>
    where
        'query: 'index;

    fn resume<'index>(
        self: Box<Self>,
        _guard: &IndexSpecReadGuard<'index>,
    ) -> Result<ResumeOutcome<Box<Self::Resumed<'index>>>, RQEIteratorError>
    where
        'query: 'index,
    {
        let mut this = self;
        if let Some(bound) = this.list_bound_after_resume.take() {
            this.list_bound = bound;
        }
        let raw = Box::into_raw(this);
        // SAFETY: As in `suspend`.
        Ok(ResumeOutcome::Ok(unsafe {
            Box::from_raw(raw.cast::<Blocked<'index>>())
        }))
    }

    fn last_doc_id(&self) -> DocId {
        self.result.doc_id
    }

    fn num_estimated(&self) -> usize {
        self.entries.len()
    }
}

impl ProfilePrint for BlockedSuspended {
    fn print_profile(&self, map: &mut redis_reply::MapBuilder<'_>, _ctx: &mut ProfilePrintCtx<'_>) {
        map.kv_simple_string(c"Type", c"MOCK");
    }
}

impl ProfilePrint for Blocked<'_> {
    fn print_profile(&self, map: &mut redis_reply::MapBuilder<'_>, _ctx: &mut ProfilePrintCtx<'_>) {
        map.kv_simple_string(c"Type", c"MOCK");
    }
}

/// Drains `it` under `min_competitive_score`, as the index result processor reads a query root,
/// checking, as it does, that every document comes back with a bound reaching the threshold. A
/// NaN bound fails that check, though [`can_drop`] keeps it.
pub(crate) fn drain_above<'index>(
    it: &mut impl RQEIterator<'index>,
    min_competitive_score: MinCompetitiveScore,
) -> Vec<DocId> {
    let mut docs = Vec::new();
    while let Some(doc) = it
        .read_with_threshold(min_competitive_score)
        .expect("read failed")
        .map(|r| r.doc_id)
    {
        assert!(
            it.current_max_score() >= min_competitive_score.get(),
            "doc {doc} came back with bound {} below {min_competitive_score:?}",
            it.current_max_score(),
        );
        docs.push(doc);
    }
    docs
}

/****************************** random trees ******************************/

/// A leaf to build: its blocks, and whether it reports their boundaries.
#[derive(Debug, Clone)]
pub(crate) struct LeafSpec {
    pub(crate) blocks: Vec<Block>,
    pub(crate) reports_blocks: bool,
    /// The slack of the leaf's [`list bound`](Blocked::with_list_bound) over its largest block
    /// maximum, or `None` for a leaf that reports none.
    pub(crate) list_slack: Option<f64>,
}

/// A query tree over [`Blocked`] leaves, from which both the iterator and the score of every
/// match are derived.
#[derive(Debug, Clone)]
pub(crate) enum Tree {
    Leaf(LeafSpec),
    And(Vec<Tree>),
    Or {
        children: Vec<Tree>,
        heap: bool,
        /// A quick-exit union, which scores a document by one of the children that match it.
        quick_exit: bool,
    },
    /// An intersection or union whose score is scaled by a weight other than 1.
    Weighted(f64, Box<Tree>),
}

/// The score a scorer that ignores the query tree (`DOCSCORE`) gives `doc`, the same under every
/// leaf that matches it.
pub(crate) fn document_score(doc: DocId) -> f64 {
    ((doc * 7) % 17) as f64 * 0.5
}

impl Tree {
    /// [`Self::build_with`] the composition of a composite built without knowing the scorer.
    pub(crate) fn build(
        &self,
        logs: &mut Vec<Rc<RefCell<BlockedLog>>>,
    ) -> TypeErasedRQEIterator<'static> {
        self.build_with(logs, BoundComposition::Conservative)
    }

    /// Builds the iterator, its composites combining bounds as `composition` does, collecting the
    /// logs of its leaves.
    pub(crate) fn build_with(
        &self,
        logs: &mut Vec<Rc<RefCell<BlockedLog>>>,
        composition: BoundComposition,
    ) -> TypeErasedRQEIterator<'static> {
        self.build_weighted(logs, composition, 1.0)
    }

    /// [`Self::build_with`], the root's score scaled by `weight`.
    fn build_weighted(
        &self,
        logs: &mut Vec<Rc<RefCell<BlockedLog>>>,
        composition: BoundComposition,
        weight: f64,
    ) -> TypeErasedRQEIterator<'static> {
        match self {
            Self::Weighted(weight, inner) => inner.build_weighted(logs, composition, *weight),
            Self::Leaf(spec) => {
                let mut leaf = Blocked::new(spec.blocks.clone());
                if let Some(slack) = spec.list_slack {
                    leaf = leaf.with_list_bound(slack);
                }
                logs.push(leaf.log());
                if spec.reports_blocks {
                    TypeErasedRQEIterator::boxed(leaf)
                } else {
                    TypeErasedRQEIterator::boxed(leaf.without_block_bounds())
                }
            }
            Self::And(children) => TypeErasedRQEIterator::boxed(
                Intersection::new(
                    children
                        .iter()
                        .map(|child| child.build_with(logs, composition))
                        .collect(),
                    weight,
                    false,
                )
                .with_bound_composition(composition),
            ),
            Self::Or {
                children,
                heap,
                quick_exit,
            } => {
                let children: Vec<_> = children
                    .iter()
                    .map(|child| child.build_with(logs, composition))
                    .collect();
                let mut union: TypeErasedRQEIterator<'static> = match (*heap, *quick_exit) {
                    (true, false) => TypeErasedRQEIterator::boxed(
                        UnionFullHeap::new(children).with_bound_composition(composition),
                    ),
                    (false, false) => TypeErasedRQEIterator::boxed(
                        UnionFullFlat::new(children).with_bound_composition(composition),
                    ),
                    (true, true) => TypeErasedRQEIterator::boxed(
                        UnionQuickHeap::new(children).with_bound_composition(composition),
                    ),
                    (false, true) => TypeErasedRQEIterator::boxed(
                        UnionQuickFlat::new(children).with_bound_composition(composition),
                    ),
                };
                // The query builder sets every node's weight; a union's result starts at 0.
                union
                    .current()
                    .expect("an unread union over children holds a result")
                    .weight = weight;
                union
            }
        }
    }

    /// The same tree with every leaf scoring each document by [`document_score`], as a scorer
    /// that ignores the tree does. Each block keeps the slack its maximum had over its scores.
    pub(crate) fn with_document_scores(&self) -> Self {
        match self {
            Self::Leaf(spec) => Self::Leaf(LeafSpec {
                blocks: spec
                    .blocks
                    .iter()
                    .map(|block| {
                        let slack = block.max_score - Block::tight(&block.docs).max_score;
                        let docs: Vec<_> = block
                            .docs
                            .iter()
                            .map(|&(doc, _)| (doc, document_score(doc)))
                            .collect();
                        Block::loose(&docs, Block::tight(&docs).max_score + slack)
                    })
                    .collect(),
                reports_blocks: spec.reports_blocks,
                list_slack: spec.list_slack,
            }),
            Self::And(children) => {
                Self::And(children.iter().map(Self::with_document_scores).collect())
            }
            Self::Weighted(weight, inner) => {
                Self::Weighted(*weight, Box::new(inner.with_document_scores()))
            }
            Self::Or {
                children,
                heap,
                quick_exit,
            } => Self::Or {
                children: children.iter().map(Self::with_document_scores).collect(),
                heap: *heap,
                quick_exit: *quick_exit,
            },
        }
    }

    /// The score a scorer that ignores the tree gives each document the tree matches.
    pub(crate) fn document_scores(&self) -> BTreeMap<DocId, f64> {
        self.scores()
            .into_keys()
            .map(|doc| (doc, document_score(doc)))
            .collect()
    }

    /// The score of every matching document, as the composites define it at weight 1: an
    /// intersection sums all its children, a full union those that match. This is the oracle a
    /// correct result is checked against.
    ///
    /// Which child a quick-exit union scores a document by depends on how far each has been
    /// read, so under one this is only a lower bound: the weakest matching child's score.
    pub(crate) fn scores(&self) -> BTreeMap<DocId, f64> {
        match self {
            Self::Leaf(spec) => spec
                .blocks
                .iter()
                .flat_map(|block| block.docs.iter().copied())
                .collect(),
            Self::And(children) => {
                let mut children = children.iter().map(Self::scores);
                let first = children.next().expect("an intersection has children");
                children.fold(first, |acc, child| {
                    acc.into_iter()
                        .filter_map(|(doc, score)| child.get(&doc).map(|s| (doc, score + s)))
                        .collect()
                })
            }
            Self::Or {
                children,
                quick_exit,
                ..
            } => {
                let mut scores = BTreeMap::new();
                for child in children {
                    for (doc, score) in child.scores() {
                        scores
                            .entry(doc)
                            .and_modify(|acc: &mut f64| {
                                *acc = if *quick_exit {
                                    acc.min(score)
                                } else {
                                    *acc + score
                                };
                            })
                            .or_insert(score);
                    }
                }
                scores
            }
            Self::Weighted(weight, inner) => inner
                .scores()
                .into_iter()
                .map(|(doc, score)| (doc, score * weight))
                .collect(),
        }
    }

    /// The same tree with each intersection and union weighted, by weights `seed` picks, as a
    /// summing scorer scales a node's score.
    pub(crate) fn with_weights(&self, seed: u64) -> Self {
        const WEIGHTS: [f64; 4] = [0.25, 0.5, 1.0, 2.0];
        let weighted = |tree: Self, seed: u64| {
            Self::Weighted(
                WEIGHTS[(seed % WEIGHTS.len() as u64) as usize],
                Box::new(tree),
            )
        };
        let child_seed = |i: usize| seed.rotate_left(7).wrapping_add(i as u64 * 0x9e37_79b9);
        match self {
            Self::Leaf(_) => self.clone(),
            Self::And(children) => weighted(
                Self::And(
                    (0..)
                        .zip(children)
                        .map(|(i, child)| child.with_weights(child_seed(i)))
                        .collect(),
                ),
                seed,
            ),
            Self::Or {
                children,
                heap,
                quick_exit,
            } => weighted(
                Self::Or {
                    children: (0..)
                        .zip(children)
                        .map(|(i, child)| child.with_weights(child_seed(i)))
                        .collect(),
                    heap: *heap,
                    quick_exit: *quick_exit,
                },
                seed,
            ),
            Self::Weighted(weight, inner) => {
                Self::Weighted(*weight, Box::new(inner.with_weights(seed)))
            }
        }
    }
}

/// How a [`leaf_spec`] leaf spreads its scores.
#[derive(Debug, Clone, Copy)]
enum ScoreShape {
    /// Every score from 0 to 4 alike.
    Uniform,
    /// Mostly low scores and a rare high one, as a term's BM25 scores tend to be.
    Skewed,
    /// One score for every document, so every competitive document ties the threshold.
    Constant,
}

impl ScoreShape {
    /// The score, in halves, of a document drawn `raw` and `pick` in `0..=8`, for a leaf whose
    /// constant score is `constant`.
    const fn halves(self, raw: u8, pick: u8, constant: u8) -> u8 {
        match self {
            Self::Uniform => raw,
            Self::Skewed if pick == 0 => 6 + raw % 3,
            Self::Skewed => raw % 3,
            Self::Constant => constant,
        }
    }
}

/// A random leaf of up to `max_docs` documents among `1..=max_doc_id`, cut into blocks at random.
/// Scores are multiples of a power of two, so sums are exact in `f64` and no tie is broken
/// differently by rounding in two runs over the same tree. Every third block reports a maximum
/// looser than its scores, as a quantized one does.
///
/// Two leaves in three instead hold each of the lowest quarter of the ids at odds of 4 in 5, and
/// nothing above it, so they overlap densely and an intersection over them matches enough
/// documents to fill a top-K heap.
pub(crate) fn leaf_spec(max_doc_id: DocId, max_docs: usize) -> impl Strategy<Value = Tree> {
    let hot_ids = max_doc_id / 4;
    let all = proptest::collection::btree_map(1..=max_doc_id, (0u8..=8, 0u8..=8), 1..=max_docs);
    let hot = proptest::collection::vec(
        (proptest::bool::weighted(0.8), 0u8..=8, 0u8..=8),
        usize::try_from(hot_ids.max(1)).expect("ids fit in usize"),
    )
    .prop_map(|ids| {
        let mut docs: BTreeMap<_, _> = (1..)
            .zip(ids)
            .filter_map(|(doc, (kept, raw, pick))| kept.then_some((doc, (raw, pick))))
            .collect();
        docs.entry(1).or_insert((0, 0));
        docs
    });
    let docs = prop_oneof![1 => all, 2 => hot];
    let shape = prop_oneof![
        Just(ScoreShape::Uniform),
        Just(ScoreShape::Skewed),
        Just(ScoreShape::Constant),
    ];
    (
        docs,
        shape,
        0u8..=8,
        any::<u64>(),
        proptest::bool::weighted(0.85),
        prop_oneof![1 => Just(None), 2 => Just(Some(0.0)), 1 => Just(Some(1.5))],
    )
        .prop_map(
            |(docs, shape, constant, splits, reports_blocks, list_slack)| {
                let mut blocks: Vec<Vec<(DocId, f64)>> = vec![Vec::new()];
                for (i, (doc, (raw, pick))) in docs.into_iter().enumerate() {
                    if splits & (1 << (i % 64)) != 0
                        && !blocks.last().expect("non-empty").is_empty()
                    {
                        blocks.push(Vec::new());
                    }
                    let score = f64::from(shape.halves(raw, pick, constant)) * 0.5;
                    blocks.last_mut().expect("non-empty").push((doc, score));
                }
                let blocks = blocks
                    .iter()
                    .enumerate()
                    .map(|(i, docs)| {
                        let tight = Block::tight(docs);
                        let slack = if i % 3 == 2 { 0.75 } else { 0.0 };
                        Block::loose(docs, tight.max_score + slack)
                    })
                    .collect();
                Tree::Leaf(LeafSpec {
                    blocks,
                    reports_blocks,
                    list_slack,
                })
            },
        )
}

/// A random tree of intersections and unions, up to two composite levels deep, over leaves drawn
/// by [`leaf_spec`]. Its unions are full ones unless `quick_exit_unions`, which makes
/// [`Tree::scores`] only a lower bound.
pub(crate) fn tree(
    max_doc_id: DocId,
    max_docs: usize,
    quick_exit_unions: bool,
) -> impl Strategy<Value = Tree> {
    tree_of_depth(max_doc_id, max_docs, quick_exit_unions, 2)
}

/// [`tree`], up to `depth` composite levels deep.
pub(crate) fn tree_of_depth(
    max_doc_id: DocId,
    max_docs: usize,
    quick_exit_unions: bool,
    depth: u32,
) -> impl Strategy<Value = Tree> {
    leaf_spec(max_doc_id, max_docs).prop_recursive(depth, 4 * depth, 3, move |inner| {
        let quick_exit = if quick_exit_unions {
            any::<bool>().boxed()
        } else {
            Just(false).boxed()
        };
        prop_oneof![
            proptest::collection::vec(inner.clone(), 2..=3).prop_map(Tree::And),
            (
                proptest::collection::vec(inner, 2..=3),
                any::<bool>(),
                quick_exit
            )
                .prop_map(|(children, heap, quick_exit)| Tree::Or {
                    children,
                    heap,
                    quick_exit,
                }),
        ]
    })
}

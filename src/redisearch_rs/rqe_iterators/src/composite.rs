/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Machinery shared by composite iterators — the unions and the intersection: the
//! composition of the score-bound hooks, and the `Box<Self>`
//! [`resume`](crate::RQESuspendedIterator::resume), which transitions a `Vec` of children in
//! place and re-narrows an aggregate that borrows from them.

use std::{
    cell::Cell, cmp::Reverse, collections::BinaryHeap, marker::PhantomData, ops::ControlFlow,
};

use index_result::{RSIndexResult, RawBorrowedAggregateResult};
use ref_mode::Suspended;
use rqe_core::{DocId, FieldMask};

use crate::{
    RQEIterator, RQEIteratorError, SkipToOutcome,
    score_bound::{self, BlockBound, BoundComposition, MinCompetitiveScore},
};

/// Which of a composite's children match the documents a bound covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Matching {
    /// Every child combined matches each of them: an intersection's children, or a union's
    /// children on the document it stands on.
    Every,
    /// Some of them do, unknown which: a union's children ahead of where it stands.
    Some,
}

/// How a [`BoundFold`] combines two bounds, chosen once so the operation and its starting value
/// cannot disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fold {
    Sum,
    Min,
    Max,
}

impl Fold {
    /// The fold of no child: the operation's identity, given that bounds are never negative.
    const fn identity(self) -> f64 {
        match self {
            Self::Sum | Self::Max => 0.0,
            Self::Min => f64::INFINITY,
        }
    }

    const fn apply(self, folded: f64, bound: f64) -> f64 {
        match self {
            Self::Sum => folded + bound,
            Self::Min => folded.min(bound),
            Self::Max => folded.max(bound),
        }
    }
}

/// A composite's bound, folded from its children's bounds as its [`BoundComposition`] combines
/// them. Every composite bound goes through here, so an enclosing composite's window and a
/// union's own pivot agree.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BoundFold {
    composition: BoundComposition,
    fold: Fold,
    folded: f64,
}

impl BoundFold {
    /// A fold of no child yet.
    pub(crate) const fn new(composition: BoundComposition, matching: Matching) -> Self {
        let fold = match (composition, matching) {
            // Each matching child bounds the same document score.
            (BoundComposition::DocumentScore, Matching::Every) => Fold::Min,
            // The one child that matches may be the loosest.
            (BoundComposition::DocumentScore, Matching::Some) => Fold::Max,
            (BoundComposition::WeightedSum, Matching::Every | Matching::Some)
            | (BoundComposition::Conservative, Matching::Every | Matching::Some) => Fold::Sum,
        };
        Self {
            composition,
            fold,
            folded: fold.identity(),
        }
    }

    /// Adds a child bounded by `bound`; `+∞` for one with no bound. A NaN bound counts as
    /// none, so that `max` and `min` cannot discard it.
    pub(crate) const fn add(&mut self, bound: f64) {
        let bound = if bound.is_nan() { f64::INFINITY } else { bound };
        self.folded = self.fold.apply(self.folded, bound);
    }

    /// The fold bounding a document that the children in `self` match ([`Matching::Every`]) and
    /// the children in `possible` may match too ([`Matching::Some`]).
    ///
    /// A sum adds every child that may contribute. Under
    /// [`BoundComposition::DocumentScore`] each child that matches bounds the document's score,
    /// so one in `possible` can only lower what `self` gives, and `self` alone is the bound;
    /// with no child in `self` it is `+∞`.
    fn with_possible(mut self, possible: Self) -> Self {
        match self.fold {
            Fold::Min => self,
            Fold::Sum | Fold::Max => {
                debug_assert_eq!(self.fold, possible.fold, "folds that combine differently");
                self.folded = self.fold.apply(self.folded, possible.folded);
                self
            }
        }
    }

    /// The bound on a composite of weight `weight` over the children added. Scaling a `0` fold
    /// by an infinite weight, or an infinite one by `0`, yields `+∞` rather than NaN: no caller
    /// may hold a NaN bound, since the result processor asserts that a kept document's bound
    /// reaches the threshold.
    pub(crate) const fn bound(self, weight: f64) -> f64 {
        let bound = match self.composition {
            BoundComposition::WeightedSum => self.folded * weight,
            BoundComposition::DocumentScore => self.folded,
            BoundComposition::Conservative => self.folded * weight.max(1.0),
        };
        if bound.is_nan() { f64::INFINITY } else { bound }
    }
}

/// The threshold a composite's child must reach for a composite of weight `weight` to reach
/// `min_competitive_score`, whichever documents its other children, bounded by `others`, match
/// too; `None` when no positive threshold follows, and the child moves as usual.
///
/// A document the child bounds below it cannot reach `min_competitive_score` even with every
/// other child at its bound, so the child may pass over it. Under
/// [`BoundComposition::DocumentScore`] every child that matches a document bounds the same score,
/// so the residual is the threshold itself.
pub(crate) fn residual_threshold(
    composition: BoundComposition,
    weight: f64,
    min_competitive_score: MinCompetitiveScore,
    others: impl IntoIterator<Item = f64>,
) -> Option<MinCompetitiveScore> {
    let scaled = match composition {
        BoundComposition::DocumentScore => return Some(min_competitive_score),
        BoundComposition::WeightedSum => min_competitive_score.get() / weight,
        BoundComposition::Conservative => min_competitive_score.get() / weight.max(1.0),
    };
    let others: f64 = others
        .into_iter()
        .map(|bound| if bound.is_nan() { f64::INFINITY } else { bound })
        .sum();
    let residual = scaled - others;
    if residual.is_finite() {
        MinCompetitiveScore::new(residual)
    } else {
        None
    }
}

/// A composite's [`skip_to`](RQEIterator::skip_to) of `child`, thresholded by `threshold` when
/// there is one.
///
/// The child ignores the deadline, which its composite polls between moves: see
/// [`RQEIterator::read_with_threshold`].
pub(crate) fn skip_child<'c, 'index, C: RQEIterator<'index>>(
    child: &'c mut C,
    target: DocId,
    threshold: Option<MinCompetitiveScore>,
) -> Result<Option<SkipToOutcome<'c, 'index>>, RQEIteratorError> {
    match threshold {
        None => child.skip_to(target),
        Some(min) => child.skip_to_with_threshold(target, min),
    }
}

/// A composite's [`read`](RQEIterator::read) of `child`, thresholded by `threshold` when there is
/// one, ignoring the deadline as [`skip_child`] does.
pub(crate) fn read_child<'c, 'index, C: RQEIterator<'index>>(
    child: &'c mut C,
    threshold: Option<MinCompetitiveScore>,
) -> Result<Option<&'c mut RSIndexResult<'index>>, RQEIteratorError> {
    match threshold {
        None => child.read(),
        Some(min) => child.read_with_threshold(min),
    }
}

/// Moves `child` to the first document at or past `target` it yields, as [`skip_child`] and
/// [`read_child`] do, and returns that document, or `None` once the child ends.
fn move_child<'index, C: RQEIterator<'index>>(
    child: &mut C,
    target: DocId,
    threshold: Option<MinCompetitiveScore>,
) -> Result<Option<DocId>, RQEIteratorError> {
    if child.last_doc_id().checked_add(1) == Some(target) {
        return Ok(read_child(child, threshold)?.map(|result| result.doc_id));
    }
    Ok(
        skip_child(child, target, threshold)?.map(|outcome| match outcome {
            SkipToOutcome::Found(result) | SkipToOutcome::NotFound(result) => result.doc_id,
        }),
    )
}

/// [`RQEIterator::current_max_score`] of a composite of weight `weight` on a document every one
/// of `children` stands on.
pub(crate) fn combined_max_score<'index, 'c, I>(
    children: impl IntoIterator<Item = &'c I>,
    weight: f64,
    composition: BoundComposition,
) -> f64
where
    I: RQEIterator<'index> + 'c,
{
    let mut fold = BoundFold::new(composition, Matching::Every);
    for child in children {
        fold.add(child.current_max_score());
    }
    fold.bound(weight)
}

/// [`RQEIterator::max_score`] of a composite of weight `weight` over `children`, which `matching`
/// of them match.
pub(crate) fn combined_list_bound<'index, 'c, I>(
    children: impl IntoIterator<Item = &'c I>,
    weight: f64,
    composition: BoundComposition,
    matching: Matching,
) -> f64
where
    I: RQEIterator<'index> + 'c,
{
    let mut fold = BoundFold::new(composition, matching);
    for child in children {
        fold.add(child.max_score());
    }
    fold.bound(weight)
}

/// A union's [`RQEIterator::max_score`], kept between calls so a thresholded read, which asks
/// for it every time, does not fold every child's list bound again.
///
/// It is refolded only once at most half of the children live when it was folded are still
/// live, so the folds of a whole query cost as much as two over every child. Until then it
/// still counts the children that ran out since, which bounds what is left from above.
#[derive(Debug)]
pub(crate) struct ListBoundCache {
    bound: Cell<f64>,
    /// How many children were live when [`bound`](Self::bound) was folded, or
    /// [`Self::EMPTY`] when it is not.
    live: Cell<usize>,
}

impl Default for ListBoundCache {
    fn default() -> Self {
        Self {
            bound: Cell::new(f64::INFINITY),
            live: Cell::new(Self::EMPTY),
        }
    }
}

impl ListBoundCache {
    const EMPTY: usize = usize::MAX;

    /// The bound of a union with `live` children still live, from `fold` when the one kept does
    /// not do.
    pub(crate) fn get(&self, live: usize, fold: impl FnOnce() -> f64) -> f64 {
        let folded_at = self.live.get();
        if folded_at != Self::EMPTY && live <= folded_at && live * 2 > folded_at {
            return self.bound.get();
        }
        let bound = fold();
        self.bound.set(bound);
        self.live.set(live);
        bound
    }

    /// Forgets the bound kept, once the union's children may bound more than when it was
    /// folded: after a rewind, or a resume that may have replaced them.
    pub(crate) fn clear(&self) {
        self.live.set(Self::EMPTY);
    }
}

/// [`RQEIterator::current_block_bound`] of a composite of weight `weight` over the documents of
/// its children's current blocks, which `matching` of `children` match: `None` unless there is
/// a child and every one reports a block.
pub(crate) fn combined_block_bound<'index, 'c, I>(
    children: impl IntoIterator<Item = &'c I>,
    weight: f64,
    composition: BoundComposition,
    matching: Matching,
) -> Option<BlockBound>
where
    I: RQEIterator<'index> + 'c,
{
    let mut fold = BoundFold::new(composition, matching);
    let mut last_doc_id = None;
    for child in children {
        let block = child.current_block_bound()?;
        fold.add(block.max_score);
        last_doc_id =
            Some(last_doc_id.map_or(block.last_doc_id, |end: DocId| end.min(block.last_doc_id)));
    }
    last_doc_id.map(|last_doc_id| BlockBound {
        last_doc_id,
        max_score: fold.bound(weight),
    })
}

/// A union whose children [`union_read_with_threshold`] inspects to choose its next position.
pub(crate) trait PivotingUnion<'index>: RQEIterator<'index> {
    /// The type of the union's children.
    type Child: RQEIterator<'index>;

    /// Every child that can still yield.
    fn live_children<'a>(&'a self) -> impl Iterator<Item = &'a Self::Child>
    where
        Self::Child: 'a;

    /// The weight that scales the union's score, applied by [`BoundFold::bound`].
    fn score_weight(&self) -> f64;

    /// How the union combines its children's bounds.
    fn bound_composition(&self) -> BoundComposition;

    /// Ends the union where it stands, without moving its children, once no document it could
    /// still yield can reach the threshold.
    fn finish(&mut self);

    /// Whether a child keeps its [`child`](Self::child) slot when another child runs out, so
    /// [`MaxScoreLanes`] still name the right children then.
    const STABLE_SLOTS: bool;

    /// The number of children that have not run out, as the union counts them.
    fn live_count(&self) -> usize;

    /// Where the union keeps its [`MaxScoreLanes`] between thresholded reads. It
    /// [clears](MaxScoreLanes::clear) them on a rewind or resume.
    fn max_score_lanes(&mut self) -> &mut MaxScoreLanes;

    /// The number of slots [`child`](Self::child) takes. Every live child has one, which stays
    /// its own while its moves go through [`child_mut`](Self::child_mut), until
    /// [`children_moved`](Self::children_moved). A child at its end may still hold a slot.
    fn child_slots(&self) -> usize;

    /// The child in `slot`.
    fn child(&self, slot: usize) -> &Self::Child;

    /// The position of the child in `slot` among the children the union was built with, which
    /// orders children whose bounds tie the same way in every union.
    fn child_rank(&self, slot: usize) -> usize;

    /// The child in `slot`, to move it on its own. The union stays where it stands, so its
    /// children may only move forward from it.
    fn child_mut(&mut self, slot: usize) -> &mut Self::Child;

    /// Takes in the moves made through [`child_mut`](Self::child_mut), and drops the children
    /// they ran to their end, after which a slot may hold another child.
    fn children_moved(&mut self);

    /// Whether the union keeps the order [`visit_live_children_in_order`] walks exact through
    /// every move [`child_moved`] tells it of, so a MaxScore walk needs no order of its own.
    ///
    /// [`visit_live_children_in_order`]: Self::visit_live_children_in_order
    /// [`child_moved`]: Self::child_moved
    const TRACKS_MOVES: bool = false;

    /// Takes in one move of the child in `slot` made through [`child_mut`](Self::child_mut),
    /// right after it is made. Slots stay as they are until
    /// [`children_settled`](Self::children_settled). Only a union that
    /// [tracks moves](Self::TRACKS_MOVES) does anything here.
    fn child_moved(&mut self, _slot: usize) {}

    /// The union's children as a min-heap over their positions, whose `child_idx` is the
    /// [`child`](Self::child) slot, when it holds exactly the live children: a union that
    /// [tracks moves](Self::TRACKS_MOVES) keeps it exact through every move it is told of.
    fn ordered_entries(&self) -> Option<&[crate::utils::HeapEntry]> {
        None
    }

    /// [`children_moved`](Self::children_moved), after a walk that told
    /// [`child_moved`](Self::child_moved) of every move it made. A union that
    /// [tracks moves](Self::TRACKS_MOVES) has taken them in already.
    fn children_settled(&mut self) {
        self.children_moved();
    }

    /// Records that a MaxScore walk stopped after moving children on their own, so the
    /// children backing the document the union still stands on may have moved past it. A
    /// resume then settles the union forward, onto where its children stand, instead of
    /// rebuilding its result on that document. Cleared by [`settle_on`](Self::settle_on) and
    /// a rewind.
    fn mark_children_ahead(&mut self);

    /// Stands the union on `doc_id` and publishes its result there. Called after
    /// [`children_moved`](Self::children_moved), with every live child at or past `doc_id` and
    /// at least one on it.
    fn settle_on(&mut self, doc_id: DocId);

    /// Calls `visit` on every [live child](Self::live_children) in order of
    /// [`last_doc_id`](RQEIterator::last_doc_id), ties in any order, until `visit` breaks.
    ///
    /// [`pivot_step`] usually breaks after a few children, so a union that keeps its children
    /// ordered should override this to pay for the children visited rather than for all of them.
    /// The default rescans the children once per distinct position visited.
    fn visit_live_children_in_order(&mut self, visit: impl FnMut(&Self::Child) -> ControlFlow<()>) {
        visit_in_order_by_rescan(|| self.live_children(), visit);
    }
}

/// [`PivotingUnion::visit_live_children_in_order`] over the children `children` yields, found by
/// rescanning them for the next smallest position.
pub(crate) fn visit_in_order_by_rescan<'a, 'index, C, It>(
    children: impl Fn() -> It,
    mut visit: impl FnMut(&C) -> ControlFlow<()>,
) where
    C: RQEIterator<'index> + 'a,
    It: Iterator<Item = &'a C>,
{
    let mut visited_through = None;
    loop {
        let unvisited = |child: &&C| visited_through.is_none_or(|v| child.last_doc_id() > v);
        let Some(at) = children()
            .filter(unvisited)
            .map(|child| child.last_doc_id())
            .min()
        else {
            return;
        };
        for child in children().filter(|child| child.last_doc_id() == at) {
            if visit(child).is_break() {
                return;
            }
        }
        visited_through = Some(at);
    }
}

/// Where a thresholded union read moves next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PivotStep {
    /// The next document may be competitive: move with a plain [`read`](RQEIterator::read).
    Read,
    /// No document before the target can reach the threshold.
    SkipTo(DocId),
    /// No document the union can still yield can reach the threshold.
    Exhausted,
}

/// Chooses where `union`, searching from `start`, moves next, Block-Max WAND style, from its
/// children's block bounds and, where those don't reach, their
/// [`max_score`](RQEIterator::max_score)s.
///
/// A child can first match at its `from`: its position, or `start` when it stands earlier (a
/// quick-exit union returns on the first child that matches, leaving the others behind or not
/// yet positioned). A document `d` is matched only by children whose `from` is at most `d`, so
/// its score is bounded by their block maxima, folded as the union's [`BoundComposition`] folds
/// a bound on documents some of them match ([`BoundFold`]), as long as `d` lies inside every one
/// of their blocks. A child's block bounds it from `from` only when the block reaches `from`;
/// otherwise its [`max_score`](RQEIterator::max_score) does.
///
/// The walk visits the children's `from`s in increasing order
/// ([`PivotingUnion::visit_live_children_in_order`]), adding each child once, when its `from` is
/// reached. The pivot is the first `from` at which the fold reaches the threshold: no document
/// before it can. The fold only covers documents up to the earliest block end among the children
/// added so far. Past that end the earlier children's next blocks are unknown, so the walk goes
/// on with every child added so far bounded by its [`max_score`](RQEIterator::max_score), and
/// stops at that end only when those bounds reach the threshold.
fn pivot_step<'index, U>(
    union: &mut U,
    start: DocId,
    min_competitive_score: MinCompetitiveScore,
) -> PivotStep
where
    U: PivotingUnion<'index>,
{
    let (composition, weight) = (union.bound_composition(), union.score_weight());
    pivot_over(composition, weight, start, min_competitive_score, |visit| {
        union.visit_live_children_in_order(visit);
    })
}

/// [`pivot_step`] over the children `visit_in_order` hands its visitor, in the order
/// [`PivotingUnion::visit_live_children_in_order`] does, for a union of weight `weight` that
/// combines bounds as `composition` does.
fn pivot_over<'index, C>(
    composition: BoundComposition,
    weight: f64,
    start: DocId,
    min_competitive_score: MinCompetitiveScore,
    visit_in_order: impl FnOnce(&mut dyn FnMut(&C) -> ControlFlow<()>),
) -> PivotStep
where
    C: RQEIterator<'index>,
{
    let reaches =
        |fold: BoundFold| !score_bound::can_drop(fold.bound(weight), min_competitive_score);
    let pivot_at = |at: DocId| {
        if at > start {
            PivotStep::SkipTo(at)
        } else {
            PivotStep::Read
        }
    };
    let mut fold = BoundFold::new(composition, Matching::Some);
    // The same children, each bounded by its `max_score`, which holds past any block end.
    let mut list_fold = fold;
    let mut window_end = DocId::MAX;
    // The `from` of the children added so far, all of which share it until the walk moves on.
    let mut at = None;
    let mut decided = None;
    visit_in_order(&mut |child: &C| {
        let from = child.last_doc_id().max(start);
        // The pivot is only sound if no child that can match an earlier document comes later.
        debug_assert!(
            at.is_none_or(|previous| from >= previous),
            "children visited out of position order: {from} after {at:?}",
        );
        if let Some(previous) = at
            && from > previous
        {
            // Every child that can match `previous` is in, so the fold bounds it.
            if reaches(fold) {
                decided = Some(pivot_at(previous));
                return ControlFlow::Break(());
            }
            if from > window_end {
                // Only the children added so far can match a document between the window's end
                // and `from`, and their lists bound it.
                if reaches(list_fold) {
                    decided = Some(
                        window_end
                            .checked_add(1)
                            .map_or(PivotStep::Read, PivotStep::SkipTo),
                    );
                    return ControlFlow::Break(());
                }
                fold = list_fold;
                window_end = DocId::MAX;
            }
        }
        at = Some(from);
        let list = child.max_score();
        list_fold.add(list);
        match child.current_block_bound() {
            Some(block) if block.covers(from) => {
                fold.add(block.max_score);
                window_end = window_end.min(block.last_doc_id);
            }
            _ => fold.add(list),
        }
        ControlFlow::Continue(())
    });
    if let Some(step) = decided {
        return step;
    }
    // The walk ran out of children with the last `from` unchecked.
    if let Some(last) = at
        && reaches(fold)
    {
        return pivot_at(last);
    }
    // Nothing up to the window's end can reach the threshold, and past it every child is bounded
    // by its list. A union with no live child has nothing left either.
    if window_end == DocId::MAX || !reaches(list_fold) {
        return PivotStep::Exhausted;
    }
    window_end
        .checked_add(1)
        .map_or(PivotStep::Read, PivotStep::SkipTo)
}

/// [`RQEIterator::read_with_threshold`] of a union that yields in doc-id order, built on its own
/// [`read`](RQEIterator::read) and [`skip_to`](RQEIterator::skip_to) and on moving its children one
/// at a time.
///
/// While some of its children cannot reach the threshold even together ([`MaxScoreLanes`]), it
/// takes MaxScore steps ([`max_score_walk`]): only the others propose candidates, and the weak
/// children are moved onto a candidate only while it can still reach the threshold. Otherwise
/// it chooses a pivot from its children's bounds before each move ([`pivot_step`]) and
/// skips straight to it, so the children behind the pivot jump over documents that cannot reach
/// the threshold without reading them. A document it lands on whose own bound cannot reach the
/// threshold is dropped.
///
/// The union ends without moving its children once its [`max_score`](RQEIterator::max_score),
/// or its pivot walk, shows no document left can reach the threshold.
pub(crate) fn union_read_with_threshold<'index, U>(
    union: &mut U,
    min_competitive_score: MinCompetitiveScore,
) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError>
where
    U: PivotingUnion<'index>,
{
    if !union.at_eof() && score_bound::can_drop(union.max_score(), min_competitive_score) {
        union.finish();
        return Ok(None);
    }
    let mut lanes = std::mem::take(union.max_score_lanes());
    let read = max_score_read(union, &mut lanes, min_competitive_score);
    *union.max_score_lanes() = lanes;
    match read? {
        MaxScoreRead::Found => return Ok(union.current()),
        MaxScoreRead::Ended => return Ok(None),
        MaxScoreRead::NoWeakChild => {}
    }
    loop {
        if union.at_eof() {
            return Ok(None);
        }
        let step = match union.last_doc_id().checked_add(1) {
            None => PivotStep::Read,
            Some(start) => pivot_step(union, start, min_competitive_score),
        };
        let found = match step {
            PivotStep::SkipTo(target) => union.skip_to(target)?.is_some(),
            PivotStep::Read => union.read()?.is_some(),
            PivotStep::Exhausted => {
                union.finish();
                return Ok(None);
            }
        };
        if !found {
            return Ok(None);
        }
        if !score_bound::can_drop(union.current_max_score(), min_competitive_score) {
            return Ok(union.current());
        }
    }
}

/// [`union_read_with_threshold`] without the skipping: plain reads, dropping each document
/// whose bound cannot reach `min_competitive_score`, for a union that must pick the record a
/// plain read would. It still ends at once when its list bound cannot reach the threshold.
pub(crate) fn union_read_plainly_with_threshold<'index, U>(
    union: &mut U,
    min_competitive_score: MinCompetitiveScore,
) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError>
where
    U: PivotingUnion<'index>,
{
    if !union.at_eof() && score_bound::can_drop(union.max_score(), min_competitive_score) {
        union.finish();
        return Ok(None);
    }
    loop {
        if union.read()?.is_none() {
            return Ok(None);
        }
        if !score_bound::can_drop(union.current_max_score(), min_competitive_score) {
            return Ok(union.current());
        }
    }
}

/// A live child of a union, as a MaxScore step sees it.
#[derive(Debug, Clone, Copy)]
struct Lane {
    /// The child's [`PivotingUnion::child`] slot, or [`Lane::GONE`] once the child left the
    /// union's slots.
    slot: usize,
    /// The child's [`PivotingUnion::child_rank`], which finds its slot again in a union whose
    /// slots move.
    rank: usize,
    /// The child's [`max_score`](RQEIterator::max_score) when the lanes were built.
    list_bound: f64,
}

impl Lane {
    const GONE: usize = usize::MAX;

    /// The child of `union` this lane names, unless it left the union's slots or ran out.
    fn child<'u, 'index, U: PivotingUnion<'index>>(&self, union: &'u U) -> Option<&'u U::Child> {
        (self.slot != Self::GONE)
            .then(|| union.child(self.slot))
            .filter(|child| !child.at_eof())
    }
}

/// A union's live children by ascending list bound, kept between thresholded reads, so that
/// splitting them for MaxScore against a new threshold costs a binary search, not a sort.
///
/// MaxScore splits them into the weak ones, a prefix that cannot reach the threshold even
/// together, and the essential ones, at least one of which matches every document that can.
///
/// The lanes are built again only after a rewind or resume, or once at most half of the
/// children live when they were built still are. Until then they keep the children that ran out
/// since, and every child's list bound as it was: each only adds to the bounds the lanes fold,
/// so the weak prefix stays one that cannot reach the threshold and each residual stays below
/// the child's own. A union whose slots move ([`PivotingUnion::STABLE_SLOTS`]) has its lanes
/// pointed at their children's new slots, by [`child_rank`](PivotingUnion::child_rank), when a
/// child leaves.
#[derive(Debug, Default)]
pub(crate) struct MaxScoreLanes {
    /// Ties ordered by [`PivotingUnion::child_rank`], so every union splits alike.
    lanes: Vec<Lane>,
    /// `prefix[i]`: the fold of the list bounds of `lanes[..=i]`.
    prefix: Vec<BoundFold>,
    /// `others[i]`: the sums of the list bounds before and after `lanes[i]`, which bound what the
    /// other children add to a document it matches. Kept as two sums so a residual adds them up
    /// without subtracting.
    others: Vec<[f64; 2]>,
    /// How many children were live when the lanes were built, or `None` when they are not.
    built_live: Option<usize>,
    /// How many children were live when the lanes' slots were last checked.
    slotted_live: usize,
    /// Scratch for pointing the lanes at their children's new slots: the slot of each rank.
    slot_of_rank: Vec<usize>,
    /// Buffers every MaxScore walk reuses, kept here so that a thresholded read allocates none.
    scratch: MaxScoreScratch,
    /// `lane_of_slot[slot]`: the lane of the child in `slot` when the lanes were built, or
    /// [`Lane::GONE`]. Only read for a union with [`STABLE_SLOTS`](PivotingUnion::STABLE_SLOTS).
    lane_of_slot: Vec<usize>,
}

impl MaxScoreLanes {
    /// Forgets the lanes, once the union's slots or its children's list bounds may have changed
    /// since they were built: after a rewind or a resume.
    pub(crate) const fn clear(&mut self) {
        self.built_live = None;
    }

    /// Builds the lanes of `union` again unless the ones kept still do.
    fn refresh<'index, U>(&mut self, union: &U)
    where
        U: PivotingUnion<'index>,
    {
        let live = union.live_count();
        if let Some(built) = self.built_live
            && live <= built
            && live * 2 > built
        {
            if !U::STABLE_SLOTS && live != self.slotted_live {
                self.reslot(union);
                self.slotted_live = live;
            }
            return;
        }
        self.lanes.clear();
        self.lanes.extend(
            (0..union.child_slots())
                .filter(|&slot| !union.child(slot).at_eof())
                .map(|slot| {
                    let list_bound = union.child(slot).max_score();
                    Lane {
                        slot,
                        rank: union.child_rank(slot),
                        list_bound: if list_bound.is_nan() {
                            f64::INFINITY
                        } else {
                            list_bound
                        },
                    }
                }),
        );
        self.lanes.sort_by(|a, b| {
            a.list_bound
                .total_cmp(&b.list_bound)
                .then_with(|| union.child_rank(a.slot).cmp(&union.child_rank(b.slot)))
        });

        let mut fold = BoundFold::new(union.bound_composition(), Matching::Some);
        self.prefix.clear();
        self.prefix.extend(self.lanes.iter().map(|lane| {
            fold.add(lane.list_bound);
            fold
        }));
        self.others.clear();
        self.others.resize(self.lanes.len(), [0.0; 2]);
        for i in 1..self.lanes.len() {
            self.others[i][0] = self.others[i - 1][0] + self.lanes[i - 1].list_bound;
        }
        let mut after = 0.0;
        for i in (0..self.lanes.len()).rev() {
            self.others[i][1] = after;
            after += self.lanes[i].list_bound;
        }
        self.lane_of_slot.clear();
        self.lane_of_slot.resize(union.child_slots(), Lane::GONE);
        for (i, lane) in self.lanes.iter().enumerate() {
            self.lane_of_slot[lane.slot] = i;
        }
        self.built_live = Some(live);
        self.slotted_live = live;
    }

    /// The lane of the essential child in `slot`, with the first `weak` lanes weak, for a union
    /// with [`STABLE_SLOTS`](PivotingUnion::STABLE_SLOTS).
    fn essential_lane(&self, slot: usize, weak: usize) -> Option<usize> {
        self.lane_of_slot
            .get(slot)
            .copied()
            .filter(|&i| i != Lane::GONE && i >= weak)
    }

    /// Points every lane at the slot its child holds now, or at [`Lane::GONE`] once it holds
    /// none.
    fn reslot<'index, U>(&mut self, union: &U)
    where
        U: PivotingUnion<'index>,
    {
        self.slot_of_rank.clear();
        for slot in 0..union.child_slots() {
            let rank = union.child_rank(slot);
            if self.slot_of_rank.len() <= rank {
                self.slot_of_rank.resize(rank + 1, Lane::GONE);
            }
            self.slot_of_rank[rank] = slot;
        }
        for lane in &mut self.lanes {
            lane.slot = self
                .slot_of_rank
                .get(lane.rank)
                .copied()
                .unwrap_or(Lane::GONE);
        }
    }

    /// How many lanes, from the front, are weak against `min_competitive_score` in a union of
    /// weight `weight`.
    fn weak(&self, weight: f64, min_competitive_score: MinCompetitiveScore) -> usize {
        // The prefix folds only grow, so the weak ones are a prefix of them.
        self.prefix.partition_point(|fold| {
            score_bound::can_drop(fold.bound(weight), min_competitive_score)
        })
    }

    /// What lane `i` is moved with: its [`residual_threshold`] against every other lane.
    fn threshold(
        &self,
        i: usize,
        composition: BoundComposition,
        weight: f64,
        min_competitive_score: MinCompetitiveScore,
    ) -> Option<MinCompetitiveScore> {
        residual_threshold(composition, weight, min_competitive_score, self.others[i])
    }
}

/// How a run of MaxScore steps left a thresholded union read.
enum MaxScoreRead {
    /// The union stands on a document that may reach the threshold.
    Found,
    /// No document left can reach the threshold, and the union has ended.
    Ended,
    /// No child is weak: every child alone may reach the threshold, and MaxScore saves nothing.
    NoWeakChild,
}

/// The MaxScore steps of [`union_read_with_threshold`], with the lanes of `union` taken out of it.
fn max_score_read<'index, U>(
    union: &mut U,
    lanes: &mut MaxScoreLanes,
    min_competitive_score: MinCompetitiveScore,
) -> Result<MaxScoreRead, RQEIteratorError>
where
    U: PivotingUnion<'index>,
{
    let mut scratch = std::mem::take(&mut lanes.scratch);
    let read = max_score_steps(union, lanes, &mut scratch, min_competitive_score);
    lanes.scratch = scratch;
    read
}

/// The steps of [`max_score_read`], with the walk buffers taken out of `lanes`.
fn max_score_steps<'index, U>(
    union: &mut U,
    lanes: &mut MaxScoreLanes,
    scratch: &mut MaxScoreScratch,
    min_competitive_score: MinCompetitiveScore,
) -> Result<MaxScoreRead, RQEIteratorError>
where
    U: PivotingUnion<'index>,
{
    if union.at_eof() {
        return Ok(MaxScoreRead::Ended);
    }
    lanes.refresh(union);
    let weak = lanes.weak(union.score_weight(), min_competitive_score);
    if weak == 0 {
        return Ok(MaxScoreRead::NoWeakChild);
    }
    let walked = max_score_walk(union, lanes, weak, scratch, min_competitive_score);
    if walked.is_err() {
        // A move that failed was not taken in, so the union resyncs from its children.
        union.children_moved();
        union.mark_children_ahead();
    } else {
        union.children_settled();
    }
    let Some(candidate) = walked? else {
        union.finish();
        return Ok(MaxScoreRead::Ended);
    };
    // The walk kept the candidate on the bounds of the very children standing on it, the ones the
    // union's `current_max_score` folds once it settles there, so that check is not taken again.
    union.settle_on(candidate);
    Ok(MaxScoreRead::Found)
}

/// Buffers a [`max_score_walk`] reuses across candidates.
#[derive(Debug, Default)]
struct MaxScoreScratch {
    /// The [lanes](MaxScoreLanes) of the weak children standing behind the candidate, strongest
    /// first.
    behind: Vec<usize>,
    /// `unprobed[k]`: the fold of the bounds of `behind[k..]` on the candidate.
    unprobed: Vec<BoundFold>,
    /// Where the live children stand, in order, for [`essential_candidate`]'s pivot.
    positions: Positions,
    /// The slots of the essential children [`essential_candidate`] moves, read off the union's
    /// [`ordered_entries`](PivotingUnion::ordered_entries).
    slots: Vec<usize>,
}

/// The positions of a union's live children while a [`max_score_walk`] moves them on their own,
/// so its pivot visits them in order without rescanning every child per position.
///
/// The union's own order, if it keeps one, is stale until
/// [`children_moved`](PivotingUnion::children_moved). This one takes in each move as it happens,
/// by a fresh entry for the child; the entry it had is dropped once it comes up stale.
#[derive(Debug, Default)]
struct Positions {
    /// `(position, slot)`, including stale entries of children that moved since.
    heap: BinaryHeap<Reverse<(DocId, usize)>>,
    /// The entries a visit took off the heap, to put back.
    visited: Vec<(DocId, usize)>,
}

impl Positions {
    /// Takes the positions of the live children of `union`.
    fn build<'index, U: PivotingUnion<'index>>(&mut self, union: &U) {
        let mut entries = std::mem::take(&mut self.heap).into_vec();
        entries.clear();
        entries.extend(
            (0..union.child_slots())
                .filter(|&slot| !union.child(slot).at_eof())
                .map(|slot| Reverse((union.child(slot).last_doc_id(), slot))),
        );
        self.heap = BinaryHeap::from(entries);
    }

    /// Takes in a move of the child of `union` in `slot`.
    fn moved<'index, U: PivotingUnion<'index>>(&mut self, union: &U, slot: usize) {
        let child = union.child(slot);
        if !child.at_eof() {
            self.heap.push(Reverse((child.last_doc_id(), slot)));
        }
    }

    /// Calls `visit` on the live children of `union` in order of position, as
    /// [`PivotingUnion::visit_live_children_in_order`] does, until it breaks.
    fn visit_in_order<'index, U: PivotingUnion<'index>>(
        &mut self,
        union: &U,
        visit: &mut dyn FnMut(&U::Child) -> ControlFlow<()>,
    ) {
        self.visited.clear();
        while let Some(Reverse((at, slot))) = self.heap.pop() {
            let child = union.child(slot);
            // Equal entries pop one after the other, so a repeated one is the one just visited.
            if child.at_eof()
                || child.last_doc_id() != at
                || self.visited.last() == Some(&(at, slot))
            {
                continue;
            }
            self.visited.push((at, slot));
            if visit(child).is_break() {
                break;
            }
        }
        self.heap.extend(self.visited.drain(..).map(Reverse));
    }
}

/// The fewest live children for which a MaxScore walk finds the children it moves and the ones
/// on its candidate through the union's [`ordered_entries`](PivotingUnion::ordered_entries)
/// rather than by a pass over every essential lane, which is cheaper for a few children.
const HEAP_WALK_MIN_CHILDREN: usize = 16;

/// Calls `f` on every entry of the min-heap `entries` that `descend` accepts, skipping the
/// subtree under any entry it rejects. `descend` must reject an entry whenever it rejects every
/// entry at or past its position, as `doc_id < target` does.
fn heap_dfs(
    entries: &[crate::utils::HeapEntry],
    descend: impl Fn(crate::utils::HeapEntry) -> bool,
    mut f: impl FnMut(crate::utils::HeapEntry),
) {
    // A 64-element stack is enough for a binary heap of up to 2^64 entries.
    let mut stack = [0usize; 64];
    let mut len = usize::from(!entries.is_empty());
    while len > 0 {
        len -= 1;
        let at = stack[len];
        let entry = entries[at];
        if !descend(entry) {
            continue;
        }
        f(entry);
        for next in [2 * at + 1, 2 * at + 2] {
            if next < entries.len() {
                stack[len] = next;
                len += 1;
            }
        }
    }
}

/// The smallest position among the entries of the min-heap `entries` that `wanted` accepts.
fn heap_min_where(
    entries: &[crate::utils::HeapEntry],
    wanted: impl Fn(usize) -> bool,
) -> Option<DocId> {
    let best = std::cell::Cell::new(None::<DocId>);
    heap_dfs(
        entries,
        |entry| best.get().is_none_or(|best| entry.doc_id < best),
        |entry| {
            if wanted(entry.child_idx) {
                best.set(Some(entry.doc_id));
            }
        },
    );
    best.get()
}

/// Takes in a move of the child of `union` in `slot`: in the union's own order when it
/// [tracks moves](PivotingUnion::TRACKS_MOVES), else in `positions`.
fn note_move<'index, U: PivotingUnion<'index>>(
    union: &mut U,
    positions: &mut Positions,
    slot: usize,
) {
    if U::TRACKS_MOVES {
        union.child_moved(slot);
    } else {
        positions.moved(union, slot);
    }
}

/// Finds the next document after where `union` stands that may reach `min_competitive_score`,
/// MaxScore style, with the first `weak` of `lanes` weak, and returns it with every live child
/// standing at or past it, or `None` when no document left can reach the threshold. Moves the
/// children on their own, so the caller calls [`PivotingUnion::children_moved`] after it, error
/// or not.
///
/// Only a document an essential child matches can reach the threshold, so the candidate is the
/// first one an essential child stands on once they are moved to the Block-Max WAND pivot of
/// every live child ([`essential_candidate`]), which skips the blocks that cannot reach it. Its bound adds, to
/// the essential children on it, the weak children standing behind it, each by the block it
/// stands in when that block reaches the candidate and by its list bound otherwise. While that
/// bound reaches the threshold, the weak children behind the candidate are moved onto it,
/// strongest first, each replacing its share by its own bound there, or by none when it passed
/// the candidate. A candidate whose bound drops below the threshold is rejected: the essential
/// children on it move past it, and the weak ones not moved yet stay behind, at or past where
/// the union stands.
///
/// Every child moves with its [`threshold`](MaxScoreLanes::threshold), so it may pass over
/// documents that cannot reach the threshold whatever the other children add.
fn max_score_walk<'index, U>(
    union: &mut U,
    lanes: &MaxScoreLanes,
    weak: usize,
    scratch: &mut MaxScoreScratch,
    min_competitive_score: MinCompetitiveScore,
) -> Result<Option<DocId>, RQEIteratorError>
where
    U: PivotingUnion<'index>,
{
    let composition = union.bound_composition();
    let weight = union.score_weight();
    let Some(start) = union.last_doc_id().checked_add(1) else {
        return Ok(None);
    };
    if !U::TRACKS_MOVES {
        scratch.positions.build(union);
    }
    let mut next = essential_candidate(
        union,
        lanes,
        weak,
        &mut scratch.positions,
        &mut scratch.slots,
        start,
        min_competitive_score,
    )?;
    loop {
        let Some(candidate) = next else {
            return Ok(None);
        };

        // Every child folded here stands on the candidate, so it folds as the settled union's
        // `current_max_score` does.
        let mut known = BoundFold::new(composition, Matching::Every);
        if U::STABLE_SLOTS
            && union.live_count() >= HEAP_WALK_MIN_CHILDREN
            && let Some(entries) = union.ordered_entries()
        {
            // The essential children on the candidate, found by the heap without visiting the
            // ones past it.
            heap_dfs(
                entries,
                |entry| entry.doc_id <= candidate,
                |entry| {
                    if entry.doc_id == candidate
                        && lanes.essential_lane(entry.child_idx, weak).is_some()
                    {
                        known.add(union.child(entry.child_idx).current_max_score());
                    }
                },
            );
        } else {
            for lane in &lanes.lanes[weak..] {
                if let Some(child) = lane.child(union)
                    && child.last_doc_id() == candidate
                {
                    known.add(child.current_max_score());
                }
            }
        }
        scratch.behind.clear();
        for i in (0..weak).rev() {
            let Some(child) = lanes.lanes[i].child(union) else {
                continue;
            };
            if child.last_doc_id() > candidate {
                continue;
            }
            if child.last_doc_id() == candidate {
                known.add(child.current_max_score());
            } else {
                scratch.behind.push(i);
            }
        }
        scratch.unprobed.clear();
        scratch.unprobed.resize(
            scratch.behind.len() + 1,
            BoundFold::new(composition, Matching::Some),
        );
        for k in (0..scratch.behind.len()).rev() {
            let child = union.child(lanes.lanes[scratch.behind[k]].slot);
            let share = match child.current_block_bound() {
                Some(block) if block.covers(candidate) => block.max_score,
                _ => child.max_score(),
            };
            let mut fold = scratch.unprobed[k + 1];
            fold.add(share);
            scratch.unprobed[k] = fold;
        }

        let reaches = |known: BoundFold, unprobed: BoundFold| {
            let bound = known.with_possible(unprobed).bound(weight);
            !score_bound::can_drop(bound, min_competitive_score)
        };
        let mut kept = reaches(known, scratch.unprobed[0]);
        let mut k = 0;
        while kept && k < scratch.behind.len() {
            let i = scratch.behind[k];
            let threshold = lanes.threshold(i, composition, weight, min_competitive_score);
            let slot = lanes.lanes[i].slot;
            let child = union.child_mut(slot);
            if move_child(child, candidate, threshold)? == Some(candidate) {
                known.add(child.current_max_score());
            }
            note_move(union, &mut scratch.positions, slot);
            k += 1;
            kept = reaches(known, scratch.unprobed[k]);
        }
        if kept {
            return Ok(Some(candidate));
        }
        next = match candidate.checked_add(1) {
            Some(past) => essential_candidate(
                union,
                lanes,
                weak,
                &mut scratch.positions,
                &mut scratch.slots,
                past,
                min_competitive_score,
            )?,
            None => None,
        };
    }
}

/// Moves the essential children of `union`, the [`lanes`](MaxScoreLanes) past the first `weak`,
/// that stand behind the first document from `start` on that may reach `min_competitive_score`
/// onto it at least. Returns the first document an essential child then stands on, or `None`
/// when none can still reach the threshold.
///
/// That document is the [`pivot_over`] every live child, so the blocks of the weak children
/// standing ahead still let the essential ones skip.
fn essential_candidate<'index, U>(
    union: &mut U,
    lanes: &MaxScoreLanes,
    weak: usize,
    positions: &mut Positions,
    slots: &mut Vec<usize>,
    start: DocId,
    min_competitive_score: MinCompetitiveScore,
) -> Result<Option<DocId>, RQEIteratorError>
where
    U: PivotingUnion<'index>,
{
    let composition = union.bound_composition();
    let weight = union.score_weight();
    let step = if U::TRACKS_MOVES {
        pivot_over(composition, weight, start, min_competitive_score, |visit| {
            union.visit_live_children_in_order(visit);
        })
    } else {
        let union = &*union;
        pivot_over(composition, weight, start, min_competitive_score, |visit| {
            positions.visit_in_order(union, visit);
        })
    };
    let target = match step {
        PivotStep::Exhausted => return Ok(None),
        PivotStep::SkipTo(pivot) => pivot,
        PivotStep::Read => start,
    };
    if U::STABLE_SLOTS
        && union.live_count() >= HEAP_WALK_MIN_CHILDREN
        && let Some(entries) = union.ordered_entries()
    {
        // Only the essential children behind the target move, and the heap finds them, and then
        // the first essential child, without visiting the others.
        slots.clear();
        heap_dfs(
            entries,
            |entry| entry.doc_id < target,
            |entry| {
                if lanes.essential_lane(entry.child_idx, weak).is_some() {
                    slots.push(entry.child_idx);
                }
            },
        );
        for &slot in slots.iter() {
            let i = lanes
                .essential_lane(slot, weak)
                .expect("an essential child's slot");
            let threshold = lanes.threshold(i, composition, weight, min_competitive_score);
            move_child(union.child_mut(slot), target, threshold)?;
            note_move(union, positions, slot);
        }
        let entries = union
            .ordered_entries()
            .expect("a union that tracks moves keeps its order exact");
        return Ok(heap_min_where(entries, |slot| {
            lanes.essential_lane(slot, weak).is_some()
        }));
    }
    let mut candidate: Option<DocId> = None;
    for i in weak..lanes.lanes.len() {
        if lanes.lanes[i].child(union).is_none() {
            continue;
        }
        let threshold = lanes.threshold(i, composition, weight, min_competitive_score);
        let slot = lanes.lanes[i].slot;
        let child = union.child_mut(slot);
        let at = if child.last_doc_id() < target {
            let moved = move_child(child, target, threshold)?;
            note_move(union, positions, slot);
            match moved {
                Some(at) => at,
                None => continue,
            }
        } else {
            child.last_doc_id()
        };
        candidate = Some(candidate.map_or(at, |c| c.min(at)));
    }
    // With no essential child left, every document is matched by weak children alone.
    Ok(candidate)
}

/// [`RQEIterator::reports_score_bounds`] of a composite that sums the scores of `children`: only
/// when there is a child and every child reports bounds.
pub(crate) fn all_report_score_bounds<'index, 'c, I>(
    children: impl IntoIterator<Item = &'c I>,
) -> bool
where
    I: RQEIterator<'index> + 'c,
{
    let mut children = children.into_iter().peekable();
    children.peek().is_some() && children.all(|child| child.reports_score_bounds())
}

/// RAII guard owning a suspended composite's shell while its children buffer
/// is part-resumed and part-suspended.
///
/// The buffer is three regions during [`resume`](crate::RQESuspendedIterator::resume),
/// and the guard's fields *are* their boundaries: [`kept`](Self::kept) resumed
/// survivors compacted to the front, vacated slots up to
/// [`cursor`](Self::cursor) — moved left by the compaction, or consumed by a
/// child that aborted or failed — and still-suspended children from there to
/// [`len`](Self::len). [`resume`](crate::RQESuspendedIterator::resume) advances the
/// boundaries as it walks, through [`vacate_next`](Self::vacate_next) and
/// [`keep_last_vacated`](Self::keep_last_vacated), so the drop reads the state
/// that actually holds rather than being handed indices that have to agree
/// with it. The fields are private because they decide what the drop frees: a
/// stray write to one would be a double drop, or a drop at the wrong type.
///
/// On drop — an early return or a panic — it drops the prefix as `Resumed`,
/// drops the suspended tail as `Elem`, leaves the vacated middle alone, empties
/// the `Vec` so it frees only its buffer, and drops the shell, which frees
/// whatever else the shell owns along with the allocation.
/// [`disarm`](Self::disarm) it once the buffer is whole again and the cast is
/// about to run.
///
/// `Shell` is the suspended composite, `Elem` the element type its children
/// `Vec` is declared with, and `Resumed` the type a resumed survivor is dropped
/// at.
pub(crate) struct FreeSuspendedShell<Shell, Elem, Resumed> {
    /// The shell, still owned here. Came from `Box::into_raw`.
    raw: *mut Shell,
    /// The shell's children `Vec`, projected from [`raw`](Self::raw).
    children: *mut Vec<Elem>,
    /// `children[..kept]` hold resumed survivors.
    kept: usize,
    /// `children[kept..cursor]` are vacated and must not be dropped.
    cursor: usize,
    /// `children[cursor..len]` still hold suspended children.
    len: usize,
    /// The type the prefix must be dropped at. Never materialised, so it adds
    /// no drop glue of its own.
    _resumed: PhantomData<fn() -> Resumed>,
}

impl<Shell, Elem, Resumed> FreeSuspendedShell<Shell, Elem, Resumed> {
    /// Takes ownership of `raw`, with every child still suspended.
    ///
    /// `Resumed` must share `Elem`'s size and alignment, which is checked at
    /// compile time.
    ///
    /// # Safety
    ///
    /// 1. `raw` came from [`Box::into_raw`], and ownership of it passes to the
    ///    guard: until [`disarm`](Self::disarm), nothing else frees it, nothing
    ///    reaches the children `Vec` except through the guard's boundaries, and
    ///    no reference into `*raw` is used once the guard has dropped. The
    ///    shell's other fields may still be accessed through `raw` meanwhile.
    /// 2. `children` points to the children `Vec` field inside `*raw`.
    /// 3. Once that `Vec` is emptied, dropping `*raw` as a `Shell` is sound.
    pub(crate) unsafe fn new(raw: *mut Shell, children: *mut Vec<Elem>) -> Self {
        const {
            assert!(size_of::<Resumed>() == size_of::<Elem>());
            assert!(align_of::<Resumed>() == align_of::<Elem>());
        }
        debug_assert!(!raw.is_null(), "the shell must come from a live box");
        debug_assert!(
            {
                let start = raw.addr();
                let end = start + size_of::<Shell>();
                (start..end).contains(&children.addr())
                    && children.addr() + size_of::<Vec<Elem>>() <= end
            },
            "`children` must be a field of the shell",
        );
        // SAFETY: `children` points into the live, exclusively owned `*raw`
        // (preconditions 1 and 2).
        let len = unsafe { (*children).len() };
        Self {
            raw,
            children,
            kept: 0,
            cursor: 0,
            len,
            _resumed: PhantomData,
        }
    }

    /// The number of resumed survivors compacted to the front of the buffer.
    pub(crate) const fn kept(&self) -> usize {
        self.kept
    }

    /// Hands the next still-suspended slot to the caller, and returns its index.
    ///
    /// The slot counts as vacated from here on, so the drop leaves it alone:
    /// call this *before* handing the child to anything that may consume it,
    /// so that an `Err` or a panic in between cannot drop it twice. A slot
    /// vacated and never consumed merely leaks.
    ///
    /// # Panics
    ///
    /// If every slot has already been handed out.
    pub(crate) fn vacate_next(&mut self) -> usize {
        assert!(self.cursor < self.len, "every slot was already vacated");
        let i = self.cursor;
        self.cursor += 1;
        i
    }

    /// Keeps the child in the slot last handed out by
    /// [`vacate_next`](Self::vacate_next) as a resumed survivor, compacting it
    /// down onto the end of the resumed prefix.
    ///
    /// # Safety
    ///
    /// The slot last returned by [`vacate_next`](Self::vacate_next) holds a
    /// valid, owned `Resumed`, not yet kept, whose ownership passes to the
    /// guard.
    pub(crate) unsafe fn keep_last_vacated(&mut self) {
        // `kept < cursor` is what "not yet kept" means: every kept survivor
        // came from a slot vacated before it.
        debug_assert!(
            self.kept < self.cursor,
            "no vacated slot is waiting to be kept: kept={}, cursor={}",
            self.kept,
            self.cursor,
        );
        let src = self.cursor - 1;
        // SAFETY: `children` points into the live, exclusively owned shell
        // (preconditions 1 and 2 of `new`); `as_mut_ptr` reaches the buffer
        // without asserting anything about its elements.
        let base = unsafe { (*self.children).as_mut_ptr() };
        if self.kept < src {
            // SAFETY: `src < cursor <= len`, in bounds of the children buffer.
            let from = unsafe { base.add(src) };
            // SAFETY: `kept < src`, in bounds of the children buffer.
            let to = unsafe { base.add(self.kept) };
            // SAFETY: the slots are distinct and in bounds. Slot `kept` is
            // vacated — its element moved left or was consumed — and slot `src`
            // holds a valid `Resumed` (this function's precondition), so this is
            // a single-element move; `src` stays inside the vacated middle,
            // which the drop leaves alone.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    from.cast::<Resumed>().cast_const(),
                    to.cast::<Resumed>(),
                    1,
                )
            };
        }
        self.kept += 1;
    }

    /// Hands the shell back to the caller without tearing it down.
    pub(crate) const fn disarm(self) {
        std::mem::forget(self);
    }
}

impl<Shell, Elem, Resumed> Drop for FreeSuspendedShell<Shell, Elem, Resumed> {
    fn drop(&mut self) {
        // Catches boundaries that cross, not a `cursor` that lags behind a
        // consumed slot; that double free only shows under miri, via
        // `resume_child_error_frees_a_shell_with_a_suspended_tail`.
        debug_assert!(
            self.kept <= self.cursor && self.cursor <= self.len,
            "region boundaries out of order: kept={}, cursor={}, len={}",
            self.kept,
            self.cursor,
            self.len,
        );
        // SAFETY: the shell is exclusively owned by this guard (precondition 1
        // of `new`) and `children` points into it (precondition 2); the borrow
        // reaches the buffer pointer and the length, and is confined to this
        // function.
        let children: &mut Vec<Elem> = unsafe { &mut *self.children };
        debug_assert!(
            self.len <= children.capacity(),
            "the recorded length outruns the buffer it indexes",
        );
        let base = children.as_mut_ptr();
        for i in 0..self.kept {
            // SAFETY: `i < kept <= len`, in bounds of the children buffer.
            let slot = unsafe { base.add(i) };
            // SAFETY: the slot holds a resumed survivor; drop it through the
            // resumed type, which shares `Elem`'s size and alignment (checked
            // in `new`).
            unsafe { std::ptr::drop_in_place(slot.cast::<Resumed>()) };
        }
        for i in self.cursor..self.len {
            // SAFETY: `i < len`, in bounds of the children buffer.
            let slot = unsafe { base.add(i) };
            // SAFETY: the slot still holds a valid suspended child.
            unsafe { std::ptr::drop_in_place(slot) };
        }
        // SAFETY: every element has been dropped, moved or consumed; zeroing the
        // length keeps the `Vec` from dropping them again, so it frees only its
        // buffer.
        unsafe { children.set_len(0) };
        // SAFETY: `raw` came from `Box::into_raw` (precondition 1), and with
        // its children emptied it is sound to drop (precondition 3).
        drop(unsafe { Box::from_raw(self.raw) });
    }
}

/// Clear `aggregate` and push back one entry per child sitting on `doc_id`,
/// returning how many were pushed.
///
/// A composite's aggregate borrows one entry per child sitting on the
/// composite's document, and each entry is a pointer derived from a borrow of
/// that child's result. Transitioning a child reads it out of its slot, passes
/// it by value through its own `resume`, and writes it back: the entry's address
/// still designates the child's result afterwards, but the borrow it was
/// derived from does not survive the round trip — so every entry has to be
/// written afresh, or dropped, before the composite's own allocation is
/// re-narrowed. This is the writing-afresh half, for a resume exit that
/// publishes the aggregate without a re-seek behind it.
///
/// Each composite turns the returned count into its own verdict: a union needs
/// one contributor, an intersection needs every child.
///
/// # Why rebuild rather than re-derive
///
/// The alternative is to keep the entry list and refresh each entry in place,
/// which means recognising which child an entry came from — and an entry
/// records only an address, so the only handle available is "the survivor that
/// still lives at that address". That handle is weak in both directions: it
/// stops identifying anything once a dropped child's slot has been compacted
/// over, and it cannot distinguish the child that moved onto that address from
/// the one that was always there.
///
/// A composite does not need the handle. Its contributor set is a *function* of
/// the children — every child whose `current()` sits on the composite's
/// document, which is what the read path evaluates when it builds the
/// aggregate — so it can be recomputed from the survivors in one pass, and the
/// entries never have to be identified at all.
///
/// # What is recomputed, and what is carried across
///
/// [`freq`] and [`field_mask`] are recomputed. They are copies of what each
/// contributing child holds, so they are functions of the same contributor set
/// as the entries; recomputing them together is what keeps the two from
/// disagreeing. Preserving them across a rebuild that lost a contributor would
/// leave the result claiming a frequency and — worse — a set of fields that no
/// surviving entry accounts for, and `field_mask` decides field filtering and
/// field-weighted scoring.
///
/// [`yielded_values`] are carried across untouched, because they are *not* a function of
/// the children: [`RSIndexResult::push_borrowed`] **moves** a child's yielded values
/// into the composite when the aggregate is first built, leaving the child with
/// none. There is nothing to re-accumulate, so resetting them would discard
/// them for good — a KNN child's `__vector_score` vanishing from the reply. The
/// cost of keeping them is that a yielded value contributed by a child that has since
/// been dropped stays; the alternative loses the surviving children's yielded values
/// too, to remove it. Should a union then re-settle,
/// [`restore_gathered_yielded_values`] decides which of them it goes on publishing.
///
/// `doc_id` is the document the rebuild is *for*: the input to the contributor
/// test rather than an output of it.
///
/// # Order
///
/// Entries are pushed in the order `children` yields them, and with
/// `QUICK_EXIT`, for a union that reports a single child rather than
/// aggregating, the loop stops at the first contributor. Which child that is,
/// and the order the entries come back in, are therefore the caller's choice;
/// each composite documents its own at the call site.
///
/// # Call it last
///
/// Not merely "before the cast": **after** the child walk, **after** any
/// side-table rebuild, and with no `&mut` taken to a child afterwards. Each
/// entry is derived from a shared reborrow of a `&mut` to its child, so any
/// later mutable access to that child — a `read`, a `skip_to`, another
/// `current`, an `iter_mut` over the children, a `swap_remove`, a sort — pops
/// the tag it carries. `&mut` to the composite itself is fine; the entries
/// point into the *children's* allocations.
///
/// A resume that goes on to re-seek cannot honour that: the re-seek moves
/// children before it rebuilds the aggregate itself. Such a resume clears the
/// records instead of calling this, so it never holds an entry the re-seek
/// would leave stale.
///
/// [`freq`]: index_result::RawIndexResult::freq
/// [`field_mask`]: index_result::RawIndexResult::field_mask
/// [`yielded_values`]: index_result::RawIndexResult::yielded_values
/// [`restore_gathered_yielded_values`]: crate::union::restore_gathered_yielded_values
pub(crate) fn repush_borrowed_entries<'a, 'child, R, const QUICK_EXIT: bool>(
    aggregate: &mut RawBorrowedAggregateResult<'a, Suspended>,
    doc_id: DocId,
    freq: &mut u32,
    field_mask: &mut FieldMask,
    children: impl IntoIterator<Item = &'child mut R>,
) -> usize
where
    R: RQEIterator<'a> + 'child,
{
    // Drops the records and the kind mask; `push_borrowed_ptr_from_ref` rebuilds
    // both, entry by entry. Deliberately not `reset_aggregate`, which would also
    // take `doc_id` and the yielded values, which cannot be put back. See
    // `# What is recomputed` above.
    aggregate.reset();
    *freq = 0;
    *field_mask = 0;

    let mut contributors = 0;
    for child in children {
        // A child at EOF publishes no result, and one whose own resume carried
        // it past the composite's document no longer describes that document.
        let Some(current) = child.current() else {
            continue;
        };
        if current.doc_id != doc_id {
            continue;
        }
        // The entry is taken from a shared reborrow, so the tag it carries stays
        // valid for as long as nothing takes `&mut` to this child again. The
        // loop only ever moves on to a *different* child, and the composite
        // takes none after this call returns.
        let current: &RSIndexResult<'a> = &*current;

        *freq += current.freq;
        *field_mask |= current.field_mask;
        aggregate.push_borrowed_ptr_from_ref(current);
        contributors += 1;

        if QUICK_EXIT {
            break;
        }
    }
    contributors
}

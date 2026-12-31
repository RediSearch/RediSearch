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

use std::{cell::Cell, marker::PhantomData, ops::ControlFlow};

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
    let weight = union.score_weight();
    let reaches =
        |fold: BoundFold| !score_bound::can_drop(fold.bound(weight), min_competitive_score);
    let pivot_at = |at: DocId| {
        if at > start {
            PivotStep::SkipTo(at)
        } else {
            PivotStep::Read
        }
    };
    let mut fold = BoundFold::new(union.bound_composition(), Matching::Some);
    // The same children, each bounded by its `max_score`, which holds past any block end.
    let mut list_fold = fold;
    let mut window_end = DocId::MAX;
    // The `from` of the children added so far, all of which share it until the walk moves on.
    let mut at = None;
    let mut decided = None;
    union.visit_live_children_in_order(|child| {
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
/// [`read`](RQEIterator::read) and [`skip_to`](RQEIterator::skip_to).
///
/// Before each move it chooses a pivot from its children's bounds ([`pivot_step`]) and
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

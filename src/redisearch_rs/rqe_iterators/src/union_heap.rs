/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Heap variant of the union iterator with O(log n) min-finding.

use crate::score_bound::BoundComposition;
use index_result::{RSIndexResult, RawBorrowedAggregateResult, RawIndexResult};
use ref_mode::{Active, Ref, Suspended};
use rqe_core::DocId;
use std::{cmp::Reverse, collections::BinaryHeap, ops::ControlFlow, ptr::NonNull};

use crate::composite::FreeSuspendedShell;
use crate::union::{
    RebuildOutcome, SettleOutcome, rebuild_borrowed_entries, restore_gathered_yielded_values,
    result_is_borrowed_union,
};
use crate::utils::{DocIdMinHeap, HeapEntry};
use crate::{
    IteratorType, RQEIterator, RQEIteratorError, RQESuspendedIterator, ResumeOutcome,
    SkipToOutcome,
    boxed::{ResumeSlotOutcome, resume_child_slot_in_place},
};
use index_spec::IndexSpecReadGuard;

/// Yields documents appearing in ANY child iterator using a binary heap.
///
/// Parameterised over a [`Ref`] mode — see [`UnionHeap`] for the [`Active`]
/// instantiation that implements [`RQEIterator`].
///
/// Unlike [`crate::Intersection`] which requires documents to appear in ALL children,
/// `UnionHeap` yields documents that appear in at least one child. When multiple children
/// have the same document, their results are aggregated (unless `QUICK_EXIT` is `true`).
///
/// Uses O(log n) min-finding via a binary heap. Better for large numbers of children
/// (typically >20) where the heap overhead is outweighed by faster min-finding.
///
/// For small numbers of children, consider using [`crate::UnionFlat`] instead.
///
/// # Type Parameters
///
/// - `Rf`: The [`Ref`] mode.
/// - `I`: The child iterator type, must implement [`RQEIterator`].
/// - `QUICK_EXIT`: If `true`, returns immediately after finding any matching child.
///   If `false`, aggregates results from all children with the minimum doc_id.
#[repr(C)]
pub struct RawUnionHeap<'query, Rf: Ref, I, const QUICK_EXIT: bool> {
    children: Vec<I>,
    num_estimated: usize,
    /// Number of children that have not yet reached EOF.
    ///
    /// Tracked separately from [`Self::heap`] because the heap is lazily
    /// populated on the first `read`/`skip_to` call, so `heap.len()` is 0
    /// before that even though all children are active.
    num_active: usize,
    is_eof: bool,
    /// Reused across calls to avoid allocations.
    result: RawIndexResult<'query, Rf>,
    /// How this composite combines its children's bounds; see [`BoundComposition`].
    bound_composition: BoundComposition,
    /// Its [`max_score`](RQEIterator::max_score); see [`ListBoundCache`].
    ///
    /// [`ListBoundCache`]: crate::composite::ListBoundCache
    list_bound: crate::composite::ListBoundCache,
    /// Its children split for MaxScore; see [`MaxScoreLanes`].
    ///
    /// [`MaxScoreLanes`]: crate::composite::MaxScoreLanes
    max_score_lanes: crate::composite::MaxScoreLanes,
    /// Whether a stopped MaxScore walk may have moved the children backing the document the
    /// union still stands on past it; see [`PivotingUnion::mark_children_ahead`].
    ///
    /// [`PivotingUnion::mark_children_ahead`]: crate::composite::PivotingUnion::mark_children_ahead
    children_ahead: bool,
    /// Min-heap of `(doc_id, child_index)`.
    heap: DocIdMinHeap,
    /// Scratch for [`PivotingUnion::visit_live_children_in_order`]: the heap slots next in line,
    /// as `(doc_id, heap slot)`. Kept between calls only to reuse its allocation.
    ///
    /// `None` until the union is first read under a score threshold: only the thresholded read
    /// path walks the heap in order, and a union that is never read that way never needs it.
    ///
    /// [`PivotingUnion::visit_live_children_in_order`]: crate::composite::PivotingUnion::visit_live_children_in_order
    pivot_frontier: Option<BinaryHeap<Reverse<(DocId, usize)>>>,
}

/// Alias for an [`Active`] [`RawUnionHeap`] — the only instantiation with an
/// [`RQEIterator`] impl today.
pub type UnionHeap<'index, I, const QUICK_EXIT: bool> =
    RawUnionHeap<'index, Active<'index>, I, QUICK_EXIT>;

// Compile-time proof of invariant 1 on `RawUnionHeap`: for a representative
// concrete child, the `Active` and `Suspended` instantiations are
// layout-identical. The child elements' own compatibility is their invariant 1
// (enforced generically by the slot helpers); `result` is layout-compatible
// across `Rf` (proven in `index_result`); `heap` and the remaining fields are
// `Rf`-free. `QUICK_EXIT` never affects layout.
const _: () = {
    use crate::Wildcard;
    use std::mem::{align_of, offset_of, size_of};
    type AChild = Wildcard<'static>;
    type SChild = <Wildcard<'static> as RQEIterator<'static>>::Suspended;
    type A = RawUnionHeap<'static, Active<'static>, AChild, false>;
    type S = RawUnionHeap<'static, Suspended, SChild, false>;
    assert!(offset_of!(A, children) == offset_of!(S, children));
    assert!(offset_of!(A, num_estimated) == offset_of!(S, num_estimated));
    assert!(offset_of!(A, num_active) == offset_of!(S, num_active));
    assert!(offset_of!(A, is_eof) == offset_of!(S, is_eof));
    assert!(offset_of!(A, result) == offset_of!(S, result));
    assert!(offset_of!(A, bound_composition) == offset_of!(S, bound_composition));
    assert!(offset_of!(A, list_bound) == offset_of!(S, list_bound));
    assert!(offset_of!(A, max_score_lanes) == offset_of!(S, max_score_lanes));
    assert!(offset_of!(A, children_ahead) == offset_of!(S, children_ahead));
    assert!(offset_of!(A, heap) == offset_of!(S, heap));
    assert!(offset_of!(A, pivot_frontier) == offset_of!(S, pivot_frontier));
    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

/// Calls `f` with the child index of every heap entry on `min_id`, in the
/// order the union's aggregate lists them.
///
/// A DFS over the heap array, pruning subtrees where `doc_id > min_id` (heap
/// property guarantees all descendants are also `>= doc_id`). `min_id` must be
/// the heap's own minimum: the prune reads any mismatch as "past `min_id`, and
/// so is everything below", which only holds when nothing in the heap sorts
/// *below* it.
fn for_each_contributor(heap: &[HeapEntry], min_id: DocId, mut f: impl FnMut(usize)) {
    if heap.is_empty() {
        return;
    }

    // A 64-element stack is sufficient for a binary heap of up to 2^64 elements.
    let mut stack = [0usize; 64];
    let mut stack_len = 1;
    stack[0] = 0;

    while stack_len > 0 {
        stack_len -= 1;
        let heap_idx = stack[stack_len];

        if heap_idx >= heap.len() {
            continue;
        }

        let entry = heap[heap_idx];
        if entry.doc_id != min_id {
            continue;
        }

        f(entry.child_idx);

        // both children of heap_idx are >= doc_id due to heap property
        let left_heap_idx = 2 * heap_idx + 1;
        let right_heap_idx = 2 * heap_idx + 2;

        if left_heap_idx < heap.len() && stack_len < 64 {
            stack[stack_len] = left_heap_idx;
            stack_len += 1;
        }
        if right_heap_idx < heap.len() && stack_len < 64 {
            stack[stack_len] = right_heap_idx;
            stack_len += 1;
        }
    }
}

// Methods used in both modes.
impl<'query, Rf: Ref, I, const QUICK_EXIT: bool> RawUnionHeap<'query, Rf, I, QUICK_EXIT> {
    /// Returns the total number of children (including exhausted ones).
    pub const fn num_children_total(&self) -> usize {
        self.children.len()
    }

    /// Returns the number of currently active (non-exhausted) children.
    pub const fn num_children_active(&self) -> usize {
        self.num_active
    }

    /// Returns a shared reference to the child originally at insertion index `idx`.
    ///
    /// If any child was removed, there is no guarantee that the same child will be at this position.
    /// Returns [`None`] if the child is out of range.
    pub fn child_at(&self, idx: usize) -> Option<&I> {
        self.children.get(idx)
    }

    /// Returns every child still held, in storage order.
    pub fn children(&self) -> Vec<&I> {
        self.children.iter().collect()
    }
}

impl<'index, I, const QUICK_EXIT: bool> UnionHeap<'index, I, QUICK_EXIT>
where
    I: RQEIterator<'index>,
{
    /// This composite, combining its children's bounds as `composition` does.
    #[must_use]
    pub const fn with_bound_composition(mut self, composition: BoundComposition) -> Self {
        self.bound_composition = composition;
        self
    }

    /// Creates a new heap union iterator. If `children` is empty, returns an
    /// iterator immediately at EOF.
    #[must_use]
    pub fn new(children: Vec<I>) -> Self {
        let num_estimated: usize = children.iter().map(|c| c.num_estimated()).sum();
        let num_children = children.len();

        if children.is_empty() {
            return Self {
                children,
                num_estimated: 0,
                num_active: 0,
                is_eof: true,
                result: RSIndexResult::build_union(0).build(),
                bound_composition: BoundComposition::Conservative,
                list_bound: Default::default(),
                max_score_lanes: Default::default(),
                children_ahead: false,
                heap: DocIdMinHeap::new(),
                pivot_frontier: None,
            };
        }

        Self {
            children,
            num_estimated,
            num_active: num_children,
            is_eof: false,
            result: RSIndexResult::build_union(num_children).build(),
            bound_composition: BoundComposition::Conservative,
            list_bound: Default::default(),
            max_score_lanes: Default::default(),
            children_ahead: false,
            heap: DocIdMinHeap::with_capacity(num_children),
            pivot_frontier: None,
        }
    }

    /// Returns a mutable iterator over all children (including exhausted ones).
    pub fn children_mut(&mut self) -> impl Iterator<Item = &mut I> {
        self.children.iter_mut()
    }

    /// Consumes the iterator and returns its children.
    pub fn into_children(self) -> Vec<I> {
        self.children
    }

    /// Consumes the iterator and returns a [`super::UnionTrimmed`] over the same children,
    /// or [`None`] if there are fewer than 3 children.
    pub fn into_trimmed(self, limit: usize, asc: bool) -> Option<super::UnionTrimmed<'index, I>> {
        (self.children.len() >= 3).then(|| super::UnionTrimmed::new(self.children, limit, asc))
    }

    /// Rebuilds the heap from scratch based on current child positions.
    /// Used after revalidation when children may have moved arbitrarily.
    ///
    /// Every child that still owes a result is pushed, and only those that have
    /// run past their last one are left out (see [`RQEIterator::at_eof`]). Leaving
    /// out a child that has merely returned its final document would lose it — and
    /// report EOF for the union outright, if it was the only one left.
    fn rebuild_heap(&mut self) {
        self.heap.clear();
        for (idx, child) in self.children.iter().enumerate() {
            if !child.at_eof() {
                self.heap.push(child.last_doc_id(), idx);
            }
        }
    }

    /// Settles the union's position after its children have moved, and reports where
    /// that leaves it.
    ///
    /// Called by [`RQESuspendedIterator::resume`] after rebuilding the heap and
    /// `num_active`, since removing an aborted child invalidates both.
    /// `rebuild_heap` leaves out the ones still exhausted.
    ///
    /// `original_last_doc_id` is the position the union held before the children moved.
    fn settle_after_children_changed(
        &mut self,
        original_last_doc_id: DocId,
    ) -> Result<SettleOutcome, RQEIteratorError> {
        // A move to another document publishes that document's yielded values, drained
        // afresh by the rebuild; staying put has to restore these.
        let gathered = std::mem::take(&mut self.result.yielded_values);

        let Some(mut min) = self.heap.peek() else {
            self.is_eof = true;
            return Ok(SettleOutcome::Moved);
        };

        // A minimum *behind* the union is not a position to move to — adopting it
        // would replay documents, because a reported move has the caller emit
        // `current` in place of a read and the read after that resumes from there.
        // `iterator_api.h` says `VALIDATE_MOVED` means the position moved
        // *forward*, and `Not`'s resume asserts that of its child — which is
        // where a `QUICK_EXIT` union usually sits.
        //
        // With `QUICK_EXIT` this is the mode's own early return, and routine:
        // `rebuild_heap` keys on `last_doc_id()`, which answers 0 for a child that
        // has never been read and an earlier round's id for one that
        // `advance_lagging_children` left in the heap when it returned on an exact
        // match.
        //
        // A full union cannot get here: `advance_matching_children` leaves no active
        // child behind the union, and exhaustion is terminal (see
        // [`RQEIterator::at_eof`]). Asserted, since the recovery below is quick mode's.
        if min.doc_id < original_last_doc_id {
            debug_assert!(
                QUICK_EXIT,
                "a full union's child moved behind the union's position: doc {} comes \
                 before doc {original_last_doc_id}",
                min.doc_id,
            );

            // A child still sitting on the union's document backs the position as
            // it stands: republish from it (the result holds raw pointers into
            // children that may have moved or been dropped) and report no change,
            // with no reads spent. `min.child_idx` cannot serve — that is the
            // lagging child just rejected. Quick mode only: its laggers are
            // ordinary state for the next `read`/`skip_to` to seek past, while a
            // full union must catch them up below either way —
            // `advance_matching_children` and `build_aggregate_result` rely on
            // the root not sitting behind the union.
            if QUICK_EXIT
                && let Some(idx) = self
                    .children
                    .iter()
                    .position(|c| !c.at_eof() && c.last_doc_id() == original_last_doc_id)
            {
                self.quick_set_from_child(idx);

                debug_assert_eq!(
                    self.last_doc_id(),
                    original_last_doc_id,
                    "staying put must leave the position untouched",
                );

                restore_gathered_yielded_values::<QUICK_EXIT>(&mut self.result, gathered);
                return Ok(SettleOutcome::Unchanged);
            }

            // Nothing already sits on the union's document, but a lagging child
            // may still *hold* it: the early return that stranded it never
            // consumed its position. The union may not step over the document
            // before asking — under a `NOT`, its position is not a delivered
            // result but the next id the `NOT` has yet to exclude, and stepping
            // over it would let that document into the result set. So the laggers
            // are seeked to the abandoned position itself, not past it — which is
            // exactly `advance_lagging_children`, down to quick mode's early
            // return on the child that lands there.
            //
            // These reads cannot be avoided. An `Err` here reaches the caller as
            // `VALIDATE_ABORTED`, freeing the iterator and substituting an empty
            // one — blunt, but better than handing out a position no child backs.
            let early_match = self.advance_lagging_children(original_last_doc_id)?;
            if QUICK_EXIT && early_match != usize::MAX {
                // Still matched after all: the union stays on it, backed by this
                // child; remaining laggers wait for the next call.
                self.quick_set_from_child(early_match);

                debug_assert_eq!(
                    self.last_doc_id(),
                    original_last_doc_id,
                    "staying put must leave the position untouched",
                );

                restore_gathered_yielded_values::<QUICK_EXIT>(&mut self.result, gathered);
                return Ok(SettleOutcome::Unchanged);
            }

            min = match self.heap.peek() {
                Some(min) => min,
                // Seeking the laggers forward ran the union out of documents.
                None => {
                    self.is_eof = true;
                    return Ok(SettleOutcome::Moved);
                }
            };

            // Every child left in the heap now sits at or past the abandoned
            // position, so the root is a position again: equal to it when
            // children still match the document (full mode only — quick mode
            // returned above), later otherwise.
            debug_assert!(
                min.doc_id >= original_last_doc_id,
                "every lagging child was just seeked to the union's position",
            );
        }

        let min_doc_id = min.doc_id;
        let min_child_idx = min.child_idx;
        if QUICK_EXIT {
            self.quick_set_from_child(min_child_idx);
        } else {
            self.build_aggregate_result(min_doc_id);
        }

        if self.last_doc_id() == original_last_doc_id {
            restore_gathered_yielded_values::<QUICK_EXIT>(&mut self.result, gathered);
            return Ok(SettleOutcome::Unchanged);
        }

        debug_assert!(
            self.last_doc_id() > original_last_doc_id,
            "a reported move must be forward",
        );

        Ok(SettleOutcome::Moved)
    }

    /// Advances all lagging children in the heap to at least `doc_id`.
    ///
    /// In `QUICK_EXIT` mode, returns the child index on an exact match,
    /// leaving remaining lagging children for the next call.
    /// Returns `usize::MAX` if no exact match was found.
    fn advance_lagging_children(&mut self, doc_id: DocId) -> Result<usize, RQEIteratorError> {
        if self.heap.is_empty() {
            return Ok(usize::MAX);
        }
        loop {
            let root = self.heap.peek().unwrap();
            if root.doc_id >= doc_id {
                break;
            }

            let child = &mut self.children[root.child_idx];
            match child.skip_to(doc_id)? {
                Some(SkipToOutcome::Found(r)) => {
                    self.heap.replace_root(r.doc_id, root.child_idx);
                    if QUICK_EXIT {
                        return Ok(root.child_idx);
                    }
                }
                Some(SkipToOutcome::NotFound(r)) => {
                    self.heap.replace_root(r.doc_id, root.child_idx);
                }
                None => {
                    self.heap.pop();
                    self.num_active -= 1;
                    if self.heap.is_empty() {
                        break;
                    }
                }
            }
        }
        Ok(usize::MAX)
    }

    /// Ensures all children are at or beyond `doc_id`.
    ///
    /// On the first call (heap empty), initializes the heap by skipping every
    /// child to the target. Otherwise delegates to [`Self::advance_lagging_children`].
    /// Returns a child index on early match, or `usize::MAX` if none.
    fn advance_to(&mut self, doc_id: DocId) -> Result<usize, RQEIteratorError> {
        if self.heap.is_empty() && self.last_doc_id() == 0 {
            for (idx, child) in self.children.iter_mut().enumerate() {
                if child.at_eof() {
                    continue;
                }
                if let Some(SkipToOutcome::Found(r) | SkipToOutcome::NotFound(r)) =
                    child.skip_to(doc_id)?
                {
                    self.heap.push(r.doc_id, idx);
                }
            }
            // Derived rather than decremented, as in `initialize_children`: a child already at EOF
            // is skipped above and must not count, and a `revalidate` before this first call may
            // have counted only the children its own heap rebuild kept.
            self.num_active = self.heap.len();
            Ok(usize::MAX)
        } else {
            self.advance_lagging_children(doc_id)
        }
    }
}

// Methods reachable only when `QUICK_EXIT` is `false`, grouped so that the full-mode
// read path reads together. Each guards its mode at entry rather than being typed on
// `UnionHeap<'index, I, false>`: the caller is the generic `RQEIterator` impl, which
// cannot reach a method that exists for only one value of a const generic (E0599),
// and splitting that impl in two would strand its `ProfileChildren` dependent.
impl<'index, I, const QUICK_EXIT: bool> UnionHeap<'index, I, QUICK_EXIT>
where
    I: RQEIterator<'index>,
{
    /// Advances the children at the heap root that are sitting on `current_id`.
    ///
    /// Only [`Self::read_full`] calls this, so the root can never be *behind*
    /// `current_id`: full-mode `read`/`skip_to` advance every child in the heap, and
    /// exhaustion is terminal ([`at_eof`](RQEIterator::at_eof)). A root behind would
    /// replay a delivered document, so this is asserted.
    fn advance_matching_children(&mut self, current_id: DocId) -> Result<(), RQEIteratorError> {
        if QUICK_EXIT {
            panic!("a quick union reads through skip_to instead");
        }

        if self.heap.is_empty() {
            return Ok(());
        }
        loop {
            let root = self.heap.peek().unwrap();
            debug_assert!(
                root.doc_id >= current_id,
                "a full union's child cannot fall behind it: {} < {current_id}",
                root.doc_id,
            );
            if root.doc_id != current_id {
                break;
            }

            let child = &mut self.children[root.child_idx];
            if child.read()?.is_some() {
                self.heap.replace_root(child.last_doc_id(), root.child_idx);
            } else {
                self.heap.pop();
                self.num_active -= 1;
                if self.heap.is_empty() {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Aggregates results from all children whose `last_doc_id` equals `min_id`.
    ///
    /// Uses DFS over the heap array, pruning subtrees where `doc_id > min_id`
    /// (heap property guarantees all descendants are also `>= doc_id`).
    ///
    /// `min_id` must be the heap's own minimum. The prune reads any mismatch as
    /// "past `min_id`, and so is everything below", which only holds when nothing in
    /// the heap sorts *below* `min_id` — pointed anywhere else, the descent stops at
    /// the root and the aggregate comes back empty. Only `QUICK_EXIT == false` callers
    /// reach here, and each passes `self.heap.peek()`, so that holds by construction.
    fn build_aggregate_result(&mut self, min_id: DocId) {
        if QUICK_EXIT {
            panic!("a quick union never aggregates; it reports a single child");
        }
        debug_assert_eq!(
            self.heap.peek().map(|min| min.doc_id),
            Some(min_id),
            "the descent's prune is only valid at the heap's minimum",
        );

        self.result.reset_aggregate();
        self.result.doc_id = min_id;

        let children = &mut self.children;
        let result = &mut self.result;
        for_each_contributor(self.heap.as_slice(), min_id, |child_idx| {
            if let Some(child_result) = children[child_idx].current() {
                let drained_yielded_values = std::mem::take(&mut child_result.yielded_values);
                let child_ptr: *const RSIndexResult<'index> = child_result;
                // SAFETY: We need a raw pointer to decouple the borrow of the child's
                // result from `&mut self.result`. This is sound because:
                // 1. `self.children[i]` and `self.result` are disjoint fields — no aliasing.
                // 2. The child is owned by `self`, so the 'index data remains valid.
                let child_ref = unsafe { &*child_ptr };
                result.push_borrowed(child_ref, drained_yielded_values);
            }
        });
    }

    /// Performs initial read on all children and builds the heap.
    ///
    /// Clears the heap first: a resume before the first read runs
    /// [`Self::rebuild_heap`] while every child is still at `last_doc_id() == 0`,
    /// and those doc-0 entries would otherwise sort ahead of every real id.
    fn initialize_children(&mut self) -> Result<(), RQEIteratorError> {
        if QUICK_EXIT {
            panic!("a quick union builds its heap through advance_to instead");
        }

        self.heap.clear();
        for (idx, child) in self.children.iter_mut().enumerate() {
            if child.last_doc_id() == 0 && !child.at_eof() {
                if child.read()?.is_some() {
                    self.heap.push(child.last_doc_id(), idx);
                }
            } else if child.last_doc_id() > 0 {
                self.heap.push(child.last_doc_id(), idx);
            }
        }
        // Derived here rather than adjusted, for the same reason the heap is:
        // a `rebuild_heap` before the first read counts only the children it kept,
        // and this pass can seed the heap with one it dropped. Leaving the count
        // alone would let the per-child decrements below run past zero.
        self.num_active = self.heap.len();
        Ok(())
    }

    /// Full mode read — advances matching children and finds minimum.
    fn read_full(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        if QUICK_EXIT {
            panic!("a quick union reads through read_quick");
        }

        let previous_id = self.last_doc_id();
        if previous_id == 0 {
            self.initialize_children()?;
        } else {
            self.advance_matching_children(previous_id)?;
        }

        let Some(min) = self.heap.peek() else {
            self.is_eof = true;
            return Ok(None);
        };

        debug_assert!(
            min.doc_id > previous_id,
            "a read must move forward: {previous_id} -> {}",
            min.doc_id,
        );

        self.build_aggregate_result(min.doc_id);
        Ok(Some(&mut self.result))
    }
}

// Methods reachable only when `QUICK_EXIT` is `true`. See the note above.
impl<'index, I, const QUICK_EXIT: bool> UnionHeap<'index, I, QUICK_EXIT>
where
    I: RQEIterator<'index>,
{
    /// Quick mode read — delegates to `skip_to(last_doc_id + 1)`.
    fn read_quick(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        if !QUICK_EXIT {
            panic!("a full union reads through read_full");
        }

        let next_id = self.last_doc_id().saturating_add(1);
        match self.skip_to(next_id)? {
            Some(SkipToOutcome::Found(r) | SkipToOutcome::NotFound(r)) => Ok(Some(r)),
            None => Ok(None),
        }
    }

    /// Sets the union result directly from the child at `child_idx`.
    fn quick_set_from_child(&mut self, child_idx: usize) {
        if !QUICK_EXIT {
            panic!("a full union aggregates every matching child instead");
        }

        let child = &mut self.children[child_idx];

        self.result.reset_aggregate();
        self.result.doc_id = child.last_doc_id();

        if let Some(child_result) = child.current() {
            let drained_yielded_values = std::mem::take(&mut child_result.yielded_values);
            let child_ptr: *const RSIndexResult<'index> = child_result;
            // SAFETY: We need a raw pointer to decouple the borrow of the child's
            // result from `&mut self.result`. This is sound because:
            // 1. `self.children[i]` and `self.result` are disjoint fields — no aliasing.
            // 2. The child is owned by `self`, so the 'index data remains valid.
            let child_ref = unsafe { &*child_ptr };
            self.result.push_borrowed(child_ref, drained_yielded_values);
        }
    }
}

// ============================================================================
// RQEIterator implementation for UnionHeap
// ============================================================================

impl<'index, I, const QUICK_EXIT: bool> RQEIterator<'index> for UnionHeap<'index, I, QUICK_EXIT>
where
    I: RQEIterator<'index>,
{
    type Suspended = RawUnionHeap<'index, Suspended, I::Suspended, QUICK_EXIT>;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        let raw = Box::into_raw(self);
        // SAFETY: `raw` came from `Box::into_raw` and is exclusively owned for
        // the rest of this function.
        let children = unsafe { NonNull::from(&mut (*raw).children) };
        // SAFETY: 1. `children` is valid and unaliased, as above. 2. Each
        // element is the child itself. 3. The cast below relabels every slot as
        // `I::Suspended`.
        unsafe { crate::boxed::suspend_children_in_place(children, |child| child) };
        // SAFETY: `RawUnionHeap` is `#[repr(C)]` over `Vec<I>` (now byte-
        // rewritten as `Vec<I::Suspended>` contents), `result:
        // RawIndexResult<Rf>` (layout-compatible via `SharedPtr`), and
        // a heap of plain doc-ids/indices (no `Rf` in its types).
        unsafe {
            Box::from_raw(raw as *mut RawUnionHeap<'index, Suspended, I::Suspended, QUICK_EXIT>)
        }
    }

    #[inline]
    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        (!self.is_eof).then_some(&mut self.result)
    }

    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        if self.is_eof {
            return Ok(None);
        }

        if QUICK_EXIT {
            self.read_quick()
        } else {
            self.read_full()
        }
    }

    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        if self.is_eof {
            return Ok(None);
        }

        debug_assert!(self.last_doc_id() < doc_id);

        let early_match = self.advance_to(doc_id)?;

        // Early match found during advancement — skip the heap peek.
        if QUICK_EXIT && early_match != usize::MAX {
            self.quick_set_from_child(early_match);
            return Ok(Some(SkipToOutcome::Found(&mut self.result)));
        }

        let Some(min) = self.heap.peek() else {
            self.is_eof = true;
            return Ok(None);
        };

        if QUICK_EXIT {
            self.quick_set_from_child(min.child_idx);
        } else {
            self.build_aggregate_result(min.doc_id);
        }

        if min.doc_id == doc_id {
            Ok(Some(SkipToOutcome::Found(&mut self.result)))
        } else {
            Ok(Some(SkipToOutcome::NotFound(&mut self.result)))
        }
    }

    fn rewind(&mut self) {
        self.is_eof = self.children.is_empty();
        self.num_active = self.children.len();
        self.list_bound.clear();
        self.max_score_lanes.clear();
        self.children_ahead = false;
        self.result.reset_aggregate();
        self.children.iter_mut().for_each(|c| c.rewind());
        self.heap.clear();
    }

    #[inline(always)]
    fn num_estimated(&self) -> usize {
        self.num_estimated
    }

    #[inline(always)]
    fn last_doc_id(&self) -> DocId {
        self.result.doc_id
    }

    #[inline(always)]
    fn at_eof(&self) -> bool {
        self.is_eof
    }

    #[inline(always)]
    fn type_(&self) -> IteratorType {
        IteratorType::Union
    }

    fn intersection_sort_weight(&self, prioritize_union_children: bool) -> f64 {
        if prioritize_union_children {
            self.children.len().max(1) as f64
        } else {
            1.0
        }
    }

    fn reports_score_bounds(&self) -> bool {
        crate::composite::all_report_score_bounds(&self.children)
    }

    fn current_max_score(&self) -> f64 {
        if self.is_eof {
            return f64::INFINITY;
        }
        let doc_id = self.last_doc_id();
        // A full union stands on its heap's minimum after every move, so the children on it are
        // found by the same pruned descent `build_aggregate_result` uses, not by a scan of every
        // child: `union_read_with_threshold` asks once per candidate. A quick-exit union can
        // leave children behind it, below that minimum, and so takes the scan.
        if !QUICK_EXIT && self.heap.peek().is_some_and(|min| min.doc_id == doc_id) {
            let mut fold = crate::composite::BoundFold::new(
                self.bound_composition,
                crate::composite::Matching::Every,
            );
            for_each_contributor(self.heap.as_slice(), doc_id, |child_idx| {
                fold.add(self.children[child_idx].current_max_score());
            });
            return fold.bound(self.result.weight);
        }
        // Every child on the document matches it, so each bounds its score, whichever of them a
        // quick-exit union keeps in its aggregate result.
        crate::composite::combined_max_score(
            self.children
                .iter()
                // A child that ran out may still stand on the document (see
                // `RQEIterator::skip_to_with_threshold`) without matching it. Checked
                // second, so only the children on the document pay for the call.
                .filter(|child| child.last_doc_id() == doc_id && !child.at_eof()),
            self.result.weight,
            self.bound_composition,
        )
    }

    fn current_block_bound(&self) -> Option<crate::score_bound::BlockBound> {
        if self.is_eof || self.last_doc_id() == 0 {
            return None;
        }
        // The same children the pivot reads, so an enclosing window and this union's own pivot
        // agree on which children bound the block.
        crate::composite::combined_block_bound(
            crate::composite::PivotingUnion::live_children(self),
            crate::composite::PivotingUnion::score_weight(self),
            self.bound_composition,
            crate::composite::Matching::Some,
        )
    }

    fn max_score(&self) -> f64 {
        // A child at its end yields nothing more, so only the live ones bound what is left.
        self.list_bound.get(self.num_active, || {
            crate::composite::combined_list_bound(
                crate::composite::PivotingUnion::live_children(self),
                crate::composite::PivotingUnion::score_weight(self),
                self.bound_composition,
                crate::composite::Matching::Some,
            )
        })
    }

    fn read_with_threshold(
        &mut self,
        min_competitive_score: crate::score_bound::MinCompetitiveScore,
    ) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        if QUICK_EXIT {
            // A quick-exit union keeps the record of the first lagging child its plain read finds
            // on a document, which a MaxScore or pivot step, settling on the heap's root, may not
            // pick: so it reads plainly.
            return crate::composite::union_read_plainly_with_threshold(
                self,
                min_competitive_score,
            );
        }
        crate::composite::union_read_with_threshold(self, min_competitive_score)
    }
}

impl<'index, I, const QUICK_EXIT: bool> crate::composite::PivotingUnion<'index>
    for UnionHeap<'index, I, QUICK_EXIT>
where
    I: RQEIterator<'index>,
{
    type Child = I;

    fn live_children<'a>(&'a self) -> impl Iterator<Item = &'a I>
    where
        I: 'a,
    {
        self.children.iter().filter(|child| !child.at_eof())
    }

    fn score_weight(&self) -> f64 {
        self.result.weight
    }

    fn bound_composition(&self) -> BoundComposition {
        self.bound_composition
    }

    fn finish(&mut self) {
        self.is_eof = true;
    }

    const STABLE_SLOTS: bool = true;

    fn live_count(&self) -> usize {
        self.num_active
    }

    fn max_score_lanes(&mut self) -> &mut crate::composite::MaxScoreLanes {
        &mut self.max_score_lanes
    }

    fn child_slots(&self) -> usize {
        self.children.len()
    }

    fn child(&self, slot: usize) -> &I {
        &self.children[slot]
    }

    fn child_rank(&self, slot: usize) -> usize {
        slot
    }

    fn child_mut(&mut self, slot: usize) -> &mut I {
        &mut self.children[slot]
    }

    /// Slots are indices into the children, which never move, so only the heap is rebuilt.
    fn children_moved(&mut self) {
        self.rebuild_heap();
        self.num_active = self.heap.len();
    }

    const TRACKS_MOVES: bool = true;

    fn ordered_entries(&self) -> Option<&[HeapEntry]> {
        (self.heap.len() == self.num_active).then(|| self.heap.as_slice())
    }

    /// Moves the child's heap entry, or drops it once the child runs out. Before the heap is
    /// first populated it holds fewer entries than [`num_active`](Self::num_children_active)
    /// counts, and [`children_settled`](crate::composite::PivotingUnion::children_settled)
    /// rebuilds it instead.
    fn child_moved(&mut self, slot: usize) {
        if self.heap.len() != self.num_active {
            return;
        }
        let child = &self.children[slot];
        let at = (!child.at_eof()).then(|| child.last_doc_id());
        if self.heap.update_child(slot, at) && at.is_none() {
            self.num_active -= 1;
        }
    }

    fn children_settled(&mut self) {
        if self.heap.len() != self.num_active {
            crate::composite::PivotingUnion::children_moved(self);
        }
        debug_assert!(
            self.heap.as_slice().iter().all(|entry| {
                let child = &self.children[entry.child_idx];
                !child.at_eof() && child.last_doc_id() == entry.doc_id
            }) && self.heap.len() == self.children.iter().filter(|c| !c.at_eof()).count(),
            "the heap took in every move of the walk",
        );
    }

    fn mark_children_ahead(&mut self) {
        self.children_ahead = true;
    }

    fn settle_on(&mut self, doc_id: DocId) {
        self.children_ahead = false;
        debug_assert_eq!(
            self.heap.peek().map(|min| min.doc_id),
            Some(doc_id),
            "a union settles on its first live child's document",
        );
        if QUICK_EXIT {
            let backer = self
                .heap
                .peek()
                .expect("a child stands on the document")
                .child_idx;
            self.quick_set_from_child(backer);
        } else {
            self.build_aggregate_result(doc_id);
        }
    }

    /// Walks the heap array best-first, so visiting `k` children costs `O(k log k)` rather than a
    /// rescan of every child per position.
    ///
    /// The heap holds exactly the live children, each under its current position, once it is
    /// populated: every move of a child goes through it. Before that, on the first read after
    /// construction or [`rewind`](RQEIterator::rewind), it holds fewer entries than
    /// [`num_active`](Self::num_children_active) counts, and the walk rescans the children
    /// instead.
    fn visit_live_children_in_order(&mut self, mut visit: impl FnMut(&I) -> ControlFlow<()>) {
        let entries = self.heap.as_slice();
        if entries.len() != self.num_active {
            let children = &self.children;
            crate::composite::visit_in_order_by_rescan(
                || children.iter().filter(|child| !child.at_eof()),
                visit,
            );
            return;
        }
        // A min-heap's slots in doc-id order: a slot is next once its parent has been visited,
        // and its children never sort below it.
        let frontier = self.pivot_frontier.get_or_insert_with(BinaryHeap::new);
        frontier.clear();
        if let Some(root) = entries.first() {
            frontier.push(Reverse((root.doc_id, 0)));
        }
        while let Some(Reverse((_, slot))) = frontier.pop() {
            let entry = entries[slot];
            let child = &self.children[entry.child_idx];
            debug_assert!(
                entry.doc_id == child.last_doc_id() && !child.at_eof(),
                "the heap entry of child {} is stale: {} vs {}",
                entry.child_idx,
                entry.doc_id,
                child.last_doc_id(),
            );
            if visit(child).is_break() {
                return;
            }
            for next in [2 * slot + 1, 2 * slot + 2] {
                if let Some(e) = entries.get(next) {
                    frontier.push(Reverse((e.doc_id, next)));
                }
            }
        }
    }
}

/// The position, among `children`, of the child a `QUICK_EXIT` union's
/// aggregate was backed by, if that child still sits on `doc_id`.
///
/// A quick union reports a single child, and when no child changed, the
/// rebuild of its entries has to keep that backer: re-picking is not neutral
/// even among children on the same document. The backer's yielded values were moved
/// into the union when it was picked, so a different backer would publish one
/// child's entry beside another's yielded values.
///
/// The backer is recognised by address; only the address is compared, so the
/// stale entry is never read. The precondition that makes that match exact is
/// stated at the comparison.
///
/// Call it before [`rebuild_borrowed_entries`] resets the records, and before
/// any entry is pushed: it takes `&mut` to every child it inspects.
fn previous_backer<'a, 'child, R>(
    aggregate: &RawBorrowedAggregateResult<'a, Suspended>,
    doc_id: DocId,
    children: impl IntoIterator<Item = &'child mut R>,
) -> Option<usize>
where
    R: RQEIterator<'a> + 'child,
{
    let backer = aggregate.records().first()?.as_raw();
    children.into_iter().position(|child| {
        child.current().is_some_and(|current| {
            // ABA-safe: a sibling could only answer to `backer` by occupying memory the
            // backer's result gave up, and nothing was given up. This is only called when
            // every child resumed unchanged, so no child was freed and no slot compacted
            // over; and neither moves a child's allocation or slot, so its result has not
            // moved either (`resume_child_slot_in_place`). Every candidate is a live,
            // distinct object, and at most one of them sits at `backer`. A child breaking
            // that would at worst be mistaken for the backer — still a child on `doc_id`,
            // so the entry stays sound and only the yielded values are misattributed.
            current.doc_id == doc_id && std::ptr::addr_eq(backer, &raw const *current)
        })
    })
}

/// Rebuilds a union's borrowed entries for the document `result` describes,
/// when no child changed position since the aggregate was built.
///
/// Used by [`resume`](RQESuspendedIterator::resume), on the exit that publishes
/// the aggregate without a settle behind it: there, taking each child mutably
/// to resume it has invalidated the entries borrowed from it.
///
/// No child was dropped on that exit, so the heap's child indices still name
/// their slots, and the offer order follows the heap, as the read path does:
///
/// - A full union offers the heap's contributors first, in the order
///   [`build_aggregate_result`](UnionHeap::build_aggregate_result) pushed them.
/// - A quick union offers its [`previous_backer`] first, falling back to the
///   first child on the document by slot.
///
/// Call it last, as [`rebuild_borrowed_entries`] requires.
fn rebuild_unchanged_entries<'a, R, const QUICK_EXIT: bool>(
    result: &mut RawIndexResult<'a, Suspended>,
    heap: &[HeapEntry],
    children: &mut [R],
) -> RebuildOutcome
where
    R: RQEIterator<'a>,
{
    let doc_id = result.doc_id;
    // `freq` and `field_mask` sit beside the aggregate in `result`, which it
    // borrows whole, so they are rebuilt in copies and written back.
    let (mut freq, mut field_mask) = (result.freq, result.field_mask);
    let aggregate = result
        .as_aggregate_mut()
        .and_then(|aggregate| aggregate.as_borrowed_mut())
        .expect("only a borrowed union aggregate is rebuilt");
    let first: Vec<usize> = if QUICK_EXIT {
        previous_backer(aggregate, doc_id, children.iter_mut())
            .into_iter()
            .collect()
    } else {
        let mut first = Vec::with_capacity(children.len());
        for_each_contributor(heap, doc_id, |idx| first.push(idx));
        first
    };
    let rebuilt = rebuild_borrowed_entries::<_, QUICK_EXIT>(
        aggregate,
        doc_id,
        &mut freq,
        &mut field_mask,
        in_order(children.iter_mut(), first),
    );
    result.freq = freq;
    result.field_mask = field_mask;
    rebuilt
}

/// Yields the `i`-th of `children` for each `i` in `first`, then every child
/// not yet yielded, in slot order.
///
/// Every child comes out exactly once, so the order only decides which come
/// first: an index past the end, or one already yielded, is skipped.
fn in_order<'s, R: 's>(
    children: impl IntoIterator<Item = &'s mut R>,
    first: impl IntoIterator<Item = usize>,
) -> impl Iterator<Item = &'s mut R> {
    let mut slots: Vec<Option<&'s mut R>> = children.into_iter().map(Some).collect();
    let leading: Vec<&'s mut R> = first
        .into_iter()
        .filter_map(|i| slots.get_mut(i).and_then(Option::take))
        .collect();
    leading.into_iter().chain(slots.into_iter().flatten())
}

impl<'query, S, const QUICK_EXIT: bool> RQESuspendedIterator<'query>
    for RawUnionHeap<'query, Suspended, S, QUICK_EXIT>
where
    S: RQESuspendedIterator<'query>,
{
    type Resumed<'a>
        = UnionHeap<'a, S::Resumed<'a>, QUICK_EXIT>
    where
        'query: 'a;

    fn resume<'a>(
        self: Box<Self>,
        guard: &IndexSpecReadGuard<'a>,
    ) -> Result<ResumeOutcome<Box<Self::Resumed<'a>>>, RQEIteratorError>
    where
        'query: 'a,
    {
        // `current()` hands the result out mutably, so "still a union result" is a
        // runtime invariant rather than an enforced one — a consumer could have
        // replaced it with an index-backed result of another kind, and the cast
        // would then re-narrow whatever suspended pointers the substitute holds
        // without re-validating them. A union has no way to re-validate a
        // payload it did not build, so it refuses, on `&self`, before
        // `Box::into_raw` opens the raw-pointer section — the same shape
        // `Optional` and `NotOptimized` use for their virtual sentinels. It is
        // also what lets `rebuild_borrowed_entries` take the borrowed aggregate
        // as given. `result_is_borrowed_union` says what it admits, and why.
        if !result_is_borrowed_union(&self.result) {
            return Ok(ResumeOutcome::Aborted);
        }

        // The pre-resume position. No early return for a spent union: every
        // suspended child must be transitioned regardless.
        let original_last_doc_id = self.result.doc_id;

        let raw = Box::into_raw(self);

        // Resume every child *in place*, including the ones the heap left out as
        // exhausted: the cast below retypes the whole buffer, and [`rewind`]
        // re-admits exhausted children, so none may be left suspended. Aborted
        // children are removed.
        //
        // [`rewind`]: RQEIterator::rewind
        //
        // Survivors are compacted down over the holes rather than
        // `swap_remove`d: pulling a still-suspended child out of the tail would
        // break the resumed-prefix / suspended-suffix split
        // [`FreeSuspendedShell`] tears down by. The surviving set is the same;
        // only slot order can differ, which `child_at`, `into_children` and
        // tie-breaks between children on the same document can observe, never
        // the documents yielded.
        //
        // The aggregate's entries are then rebuilt from the survivors, or
        // cleared for the settle to rebuild, before the cast; see
        // `rebuild_borrowed_entries`.
        let (base, len) = {
            // SAFETY: `raw` came from `Box::into_raw` (non-null, aligned,
            // initialised, exclusively owned); the borrow is used only to reach
            // the buffer pointer and length.
            let children: &mut Vec<S> = unsafe { &mut (*raw).children };
            (children.as_mut_ptr(), children.len())
        };
        // SAFETY: `raw` is exclusively owned and non-null, so projecting to its
        // `children` field is in bounds; no reference is created here.
        let children_ptr = unsafe { &raw mut (*raw).children };
        // From here until the cast, the buffer is part-resumed and part-suspended
        // and `shell` owns it: every early return below, and any panic, frees it
        // through the guard's drop rather than through a call the exit has to
        // remember to make.
        //
        // SAFETY: `raw` came from `Box::into_raw` and passes to the guard,
        // `children_ptr` is its children `Vec`, and with that emptied the rest
        // of the shell (a still-suspended `result`, the heap and `Rf`-free
        // scalars) drops as a suspended union.
        let mut shell =
            unsafe { FreeSuspendedShell::<_, S, S::Resumed<'a>>::new(raw, children_ptr) };
        let mut any_change = false;
        for _ in 0..len {
            // The slot counts as vacated for as long as the helper owns its
            // contents, so the boundary moves *before* the call, not after: on
            // `Err` the child is consumed and the guard must already know not to
            // drop it.
            let i = shell.vacate_next();
            // SAFETY: `i` is in bounds of the children buffer.
            let elem = NonNull::new(unsafe { base.add(i) }).expect("child slot is non-null");
            // SAFETY: `elem` holds a valid, owned `S`; the helper rewrites it as
            // a valid `S::Resumed<'a>` on `Unchanged`/`Moved`, and consumes it
            // on `Aborted`/`Err`.
            //
            // An `Err` returns through `?`, dropping `shell`, even for a spent union:
            // the child was consumed. Pinned by
            // `resume_of_a_spent_union_surfaces_a_child_error`.
            match unsafe { resume_child_slot_in_place(elem, guard) }? {
                ResumeSlotOutcome::Unchanged => {}
                ResumeSlotOutcome::Moved => any_change = true,
                ResumeSlotOutcome::Aborted => {
                    // Dropped; later survivors compact over the hole.
                    any_change = true;
                    continue;
                }
            }
            // SAFETY: slot `i`, the one last vacated, now holds a valid, owned
            // resumed child: the helper rewrote it on `Unchanged`/`Moved`, and
            // `Aborted` skipped this call.
            unsafe { shell.keep_last_vacated() };
        }
        let kept = shell.kept();
        // SAFETY: `raw` is exclusively owned; the borrow is confined to this
        // statement.
        let children = unsafe { &mut (*raw).children };
        // SAFETY: `children[..kept]` holds the compacted, initialised survivors
        // and everything past it is vacated, so shrinking to `kept` describes
        // exactly the live elements; `set_len` never drops, so the vacated tail
        // is left alone. The stale `num_active` is clamped right after the cast
        // below.
        unsafe { children.set_len(kept) };

        // Only the `!any_change` exit below publishes the aggregate without a
        // settle. On every other path the settle seeks laggers before rebuilding
        // the aggregate itself, which would leave any entry derived here stale,
        // so those paths only clear the records. `freq` and `field_mask` are left
        // for the same rebuild to reset; the settle's EOF exits publish no
        // `current()` to read them.
        //
        // Where it does run, every survivor is offered, including the ones the
        // heap left out as exhausted: the rebuild asks each child where it sits.
        // See `rebuild_unchanged_entries` for the order they are offered in.
        let rebuilt = {
            // Viewed at `'a` so the rebuilt entries carry the children's
            // lifetime; `&mut` is invariant, so the narrowing needs a cast.
            //
            // SAFETY: `raw` is exclusively owned and non-null, so projecting to
            // its `result` field is in bounds; no reference is created here.
            let result_ptr = unsafe { &raw mut (*raw).result };
            // SAFETY: the projection above is valid, aligned and initialised, and
            // holds a suspended result in a field disjoint from the children
            // buffer; `raw` is exclusively owned and the borrow is confined to
            // this block. `RawIndexResult` differs between the two lifetimes only
            // in the query-pipeline pointers it claims, and `'query: 'a` makes
            // every one of them valid for `'a`.
            let result: &mut RawIndexResult<'a, Suspended> =
                unsafe { &mut *result_ptr.cast::<RawIndexResult<'a, Suspended>>() };
            if any_change {
                result
                    .as_aggregate_mut()
                    .and_then(|aggregate| aggregate.as_borrowed_mut())
                    .expect("resume admits only a borrowed union aggregate")
                    .reset();
                None
            } else {
                // SAFETY: `base` addresses the `kept` survivors, each a valid
                // `S::Resumed<'a>` — same size and alignment as the `S` the buffer
                // was allocated for, statically enforced by
                // `resume_child_slot_in_place` — and `raw` is exclusively owned, so
                // the slice is unaliased.
                let children =
                    unsafe { std::slice::from_raw_parts_mut(base.cast::<S::Resumed<'a>>(), kept) };
                // SAFETY: `raw` is exclusively owned, and `heap` is a field
                // disjoint from both `result` and the children buffer, which are
                // the only other borrows live here.
                let heap = unsafe { &(*raw).heap };
                Some(rebuild_unchanged_entries::<_, QUICK_EXIT>(
                    result,
                    heap.as_slice(),
                    children,
                ))
            }
        };

        // Disarmed only now: until the cast the elements are typed as suspended
        // while holding resumed children, so an unwind must go through the guard.
        shell.disarm();

        // SAFETY: every surviving child slot holds its resumed form inside the
        // `Vec`'s buffer, and the aggregate's entries have just been rebuilt
        // from those survivors or cleared, so no entry is re-narrowed
        // onto a freed, relocated, or merely retagged result; `heap` and the
        // remaining fields are `Rf`-free. Layout-identical
        // to the suspended form by invariant 1 on `RawUnionHeap` (const proof
        // above). `Box::from_raw` reuses the same allocation, so the FFI's cached
        // `header.current` and any parent's pointer into `result` stay valid
        // across the cycle.
        let mut active =
            unsafe { Box::from_raw(raw.cast::<UnionHeap<'a, S::Resumed<'a>, QUICK_EXIT>>()) };
        // Aborted children shrank the vec; the active region cannot outgrow it.
        // (The heap can hold stale entries after a compaction, but every path
        // below that reads it either rebuilds it first or is gated on `is_eof`,
        // and `rewind` clears it.)
        active.num_active = active.num_active.min(active.children.len());
        active.list_bound.clear();
        active.max_score_lanes.clear();

        // A spent union stays spent whatever its children report. Its aborted
        // children stay gone after a `rewind`. Pinned by
        // `resume_of_a_spent_union_drops_an_aborting_child`.
        if active.is_eof {
            return Ok(ResumeOutcome::Ok(active));
        }

        // All children aborted → the union aborts (a union of nothing is
        // nothing). `is_eof` is left alone, as the box is dropped.
        if active.children.is_empty() {
            return Ok(ResumeOutcome::Aborted);
        }

        // Nothing moved or aborted: the children still sit on the positions the
        // aggregate and the heap describe, so both stand as-is. Not after a stopped
        // MaxScore walk, which may have moved the children backing the document the union
        // stands on: even when another child still backs it, the union settles forward, as
        // when a child moved on resume.
        if !any_change && !active.children_ahead {
            // Unless the aggregate could not be rebuilt: this is the only exit
            // that publishes a live position without a settle behind it, so an
            // unbacked one aborts rather than describe nothing. Only a child
            // breaking `Unchanged`'s promise to hold its position can get here.
            let rebuilt = rebuilt.expect("the aggregate is rebuilt whenever no child changed");
            debug_assert!(
                rebuilt != RebuildOutcome::Unbacked,
                "a union whose children all resumed unchanged cannot lose its aggregate",
            );
            if rebuilt == RebuildOutcome::Unbacked {
                return Ok(ResumeOutcome::Aborted);
            }
            return Ok(ResumeOutcome::Ok(active));
        }
        active.children_ahead = false;

        // Compaction over an aborted child invalidated the heap's `child_idx` entries and
        // `num_active`, so rebuild both from the survivors before settling.
        active.rebuild_heap();
        active.num_active = active.heap.len();
        let settled = active.settle_after_children_changed(original_last_doc_id)?;
        Ok(settled.into_resume_outcome(active))
    }

    fn last_doc_id(&self) -> DocId {
        self.result.doc_id
    }

    fn num_estimated(&self) -> usize {
        self.num_estimated
    }
}

impl<'index, const QUICK_EXIT: bool> crate::interop::ProfileChildren<'index>
    for UnionHeap<'index, crate::c2rust::CRQEIterator, QUICK_EXIT>
{
    fn profile_children(self) -> Self {
        UnionHeap {
            children: self
                .children
                .into_iter()
                .map(crate::c2rust::CRQEIterator::into_profiled)
                .collect(),
            num_estimated: self.num_estimated,
            num_active: self.num_active,
            is_eof: self.is_eof,
            result: self.result,
            bound_composition: self.bound_composition,
            list_bound: Default::default(),
            max_score_lanes: Default::default(),
            children_ahead: false,
            heap: self.heap,
            pivot_frontier: self.pivot_frontier,
        }
    }
}

// `UnionOpaque` adds the query type when it wraps a variant. A bare variant,
// such as the sparse vector union holds, prints its children itself.
impl<Rf: Ref, I, const QUICK_EXIT: bool> crate::profile_print::ProfilePrint
    for RawUnionHeap<'_, Rf, I, QUICK_EXIT>
where
    I: crate::profile_print::ProfilePrint,
{
    fn print_profile(
        &self,
        map: &mut redis_reply::MapBuilder<'_>,
        ctx: &mut crate::profile_print::ProfilePrintCtx<'_>,
    ) {
        crate::union_opaque::print_union_variant(map, ctx, self.children());
    }
}

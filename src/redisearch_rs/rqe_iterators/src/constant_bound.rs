/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`ConstantBound`]: score bounds for a leaf whose contribution does not depend on the document.

use std::{mem::MaybeUninit, ptr::NonNull};

use index_result::RSIndexResult;
use rqe_core::DocId;

use index_spec::IndexSpecReadGuard;

use ffi::QueryIterator;

use crate::{
    IteratorType, RQEIterator, RQEIteratorError, RQESuspendedIterator, ResumeOutcome,
    SkipToOutcome,
    boxed::{ResumeSlotOutcome, resume_child_slot_in_place, suspend_child_slot_in_place},
    c2rust::CRQEIterator,
    interop::{ProfileChildren, RQEIteratorWrapper, rust_profile_children},
    profile_print::{ProfilePrint, ProfilePrintCtx},
    score_bound::{BlockBound, MinCompetitiveScore, can_drop},
};

/// Reports one bound, [`max_score`](Self::max_score), for every document `inner` yields.
///
/// For a leaf that cannot bound its documents itself, but whose share of any document's score
/// has a known maximum under the query's scorer, such as a filter whose results carry a fixed
/// frequency and weight. Without bounds, such a leaf turns score skipping off for every
/// composite above it.
///
/// The block it reports runs to [`DocId::MAX`], so a composite can skip on it across
/// documents. A thresholded read below the bound ends the iterator, since none of its remaining
/// documents can reach the threshold either. That only happens when this leaf is the root:
/// composites never hand their threshold to their children.
///
/// # Invariants
///
/// 1. `#[repr(C)]`, so `ConstantBound<I>` and `ConstantBound<I::Suspended>` are
///    layout-identical whenever `I` and `I::Suspended` are. [`suspend`](RQEIterator::suspend)
///    and [`resume`](RQESuspendedIterator::resume) rely on it to relabel the owning `Box` in
///    place, so neither this wrapper nor `inner` moves across the cycle. Proven by the `const _`
///    block below.
#[repr(C)]
pub struct ConstantBound<I> {
    inner: I,
    max_score: f64,
    /// Set when a thresholded read found that the bound cannot reach its threshold, until
    /// [`rewind`](RQEIterator::rewind). `inner` keeps its own position, which nothing reads.
    dropped_rest: bool,
}

// Compile-time proof of invariant 1 for a representative child. `inner`'s own `I`/`I::Suspended`
// match is enforced generically by `suspend_child_slot_in_place`.
const _: () = {
    use std::mem::{align_of, size_of};
    type A = ConstantBound<crate::Wildcard<'static>>;
    type S = ConstantBound<<crate::Wildcard<'static> as RQEIterator<'static>>::Suspended>;
    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

impl<I> ConstantBound<I> {
    /// Bound every document `inner` yields by `max_score`.
    ///
    /// # Panics
    ///
    /// When `max_score` is negative or NaN. Composites sum their children's bounds, so a bound
    /// below a child's real contribution of 0 would let the sum fall below the real score.
    pub fn new(inner: I, max_score: f64) -> Self {
        assert!(
            max_score >= 0.0,
            "a constant bound must be at least 0, got {max_score}"
        );
        Self {
            inner,
            max_score,
            dropped_rest: false,
        }
    }

    /// The bound reported for every document.
    pub const fn max_score(&self) -> f64 {
        self.max_score
    }

    /// The wrapped iterator.
    pub const fn inner(&self) -> &I {
        &self.inner
    }
}

impl<'index, I: RQEIterator<'index>> RQEIterator<'index> for ConstantBound<I> {
    type Suspended = ConstantBound<I::Suspended>;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        let raw = Box::into_raw(self);
        // SAFETY: `raw` came from `Box::into_raw`: valid, aligned and not aliased.
        let inner = NonNull::from(unsafe { &mut (*raw).inner });
        // SAFETY: `inner` is a valid `I` that nothing else aliases. The helper leaves a valid
        // `I::Suspended` in the slot, read as such below.
        unsafe { suspend_child_slot_in_place(inner) };
        // SAFETY: `inner` now holds an `I::Suspended` and the other fields do not depend on `I`,
        // so by invariant 1 the allocation is a valid `ConstantBound<I::Suspended>`.
        unsafe { Box::from_raw(raw.cast::<ConstantBound<I::Suspended>>()) }
    }

    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        if self.dropped_rest {
            return None;
        }
        self.inner.current()
    }

    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        if self.dropped_rest {
            return Ok(None);
        }
        self.inner.read()
    }

    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        if self.dropped_rest {
            return Ok(None);
        }
        self.inner.skip_to(doc_id)
    }

    fn rewind(&mut self) {
        self.dropped_rest = false;
        self.inner.rewind();
    }

    fn num_estimated(&self) -> usize {
        self.inner.num_estimated()
    }

    fn last_doc_id(&self) -> DocId {
        self.inner.last_doc_id()
    }

    fn at_eof(&self) -> bool {
        self.dropped_rest || self.inner.at_eof()
    }

    fn type_(&self) -> IteratorType {
        self.inner.type_()
    }

    fn intersection_sort_weight(&self, prioritize_union_children: bool) -> f64 {
        self.inner
            .intersection_sort_weight(prioritize_union_children)
    }

    fn reports_score_bounds(&self) -> bool {
        true
    }

    fn current_max_score(&self) -> f64 {
        self.max_score
    }

    fn current_block_bound(&self) -> Option<BlockBound> {
        (!self.at_eof() && self.inner.last_doc_id() != 0).then_some(BlockBound {
            last_doc_id: DocId::MAX,
            max_score: self.max_score,
        })
    }

    fn max_score(&self) -> f64 {
        self.max_score
    }

    fn bound_is_constant(&self) -> bool {
        true
    }

    fn read_with_threshold(
        &mut self,
        min_competitive_score: MinCompetitiveScore,
    ) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        if can_drop(self.max_score, min_competitive_score) {
            self.dropped_rest = true;
            return Ok(None);
        }
        self.read()
    }

    fn skip_to_with_threshold(
        &mut self,
        doc_id: DocId,
        min_competitive_score: MinCompetitiveScore,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        // Every document the child yields has the same bound, so one that passes the threshold
        // check here needs no second look after the skip, as the default gives it.
        if can_drop(self.max_score, min_competitive_score) {
            self.dropped_rest = true;
            return Ok(None);
        }
        self.skip_to(doc_id)
    }
}

impl<I: ProfilePrint> ProfilePrint for ConstantBound<I> {
    fn print_profile(&self, map: &mut redis_reply::MapBuilder<'_>, ctx: &mut ProfilePrintCtx<'_>) {
        self.inner.print_profile(map, ctx);
    }
}

impl<'index> ProfileChildren<'index> for ConstantBound<CRQEIterator> {
    fn profile_children(self) -> Self {
        Self {
            inner: self.inner.profile_children(),
            max_score: self.max_score,
            dropped_rest: self.dropped_rest,
        }
    }
}

/// Lower `bound` to the C ABI, with the `ProfileChildren` callback that profiles what it
/// wraps, so that a profile reaches the children of a composite `inner`.
pub fn boxed_new(bound: ConstantBound<CRQEIterator>) -> NonNull<QueryIterator> {
    // Not `boxed_new_compound`, which asserts a compound type: the wrapper reports its
    // child's, which may be a leaf's.
    RQEIteratorWrapper::boxed_new_inner(
        bound,
        Some(rust_profile_children::<ConstantBound<CRQEIterator>>),
    )
}

impl<'query, S: RQESuspendedIterator<'query>> RQESuspendedIterator<'query> for ConstantBound<S> {
    type Resumed<'index>
        = ConstantBound<S::Resumed<'index>>
    where
        'query: 'index;

    fn resume<'index>(
        self: Box<Self>,
        guard: &IndexSpecReadGuard<'index>,
    ) -> Result<ResumeOutcome<Box<Self::Resumed<'index>>>, RQEIteratorError>
    where
        'query: 'index,
    {
        let raw = Box::into_raw(self);
        // SAFETY: `raw` came from `Box::into_raw`: valid, aligned and not aliased.
        let inner = NonNull::from(unsafe { &mut (*raw).inner });
        // SAFETY: `inner` is a valid `S` that nothing else aliases. On `Unchanged`/`Moved` the
        // slot holds a valid `S::Resumed<'index>`, read as such below; otherwise it is left
        // uninitialised, and the allocation is freed without dropping it.
        let outcome = unsafe { resume_child_slot_in_place(inner, guard) };
        let moved = match outcome {
            Ok(ResumeSlotOutcome::Unchanged) => false,
            Ok(ResumeSlotOutcome::Moved) => true,
            Ok(ResumeSlotOutcome::Aborted) | Err(_) => {
                // SAFETY: `raw` came from `Box::into_raw` and is no longer used. `MaybeUninit`
                // has the same layout and frees the allocation without dropping the consumed
                // `inner`; the other fields need no drop.
                drop(unsafe { Box::from_raw(raw.cast::<MaybeUninit<Self>>()) });
                return outcome.map(|_| ResumeOutcome::Aborted);
            }
        };
        // SAFETY: `inner` now holds an `S::Resumed<'index>` and the other fields do not depend
        // on `S`, so by invariant 1 the allocation is a valid `ConstantBound<S::Resumed<'index>>`.
        let active = unsafe { Box::from_raw(raw.cast::<ConstantBound<S::Resumed<'index>>>()) };
        Ok(if moved {
            ResumeOutcome::Moved(active)
        } else {
            ResumeOutcome::Ok(active)
        })
    }

    fn last_doc_id(&self) -> DocId {
        self.inner.last_doc_id()
    }

    fn num_estimated(&self) -> usize {
        self.inner.num_estimated()
    }
}

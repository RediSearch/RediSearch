/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! `Box<Self>`-based suspend/resume trait scaffolding.
//!
//! This module introduces the suspend/resume trait hierarchy that will
//! supersede the legacy
//! [`RQEIterator::revalidate`] design:
//!
//! | Concept              | Concrete (type-state preserved)   | Dyn-safe sibling                    |
//! |----------------------|-----------------------------------|-------------------------------------|
//! | Active iterator      | [`RQEIteratorBoxed`]              | [`RQEDynIterator`]                  |
//! | Suspended iterator   | [`RQESuspendedIterator`]          | [`RQEDynSuspendedIterator`]         |
//! | Erasure wrapper type | [`TypeErasedRQEIterator`]         | [`TypeErasedRQESuspendedIterator`]  |
//!
//! Implementers only need to provide the *concrete* traits
//! ([`RQEIteratorBoxed`] / [`RQESuspendedIterator`]); blanket bridge impls
//! produce the corresponding [`RQEDynIterator`] / [`RQEDynSuspendedIterator`]
//! implementations automatically.
//!
//! The receiver shape (`self: Box<Self>`) is what unlocks object safety
//! while still letting the suspend/resume body reinterpret the heap
//! allocation byte-identically — see [`RQEIteratorBoxed::suspend`] for the
//! intended idiom.
//!
//! # Transitional shape
//!
//! During the first phase of the revalidation work,
//! the new `RQEIteratorBoxed` trait is a **subtrait** of the legacy [`RQEIterator`]:
//!
//! ```text
//! trait RQEIteratorBoxed<'index>: RQEIterator<'index> + 'index {
//!     type Suspended: RQESuspendedIterator + 'static;
//!     fn suspend(self: Box<Self>) -> Box<Self::Suspended>;
//! }
//! ```
//!
//! This means every iterator only needs to *add* `type Suspended` and
//! `fn suspend` to migrate — the read/skip/rewind/etc. surface comes from
//! the supertrait, and there is no method-name ambiguity at internal call
//! sites that reach for `self.foo()`. The same goes for [`RQEDynIterator`]
//! against the legacy trait on the dyn-erased side.
//!
//! In the second phase of the revalidation work, the legacy [`RQEIterator`] trait will be
//! deleted entirely; its method signatures (sans `revalidate`) will be folded
//! directly into [`RQEIteratorBoxed`] / [`RQEDynIterator`], and
//! [`RQEIteratorBoxed`] will be renamed back to `RQEIterator`.

use std::ptr::NonNull;

use ffi::t_docId;
use index_result::{RSIndexResult, RawIndexResult};
use index_spec::IndexSpecReadGuard;
use ref_mode::{Active, Suspended};

use crate::{
    IteratorType, RQEIterator, RQEIteratorError, RQEValidateStatus, ResumeOutcome, SkipToOutcome,
    profile_print::{ProfilePrint, ProfilePrintCtx},
};

/// Concrete-typed active iterator trait — the new shape of
/// [`RQEIterator`].
///
/// Compared with the legacy trait it adds:
///
/// 1. [`suspend`](Self::suspend) consumes `self: Box<Self>` and returns
///    `Box<Self::Suspended>`. The intended implementation is a pure pointer
///    cast layout-compatible `Active`/`Suspended` counterparts. This preserves
///    the box's heap address across the suspend/resume cycle, which matters
///    for iterators that give out raw pointers to (parts of their) internal state.
///
/// The [`Box<Self>`] receiver also makes this method object-safe, which is
/// what lets the [`RQEDynIterator`] sibling exist as a free blanket impl.
pub trait RQEIteratorBoxed<'index>: RQEIterator<'index> + 'index {
    /// The suspended counterpart of this iterator. Carries no live
    /// references into the *index* (those are weakened to raw pointers on
    /// suspend), but may still borrow query-pipeline data for `'index` — see
    /// the `'query` parameter on [`RQESuspendedIterator`]. It can therefore be
    /// held across a lock release/reacquire cycle: the index pointers are
    /// re-validated on resume, while the query-pipeline borrows stay live.
    type Suspended: RQESuspendedIterator<'index> + 'index;

    /// Transition to the suspended state.
    ///
    /// Must be called while the spec read lock is still held: an implementation may still read
    /// index memory, as [`CRQEIterator`](crate::c2rust::CRQEIterator) does to snapshot its estimate.
    fn suspend(self: Box<Self>) -> Box<Self::Suspended>;
}

/// Concrete-typed suspended iterator trait — counterpart of
/// [`RQEIteratorBoxed`].
///
/// Implementers are typically the `Raw…<Suspended, 'query>` instantiations of
/// the same `#[repr(C)]` struct used in active mode.
///
/// The `'query` parameter is the lifetime of the **query-pipeline** data the
/// iterator borrows — e.g. the `RLookupKey` a metric result yields against, or
/// a term record's borrowed query term. Unlike index-derived pointers (which
/// are weakened to raw pointers on suspend and re-validated via the spec guard
/// on resume), query-pipeline data is *not* invalidated by concurrent index
/// mutation, so it stays a live borrow across the whole suspend/resume cycle.
/// That is why this trait carries `'query` instead of a `'static` bound: a
/// suspended iterator holds no live *index* references, but may still borrow
/// query-pipeline data for `'query`.
///
/// It is also [`ProfilePrint`]: `FT.PROFILE`
/// prints the iterator tree after the query has suspended it, and must not
/// resume it to do so.
pub trait RQESuspendedIterator<'query>: ProfilePrint {
    /// The active counterpart this iterator resumes into, parameterised by
    /// the lifetime of the freshly re-acquired read guard.
    ///
    /// `'query: 'index` is required because the retained query-pipeline
    /// borrows must outlive the (shorter) guard window the iterator is
    /// resumed into.
    type Resumed<'index>: RQEIteratorBoxed<'index> + ProfilePrint
    where
        'query: 'index;

    /// Resume from the suspended state, re-acquiring references into the
    /// index and re-validating the iterator's state against any changes
    /// that happened while the iterator was suspended.
    ///
    /// Returns a [`ResumeOutcome`], mirroring the legacy
    /// [`RQEIterator::revalidate`]'s [`RQEValidateStatus`]:
    ///
    /// - [`Ok`](ResumeOutcome::Ok) — resumed at the same position.
    /// - [`Moved`](ResumeOutcome::Moved) — resumed but the position moved
    ///   forward (the previous `last_doc_id` was deleted or otherwise no
    ///   longer present); query [`current`](RQEIterator::current) on the
    ///   returned iterator.
    /// - [`Aborted`](ResumeOutcome::Aborted) — the iterator's underlying state
    ///   is unrecoverable. No active iterator is produced; the suspended
    ///   iterator is dropped.
    ///
    /// # Implementer obligation
    ///
    /// A composite returning [`Moved`](ResumeOutcome::Moved) must leave the
    /// resumed iterator answering [`current`](RQEIterator::current) per that
    /// method's contract. Otherwise it hands back the pre-suspend result — the
    /// stale position that made the resume necessary — and a composite one level
    /// up cannot recover its own position from it.
    ///
    /// Exhaustion must also survive the cycle: an iterator suspended at
    /// [`at_eof`](RQEIterator::at_eof) must resume at it.
    ///
    /// Resume re-reads/seeks the index to restore position (mirroring
    /// [`RQEIterator::revalidate`]), so it can fail with an
    /// [`RQEIteratorError`] (e.g. [`IoError`](RQEIteratorError::IoError) or
    /// [`Stopped`](RQEIteratorError::Stopped)) — distinct from `Aborted`. On
    /// `Err` the suspended iterator is consumed and dropped.
    fn resume<'index>(
        self: Box<Self>,
        guard: &IndexSpecReadGuard<'index>,
    ) -> Result<ResumeOutcome<Box<Self::Resumed<'index>>>, RQEIteratorError>
    where
        'query: 'index;

    /// Read the cached `last_doc_id` from the suspended state without
    /// resuming. Composite iterators use this during resume to compare
    /// their previous position against the child's pre-resume position.
    fn last_doc_id(&self) -> t_docId;

    /// Read the cached `num_estimated` from the suspended state without
    /// resuming. Used by FFI introspection (`FT.PROFILE` printing) which
    /// is called after the iterator has been suspended at the unlock site.
    ///
    /// The value is an estimate, so returning one cached before the suspend is
    /// acceptable — the FFI consumer uses it for display only.
    fn num_estimated(&self) -> usize;
}

/// Dyn-safe sibling of [`RQEIteratorBoxed`].
///
/// You shouldn't implement this trait by hand; the blanket impl below produces
/// it for every concrete [`RQEIteratorBoxed`] that is also [`ProfilePrint`].
pub trait RQEDynIterator<'index>: RQEIterator<'index> + ProfilePrint + 'index {
    /// Type-erased counterpart of [`RQEIteratorBoxed::suspend`].
    fn suspend(self: Box<Self>) -> TypeErasedRQESuspendedIterator<'index>;
}

/// Dyn-safe sibling of [`RQESuspendedIterator`].
///
/// As with [`RQEDynIterator`], implementers don't write this directly — the
/// blanket bridge below produces it from any
/// `T: RQESuspendedIterator`.
pub trait RQEDynSuspendedIterator<'query>: ProfilePrint {
    /// Type-erased counterpart of [`RQESuspendedIterator::resume`].
    fn resume<'index>(
        self: Box<Self>,
        guard: &IndexSpecReadGuard<'index>,
    ) -> Result<ResumeOutcome<TypeErasedRQEIterator<'index>>, RQEIteratorError>
    where
        'query: 'index;

    fn last_doc_id(&self) -> t_docId;

    fn num_estimated(&self) -> usize;
}

/// Type-erased, active iterator.
///
/// Newtype around `Box<dyn RQEDynIterator<'index> + 'index>`. The wrapper itself
/// implements [`RQEIterator`] and [`RQEIteratorBoxed`] so composites can
/// take it as their `I` parameter without knowing it's holding a trait
/// object.
#[repr(transparent)]
pub struct TypeErasedRQEIterator<'index>(pub Box<dyn RQEDynIterator<'index> + 'index>);

/// Type-erased, suspended iterator.
///
/// Newtype around `Box<dyn RQEDynSuspendedIterator<'query> + 'query>`. Mirrors
/// [`TypeErasedRQEIterator`] in the suspended state. Carries the `'query`
/// lifetime of the borrowed query-pipeline data (see [`RQESuspendedIterator`]).
#[repr(transparent)]
pub struct TypeErasedRQESuspendedIterator<'query>(
    pub Box<dyn RQEDynSuspendedIterator<'query> + 'query>,
);

impl<'index> TypeErasedRQEIterator<'index> {
    /// Wrap a concrete iterator into the type-erased wrapper.
    pub fn new<I>(iter: Box<I>) -> Self
    where
        I: RQEIteratorBoxed<'index> + ProfilePrint + 'index,
    {
        Self(iter as Box<dyn RQEDynIterator<'index> + 'index>)
    }

    /// Box `iter` and wrap it, as [`TypeErasedRQEIterator::new`].
    pub fn boxed<I>(iter: I) -> Self
    where
        I: RQEIteratorBoxed<'index> + ProfilePrint + 'index,
    {
        Self::new(Box::new(iter))
    }
}

impl<'query> TypeErasedRQESuspendedIterator<'query> {
    /// Wrap a concrete suspended iterator into the type-erased wrapper.
    pub fn new<S: RQESuspendedIterator<'query> + 'query>(iter: Box<S>) -> Self {
        Self(iter as Box<dyn RQEDynSuspendedIterator<'query> + 'query>)
    }
}

/// Compile-time assertion that `A` and `B` have the same size and alignment.
///
/// Call it in a `const {}` block so the check runs at monomorphization: a
/// mismatch fails to compile instead of causing undefined behaviour when the
/// suspend/resume helpers reinterpret an allocation from `A` to `B`.
pub const fn assert_layout_compatible<A, B>() {
    assert!(
        std::mem::size_of::<A>() == std::mem::size_of::<B>(),
        "size mismatch across suspend/resume transition: active and suspended representations must have identical size"
    );
    assert!(
        std::mem::align_of::<A>() == std::mem::align_of::<B>(),
        "alignment mismatch across suspend/resume transition: active and suspended representations must have identical alignment"
    );
}

/// Compile-time assertion that resuming `I`'s suspended form yields `I`.
///
/// Relabelling a slot back to `I` after [`resume_child_slot_in_place`] needs
/// this type identity; equal layouts alone do not make the value valid as `I`.
pub const fn assert_resumes_to_itself<I>()
where
    I: RQEIteratorBoxed<'static>,
    I::Suspended: RQESuspendedIterator<'static, Resumed<'static> = I>,
{
}

/// Suspend, in place, an iterator whose only [`Ref`](ref_mode::Ref)-dependent
/// state is the owned result `result` projects onto, returning `slot` as its
/// suspended form `S`. The allocation never moves.
///
/// # Safety
///
/// 1. `slot` is aligned, points to an initialized `A`, and is unaliased for the
///    duration of the call.
/// 2. `result` returns a field of its argument, and `S` is `A` with that field
///    retyped to a [`Suspended`] [`RawIndexResult`]: same layout, and every
///    other field valid unchanged at `S`.
pub(crate) unsafe fn suspend_owned_result_in_place<'index, A, S>(
    mut slot: NonNull<A>,
    result: impl FnOnce(&mut A) -> &mut RSIndexResult<'index>,
) -> NonNull<S> {
    const { assert_layout_compatible::<A, S>() };
    // SAFETY: caller's 1; the reference ends before `slot` is used again.
    let result_slot = NonNull::from(result(unsafe { slot.as_mut() }));
    // SAFETY:
    // 1. An initialized field of `*slot` (caller's 1, 2).
    // 2. The projecting reference is dead (caller's 1).
    unsafe { RawIndexResult::<Active<'index>>::into_suspended_in_place(result_slot) };
    // Caller's 2: every field is now valid at `S`.
    slot.cast::<S>()
}

/// Reverse [`suspend_owned_result_in_place`], returning `slot` as its active
/// form `A`.
///
/// # Safety
///
/// 1. `slot` is aligned, points to an initialized `S`, and is unaliased for the
///    duration of the call.
/// 2. `result` returns a field of its argument, and `A` is `S` with that field
///    retyped to an [`Active`] [`RSIndexResult`] for `'a`: same layout, and
///    every other field valid unchanged at `A`.
/// 3. The preconditions of [`RawIndexResult::into_active`] hold for that field
///    at `'a`.
pub(crate) unsafe fn resume_owned_result_in_place<'query, 'a, S, A>(
    mut slot: NonNull<S>,
    result: impl FnOnce(&mut S) -> &mut RawIndexResult<'query, Suspended>,
) -> NonNull<A>
where
    'query: 'a,
{
    const { assert_layout_compatible::<S, A>() };
    // SAFETY: caller's 1; the reference ends before `slot` is used again.
    let result_slot = NonNull::from(result(unsafe { slot.as_mut() }));
    // SAFETY:
    // 1. An initialized field of `*slot` (caller's 1, 2).
    // 2. The projecting reference is dead (caller's 1).
    // 3. Caller's 3.
    unsafe { RawIndexResult::<'query, Suspended>::into_active_in_place::<'a>(result_slot) };
    // Caller's 2: every field is now valid at `A`.
    slot.cast::<A>()
}

/// Suspend a single child slot in place: read the value out, call its
/// [`RQEIteratorBoxed::suspend`] through the trait, and write the suspended
/// counterpart back into the same slot.
///
/// This is the composite-side primitive that lets `Vec<I>` storage hold
/// children whose `I::Suspended` byte representation has different invariants
/// from `I`'s — most importantly, dyn-erased children like [`TypeErasedRQEIterator`]
/// whose active and suspended forms carry different vtables. The trait
/// `suspend` call dispatches via the vtable for those, correctly transitioning
/// the inner concrete iterator; for concrete-typed `I` (where `I` and
/// `I::Suspended` are byte-layout-compatible by `#[repr(C)]`), the trait call
/// is the same whole-box cast that the composite would have done at the outer
/// level — just per-child instead of per-composite.
///
/// # Safety
///
/// * `slot` must point to a valid, exclusively-owned `I` value.
/// * After this call, the slot's bytes are a valid `I::Suspended` value. The
///   caller is responsible for ensuring the slot is *interpreted* as
///   `I::Suspended` from this point on — typically by performing a whole-box
///   cast on the containing composite (relabelling the Vec slot's static
///   type) and not reading the slot as `I` again.
///
/// The size/alignment compatibility of `I` and `I::Suspended` that the internal
/// `ptr::write` cast relies on is *not* a caller obligation: it is enforced at
/// compile time by the `assert_layout_compatible` guard at the top of the body
/// (a mismatched implementer fails to build). It holds for all
/// `RQEIteratorBoxed` impls in this crate by their `#[repr(C)]` layouts over
/// `SharedPtr`/fat-pointer fields.
///
/// Between the `ptr::read` and the matching `ptr::write` the slot is logically
/// uninitialised while the caller (and any composite that owns it) still
/// considers it live. `RQEIteratorBoxed::suspend` is a safe trait method that
/// may dispatch to arbitrary (including dyn) implementations and could panic;
/// if it did, unwinding past the uninitialised slot would let the owner drop a
/// moved-from value (double drop). To keep the window sound, a panic from
/// `suspend` is converted into a process abort rather than an unwind.
pub unsafe fn suspend_child_slot_in_place<'index, I>(slot: NonNull<I>)
where
    I: RQEIteratorBoxed<'index> + 'index,
{
    // Statically enforce the size/alignment invariant the `ptr::write` cast
    // below relies on: a mismatched-layout implementer fails to compile here.
    const { assert_layout_compatible::<I, I::Suspended>() };

    /// Aborts the process if dropped during unwinding through the
    /// uninitialised-slot window. Disarmed with [`std::mem::forget`] once the
    /// slot has been reinitialised.
    struct AbortOnUnwind;
    impl Drop for AbortOnUnwind {
        fn drop(&mut self) {
            std::process::abort();
        }
    }

    // SAFETY: caller guarantees `slot` is exclusively owned and points to a
    // valid `I` value. `ptr::read` moves the value out; the slot bytes are
    // typed-but-moved-from until the matching `ptr::write` below.
    let active = unsafe { std::ptr::read(slot.as_ptr()) };
    // Armed across the uninitialised-slot window: if `suspend` panics, drop
    // aborts instead of unwinding through the moved-from slot.
    let bomb = AbortOnUnwind;
    // Dispatches via:
    // - the vtable for dyn-erased `I` (e.g. `TypeErasedRQEIterator`);
    // - a transmute at the leaf level for concrete `I`.
    // Either way the *inner* concrete iterator's heap allocation is preserved.
    // Only the outer wrapper bytes may differ (and the wrapper's address doesn't
    // matter, see [`crate::interop::revalidate`] for the rationale).
    let suspended = *<I as RQEIteratorBoxed<'index>>::suspend(Box::new(active));
    // SAFETY: `I` and `I::Suspended` share size and alignment (guaranteed by the
    // `assert_layout_compatible` guard at the top of the body). The slot is
    // uninitialised after the earlier `ptr::read`; writing a valid `I::Suspended`
    // reinitialises it.
    unsafe { std::ptr::write(slot.cast::<I::Suspended>().as_ptr(), suspended) };
    // Slot reinitialised — disarm the abort guard.
    std::mem::forget(bomb);
}

/// Suspend every child of a composite's children buffer in place, through
/// [`suspend_child_slot_in_place`] on each.
///
/// The buffer is walked through its raw pointer rather than `iter_mut`, since
/// each transition retypes a slot from `I` to `I::Suspended`.
///
/// `slot_of` locates the child within an element. It is called once per
/// element, before that element's child is suspended.
///
/// # Safety
///
/// 1. `children` must point to a valid, exclusively-owned `Vec<E>`.
/// 2. `slot_of` must return a pointer to the `I` held by the element it is given.
/// 3. From this call on, the caller must interpret every child slot as
///    `I::Suspended`, as [`suspend_child_slot_in_place`] requires of a single slot.
pub(crate) unsafe fn suspend_children_in_place<'index, E, I>(
    mut children: NonNull<Vec<E>>,
    slot_of: impl Fn(NonNull<E>) -> NonNull<I>,
) where
    I: RQEIteratorBoxed<'index> + 'index,
{
    let (base, len) = {
        // SAFETY: 1. The borrow only reaches the buffer pointer and length, and
        // ends here.
        let children = unsafe { children.as_mut() };
        let base = NonNull::new(children.as_mut_ptr()).expect("Vec buffers are non-null");
        (base, children.len())
    };
    for i in 0..len {
        // SAFETY: `i < len`, so the offset stays within the buffer.
        let elem = unsafe { base.add(i) };
        // SAFETY: by 1 and 2 the slot holds a valid, exclusively-owned `I`; its
        // reinterpretation as `I::Suspended` is delegated to the caller by 3.
        unsafe { suspend_child_slot_in_place(slot_of(elem)) };
    }
}

/// Outcome of [`resume_child_slot_in_place`], mirroring the recoverable
/// discriminants of [`ResumeOutcome`] but *without* carrying the iterator —
/// the resumed child is written back into the slot instead.
pub enum ResumeSlotOutcome {
    /// The child resumed at the same position; the slot now holds the active child.
    Unchanged,
    /// The child resumed but its position moved forward; the slot now holds the
    /// active child.
    Moved,
    /// The child's state was unrecoverable. It was consumed and the slot is
    /// **left uninitialised** — see the safety contract.
    Aborted,
}

/// Resume a single child slot in place: read the suspended child out, drive its
/// consuming [`RQESuspendedIterator::resume`] through the trait, and — on a
/// recoverable outcome — write the resumed counterpart back into the **same
/// slot**. This is the resume-direction mirror of
/// [`suspend_child_slot_in_place`].
///
/// The inner iterator's own heap allocation is preserved by its `resume`, and
/// the resumed value is written back to the same slot, so the *slot* address is
/// stable. A caller that also reuses its own allocation (via
/// `Box::into_raw`/`Box::from_raw`) therefore preserves every interior address
/// across the suspend/resume cycle.
///
/// # Safety
///
/// * `slot` must point to a valid, exclusively-owned `S` value.
/// * On [`Ok`](ResumeSlotOutcome::Unchanged)/[`Moved`](ResumeSlotOutcome::Moved)
///   the slot's bytes are a valid `S::Resumed<'a>`; the caller must interpret
///   the slot (and its container) as `S::Resumed<'a>` from this point on and not
///   read it as `S` again.
/// * On [`Aborted`](ResumeSlotOutcome::Aborted) or [`Err`] the child was consumed
///   by its `resume` and the slot is **left uninitialised**; the caller must tear
///   the container down WITHOUT dropping the slot.
///
/// The size/alignment compatibility of `S` and `S::Resumed<'a>` that the internal
/// `ptr::write` cast relies on is *not* a caller obligation: it is enforced at
/// compile time by the `assert_layout_compatible` guard at the top of the body
/// (a mismatched implementer fails to build). It holds for all
/// `RQEIteratorBoxed`/`RQESuspendedIterator` impls in this crate by their
/// `#[repr(C)]` layouts.
///
/// Between the `ptr::read` and the matching `ptr::write` (or the caller's
/// teardown) the slot is logically uninitialised. [`RQESuspendedIterator::resume`]
/// is a safe trait method that may dispatch to arbitrary (including dyn)
/// implementations and could panic; as in [`suspend_child_slot_in_place`], a
/// panic is converted into a process abort rather than an unwind through the
/// uninitialised slot.
pub unsafe fn resume_child_slot_in_place<'query, 'a, S>(
    slot: NonNull<S>,
    guard: &IndexSpecReadGuard<'a>,
) -> Result<ResumeSlotOutcome, RQEIteratorError>
where
    S: RQESuspendedIterator<'query>,
    'query: 'a,
{
    // Statically enforce the size/alignment invariant the `ptr::write` cast
    // below relies on: a mismatched-layout implementer fails to compile here.
    const { assert_layout_compatible::<S, S::Resumed<'a>>() };

    /// Aborts the process if dropped during unwinding through the
    /// uninitialised-slot window. Disarmed with [`std::mem::forget`] once
    /// `resume` has returned.
    struct AbortOnUnwind;
    impl Drop for AbortOnUnwind {
        fn drop(&mut self) {
            std::process::abort();
        }
    }

    // SAFETY: caller guarantees `slot` is exclusively owned and points to a
    // valid `S` value. `ptr::read` moves the value out; the slot bytes are
    // typed-but-moved-from until the matching `ptr::write` (or teardown) below.
    let suspended = unsafe { std::ptr::read(slot.as_ptr()) };
    // Armed across the uninitialised-slot window: if `resume` panics, drop
    // aborts instead of unwinding through the moved-from slot.
    let bomb = AbortOnUnwind;
    let outcome = Box::new(suspended).resume(guard);
    // `resume` returned normally (Ok/Aborted or Err) — the remaining steps below
    // cannot panic, so disarm before we either write the slot back or hand an
    // uninitialised slot to the caller for teardown.
    std::mem::forget(bomb);

    let (active, moved) = match outcome? {
        ResumeOutcome::Aborted => return Ok(ResumeSlotOutcome::Aborted),
        ResumeOutcome::Ok(active) => (active, false),
        ResumeOutcome::Moved(active) => (active, true),
    };
    // SAFETY: `S` and `S::Resumed<'a>` share size and alignment (guaranteed by
    // the `assert_layout_compatible` guard at the top of the body). The slot is
    // uninitialised after the earlier `ptr::read`; writing a valid
    // `S::Resumed<'a>` reinitialises it.
    unsafe { std::ptr::write(slot.cast::<S::Resumed<'a>>().as_ptr(), *active) };
    Ok(if moved {
        ResumeSlotOutcome::Moved
    } else {
        ResumeSlotOutcome::Unchanged
    })
}

/// Finish resuming a container `S` whose payload slot went through
/// [`resume_child_slot_in_place`], reusing the container's allocation.
///
/// On [`Unchanged`](ResumeSlotOutcome::Unchanged) or
/// [`Moved`](ResumeSlotOutcome::Moved) the allocation is relabelled as the
/// active container `A`, so every address inside it survives the cycle. On
/// [`Aborted`](ResumeSlotOutcome::Aborted) or [`Err`] the payload is gone and
/// the allocation is freed without dropping anything.
///
/// # Safety
///
/// 1. `raw` comes from [`Box::into_raw`] on a `Box<S>`, is exclusively owned,
///    and no reference into the allocation is live.
/// 2. `outcome` is what [`resume_child_slot_in_place`] returned for the payload
///    slot of `*raw`, and apart from that slot `S` holds nothing that needs
///    dropping (e.g. only an enum tag).
/// 3. Once the slot holds its resumed form, the allocation is a valid `A`.
pub unsafe fn finish_resume_in_place<S, A>(
    raw: *mut S,
    outcome: Result<ResumeSlotOutcome, RQEIteratorError>,
) -> Result<ResumeOutcome<Box<A>>, RQEIteratorError> {
    // SAFETY: 1. On `Aborted`/`Err` the guard frees the allocation on drop,
    // which by 2 drops nothing that needs it.
    let allocation = unsafe { UninitBox::new(raw) };
    Ok(match outcome? {
        // SAFETY: 3.
        ResumeSlotOutcome::Unchanged => ResumeOutcome::Ok(unsafe { allocation.relabel() }),
        // SAFETY: 3.
        ResumeSlotOutcome::Moved => ResumeOutcome::Moved(unsafe { allocation.relabel() }),
        ResumeSlotOutcome::Aborted => ResumeOutcome::Aborted,
    })
}

/// Owns a [`Box`] allocation without assuming its contents are initialised.
///
/// Dropping it frees the allocation without dropping its contents;
/// [`UninitBox::relabel`] instead hands it back as a [`Box`] of a
/// layout-compatible type once the contents are valid again.
struct UninitBox<S> {
    raw: std::ptr::NonNull<S>,
}

impl<S> UninitBox<S> {
    /// # Safety
    ///
    /// 1. `raw` comes from [`Box::into_raw`] on a `Box<S>`, is exclusively owned,
    ///    and no reference into the allocation is live.
    const unsafe fn new(raw: *mut S) -> Self {
        // `Box` does not allocate for a ZST, so there would be nothing to free.
        const { assert!(std::mem::size_of::<S>() != 0) };
        Self {
            raw: std::ptr::NonNull::new(raw).expect("`Box::into_raw` never returns null"),
        }
    }

    /// Move the value out of `this`, keeping its allocation.
    fn take(this: Box<S>) -> (Self, S) {
        let raw = Box::into_raw(this);
        // SAFETY: 1. `raw` was just produced by `Box::into_raw`, and no
        // reference into it exists.
        let allocation = unsafe { Self::new(raw) };
        // SAFETY: `raw` points to an initialized `S`. The allocation never drops
        // its contents, so the value is not dropped twice.
        let value = unsafe { raw.read() };
        (allocation, value)
    }

    /// Store `value` in the allocation and hand it back as a `Box<A>`.
    ///
    /// The previous contents must already be moved out: they are overwritten
    /// without being dropped.
    fn write<A>(self, value: A) -> Box<A> {
        const { assert_layout_compatible::<S, A>() };
        // SAFETY: the allocation is exclusively owned (`new`'s 1) and laid out
        // for `A` (checked above); writing does not drop the old contents.
        unsafe { self.raw.cast::<A>().write(value) };
        // SAFETY: 1. The allocation now holds a valid `A`.
        unsafe { self.relabel() }
    }

    /// Hand the allocation back as a `Box<A>`, without freeing it.
    ///
    /// # Safety
    ///
    /// 1. The allocation holds a valid `A`.
    unsafe fn relabel<A>(self) -> Box<A> {
        const { assert_layout_compatible::<S, A>() };
        let this = std::mem::ManuallyDrop::new(self);
        // SAFETY: the allocation came from a `Box<S>` (`new`'s 1) whose layout
        // matches `A` (checked above) and holds a valid `A` (1). `this` is never
        // dropped, so the allocation has a single owner.
        unsafe { Box::from_raw(this.raw.as_ptr().cast::<A>()) }
    }
}

impl<S> Drop for UninitBox<S> {
    fn drop(&mut self) {
        // SAFETY: the allocation came from a `Box<S>`, so it has the layout of
        // `S`, and is exclusively owned (`new`'s 1). Its contents are not
        // dropped, which at worst leaks them.
        unsafe {
            std::alloc::dealloc(
                self.raw.as_ptr().cast::<u8>(),
                std::alloc::Layout::new::<S>(),
            )
        }
    }
}

/// Assert that `what`, suspended at `suspended_at`, resumed at `resumed`:
/// pointers into it survive the cycle only if it stayed put.
#[track_caller]
pub(crate) fn debug_assert_resumed_in_place<S: ?Sized, R: ?Sized>(
    suspended_at: *const S,
    resumed: *const R,
    what: &str,
) {
    debug_assert!(
        std::ptr::addr_eq(suspended_at, resumed),
        "{what} resumed into a new allocation, leaving pointers into it dangling"
    );
}

/// Replace the value in `this` with `f(value)`, reusing `this`'s allocation for
/// the result, so a pointer the owner holds to the box stays valid.
///
/// A panic in `f` frees the allocation without dropping the moved-out value
/// twice.
pub(crate) fn transition_in_place<A, B>(this: Box<A>, f: impl FnOnce(A) -> B) -> Box<B> {
    let (allocation, value) = UninitBox::take(this);
    allocation.write(f(value))
}

/// Resume the value in `this` with `resume`, reusing `this`'s allocation for the
/// resumed iterator as [`transition_in_place`] does. On
/// [`Aborted`](ResumeOutcome::Aborted) or [`Err`] the allocation is freed.
pub(crate) fn resume_in_place<S, A>(
    this: Box<S>,
    resume: impl FnOnce(S) -> Result<ResumeOutcome<A>, RQEIteratorError>,
) -> Result<ResumeOutcome<Box<A>>, RQEIteratorError> {
    let (allocation, value) = UninitBox::take(this);
    Ok(resume(value)?.map(|it| allocation.write(it)))
}

// --- Blanket bridges: concrete → dyn-safe -----------------------------------

/// Bridge concrete active iterators into the dyn-safe sibling.
///
/// Only `suspend` is bridged here — the read/skip surface is inherited from
/// the legacy [`RQEIterator`] supertrait, which the
/// concrete iterator already implements.
impl<'index, T> RQEDynIterator<'index> for T
where
    T: RQEIteratorBoxed<'index> + ProfilePrint + 'index,
{
    #[inline(always)]
    fn suspend(self: Box<Self>) -> TypeErasedRQESuspendedIterator<'index> {
        let suspended = <T as RQEIteratorBoxed<'index>>::suspend(self);
        TypeErasedRQESuspendedIterator(
            suspended as Box<dyn RQEDynSuspendedIterator<'index> + 'index>,
        )
    }
}

/// Bridge concrete suspended iterators into the dyn-safe sibling.
impl<'query, S: RQESuspendedIterator<'query> + 'query> RQEDynSuspendedIterator<'query> for S {
    #[inline(always)]
    fn resume<'index>(
        self: Box<Self>,
        guard: &IndexSpecReadGuard<'index>,
    ) -> Result<ResumeOutcome<TypeErasedRQEIterator<'index>>, RQEIteratorError>
    where
        'query: 'index,
    {
        // This bridge is the *only* place the resumed iterator is type-erased:
        // the concrete impl hands back its `Box<Self::Resumed>`, which we wrap
        // into a `TypeErasedRQEIterator`.
        Ok(<S as RQESuspendedIterator<'query>>::resume(self, guard)?
            .map(TypeErasedRQEIterator::new))
    }

    #[inline(always)]
    fn last_doc_id(&self) -> t_docId {
        <S as RQESuspendedIterator<'query>>::last_doc_id(self)
    }

    #[inline(always)]
    fn num_estimated(&self) -> usize {
        <S as RQESuspendedIterator<'query>>::num_estimated(self)
    }
}

// --- Forwarding impls on the wrappers themselves ----------------------------

/// Forwarding [`RQEIterator`] impl so [`TypeErasedRQEIterator`] can serve as the
/// `I` type parameter of composite iterators (which bound on
/// [`RQEIterator`] via the [`RQEIteratorBoxed`] supertrait).
impl<'index> RQEIterator<'index> for TypeErasedRQEIterator<'index> {
    #[inline(always)]
    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        self.0.current()
    }

    #[inline(always)]
    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        self.0.read()
    }

    #[inline(always)]
    fn skip_to(
        &mut self,
        doc_id: t_docId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        self.0.skip_to(doc_id)
    }

    #[inline(always)]
    fn revalidate(
        &mut self,
        spec: &IndexSpecReadGuard,
    ) -> Result<RQEValidateStatus<'_, 'index>, RQEIteratorError> {
        self.0.revalidate(spec)
    }

    #[inline(always)]
    fn rewind(&mut self) {
        self.0.rewind()
    }

    #[inline(always)]
    fn num_estimated(&self) -> usize {
        self.0.num_estimated()
    }

    #[inline(always)]
    fn last_doc_id(&self) -> t_docId {
        self.0.last_doc_id()
    }

    #[inline(always)]
    fn at_eof(&self) -> bool {
        self.0.at_eof()
    }

    #[inline(always)]
    fn type_(&self) -> IteratorType {
        self.0.type_()
    }

    #[inline(always)]
    fn intersection_sort_weight(&self, prioritize_union_children: bool) -> f64 {
        self.0.intersection_sort_weight(prioritize_union_children)
    }

    fn reports_score_bounds(&self) -> bool {
        self.0.reports_score_bounds()
    }

    fn current_max_score(&self) -> f64 {
        self.0.current_max_score()
    }

    fn current_block_bound(&self) -> Option<crate::score_bound::BlockBound> {
        self.0.current_block_bound()
    }

    #[inline(always)]
    fn read_with_threshold(
        &mut self,
        min_competitive_score: crate::score_bound::MinCompetitiveScore,
    ) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        self.0.read_with_threshold(min_competitive_score)
    }
}

/// Forwarding [`ProfilePrint`] impl, so a
/// [`TypeErasedRQEIterator`] meets the same
/// [`ProfilePrint`] bound as the concrete
/// iterators it erases, and can be erased again, nested as a composite's child,
/// or lowered to C.
///
/// Delegates to the erased iterator, so `FT.PROFILE` prints the same tree
/// whether or not a node was type-erased on its way into it.
impl ProfilePrint for TypeErasedRQEIterator<'_> {
    fn print_profile(&self, map: &mut redis_reply::MapBuilder<'_>, ctx: &mut ProfilePrintCtx<'_>) {
        self.0.print_profile(map, ctx);
    }
}

/// Forwarding [`RQEIteratorBoxed`] impl so [`TypeErasedRQEIterator`] also
/// participates in the new suspend/resume surface (its `Suspended`
/// counterpart is [`TypeErasedRQESuspendedIterator`]).
impl<'index> RQEIteratorBoxed<'index> for TypeErasedRQEIterator<'index> {
    type Suspended = TypeErasedRQESuspendedIterator<'index>;

    #[inline(always)]
    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        // Reuse this box for the suspended form: lowered to C, it is the box
        // `RQEIteratorWrapper` must find again on resume.
        transition_in_place(self, |TypeErasedRQEIterator(inner)| {
            <dyn RQEDynIterator<'index> as RQEDynIterator<'index>>::suspend(inner)
        })
    }
}

/// Forwarding [`RQESuspendedIterator`] impl on [`TypeErasedRQESuspendedIterator`]
/// so the dyn-erased pair behaves like any other concrete iterator pair.
impl<'query> RQESuspendedIterator<'query> for TypeErasedRQESuspendedIterator<'query> {
    type Resumed<'index>
        = TypeErasedRQEIterator<'index>
    where
        'query: 'index;

    #[inline(always)]
    fn resume<'index>(
        self: Box<Self>,
        guard: &IndexSpecReadGuard<'index>,
    ) -> Result<ResumeOutcome<Box<TypeErasedRQEIterator<'index>>>, RQEIteratorError>
    where
        'query: 'index,
    {
        // Resume into this box, mirroring `suspend`.
        resume_in_place(self, |TypeErasedRQESuspendedIterator(inner)| {
            let inner_at: *const () = (&raw const *inner).cast();
            let outcome = inner.resume(guard)?;
            // Reusing the outer box is not enough: pointers into the iterator
            // lead into this inner allocation. Under a composite, the child
            // resume runs inside an abort-on-unwind guard, so a failure here
            // aborts the process rather than failing one test.
            if let ResumeOutcome::Ok(it) | ResumeOutcome::Moved(it) = &outcome {
                debug_assert_resumed_in_place(inner_at, &*it.0, "the erased iterator");
            }
            Ok(outcome)
        })
    }

    #[inline(always)]
    fn last_doc_id(&self) -> t_docId {
        self.0.last_doc_id()
    }

    #[inline(always)]
    fn num_estimated(&self) -> usize {
        self.0.num_estimated()
    }
}

/// Prints as the erased iterator, so type erasure does not hide it from `FT.PROFILE`.
impl ProfilePrint for TypeErasedRQESuspendedIterator<'_> {
    fn print_profile(&self, map: &mut redis_reply::MapBuilder<'_>, ctx: &mut ProfilePrintCtx<'_>) {
        self.0.print_profile(map, ctx);
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::transition_in_place;

    /// Counts its drops into a shared cell.
    struct DropCounter<'a>(&'a Cell<usize>);

    impl Drop for DropCounter<'_> {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }

    /// The moved-out value is dropped once, by the unwinding closure, and the
    /// allocation is freed rather than leaked; Miri checks the latter.
    #[test]
    fn transition_in_place_panic_drops_the_value_once() {
        let drops = Cell::new(0);
        let this = Box::new(DropCounter(&drops));

        let result = catch_unwind(AssertUnwindSafe(|| {
            transition_in_place(this, |value| -> DropCounter<'_> {
                let _value = value;
                panic!("transition failed");
            })
        }));

        assert!(result.is_err());
        assert_eq!(drops.get(), 1);
    }
}

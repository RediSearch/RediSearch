/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Index loading: a decorator that hands the value each hit was matched on (the
//! number of a NUMERIC clause, the tag of a TAG clause) to the result pipeline
//! as a yielded value, so the pipeline reads it as a field instead of loading
//! it from the document.
//!
//! This is the iterator half of the `$as` query attribute, an unstable
//! feature. The value reaches the row the way a vector range query's distance
//! does: through the hit's
//! [`yielded_values`](RSIndexResult::yielded_values_mut), under the
//! [`RLookupKey`] pipeline construction resolved for the alias.

use std::{
    cell::Cell,
    mem::{ManuallyDrop, offset_of},
    ptr::NonNull,
    rc::Rc,
};

use ffi::QueryIterator;
use index_result::{RSIndexResult, SharedString, SharedStringVTable, YieldedData};
use index_spec::IndexSpecReadGuard;
use rlookup::{KeyHandleSlot, RLookupKey, RLookupKeyHandle};
use rqe_core::DocId;
use value::{SharedValue, Value};

use crate::{
    IteratorType, RQEIterator, RQEIteratorBoxed, RQEIteratorError, RQESuspendedIterator,
    RQEValidateStatus, ResumeOutcome, SkipToOutcome,
    boxed::{
        ResumeSlotOutcome, assert_layout_compatible, finish_resume_in_place,
        resume_child_slot_in_place, suspend_child_slot_in_place,
    },
    c2rust::CRQEIterator,
    interop::{ProfileChildren, RQEIteratorWrapper, rust_profile_children},
    profile_print::{ProfilePrint, ProfilePrintCtx},
    score_bound::{BlockBound, MinCompetitiveScore},
};

/// The key pipeline construction writes for an alias, and the handle it writes
/// it through, shared by every decorator that loads under the alias.
///
/// A NUMERIC clause has one decorator; a TAG clause decorates each tag reader
/// it opens. The binding lives in an [`Rc`] for its address: `FT.PROFILE`
/// re-boxes (moves) the decorators after the key slot is bound, and moving a
/// [`Box`] retags it as unique, invalidating the pointer C holds (Miri flags
/// it), while moving an [`Rc`] does not. The last decorator to drop it
/// invalidates the handle.
pub struct KeyBinding<'query> {
    key: Cell<*mut RLookupKey<'query>>,
    /// In a [`Cell`] so that it is set through the shared [`Rc`]: a `&mut` to
    /// the binding would invalidate the key slot pointer already handed to C.
    handle: Cell<KeyHandleSlot<'query>>,
}

impl<'query> KeyBinding<'query> {
    /// A binding with no key and no handle, ready to share.
    pub fn new() -> Rc<Self> {
        Rc::new(Self {
            key: Cell::new(std::ptr::null_mut()),
            handle: Cell::new(KeyHandleSlot::new()),
        })
    }

    /// The slot pipeline construction writes the key into, at a fixed address
    /// until the binding is dropped.
    pub const fn key_slot(&self) -> *mut *mut RLookupKey<'query> {
        self.key.as_ptr()
    }

    /// Set the [`RLookupKeyHandle`] that points at [`key_slot`](Self::key_slot),
    /// invalidating any different previously attached handle.
    ///
    /// # Safety
    ///
    /// 1. The conditions of [`KeyHandleSlot::set`], with this binding as the
    ///    slot's owner.
    pub unsafe fn set_handle(&self, handle: Option<NonNull<RLookupKeyHandle<'query>>>) {
        let mut slot = self.handle.replace(KeyHandleSlot::new());
        // SAFETY: 1.
        unsafe { slot.set(handle) };
        self.handle.set(slot);
    }
}

/// Where a decorator finds the value it attaches to a hit.
///
/// `'static`: a source borrows nothing from the index, so a decorator keeps it
/// as is across suspend and resume.
pub trait ValueSource: 'static {
    /// The value to attach to `hit`, or `None` when the hit holds none.
    fn value(&self, hit: &RSIndexResult<'_>) -> Option<YieldedData>;
}

/// A NUMERIC clause's value: the hit's own number, or else a numeric record
/// among its children, depth first. A range over several range-tree leaves is
/// a union, which keeps the value in the child that produced the document. It
/// is the value the index stores, which a tree built with
/// `search-_numeric-compress` may round.
pub struct HitNumber;

impl ValueSource for HitNumber {
    fn value(&self, hit: &RSIndexResult<'_>) -> Option<YieldedData> {
        hit_number(hit).map(YieldedData::Number)
    }
}

fn hit_number(result: &RSIndexResult<'_>) -> Option<f64> {
    if let Some(value) = result.as_numeric() {
        return Some(value);
    }
    let aggregate = result.as_aggregate()?;
    (0..aggregate.len()).find_map(|i| aggregate.get(i).and_then(hit_number))
}

/// A TAG clause's value: the one tag the decorated reader reads, built once
/// with the decorator, since the reader knows it before reading any hit, on
/// disk as in memory. Every hit carries a clone, a reference-count increment.
impl ValueSource for SharedString {
    fn value(&self, _hit: &RSIndexResult<'_>) -> Option<YieldedData> {
        Some(YieldedData::String(self.clone()))
    }
}

/// A decorator that attaches the value its [`ValueSource`] finds for each hit
/// of its child to the hit, as a yielded value under the alias's
/// [`RLookupKey`].
///
/// One `#[repr(C)]` struct serves both modes: `I` is the active child in an
/// [`IndexLoad`] and its suspended form otherwise. The decorator's other
/// fields do not depend on the mode, so the two forms are layout-identical when
/// the child's are, which [`suspend_child_slot_in_place`] enforces.
///
/// It reports its child's [`type_`](RQEIterator::type_), so it is invisible to
/// everything that dispatches on the type: loading is an option of the clause,
/// not a kind of iterator.
///
/// When several values of one document match, which one is loaded is
/// unspecified. Until pipeline construction writes the key, nothing is
/// attached.
#[repr(C)]
pub struct RawIndexLoad<'query, I, V = HitNumber> {
    child: I,
    binding: Rc<KeyBinding<'query>>,
    source: V,
}

/// The active form of [`RawIndexLoad`].
pub type IndexLoad<'index, I, V = HitNumber> = RawIndexLoad<'index, I, V>;

impl<'index, I: RQEIterator<'index>> IndexLoad<'index, I> {
    /// Decorate `child` to load the numbers of its hits under `binding`'s key.
    pub fn new(child: I, binding: Rc<KeyBinding<'index>>) -> Self {
        Self::with_source(child, binding, HitNumber)
    }
}

impl<'index, I: RQEIterator<'index>, V: ValueSource> IndexLoad<'index, I, V> {
    /// Decorate `child` to load the values `source` finds under `binding`'s
    /// key.
    pub fn with_source(child: I, binding: Rc<KeyBinding<'index>>, source: V) -> Self {
        // Reporting the child's type is sound only for types no code casts on by
        // tag. Of the types it wraps, only `Union` is cast by tag, by
        // `TrimUnionIterator`, whose only caller already skips loading trees.
        debug_assert!(
            matches!(
                child.type_(),
                IteratorType::InvIdxNumeric
                    | IteratorType::InvIdxTag
                    | IteratorType::Union
                    | IteratorType::Empty
                    | IteratorType::Mock
            ),
            "index loading wraps a {} iterator",
            child.type_()
        );
        Self {
            child,
            binding,
            source,
        }
    }
}

/// Replace `result`'s yielded values with `(key, the value source finds)`, or
/// leave them untouched when `key` is null or the source finds no value.
///
/// Parents move a child's yielded values into their own result, so the value
/// is pushed afresh on every positioning.
fn attach<'index>(
    result: &mut RSIndexResult<'index>,
    key: *mut RLookupKey<'index>,
    source: &impl ValueSource,
) {
    // SAFETY: a non-null `key` was written by pipeline construction and is
    // owned by the pipeline's lookup, which outlives every result the iterator
    // tree yields. `RLookupKey` starts with the `#[repr(C)]` header
    // `YieldedValues` types it as.
    let Some(key) = (unsafe { key.cast::<ffi::RLookupKey>().as_ref() }) else {
        return;
    };
    let Some(value) = source.value(result) else {
        return;
    };
    let values = result.yielded_values_mut();
    values.reset();
    values.push_with_key(key, value);
}

impl<'index, I: RQEIterator<'index>, V: ValueSource> RQEIterator<'index>
    for IndexLoad<'index, I, V>
{
    #[inline(always)]
    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        self.child.current()
    }

    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        let key = self.binding.key.get();
        let mut result = self.child.read()?;
        if let Some(result) = result.as_deref_mut() {
            attach(result, key, &self.source);
        }
        Ok(result)
    }

    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        let key = self.binding.key.get();
        // A `NotFound` hit is attached too: parents keep it as the next
        // candidate and consume it later without reading the child again.
        Ok(self.child.skip_to(doc_id)?.map(|outcome| match outcome {
            SkipToOutcome::Found(result) => {
                attach(result, key, &self.source);
                SkipToOutcome::Found(result)
            }
            SkipToOutcome::NotFound(result) => {
                attach(result, key, &self.source);
                SkipToOutcome::NotFound(result)
            }
        }))
    }

    fn rewind(&mut self) {
        self.child.rewind();
    }

    fn num_estimated(&self) -> usize {
        self.child.num_estimated()
    }

    fn last_doc_id(&self) -> DocId {
        self.child.last_doc_id()
    }

    fn at_eof(&self) -> bool {
        self.child.at_eof()
    }

    fn revalidate(
        &mut self,
        spec: &IndexSpecReadGuard,
    ) -> Result<RQEValidateStatus<'_, 'index>, RQEIteratorError> {
        let key = self.binding.key.get();
        Ok(match self.child.revalidate(spec)? {
            RQEValidateStatus::Moved {
                current: Some(result),
            } => {
                attach(result, key, &self.source);
                RQEValidateStatus::Moved {
                    current: Some(result),
                }
            }
            status => status,
        })
    }

    #[inline(always)]
    fn type_(&self) -> IteratorType {
        self.child.type_()
    }

    fn intersection_sort_weight(&self, prioritize_union_children: bool) -> f64 {
        self.child
            .intersection_sort_weight(prioritize_union_children)
    }

    fn reports_score_bounds(&self) -> bool {
        self.child.reports_score_bounds()
    }

    fn current_max_score(&self) -> f64 {
        self.child.current_max_score()
    }

    fn current_block_bound(&self) -> Option<BlockBound> {
        self.child.current_block_bound()
    }

    fn read_with_threshold(
        &mut self,
        min_competitive_score: MinCompetitiveScore,
    ) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        let key = self.binding.key.get();
        let mut result = self.child.read_with_threshold(min_competitive_score)?;
        if let Some(result) = result.as_deref_mut() {
            attach(result, key, &self.source);
        }
        Ok(result)
    }
}

/// Transparent: the profile shows the child as it would without index loading.
impl<I: ProfilePrint, V> ProfilePrint for RawIndexLoad<'_, I, V> {
    fn print_profile(&self, map: &mut redis_reply::MapBuilder<'_>, ctx: &mut ProfilePrintCtx<'_>) {
        self.child.print_profile(map, ctx);
    }
}

impl<'index, V: ValueSource> ProfileChildren<'index> for IndexLoad<'index, CRQEIterator, V> {
    fn profile_children(self) -> Self {
        Self {
            child: self.child.profile_children(),
            binding: self.binding,
            source: self.source,
        }
    }
}

impl<'index, I: RQEIteratorBoxed<'index>, V: ValueSource> RQEIteratorBoxed<'index>
    for IndexLoad<'index, I, V>
{
    type Suspended = RawIndexLoad<'index, I::Suspended, V>;

    /// Suspends the child in place and relabels the allocation, which must not
    /// move: the C wrapper resumes into the allocation it suspended.
    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        const { assert_layout_compatible::<Self, Self::Suspended>() };
        let raw = Box::into_raw(self);
        let child = raw.wrapping_byte_add(offset_of!(Self, child)).cast::<I>();
        // SAFETY: `child` is the child field of the live allocation `raw`
        // exclusively owns, which holds a valid `I`.
        unsafe { suspend_child_slot_in_place(NonNull::new(child).expect("non-null field")) };
        // SAFETY: `raw` came from `Box::into_raw`. With the child field holding
        // an `I::Suspended` the allocation is a valid `Self::Suspended`: the
        // other fields do not depend on the mode, and the layout check above
        // with `#[repr(C)]` puts every field at the same offset.
        unsafe { Box::from_raw(raw.cast::<Self::Suspended>()) }
    }
}

impl<'query, S: RQESuspendedIterator<'query>, V: ValueSource> RQESuspendedIterator<'query>
    for RawIndexLoad<'query, S, V>
{
    type Resumed<'a>
        = IndexLoad<'a, S::Resumed<'a>, V>
    where
        'query: 'a;

    fn resume<'a>(
        self: Box<Self>,
        guard: &IndexSpecReadGuard<'a>,
    ) -> Result<ResumeOutcome<Box<Self::Resumed<'a>>>, RQEIteratorError>
    where
        'query: 'a,
    {
        let raw = Box::into_raw(self);
        let child = raw.wrapping_byte_add(offset_of!(Self, child)).cast::<S>();
        // SAFETY: `child` is the child field of the live allocation `raw`
        // exclusively owns, which holds a valid `S`.
        let slot = unsafe {
            resume_child_slot_in_place(NonNull::new(child).expect("non-null field"), guard)
        };
        if !matches!(
            slot,
            Ok(ResumeSlotOutcome::Unchanged | ResumeSlotOutcome::Moved)
        ) {
            let binding = raw
                .wrapping_byte_add(offset_of!(Self, binding))
                .cast::<Rc<KeyBinding<'query>>>();
            // SAFETY: the child is gone, but the binding is still valid and
            // owned, and the allocation is freed below without reading it again.
            unsafe { std::ptr::drop_in_place(binding) };
            let source = raw.wrapping_byte_add(offset_of!(Self, source)).cast::<V>();
            // SAFETY: as for the binding.
            unsafe { std::ptr::drop_in_place(source) };
        }
        // SAFETY: 1. `raw` came from `Box::into_raw` and nothing borrows into
        // it. 2. `slot` is its child's outcome, and on a teardown outcome the
        // other fields were dropped above. 3. With the child resumed, the allocation is
        // a valid `Self::Resumed<'a>`, as in `suspend`; the binding narrows from
        // `'query` to `'a`, which the pipeline's key outlives.
        let outcome = unsafe { finish_resume_in_place::<Self, Self::Resumed<'a>>(raw, slot) }?;
        // A move repositions the child onto a hit whose value was never
        // attached, or was taken by a parent.
        Ok(match outcome {
            ResumeOutcome::Moved(mut active) => {
                let key = active.binding.key.get();
                if let Some(result) = active.child.current() {
                    attach(result, key, &active.source);
                }
                ResumeOutcome::Moved(active)
            }
            outcome => outcome,
        })
    }

    fn last_doc_id(&self) -> DocId {
        self.child.last_doc_id()
    }

    fn num_estimated(&self) -> usize {
        self.child.num_estimated()
    }
}

/// Lower `decorator` to the C ABI, with the `ProfileChildren` callback that
/// profiles its child.
pub fn boxed_new<V: ValueSource>(
    decorator: IndexLoad<'_, CRQEIterator, V>,
) -> NonNull<QueryIterator> {
    // Not `boxed_new_compound`, which asserts a compound type: the decorator
    // reports its child's, which may be a leaf's.
    RQEIteratorWrapper::boxed_new_inner(
        decorator,
        Some(rust_profile_children::<IndexLoad<'_, CRQEIterator, V>>),
    )
}

/// [`SharedString`] operations over a string [`SharedValue`], whose raw
/// pointer is the `RSValue *` C sees.
///
/// Only [`shared_string`] hands it out, so every `value` it receives is a
/// pointer [`SharedValue::into_raw`] returned for a string value.
static SHARED_VALUE_STRING: SharedStringVTable = SharedStringVTable {
    retain: |value| {
        // SAFETY: `value` came from `SharedValue::into_raw` (see above). The
        // borrowed handle is never dropped, so it releases no reference.
        let borrowed = ManuallyDrop::new(unsafe { SharedValue::from_raw(value.as_ptr().cast()) });
        std::mem::forget(SharedValue::clone(&borrowed));
    },
    release: |value| {
        // SAFETY: `value` came from `SharedValue::into_raw` (see above), and
        // the caller hands over the reference this drops
        // (`SharedStringVTable::release`).
        drop(unsafe { SharedValue::from_raw(value.as_ptr().cast()) });
    },
    bytes: |value| {
        // SAFETY: `value` came from `SharedValue::into_raw` (see above), so it
        // points to a live `Value` while the caller holds a reference
        // (`SharedStringVTable::bytes`).
        let value = unsafe { value.cast::<Value>().as_ref() };
        NonNull::from(
            value
                .as_str_bytes()
                .expect("a `SharedString` holds a string value"),
        )
    },
};

/// A [`SharedString`] holding `bytes`, in a newly allocated [`SharedValue`].
pub fn shared_string(bytes: Vec<u8>) -> SharedString {
    let raw = SharedValue::new_string(bytes).into_raw();
    let raw = NonNull::new(raw.cast_mut().cast()).expect("`SharedValue` pointers are non-null");
    // SAFETY: 1. `raw` is a string value, and its one reference is handed
    // over. 2. `SHARED_VALUE_STRING` is sound for a `SharedValue` string, whose
    // reference count is atomic.
    unsafe { SharedString::from_raw(raw, &SHARED_VALUE_STRING) }
}

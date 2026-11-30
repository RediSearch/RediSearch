/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Supporting types for [`NestedPostings`].

use std::ptr::NonNull;

use index_result::{RSIndexResult, RawIndexResult};
use index_spec::IndexSpecReadGuard;
use ordered_tuple_index::Stream;
use ref_mode::{Active, Ref, Suspended};
use rlookup::{KeyHandleSlot, RLookupKey, RLookupKeyHandle};
use rqe_core::DocId;

use crate::{
    IteratorType, RQEIterator, RQEIteratorBoxed, RQEIteratorError, RQESuspendedIterator,
    RQEValidateStatus, ResumeOutcome, SkipToOutcome,
    boxed::{resume_owned_result_in_place, suspend_owned_result_in_place},
    metric::{MetricType, set_result_metrics},
    profile_print::{ProfilePrint, ProfilePrintCtx},
};

/// Whether a [`NestedPostings`] attaches the matched value of each document as a metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Projection {
    /// Yield virtual results only.
    None,
    /// Also yield each document's matched value, for a `$as` alias on a NUMERIC terminal.
    Value,
}

/// The documents of one NESTED group, read lazily from the postings the group selected.
///
/// The [`Stream`] owns snapshots of what it reads, so suspending and resuming across a spec lock
/// release needs no revalidation: the iterator keeps its position, and later index changes stay
/// invisible to it. The result processor drops documents deleted in the meantime.
///
/// Parameterised over a [`Ref`] mode, like the other iterators that own their result; only
/// `result` depends on it.
#[repr(C)]
pub struct RawNestedPostings<'query, Rf: Ref> {
    stream: Stream,
    /// Set once a read or skip found nothing.
    past_end: bool,
    projection: Projection,
    own_key: *mut RLookupKey<'query>,
    /// The handle tracking [`own_key`](Self::own_key), invalidated when this iterator is dropped
    /// or the handle is replaced.
    key_handle: KeyHandleSlot<'query>,
    /// A virtual result, with the matched value as its metric under [`Projection::Value`].
    result: RawIndexResult<'query, Rf>,
}

// Compile-time proof that the active and suspended forms are layout-identical.
const _: () = {
    use std::mem::offset_of;

    type A<'a> = NestedPostings<'a>;
    type S<'a> = SuspendedNestedPostings<'a>;

    assert!(offset_of!(A, stream) == offset_of!(S, stream));
    assert!(offset_of!(A, past_end) == offset_of!(S, past_end));
    assert!(offset_of!(A, projection) == offset_of!(S, projection));
    assert!(offset_of!(A, own_key) == offset_of!(S, own_key));
    assert!(offset_of!(A, key_handle) == offset_of!(S, key_handle));
    assert!(offset_of!(A, result) == offset_of!(S, result));

    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

/// Alias for an [`Active`] [`RawNestedPostings`], the instantiation implementing
/// [`RQEIterator`].
pub type NestedPostings<'index> = RawNestedPostings<'index, Active<'index>>;
/// Alias for a [`Suspended`] [`RawNestedPostings`].
pub type SuspendedNestedPostings<'query> = RawNestedPostings<'query, Suspended>;

impl<'index> NestedPostings<'index> {
    /// Iterate over `stream`, whose results score with `weight`.
    pub fn new(stream: Stream, weight: f64, projection: Projection) -> Self {
        Self {
            stream,
            past_end: false,
            projection,
            own_key: std::ptr::null_mut(),
            key_handle: KeyHandleSlot::new(),
            result: RSIndexResult::build_virt().weight(weight).build(),
        }
    }

    /// Set the [`RLookupKeyHandle`] for the projected value, as
    /// [`Metric::set_handle`](crate::metric::Metric::set_handle) does.
    ///
    /// # Safety
    ///
    /// The conditions of [`KeyHandleSlot::set`], with this iterator as the slot's owner.
    pub unsafe fn set_handle(&mut self, key_handle: Option<NonNull<RLookupKeyHandle<'index>>>) {
        // SAFETY: the caller upholds `KeyHandleSlot::set`'s conditions.
        unsafe { self.key_handle.set(key_handle) };
    }

    /// The key the projected value is yielded under.
    pub const fn key_mut_ref(&mut self) -> &mut *mut RLookupKey<'index> {
        &mut self.own_key
    }

    fn land(&mut self, doc: Option<DocId>) -> Option<&mut RSIndexResult<'index>> {
        let Some(doc) = doc else {
            // The last document stays the position: never the probed one, which a skip only
            // reaches with a result.
            self.past_end = true;
            return None;
        };
        self.result.doc_id = doc;
        if self.projection == Projection::Value {
            let value = self
                .stream
                .value()
                .expect("a value projection reads a NUMERIC terminal");
            set_result_metrics(
                &mut self.result,
                value,
                MetricType::NestedValue,
                self.own_key,
            );
        }
        Some(&mut self.result)
    }
}

impl<'index> RQEIterator<'index> for NestedPostings<'index> {
    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        if self.past_end {
            return None;
        }
        Some(&mut self.result)
    }

    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        let doc = self.stream.next();
        Ok(self.land(doc))
    }

    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        let doc = self.stream.skip_to(doc_id);
        Ok(self.land(doc).map(|result| {
            if result.doc_id == doc_id {
                SkipToOutcome::Found(result)
            } else {
                SkipToOutcome::NotFound(result)
            }
        }))
    }

    fn rewind(&mut self) {
        self.stream.rewind();
        self.past_end = false;
        self.result.doc_id = 0;
    }

    fn num_estimated(&self) -> usize {
        self.stream.estimate()
    }

    fn last_doc_id(&self) -> DocId {
        self.result.doc_id
    }

    fn at_eof(&self) -> bool {
        self.past_end
    }

    fn revalidate(
        &mut self,
        _spec: &IndexSpecReadGuard,
    ) -> Result<RQEValidateStatus<'_, 'index>, RQEIteratorError> {
        // The stream reads snapshots, which index changes leave alone.
        Ok(RQEValidateStatus::Ok)
    }

    fn type_(&self) -> IteratorType {
        IteratorType::NestedPostings
    }

    fn intersection_sort_weight(&self, _prioritize_union_children: bool) -> f64 {
        1.0
    }
}

impl<'query, Rf: Ref> ProfilePrint for RawNestedPostings<'query, Rf> {
    fn print_profile(&self, map: &mut redis_reply::MapBuilder<'_>, ctx: &mut ProfilePrintCtx<'_>) {
        ctx.print_leaf(c"NESTED-POSTINGS", map);
        map.kv_long_long(c"Cursors", self.stream.num_cursors() as i64);
    }
}

impl<'index> RQEIteratorBoxed<'index> for NestedPostings<'index> {
    type Suspended = SuspendedNestedPostings<'index>;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        let active = NonNull::new(Box::into_raw(self)).expect("Box pointers are non-null");
        // SAFETY:
        // 1. `active` is aligned, initialized and unaliased: it just came from a `Box` this
        //    function owns.
        // 2. `result` is the only `Rf`-dependent field; see the `const _` proof.
        let suspended = unsafe { suspend_owned_result_in_place(active, |it| &mut it.result) };
        // SAFETY: the same allocation, every field now valid at the suspended type.
        unsafe { Box::from_raw(suspended.as_ptr()) }
    }
}

impl<'query> RQESuspendedIterator<'query> for SuspendedNestedPostings<'query> {
    type Resumed<'index>
        = NestedPostings<'index>
    where
        'query: 'index;

    fn resume<'index>(
        self: Box<Self>,
        _guard: &IndexSpecReadGuard<'index>,
    ) -> Result<ResumeOutcome<Box<Self::Resumed<'index>>>, RQEIteratorError>
    where
        'query: 'index,
    {
        let suspended = NonNull::new(Box::into_raw(self)).expect("Box pointers are non-null");
        // SAFETY:
        // 1. `suspended` is aligned, initialized and unaliased: it just came from a `Box` this
        //    function owns.
        // 2. `result` is the only `Rf`-dependent field; see the `const _` proof.
        // 3. The result is virtual, its metric keyed by query-pipeline data that outlives
        //    `'index`; it holds no index pointer.
        let active = unsafe {
            resume_owned_result_in_place::<'query, 'index, _, NestedPostings<'index>>(
                suspended,
                |it| &mut it.result,
            )
        };
        // SAFETY: the same allocation, every field now valid at the active type.
        Ok(ResumeOutcome::Ok(unsafe { Box::from_raw(active.as_ptr()) }))
    }

    fn last_doc_id(&self) -> DocId {
        self.result.doc_id
    }

    fn num_estimated(&self) -> usize {
        self.stream.estimate()
    }
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Reach the vector-score [`RLookupKey`] slot through a type-erased iterator
//! header.
//!
//! A vector top-k iterator yields the distance under a lookup key that is only
//! resolved during pipeline construction, long after the iterator is built. The
//! query evaluator therefore hands the metric request a pointer to the
//! iterator's own slot, and hands the iterator back the handle it invalidates
//! when freed. Both sides hold nothing but the erased [`QueryIterator`] header
//! by then, hence these two accessors.

use std::ptr::NonNull;

use ffi::QueryIterator;
use rlookup::{RLookupKey, RLookupKeyHandle};
use rqe_iterators::{IteratorType, interop::RQEIteratorWrapper};

use crate::VectorTopKIterator;

/// Recover the wrapper around a vector top-k iterator from its header.
///
/// # Safety
///
/// All three safety conditions of [`own_key_ref`] must hold.
///
/// # Panics
///
/// Panics if the header's type tag is not [`IteratorType::Hybrid`].
unsafe fn wrapper_mut<'index>(
    header: NonNull<QueryIterator>,
) -> &'index mut RQEIteratorWrapper<'index, VectorTopKIterator<'index>> {
    // SAFETY: guaranteed by 1 + 3.
    let iterator_type = unsafe { header.as_ref() }.type_;
    assert_eq!(
        iterator_type,
        IteratorType::Hybrid,
        "expected a vector top-k iterator: unexpected type: {iterator_type}"
    );
    // SAFETY: 1. and 2. by 1 + 2. 3. and 4. by 3.
    unsafe { RQEIteratorWrapper::mut_ref_from_header_ptr(header) }
}

/// Return a pointer to the slot holding this iterator's vector-score
/// [`RLookupKey`], initially null.
///
/// The pointer aliases a slot inside the iterator, so writes through it must
/// not be interleaved with use of the iterator. The slot is boxed, so the
/// pointer survives moves of the iterator itself (the `FT.PROFILE` rebox, for
/// one).
///
/// `'index` is unconstrained by the erased header, exactly as for
/// [`rqe_iterators::metric::own_key_ref`]: the caller picks it, and a caller
/// with no lifetime to offer should discard it rather than name `'static`.
///
/// # Safety
///
/// 1. `header` points to an iterator boxed from a [`VectorTopKIterator`]
///    carrying the default [`FieldExpirationChecker`]. Any other
///    [`ExpirationChecker`] gives the wrapper a different layout, and the type
///    tag does not tell the two apart — this one rests on the caller alone.
/// 2. That iterator did not reduce to `Empty`. [`new_vector_top_k`] answers
///    [`ReducedEmpty`] for an empty child or `k == 0`, and a handle boxed from
///    that holds no [`VectorScoreSource`] to reach into.
/// 3. The caller has exclusive access to the live iterator wrapper. Its
///    `index`, `query_vector` and `sctx` remain [valid](std::ptr#safety)
///    for the inferred borrow.
///    Other readers can share the index under the index read lock.
///
/// # Panics
///
/// Panics if the header's type tag is not [`IteratorType::Hybrid`].
///
/// [`FieldExpirationChecker`]: rqe_iterators::FieldExpirationChecker
/// [`ExpirationChecker`]: rqe_iterators::ExpirationChecker
/// [`new_vector_top_k`]: crate::new_vector_top_k
/// [`ReducedEmpty`]: crate::NewVectorTopK::ReducedEmpty
/// [`VectorScoreSource`]: crate::VectorScoreSource
pub unsafe fn own_key_ref<'index>(header: NonNull<QueryIterator>) -> *mut *mut RLookupKey<'index> {
    // SAFETY: guaranteed by 1 + 2 + 3.
    let wrapper = unsafe { wrapper_mut(header) };
    &raw mut *wrapper.inner_mut().source_mut().own_key
}

/// Set the [`RLookupKeyHandle`] tracking the slot [`own_key_ref`] points at.
///
/// # Safety
///
/// 1. All three safety conditions of [`own_key_ref`] must hold.
/// 2. The conditions of [`KeyHandleSlot::set`] for `handle`, with the iterator
///    as the slot's owner. The iterator clears the validity flag of the handle
///    it holds when it is dropped or the handle is replaced, and clears the
///    previous handle's flag during this call when `handle` differs from it.
///    Freeing a handle while the iterator still holds it is a use-after-free at
///    a distance.
///
/// # Panics
///
/// Panics if the header's type tag is not [`IteratorType::Hybrid`].
///
/// [`KeyHandleSlot::set`]: rlookup::KeyHandleSlot::set
pub unsafe fn set_key_handle<'index>(
    header: NonNull<QueryIterator>,
    handle: Option<NonNull<RLookupKeyHandle<'index>>>,
) {
    // SAFETY: guaranteed by 1.
    let source = unsafe { wrapper_mut::<'index>(header) }
        .inner_mut()
        .source_mut();
    // SAFETY: guaranteed by 2.
    unsafe { source.key_handle.set(handle) };
}

/// Install a complete numeric predicate for in-memory HNSW batch intersection.
/// The iterator retains its original child for ad-hoc search and revalidation.
///
/// # Safety
///
/// 1. The header represents an active vector top-K wrapper satisfying all
///    three conditions of [`own_key_ref`], including the default expiration checker.
/// 2. The filter covers the whole metric-free child under the index read
///    lock. Suspend before releasing the lock or revalidate before reading
///    again after reacquiring it.
///
/// # Panics
///
/// Panics if the header's type tag is not [`IteratorType::Hybrid`].
pub unsafe fn set_hnsw_batch_filter(
    header: NonNull<QueryIterator>,
    filter: impl Fn(&mut [(rqe_core::DocId, f64)]) -> usize + Send + 'static,
) {
    // SAFETY: 1. The wrapper layout, nonempty reduction and lifetime are guaranteed by 1.
    let it = unsafe { wrapper_mut(header) }.inner_mut();
    if it.source().is_ram_hnsw() {
        it.set_batch_filter(filter);
    }
}

/// Install an owned predicate for FLAT or fully covered HNSW slots.
/// Returns false if the caller should try an alternate plan.
///
/// # Safety
///
/// 1. Both conditions of [`set_hnsw_batch_filter`] must hold.
/// 2. The locked index contains no label above `label_bound`.
/// 3. Any callback and field list belong to `owner` and remain immutable.
///    The callback only borrows bound columns for the duration of a call.
///
/// # Panics
///
/// Panics if the header's type tag is not [`IteratorType::Hybrid`].
pub unsafe fn set_slot_filter(
    header: NonNull<QueryIterator>,
    filter: ffi::VecSimFlatFilter,
    label_bound: usize,
    owner: Option<std::sync::Arc<dyn Send + Sync>>,
) -> bool {
    // SAFETY: The wrapper layout and lifetime are guaranteed by 1.
    let it = unsafe { wrapper_mut(header) }.inner_mut();
    if !it.source().is_ram_hnsw() {
        // Match NewVectorIterator's FLAT gate for an explicit policy or batch size.
        if owner.is_some() && it.source().automatic_policy() {
            it.source_mut().membership = owner;
            // SAFETY: Conditions 1 and 3 pin both the index and callback.
            unsafe { it.source_mut().set_flat_filter(filter) };
            return true;
        }
        return false;
    }
    // SAFETY: Condition 3 pins the descriptor during this initial check.
    if unsafe { it.source().slot_mask(&filter, &[]) }.is_none() {
        return false;
    }
    it.source_mut().membership = owner;
    it.source_mut().hnsw_filter = Some((filter, label_bound));
    it.source_mut().probe_source = crate::source::ProbeSource::Slots;
    it.set_source_batch_filter(move |source, rows| {
        let mut labels = [0usize; u64::BITS as usize];
        if rows.len() > labels.len() {
            return None;
        }
        for (out, &(id, _)) in labels.iter_mut().zip(rows.iter()) {
            *out = usize::try_from(id).ok()?;
        }
        let (filter, _) = source.hnsw_filter.as_ref()?;
        // SAFETY: The source retains the owner while the descriptor is installed.
        let mut mask = unsafe { source.slot_mask(filter, &labels[..rows.len()]) }?;
        let mut kept = 0;
        while mask != 0 {
            rows[kept] = rows[mask.trailing_zeros() as usize];
            mask &= mask - 1;
            kept += 1;
        }
        Some(kept)
    });
    true
}

/// Check each candidate's [`sorting_vector::RSSortingVector`] after VecSim
/// returns a batch. The callback owns the bounds and slot numbers only.
///
/// # Safety
///
/// 1. Both conditions of [`set_hnsw_batch_filter`] must hold.
/// 2. The active query's spec read lock must protect its document table
///    throughout collection. No row borrow survives a call to the predicate.
///
/// # Panics
///
/// Panics if the header's type tag is not [`IteratorType::Hybrid`].
pub unsafe fn set_hnsw_sortable_filter(
    header: NonNull<QueryIterator>,
    matches: impl Fn(&sorting_vector::RSSortingVector) -> bool + Send + 'static,
) {
    // SAFETY: 1. All three conditions of own_key_ref follow from 1.
    let it = unsafe { wrapper_mut(header) }.inner_mut();
    if !it.source().is_ram_hnsw() {
        return;
    }
    it.source_mut().probe_source = crate::source::ProbeSource::Sortable;
    it.set_source_batch_filter(move |source, rows| {
        let docs = source.expiration.doc_table_ptr();
        let mut kept = 0;
        for i in 0..rows.len() {
            // SAFETY: 2 pins the active table and visible metadata through
            // this check. The candidate ID is a value, never a pointer.
            let row = unsafe { ffi::DocTable_GetSortingVector(docs, rows[i].0) };
            // SAFETY: The accessor returns null or an initialized Rust
            // sorting vector behind its C handle. By 2 it stays live and
            // immutable for this call to matches.
            let row = unsafe { row.cast::<sorting_vector::RSSortingVector>().as_ref() };
            if row.is_some_and(&matches) {
                rows[kept] = rows[i];
                kept += 1;
            }
        }
        Some(kept)
    });
}

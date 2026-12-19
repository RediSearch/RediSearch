/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! C-callable bindings for [`ttl_table::TimeToLiveTable`].

use std::{marker::PhantomData, ptr};

use rqe_core::DocId;
pub use ttl_table::TimeToLiveTable;
use ttl_table::{FieldExpiration, FieldExpirations};

/// Borrowed view of a contiguous run of [`FieldExpiration`] entries.
///
/// The returned pointer aliases storage owned by the table — it is invalidated
/// by any later change to this table and must
/// not be freed by the caller. A miss is encoded as `ptr == NULL` and
/// `len == 0`.
#[repr(C)]
pub struct FieldExpirationSlice<'a> {
    pub ptr: *const FieldExpiration,
    pub len: usize,
    /// Ties the view to the storage it borrows. Zero-sized, so the C ABI is
    /// still `{ ptr, len }`.
    _marker: PhantomData<&'a [FieldExpiration]>,
}

impl<'a> FieldExpirationSlice<'a> {
    const EMPTY: Self = Self {
        ptr: ptr::null(),
        len: 0,
        _marker: PhantomData,
    };

    fn from_fields(fields: &'a FieldExpirations) -> Self {
        Self {
            ptr: fields.as_ptr(),
            len: fields.len(),
            _marker: PhantomData,
        }
    }
}

/// Borrow the per-field expiration list stored for `doc_id`.
///
/// Returns a [`FieldExpirationSlice`] borrowing storage owned by the table.
/// On miss, both `ptr` and `len` are zero. The returned pointer is invalidated
/// by any later change to this table and must
/// not be freed by the caller.
///
/// # Safety
///  - `table` must point to a valid, initialized [`TimeToLiveTable`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn TimeToLiveTable_GetFieldExpirations<'a>(
    table: *const TimeToLiveTable,
    doc_id: DocId,
) -> FieldExpirationSlice<'a> {
    debug_assert!(!table.is_null(), "table cannot be NULL");
    // SAFETY: caller guarantees pointer validity.
    let inner = unsafe { &*table };
    match inner.field_expirations(doc_id) {
        Some(s) => FieldExpirationSlice::from_fields(s),
        None => FieldExpirationSlice::EMPTY,
    }
}

/// Borrow the entries of an owned [`FieldExpirations`] value without taking
/// ownership.
///
/// Returns an empty slice for a null pointer. The returned pointer is
/// invalidated by any later mutation/drop of `fields` and must not be freed by
/// the caller.
///
/// # Safety
///  - `fields`, when non-null, must point to a valid [`FieldExpirations`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn FieldExpirations_AsSlice<'a>(
    fields: *const FieldExpirations,
) -> FieldExpirationSlice<'a> {
    if fields.is_null() {
        return FieldExpirationSlice::EMPTY;
    }
    // SAFETY: caller guarantees pointer validity.
    FieldExpirationSlice::from_fields(unsafe { &*fields })
}

/// Construct an empty [`FieldExpirations`].
///
/// No heap allocation is performed until the first insertion.
#[unsafe(no_mangle)]
pub const extern "C" fn FieldExpirations_Empty() -> FieldExpirations {
    FieldExpirations::new()
}

/// Append `fe` to the end of `*v` without searching for the insertion
/// point.
///
/// Use when the caller already knows that `fe.index` is strictly greater
/// than every index currently in `*v` — typically when building the
/// list from an already-sorted source iterator.
///
/// # Safety
///  - `v` must be a non-null pointer to an initialized [`FieldExpirations`].
///  - `fe.index` must be strictly greater than the `index` of every entry
///    already present in `*v`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn FieldExpirations_Push(v: *mut FieldExpirations, fe: FieldExpiration) {
    debug_assert!(!v.is_null(), "v cannot be NULL");
    // SAFETY: caller upholds the contract above.
    let v = unsafe { &mut *v };
    // SAFETY: caller guarantees `fe.index` is strictly greater than every
    // index already present in `*v`, satisfying `push_unchecked`'s contract.
    unsafe {
        v.push_unchecked(fe);
    }
}

/// Number of [`FieldExpiration`] entries currently stored in `*v`.
///
/// # Safety
///  - `v` must be non-null.
///  - `*v` must be either an initialized [`FieldExpirations`] (returned by a
///    constructor in this module).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn FieldExpirations_Len(v: *const FieldExpirations) -> usize {
    debug_assert!(!v.is_null(), "v cannot be NULL");

    // SAFETY: not uninitialized, so `*v` is a properly constructed
    // `FieldExpirations` per the caller's contract.
    let v = unsafe { &*v };
    v.len()
}

/// Drop the [`FieldExpirations`] at `*v` and leave it in an empty,
/// reusable state.
///
/// Use on the abandon path — when a `FieldExpirations` is built but
/// never handed to a table. Two such paths exist on the
/// C side today:
/// - `Document_Free` (`src/document_basic.c`) releasing a discarded
///   document.
/// - `DocTable_UpdateExpiration` (`src/doc_table.c`) discarding an
///   empty list rather than registering it.
///
/// After this call `*v` is logically the same as a fresh
/// [`FieldExpirations_Empty`] result and is safe to reuse or to drop
/// again.
///
/// # Safety
///  - `v` must be non-null.
///  - `*v` must be either an initialized [`FieldExpirations`] (returned by a
///    constructor in this module).
///  - No other reference to `*v` may exist for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn FieldExpirations_Free(v: *mut FieldExpirations) {
    debug_assert!(!v.is_null(), "v cannot be NULL");

    // SAFETY: the caller guarantees exclusive access.
    let v = unsafe { &mut *v };
    // `mem::take` replaces `*v` with `FieldExpirations::default()` (an
    // empty wrapper that doesn't allocate) and drops the old value,
    // releasing its `ThinVec` heap allocation.
    let _ = std::mem::take(v);
}

/// Return empty FieldExpirationSlice
#[unsafe(no_mangle)]
pub const extern "C" fn FieldExpirationsSlice_Empty() -> FieldExpirationSlice<'static> {
    FieldExpirationSlice::EMPTY
}

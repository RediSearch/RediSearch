/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

mod table_record;

pub use table_record::{
    NewRecord, OwnedByteOffsets, RecordEdit, RecordFlags, RecordHeader, RecordView, free_record,
    set_byte_offsets,
};

use redis_module::RedisString;
use sorting_vector::RSSortingVector;
use std::{
    marker::PhantomData,
    mem::offset_of,
    ptr::NonNull,
    sync::atomic::{AtomicU16, Ordering, fence},
};

/// A read-only view of a metadata record pinned by its caller's lock.
#[derive(Clone, Copy, Debug)]
pub struct DocumentMetadata<'record> {
    /// A full record or a lean record ending before the payload pointer.
    pointer: *const ffi::RSDocumentMetadata,
    /// Keeps projected borrows within the caller's read scope.
    lifetime: PhantomData<&'record ()>,
}

impl<'record> DocumentMetadata<'record> {
    /// Borrow a [`DocumentMetadata`] from a raw pointer.
    ///
    /// # Safety
    ///
    /// 1. `ptr` must be non-null, aligned and [valid] for reads of the initialized
    ///    metadata prefix through `sortVector`. The key must be a live SDS.
    /// 2. The record, key, sorting vector and document type must stay [valid] for
    ///    `'record`; the key, vector and type fields must not change in that scope.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn from_ptr(ptr: *const ffi::RSDocumentMetadata) -> Self {
        debug_assert!(!ptr.is_null(), "DocumentMetadata ptr must be non-null");
        debug_assert!(ptr.is_aligned(), "DocumentMetadata ptr must be aligned");

        Self {
            pointer: ptr,
            lifetime: PhantomData,
        }
    }

    /// Copy the document's binary key into a [`RedisString`].
    pub fn key_name(&self, ctx: Option<NonNull<redis_module::RedisModuleCtx>>) -> RedisString {
        // SAFETY: (1, 2) The caller pins the initialized key field even on a lean record.
        let key_field = unsafe { &raw const (*self.pointer).keyPtr };
        // SAFETY: (1, 2) The key field is aligned, initialized and read-only for the borrow.
        let key = unsafe { key_field.read() };
        // SAFETY: (1, 2) The caller pins the live SDS throughout the call.
        let key_name_len = unsafe { ffi::sdslen_rust(key) };

        // SAFETY: (1, 2) The caller pins the initialized SDS bytes for the copy.
        unsafe { RedisString::from_raw_parts(ctx.map(|c| c.cast()), key, key_name_len) }
    }

    /// The document's source format.
    pub fn type_(&self) -> document::DocumentType {
        // SAFETY: (1, 2) The type bitfield is initialized and stable under the caller's lock.
        unsafe { ffi::RSDocumentMetadata::type__raw(self.pointer) }
    }

    /// The vector of cached sort values, including the empty vector if none were indexed.
    pub const fn sorting_vector(&self) -> &'record RSSortingVector {
        // SAFETY: (1, 2) The initialized vector is in the common prefix.
        let field = unsafe { &raw const (*self.pointer).sortVector };
        // SAFETY: (1, 2) The caller pins the vector for `'record`; the adapter
        // checks the layout shared by the C field and the Rust wrapper.
        unsafe { field.cast::<RSSortingVector>().as_ref() }.expect("inline sorting vector")
    }
}

/// Reference counted handle to a [`ffi::RSDocumentMetadata`].
///
/// Owns one strong reference: cloning bumps the refcount, dropping returns it
/// (calling `DMD_Free` if the count reaches zero). A strong reference pins the
/// allocation, but the spec lock is needed to borrow editable fields.
#[derive(Debug)]
#[repr(transparent)]
pub struct OwnedDocumentMetadata(
    /// Lean or full allocation pinned by this handle's strong reference.
    NonNull<ffi::RSDocumentMetadata>,
);

impl OwnedDocumentMetadata {
    /// Create a new ref-counted `OwnedDocumentMetadata` from a raw FFI pointer.
    ///
    /// # Safety
    ///
    /// 1. `ptr` must be aligned and [valid] for the initialized lean or full record,
    ///    with the document ID immutable and the refcount accessed only atomically.
    /// 2. The caller transfers one strong reference to a record that `DMD_Free`
    ///    can release. The refcount must keep the record [valid] until its last release.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn from_raw(ptr: NonNull<ffi::RSDocumentMetadata>) -> Self {
        debug_assert!(ptr.is_aligned());

        Self(ptr)
    }

    /// The immutable internal ID, readable without the spec lock.
    pub fn id(&self) -> u64 {
        // SAFETY: (1, 2) The strong reference pins the immutable ID in the initialized prefix.
        let id = unsafe { &raw const (*self.0.as_ptr()).id };
        // SAFETY: (1, 2) The live field is initialized and aligned, and no writer can change it.
        unsafe { id.read() }
    }

    #[inline]
    const fn refcount_ptr(&self) -> *mut u16 {
        // Safety: The caller promised - on construction of this type - that this pointer is valid, and alias rules for immutable access are obeyed.
        // Furthermore, we maintain the refcount ourselves giving us extra confidence that this pointer is safe to access.

        unsafe {
            self.0
                .byte_add(offset_of!(ffi::RSDocumentMetadata, ref_count))
                .cast::<u16>()
                .as_ptr()
        }
    }
}

impl Clone for OwnedDocumentMetadata {
    fn clone(&self) -> Self {
        // Safety: The caller promised - on construction of this type - that this pointer is valid, and alias rules for immutable access are obeyed.
        // Furthermore, we maintain the refcount ourselves giving us extra confidence that this pointer is safe to access.
        let refcount = unsafe { AtomicU16::from_ptr(self.refcount_ptr()) };

        let old = refcount.fetch_add(1, Ordering::Relaxed);
        assert!(old < u16::MAX, "overflow of dmd ref_count");

        Self(self.0)
    }
}

impl Drop for OwnedDocumentMetadata {
    fn drop(&mut self) {
        // Safety: The caller promised - on construction of this type - that this pointer is valid, and alias rules for immutable access are obeyed.
        // Furthermore, we maintain the refcount ourselves giving us extra confidence that this pointer is safe to access.
        let refcount = unsafe { AtomicU16::from_ptr(self.refcount_ptr()) };

        // Match DMD_Return's ordering for the metadata writer's uniqueness check and final free.
        if refcount.fetch_sub(1, Ordering::Release) == 1 {
            fence(Ordering::Acquire);
            // Safety: The caller of `from_raw` promised the pointer is valid.
            unsafe {
                ffi::DMD_Free(self.0.as_ptr());
            }
        }
    }
}

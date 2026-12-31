/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use redis_module::RedisString;
use std::{
    cell::UnsafeCell,
    fmt::{self, Debug},
    mem::{MaybeUninit, offset_of},
    ops::Deref,
    ptr::NonNull,
    sync::atomic::{AtomicU16, Ordering, fence},
};

/// A safe view over a borrowed [`ffi::RSDocumentMetadata`].
///
/// Always accessed through a reference (`&DocumentMetadata`); the lifetime of
/// that reference tracks the validity of the underlying C struct. Holds no
/// refcount of its own — see [`OwnedDocumentMetadata`] for the refcounted
/// handle that owns a strong reference.
///
/// The view covers the C struct only up to the optional payload pointer, which
/// a lean allocation (`DocTable_Put` without a payload) does not have. Every
/// field a reader may see changing while it holds the reference, such as the
/// atomic reference count and the flags, sits behind an [`UnsafeCell`], so a
/// shared borrow never asserts that those bytes are frozen.
#[repr(C)]
pub struct DocumentMetadata {
    /// Logical document ID.
    id: u64,
    /// SDS owned by the C allocation. Renames replace it under the GIL and the
    /// spec write lock.
    key: *mut std::ffi::c_char,
    /// The scalars from `score` through `expirationTimeNs`, including the
    /// atomic reference count and the flags. Only the document type is read,
    /// through C.
    scalars: UnsafeCell<[MaybeUninit<u8>; SCALARS_LEN]>,
    /// Sortable fields borrowed by the loader and the tie breaker.
    pub sort_vector: ffi::RSSortingVector,
    /// `byteOffsets` and `nextInChain`, which the document table rewrites.
    links: UnsafeCell<[MaybeUninit<u8>; LINKS_LEN]>,
}

/// Bytes from `score` up to `sortVector` in the C struct.
const SCALARS_LEN: usize =
    offset_of!(ffi::RSDocumentMetadata, sortVector) - offset_of!(ffi::RSDocumentMetadata, score);
/// Bytes from `byteOffsets` up to the optional `payload` in the C struct.
const LINKS_LEN: usize =
    offset_of!(ffi::RSDocumentMetadata, payload) - offset_of!(ffi::RSDocumentMetadata, byteOffsets);

const _: () = {
    assert!(offset_of!(DocumentMetadata, id) == offset_of!(ffi::RSDocumentMetadata, id));
    assert!(offset_of!(DocumentMetadata, key) == offset_of!(ffi::RSDocumentMetadata, keyPtr));
    assert!(offset_of!(DocumentMetadata, scalars) == offset_of!(ffi::RSDocumentMetadata, score));
    assert!(
        offset_of!(DocumentMetadata, sort_vector)
            == offset_of!(ffi::RSDocumentMetadata, sortVector)
    );
    assert!(
        offset_of!(DocumentMetadata, links) == offset_of!(ffi::RSDocumentMetadata, byteOffsets)
    );
    assert!(size_of::<DocumentMetadata>() == offset_of!(ffi::RSDocumentMetadata, payload));
    assert!(align_of::<DocumentMetadata>() == align_of::<ffi::RSDocumentMetadata>());
};

impl DocumentMetadata {
    /// Borrow a [`DocumentMetadata`] from a raw pointer.
    ///
    /// # Safety
    ///
    /// 1. `ptr` must be a [valid], non-null, properly aligned pointer to
    ///    a lean or full [`ffi::RSDocumentMetadata`] that is initialized (including
    ///    its subfields — `keyPtr` is a valid SDS, `sortVector` is initialized).
    /// 2. The pointee must remain [valid] for the entire lifetime `'a`, and its
    ///    ID, key pointer and sort vector must not change during it. Holding the
    ///    spec lock or the GIL excludes key renames and frees.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn from_ptr<'a>(ptr: *const ffi::RSDocumentMetadata) -> &'a Self {
        debug_assert!(!ptr.is_null(), "DocumentMetadata ptr must be non-null");
        debug_assert!(ptr.is_aligned(), "DocumentMetadata ptr must be aligned");

        // SAFETY: (1) supplies an initialized allocation that covers the view,
        // whose offsets and size are checked against the C struct above. (2)
        // keeps the fields outside an `UnsafeCell` unchanged for `'a`.
        unsafe { &*ptr.cast::<DocumentMetadata>() }
    }

    /// The immutable source type held in the C bitfield.
    pub fn type_(&self) -> document::DocumentType {
        // SAFETY: `self` points to a live allocation covering the C struct up to
        // `payload` (see `from_ptr`), and the accessor reads only the type
        // bitfield inside it.
        unsafe { ffi::DMD_GetType(std::ptr::from_ref(self).cast()) }
    }

    /// Build a [`RedisString`] referencing the document's key (an SDS owned by C).
    pub fn key_name(&self, ctx: Option<NonNull<redis_module::RedisModuleCtx>>) -> RedisString {
        // SAFETY: caller of `from_ptr` promised `keyPtr` is a valid SDS.
        let key_name_len = unsafe { ffi::sdslen_rust(self.key) };

        // SAFETY: caller of `from_ptr` promised `keyPtr` is a valid SDS that
        // outlives this `DocumentMetadata` borrow.
        unsafe { RedisString::from_raw_parts(ctx.map(|c| c.cast()), self.key, key_name_len) }
    }
}

impl Debug for DocumentMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DocumentMetadata")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// Reference counted handle to a [`ffi::RSDocumentMetadata`].
///
/// Owns one strong reference: cloning bumps the refcount, dropping returns it
/// (calling `DMD_Free` if the count reaches zero). Borrow access goes through
/// the [`Deref`] target [`DocumentMetadata`].
#[derive(Debug)]
#[repr(transparent)]
pub struct OwnedDocumentMetadata(
    /// Raw pointer to an [`ffi::RSDocumentMetadata`].
    ///
    /// # Safety
    ///
    /// The caller needs to promise - when constructing this type - that the pointer
    /// is a [valid] pointer to a [`ffi::RSDocumentMetadata`] that **stays** valid for the
    /// entire lifetime of this struct.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    NonNull<ffi::RSDocumentMetadata>,
);

impl OwnedDocumentMetadata {
    /// Create a new ref-counted `OwnedDocumentMetadata` from a raw FFI pointer.
    ///
    /// # Safety
    ///
    /// `ptr` must be a [valid] pointer to an [`ffi::RSDocumentMetadata`] and must
    /// **stay** valid for the entire lifetime of the returned [`OwnedDocumentMetadata`].
    /// Ownership of one refcount must be transferred to this wrapper — i.e.
    /// the caller must have already incremented the refcount on its behalf.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn from_raw(ptr: NonNull<ffi::RSDocumentMetadata>) -> Self {
        debug_assert!(ptr.is_aligned());

        Self(ptr)
    }

    /// Give up the handle without releasing its reference, returning the raw pointer.
    ///
    /// The caller becomes responsible for the reference the handle owned.
    pub const fn into_raw(self) -> NonNull<ffi::RSDocumentMetadata> {
        let ptr = self.0;
        std::mem::forget(self);
        ptr
    }

    /// Take a reference without first manufacturing an owning handle.
    ///
    /// # Safety
    ///
    /// 1. `ptr` must point to live, initialized metadata with a positive reference
    ///    count, protected by the index lock or another owner for this call.
    unsafe fn retain(ptr: NonNull<ffi::RSDocumentMetadata>) -> Self {
        // SAFETY: (1) makes `ptr` point to a live allocation, which covers the
        // count even when it is a lean one without the trailing payload pointer.
        // No reference to the struct is created.
        let count_ptr = unsafe { &raw mut (*ptr.as_ptr()).ref_count };
        // SAFETY: the count is aligned for `AtomicU16`, stays alive for this
        // call by (1), and every other access to it is atomic.
        let count = unsafe { AtomicU16::from_ptr(count_ptr) };
        count
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .expect("overflow of dmd ref_count");
        Self(ptr)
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

impl Deref for OwnedDocumentMetadata {
    type Target = DocumentMetadata;

    fn deref(&self) -> &Self::Target {
        // SAFETY: The caller of `from_raw` promised the pointer is a valid,
        // properly initialized `RSDocumentMetadata` that outlives `self`.
        // Borrow lifetime is tied to `&self`, which keeps the refcount alive.
        unsafe { DocumentMetadata::from_ptr(self.0.as_ptr()) }
    }
}

impl Clone for OwnedDocumentMetadata {
    fn clone(&self) -> Self {
        // SAFETY: our reference keeps the count positive through the call.
        unsafe { Self::retain(self.0) }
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

/// Tag bits of a [`RowDocumentMetadata`] word. Metadata is 8-byte aligned, so the two low bits of
/// a pointer are free.
const TAG_MASK: usize = 0b11;
/// The whole word of a row that is only a doc id: its metadata has not been fetched.
const TAG_ID_ONLY: usize = 0b01;
/// Tag of a pointer that is valid while the spec lock that produced it is held.
const TAG_UNOWNED: usize = 0b10;

/// What a [`RowDocumentMetadata`] holds, as a view over its tagged word.
#[derive(Debug)]
pub enum RowDmdState<'a> {
    /// No metadata: coordinator rows, tombstones and cleared rows.
    None,
    /// A doc id whose metadata has not been fetched yet. Its metadata must not be read.
    IdOnly,
    /// Metadata valid only while the spec read lock that produced the row is held. Never
    /// released.
    Unowned(&'a DocumentMetadata),
    /// Metadata the row holds one reference to; released on clear and drop.
    Owned(&'a DocumentMetadata),
}

/// The metadata of a search result row, in one pointer-sized tagged word shared with C.
///
/// | word | state |
/// |---|---|
/// | `0` | none |
/// | `1` | ID-only |
/// | `ptr \| 2` | unowned |
/// | `ptr` | owned |
///
/// The query root stores RAM metadata unowned: it borrows it from the document table under the
/// spec read lock and takes no reference. A row that has to outlive that lock is admitted first
/// ([`Self::admit`]), which takes the one reference an owned word keeps. An ID-only word names a
/// row whose metadata the root has not fetched; nothing in this crate fetches it. Dropping or
/// clearing releases an owned reference and does nothing for the other states.
///
/// This is a tagged word rather than a Rust enum because C reads and writes it inline: the field
/// sits in the `#[repr(C)]` `SearchResult`, and the accessors in `search_result.h` decode it on
/// every row without a call into Rust. An enum with a pointer payload has no layout C can rely on.
/// [`RowDmdState`] is the typed view for Rust code.
#[derive(Debug)]
#[repr(transparent)]
pub struct RowDocumentMetadata(*mut ffi::RSDocumentMetadata);

fn debug_assert_tag_bits_free(ptr: NonNull<ffi::RSDocumentMetadata>) {
    debug_assert!(ptr.is_aligned());
    debug_assert_eq!(ptr.addr().get() & TAG_MASK, 0);
}

impl RowDocumentMetadata {
    /// A row with no metadata.
    pub const fn none() -> Self {
        Self(std::ptr::null_mut())
    }

    /// A pointer in the word, without its tag.
    fn ptr(&self) -> Option<NonNull<ffi::RSDocumentMetadata>> {
        NonNull::new(self.0.map_addr(|addr| addr & !TAG_MASK))
    }

    /// The state of this word.
    ///
    /// # Safety
    ///
    /// 1. If the word is unowned, the spec lock under which it was produced (see
    ///    [`Self::set_unowned`]) must still be held for as long as the returned borrow is used. An
    ///    unowned or ID-only row must never cross a release of that lock: it is admitted or
    ///    cleared first.
    /// 2. Reading the key of the returned metadata, owned or not, needs the spec lock or the GIL:
    ///    a reference keeps the allocation alive but not `keyPtr`, which a RENAME replaces under
    ///    both.
    pub unsafe fn state(&self) -> RowDmdState<'_> {
        match self.0.addr() & TAG_MASK {
            0 => match self.ptr() {
                None => RowDmdState::None,
                Some(ptr) => {
                    // SAFETY: an owned word holds a reference to metadata that stays valid until
                    // this word releases it, and the returned borrow cannot outlive `&self`. The
                    // reference keeps the allocation alive, not the key: `DocTable_SetKeyById`
                    // frees and replaces `keyPtr` in place under the GIL and the spec write
                    // lock. The caller's contract (1) therefore also covers owned rows for any
                    // read of the key: it must hold the spec lock or the GIL.
                    RowDmdState::Owned(unsafe { DocumentMetadata::from_ptr(ptr.as_ptr()) })
                }
            },
            TAG_ID_ONLY => RowDmdState::IdOnly,
            TAG_UNOWNED => {
                let ptr = self.ptr().expect("an unowned word always holds a pointer");
                // SAFETY: `set_unowned`'s caller promised the pointer stays valid while the spec
                // lock is held, which covers every read of an unowned row.
                RowDmdState::Unowned(unsafe { DocumentMetadata::from_ptr(ptr.as_ptr()) })
            }
            _ => unreachable!("tag bits 0b11 are never written"),
        }
    }

    /// Release what the word holds (a reference, if owned) and leave it empty.
    pub fn clear(&mut self) {
        let old = std::mem::take(&mut self.0);
        if old.addr() & TAG_MASK == 0
            && let Some(ptr) = NonNull::new(old)
        {
            // SAFETY: an owned word holds the reference this takes over.
            drop(unsafe { OwnedDocumentMetadata::from_raw(ptr) });
        }
    }

    /// Store `owned`, releasing what the word held before.
    pub fn set_owned(&mut self, owned: Option<OwnedDocumentMetadata>) {
        self.clear();
        if let Some(owned) = owned {
            let ptr = owned.into_raw();
            debug_assert_tag_bits_free(ptr);
            self.0 = ptr.as_ptr();
        }
    }

    /// Store a pointer that is not owned, releasing what the word held before.
    ///
    /// # Safety
    ///
    /// 1. `ptr` must be a [valid] pointer to an [`ffi::RSDocumentMetadata`], 8-byte aligned.
    /// 2. The pointee must stay valid, with the guarantees of [`DocumentMetadata::from_ptr`], for
    ///    as long as this word is unowned. That is as long as the spec lock held by the caller
    ///    stays held, so the word must be admitted or cleared before the lock is released.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn set_unowned(&mut self, ptr: NonNull<ffi::RSDocumentMetadata>) {
        debug_assert_tag_bits_free(ptr);
        self.clear();
        self.0 = ptr.as_ptr().map_addr(|addr| addr | TAG_UNOWNED);
    }

    /// Mark the row as a doc id whose metadata has not been fetched, releasing what the word held
    /// before.
    pub fn set_id_only(&mut self) {
        self.clear();
        self.0 = std::ptr::without_provenance_mut(TAG_ID_ONLY);
    }

    /// Take a reference to unowned metadata, turning the word into an owned one. Does nothing for
    /// the other states, so it is idempotent.
    ///
    /// # Safety
    ///
    /// 1. If the word is unowned, the spec lock under which it was produced (see
    ///    [`Self::set_unowned`]) must still be held. An unowned or ID-only row must never cross a
    ///    release of that lock without being admitted or cleared first.
    pub unsafe fn admit(&mut self) {
        if self.0.addr() & TAG_MASK == TAG_UNOWNED {
            let ptr = self.ptr().expect("an unowned word always holds a pointer");
            // SAFETY: `set_unowned` (2) keeps the pointee alive with a positive count until the
            // word is admitted or cleared, and the caller guarantees (1) that the producing lock
            // is still held.
            self.0 = unsafe { OwnedDocumentMetadata::retain(ptr) }
                .into_raw()
                .as_ptr();
        }
    }
}

impl Drop for RowDocumentMetadata {
    fn drop(&mut self) {
        self.clear();
    }
}

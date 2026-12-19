/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Intrusive metadata access without forming references over a lean allocation.

use std::{
    ffi::c_char,
    mem::{self, ManuallyDrop},
    ptr::{self, NonNull},
    slice,
    sync::atomic::{AtomicI64, Ordering},
};

use byte_offsets_ffi::{LoadByteOffsets, RSByteOffsets, RSByteOffsets_Free};
use document::DocumentType;
use ffi::{__BindgenBitfieldUnit, RSDocumentMetadata, RSPayload};
use redis_module::raw;
use rqe_core::DocId;
use sorting_vector::RSSortingVector;

use crate::OwnedDocumentMetadata;

bitflags::bitflags! {
    /// Metadata flags, including those persisted in legacy document records.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct RecordFlags: u8 {
        /// The record has been unlinked or was persisted as deleted.
        const DELETED = 1;
        /// The record owns a payload.
        const HAS_PAYLOAD = 2;
        /// A sort vector was assigned to the record.
        const HAS_SORT_VECTOR = 4;
        /// An offsets vector was assigned to the record.
        const HAS_OFFSETS = 8;
        /// The record has storage for an optional payload pointer.
        const PAYLOAD_SLOT = 64;
    }
}

/// Data needed to allocate and initialize one record.
pub struct NewRecord<'input> {
    /// Assigned ID, unique within the table.
    pub id: DocId,
    /// Binary key to copy into the record.
    pub key: &'input [u8],
    /// Document score.
    pub score: f32,
    /// Document metadata flags.
    pub flags: RecordFlags,
    /// Payload to copy, including a present but empty legacy payload.
    pub payload: Option<&'input [u8]>,
    /// Source document type.
    pub document_type: DocumentType,
    /// Largest frequency of a term in the document.
    pub max_term_frequency: u32,
    /// Number of tokens in the document.
    pub doc_len: u32,
    /// Sort values owned by this record.
    pub sorting_vector: RSSortingVector,
    /// Term offsets owned by this record.
    pub byte_offsets: Option<OwnedByteOffsets>,
}

/// Term offsets allocated by [`LoadByteOffsets`], so that [`RSByteOffsets_Free`] can release
/// them from the record.
pub struct OwnedByteOffsets(NonNull<RSByteOffsets>);

impl OwnedByteOffsets {
    /// Decodes serialized offsets, or returns `None` if they are truncated.
    pub fn load(bytes: &[u8]) -> Option<Self> {
        // SAFETY: (1) `bytes` is a live initialized slice, so its length is at most `isize::MAX`.
        let offsets = unsafe { LoadByteOffsets(bytes.as_ptr().cast(), bytes.len()) };
        NonNull::new(offsets).map(Self)
    }

    /// Transfers ownership of the offsets to the caller.
    fn into_raw(self) -> *mut RSByteOffsets {
        ManuallyDrop::new(self).0.as_ptr()
    }
}

impl Drop for OwnedByteOffsets {
    fn drop(&mut self) {
        // SAFETY: (1) The handle uniquely owns offsets allocated by `LoadByteOffsets`.
        unsafe { RSByteOffsets_Free(self.0.as_ptr()) };
    }
}

/// In-record fields inspected during chain traversal without following key or value pointers.
pub struct RecordHeader {
    /// The record's ID.
    pub id: DocId,
    /// Cluster hash slot of the key.
    pub slot: u16,
    /// Document metadata flags.
    pub flags: RecordFlags,
    /// Next record in the same bucket, if any.
    pub next: Option<NonNull<RSDocumentMetadata>>,
}

/// Fields and allocation sizes used by record mutations.
pub struct RecordView {
    /// In-record membership data.
    pub header: RecordHeader,
    /// Allocated size of the key, excluding the record itself.
    pub key_bytes: usize,
    /// Payload length when present, excluding its header and terminator.
    pub payload_len: Option<usize>,
    /// Bytes counted separately as sort values.
    pub sortables_bytes: usize,
}

/// Changes that require exclusive access to the record's mutable fields.
pub enum RecordEdit<'input> {
    /// Copy a replacement binary key and update its cached slot.
    Rename(&'input [u8]),
    /// Copy a payload or clear the currently stored value.
    Payload(Option<&'input [u8]>),
    /// Install a vector owned by the record.
    SortValues(RSSortingVector),
    /// Mark an unlinked record as deleted.
    Delete,
}

// These fields are all in the initialized prefix except `payload`, which is
// accessible only with PAYLOAD_SLOT. Using raw field projections avoids forming
// a reference to the entire allocation or to unrelated atomic fields.
macro_rules! field {
    ($p:ident, $field:ident) => {
        &raw mut (*$p).$field
    };
}

const _: () = assert!(
    size_of::<RSSortingVector>() == size_of::<ffi::RSSortingVector>()
        && align_of::<RSSortingVector>() == align_of::<ffi::RSSortingVector>()
);

/// Storage for the C record's prefix, with the full record's alignment.
#[repr(C)]
struct LeanRecord {
    _alignment: [RSDocumentMetadata; 0],
    _prefix: [u8; mem::offset_of!(RSDocumentMetadata, payload)],
}

// The Redis global allocator passes these normally aligned allocations straight
// through to Redis, so the C destructor can release them with rm_free.
const _: () = assert!(
    size_of::<LeanRecord>() == mem::offset_of!(RSDocumentMetadata, payload)
        && align_of::<RSDocumentMetadata>() <= 16
        && align_of::<RSPayload>() <= 16
);

/// Packs the record's bitfields: 24 bits of `maxTermFreq`, then 8 of `flags`, 24 of `docLen`
/// and 8 of `type`, from the least significant bit. Bindgen's `new_bitfield_1` builds the
/// same unit one bit at a time, which made inserts markedly slower; a test checks both agree.
fn pack_bitfields(
    max_term_frequency: u32,
    flags: RecordFlags,
    doc_len: u32,
    document_type: DocumentType,
) -> __BindgenBitfieldUnit<[u8; 8]> {
    const BITS_24: u64 = (1 << 24) - 1;
    let bits = (u64::from(max_term_frequency) & BITS_24)
        | u64::from(flags.bits()) << 24
        | (u64::from(doc_len) & BITS_24) << 32
        | (document_type as u64 & 0xFF) << 56;
    __BindgenBitfieldUnit::new(bits.to_le_bytes())
}

/// Copies a binary key into a new SDS and caches Redis's slot for those same bytes.
fn new_key(key: &[u8]) -> (*mut c_char, u16) {
    // SAFETY: The module API entry point is published before any indexed writes.
    let key_slot =
        unsafe { raw::RedisModule_ClusterKeySlotC }.expect("Redis cluster slot API is installed");
    // SAFETY: The slice is readable for its length and SDS copies the bytes.
    let sds = unsafe { ffi::sdsnewlen(key.as_ptr().cast(), key.len()) };
    assert!(!sds.is_null(), "SDS allocator returned no storage");
    // SAFETY: The key slice stays readable for the duration of the call.
    let slot = unsafe { key_slot(key.as_ptr().cast(), key.len()) };
    (sds, slot as u16)
}

/// Creates an owned, terminated payload using the allocator of the C destructor.
fn new_payload(payload: &[u8]) -> *mut RSPayload {
    let mut data = Vec::with_capacity(payload.len() + 1);
    data.extend_from_slice(payload);
    data.push(0);
    Box::into_raw(Box::new(RSPayload {
        data: Box::into_raw(data.into_boxed_slice()).cast(),
        len: payload.len(),
    }))
}

/// Attaches term byte offsets to a record and marks it as having them.
///
/// Any previous offsets are not released; indexing attaches them once per record.
///
/// # Safety
/// 1. `pointer` is [valid] for an initialized lean or full record, and the caller has
///    exclusive access to its offsets and flags.
/// 2. `offsets` is null or owned by the caller, which transfers it to the record.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
pub unsafe fn set_byte_offsets(
    pointer: NonNull<RSDocumentMetadata>,
    offsets: *mut ffi::RSByteOffsets,
) {
    let p = pointer.as_ptr();
    // SAFETY: (1) The offsets field is in the initialized prefix and exclusively accessible.
    let field = unsafe { field!(p, byteOffsets) };
    // SAFETY: (1, 2) The aligned field admits an exclusive write of the transferred offsets.
    unsafe { field.write(offsets) };
    // SAFETY: (1) The bitfield is in the initialized prefix and exclusively accessible.
    let flags = unsafe { RSDocumentMetadata::flags_raw(p) } as u8;
    let flags = RecordFlags::from_bits_retain(flags) | RecordFlags::HAS_OFFSETS;
    // SAFETY: (1) No other access to the flags overlaps this exclusive write.
    unsafe { RSDocumentMetadata::set_flags_raw(p, flags.bits().into()) };
}

/// Releases a record and everything it owns: its key, payload, sort values and offsets.
///
/// Records come from [`OwnedDocumentMetadata`]'s constructor or from the disk reader,
/// which allocates a full record with the Redis allocator. Either way every allocation
/// is released through the Redis allocator, which also serves Rust's global allocator.
///
/// # Safety
/// 1. `pointer` is [valid] for an initialized lean or full record whose last strong
///    reference the caller released, so nothing else can reach it.
/// 2. Its key is null or a live SDS, a set `HAS_PAYLOAD` flag means a payload
///    allocated with its terminated data, and its offsets are null or owned by it.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
pub unsafe fn free_record(pointer: NonNull<RSDocumentMetadata>) {
    // SAFETY: The module API entry point is published before any record exists.
    let free = unsafe { raw::RedisModule_Free }.expect("Redis allocator is installed");
    let p = pointer.as_ptr();
    // SAFETY: (1) The bitfield is in the initialized prefix of the unreachable record.
    let flags = RecordFlags::from_bits_retain(unsafe { RSDocumentMetadata::flags_raw(p) } as u8);
    if flags.contains(RecordFlags::HAS_PAYLOAD) {
        // SAFETY: (1, 2) HAS_PAYLOAD guarantees a full record, which has this field.
        let field = unsafe { field!(p, payload) };
        // SAFETY: (1, 2) The full record's payload pointer is initialized.
        let payload = unsafe { field.read() };
        // SAFETY: (2) The record owns its payload and nothing else references it.
        let data = unsafe { (*payload).data };
        // SAFETY: (2) The data came from the Redis allocator and is freed once.
        unsafe { free(data.cast()) };
        // SAFETY: (2) The payload came from the Redis allocator and is freed once.
        unsafe { free(payload.cast()) };
    }
    // SAFETY: (1) The vector is in the record's initialized prefix.
    let vector = unsafe { field!(p, sortVector) }.cast::<RSSortingVector>();
    // SAFETY: (1) The vector is initialized and owned by this record.
    unsafe { ptr::drop_in_place(vector) };
    // SAFETY: (1) The offsets pointer is in the initialized prefix.
    let offsets = unsafe { field!(p, byteOffsets) };
    // SAFETY: (1) As above; the pointer is initialized.
    let offsets = unsafe { offsets.read() };
    if !offsets.is_null() {
        // SAFETY: (2) The record owns these offsets and releases them once.
        unsafe { RSByteOffsets_Free(offsets.cast()) };
    }
    // SAFETY: (1) The key pointer is in the initialized prefix.
    let key = unsafe { field!(p, keyPtr) };
    // SAFETY: (1) As above; the pointer is initialized.
    let key = unsafe { key.read() };
    // SAFETY: (2) The record owns its key; `sdsfree` accepts a null key.
    unsafe { ffi::sdsfree(key) };
    // SAFETY: (1) The record's allocation is unreachable and released once.
    unsafe { free(p.cast()) };
}

/// Transfers a sort vector's ownership into the bindgen ABI representation.
fn into_c_vector(vector: RSSortingVector) -> ffi::RSSortingVector {
    let vector = ManuallyDrop::new(vector);
    // SAFETY: The two transparent vector representations have the same initialized layout.
    unsafe {
        ptr::from_ref(&*vector)
            .cast::<ffi::RSSortingVector>()
            .read()
    }
}

/// Record operations used by the document table. A strong reference pins a record:
/// it stays valid until its last reference is released, and releasing it frees only
/// that record, never its bucket successor. The table synchronizes link and field access.
impl OwnedDocumentMetadata {
    /// Size of a record with a payload slot.
    pub const FULL_RECORD_BYTES: usize = size_of::<RSDocumentMetadata>();
    /// Size of a record without a payload slot.
    pub const LEAN_RECORD_BYTES: usize = mem::offset_of!(RSDocumentMetadata, payload);
    /// Size of the allocation holding a payload's pointer and length.
    pub const PAYLOAD_HEADER_BYTES: usize = size_of::<RSPayload>();

    /// Allocates a record with no successor and one strong reference. A payload sets
    /// `HAS_PAYLOAD` and `PAYLOAD_SLOT`; its absence clears `HAS_PAYLOAD`.
    pub fn new(record: NewRecord<'_>) -> Self {
        let mut flags = record.flags;
        flags.set(RecordFlags::HAS_PAYLOAD, record.payload.is_some());
        if record.payload.is_some() {
            flags.insert(RecordFlags::PAYLOAD_SLOT);
        }
        let (key, slot) = new_key(record.key);
        let metadata = RSDocumentMetadata {
            id: record.id,
            keyPtr: key,
            score: record.score,
            _bitfield_align_1: [],
            _bitfield_1: pack_bitfields(
                record.max_term_frequency,
                flags,
                record.doc_len,
                record.document_type,
            ),
            ref_count: 1,
            slot,
            expirationTimeNs: 0,
            sortVector: into_c_vector(record.sorting_vector),
            byteOffsets: record
                .byte_offsets
                .map_or(ptr::null_mut(), |offsets| offsets.into_raw().cast()),
            nextInChain: ptr::null_mut(),
            payload: record.payload.map_or(ptr::null_mut(), new_payload),
        };
        let pointer = if flags.contains(RecordFlags::PAYLOAD_SLOT) {
            NonNull::new(Box::into_raw(Box::new(metadata))).expect("Box pointers are non-null")
        } else {
            let pointer = NonNull::new(Box::into_raw(Box::<LeanRecord>::new_uninit()))
                .expect("Box pointers are non-null")
                .cast::<RSDocumentMetadata>();
            // SAFETY: Both allocations cover the prefix; the payload field is never copied.
            unsafe {
                ptr::copy_nonoverlapping(
                    ptr::from_ref(&metadata).cast::<u8>(),
                    pointer.as_ptr().cast(),
                    Self::LEAN_RECORD_BYTES,
                )
            };
            pointer
        };
        // SAFETY: The initialized record holds one strong reference, which is transferred to the handle.
        unsafe { Self::from_raw(pointer) }
    }

    /// Exposes the pointer without passing ownership of the strong reference.
    pub const fn pointer(&self) -> NonNull<RSDocumentMetadata> {
        self.0
    }

    /// Relinquishes the handle while keeping its strong reference alive.
    pub fn into_pointer(self) -> NonNull<RSDocumentMetadata> {
        ManuallyDrop::new(self).0
    }

    /// Creates a separate strong reference to a live record.
    ///
    /// # Safety
    /// 1. The pointer is [valid] for an initialized record pinned throughout this call.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn retain(pointer: NonNull<RSDocumentMetadata>) -> Self {
        // The temporary wrapper borrows the caller's reference; cloning acquires another.
        Self::clone(&ManuallyDrop::new(Self(pointer)))
    }

    /// Reads in-record membership data without an allocation or refcount change.
    ///
    /// # Safety
    /// 1. `pointer` is [valid] for an initialized record and the caller holds a shared
    ///    borrow of the membership fields during the read.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    #[inline]
    pub unsafe fn header(pointer: NonNull<RSDocumentMetadata>) -> RecordHeader {
        let p = pointer.as_ptr();
        // SAFETY: (1) The bitfield is in the initialized prefix pinned under the spec lock.
        let flags =
            RecordFlags::from_bits_retain(unsafe { RSDocumentMetadata::flags_raw(p) } as u8);
        // SAFETY: (1) The ID is in the initialized prefix pinned under the spec lock.
        let id = unsafe { field!(p, id) };
        // SAFETY: (1) The slot is in the initialized prefix pinned under the spec lock.
        let slot = unsafe { field!(p, slot) };
        // SAFETY: (1) The successor is in the initialized prefix pinned under the spec lock.
        let next = unsafe { field!(p, nextInChain) };
        RecordHeader {
            // SAFETY: (1) The live, aligned ID field is initialized and read under the lock.
            id: unsafe { id.read() },
            // SAFETY: (1) The live, aligned slot field is initialized and read under the lock.
            slot: unsafe { slot.read() },
            flags,
            // SAFETY: (1) The live, aligned successor field is initialized and read under the lock.
            next: NonNull::new(unsafe { next.read() }),
        }
    }

    /// Borrows the binary key without dereferencing other allocations.
    ///
    /// # Safety
    /// 1. `pointer` and the key are [valid] and the key is immutable for `'table`.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    #[inline]
    pub unsafe fn key<'table>(pointer: NonNull<RSDocumentMetadata>) -> &'table [u8] {
        let p = pointer.as_ptr();
        // SAFETY: (1) The initialized record and its key are pinned by the spec lock.
        let key = unsafe { field!(p, keyPtr) };
        // SAFETY: (1) The aligned key field is initialized and read under the lock.
        let key = unsafe { key.read() };
        // SAFETY: (1) The record owns this live SDS, which cannot change during the borrow.
        let key_len = unsafe { ffi::sdslen_rust(key) };
        // SAFETY: (1) The live SDS contains at least `key_len` initialized bytes.
        unsafe { slice::from_raw_parts(key.cast(), key_len) }
    }

    /// Reads the fields pinned by a table borrow, without taking a reference count.
    ///
    /// # Safety
    /// 1. `pointer` is [valid] for an initialized record.
    /// 2. The key and non-atomic fields read here are not mutated during the call.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    #[inline]
    pub unsafe fn view(pointer: NonNull<RSDocumentMetadata>) -> RecordView {
        let p = pointer.as_ptr();
        // SAFETY: (1, 2) The spec lock pins the record and excludes writes to the membership fields.
        let header = unsafe { Self::header(pointer) };
        // SAFETY: (1, 2) The key pointer is in the initialized prefix pinned under the spec lock.
        let sds = unsafe { field!(p, keyPtr) };
        // SAFETY: (1, 2) The aligned key field is initialized and read under the lock.
        let sds = unsafe { sds.read() };
        // SAFETY: (1, 2) Neither the key nor its header can change during the borrow.
        let key_bytes = unsafe { ffi::sdsAllocSize(sds) };
        let payload_len = header.flags.contains(RecordFlags::HAS_PAYLOAD).then(|| {
            // SAFETY: (1, 2) HAS_PAYLOAD guarantees an initialized payload pointer and slot.
            let payload = unsafe { field!(p, payload) };
            // SAFETY: (1, 2) The payload pointer is aligned, initialized, and read under the lock.
            let payload = unsafe { payload.read() };
            // SAFETY: (1, 2) The record pins its payload under the spec lock.
            unsafe { payload.as_ref() }
                .expect("payload flag requires a payload")
                .len
        });
        // SAFETY: (1, 2) The pinned prefix, key, vector and type stay unchanged during this call.
        let sort_vector = unsafe { crate::DocumentMetadata::from_ptr(p) }.sorting_vector();
        RecordView {
            header,
            key_bytes,
            payload_len,
            sortables_bytes: sort_vector.get_memory_size(),
        }
    }

    /// Changes the bucket successor and returns the previous successor.
    ///
    /// # Safety
    /// 1. `pointer` is [valid] for an initialized, pinned record; the caller has exclusive
    ///    access to its link. Any new successor points to a pinned record in the same chain.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn replace_next(
        pointer: NonNull<RSDocumentMetadata>,
        next: Option<NonNull<RSDocumentMetadata>>,
    ) -> Option<NonNull<RSDocumentMetadata>> {
        let p = pointer.as_ptr();
        let next = next.map_or(ptr::null_mut(), NonNull::as_ptr);
        // SAFETY: (1) Even a lean record includes the initialized link; the caller owns it exclusively.
        let link = unsafe { field!(p, nextInChain) };
        // SAFETY: (1) The live link is initialized, aligned, and exclusively accessible.
        NonNull::new(unsafe { link.replace(next) })
    }

    /// Changes one non-atomic part of a record.
    ///
    /// # Safety
    /// 1. `pointer` is [valid] for an initialized, pinned record, and the caller holds
    ///    exclusive access to its edited fields. A payload assignment requires a reserved slot.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn edit(pointer: NonNull<RSDocumentMetadata>, edit: RecordEdit<'_>) {
        let p = pointer.as_ptr();
        // SAFETY: (1) The bitfield is in the live prefix, and the caller holds the spec write lock.
        let mut flags =
            RecordFlags::from_bits_retain(unsafe { RSDocumentMetadata::flags_raw(p) } as u8);
        match edit {
            RecordEdit::Rename(key) => {
                let (key, slot) = new_key(key);
                // SAFETY: (1) The key field is initialized and exclusively accessible.
                let key_field = unsafe { field!(p, keyPtr) };
                // SAFETY: (1) The aligned field owns the key and admits an exclusive write.
                let old = unsafe { key_field.replace(key) };
                // SAFETY: (1) The slot field is in the live prefix and exclusively accessible.
                let slot_field = unsafe { field!(p, slot) };
                // SAFETY: (1) The aligned slot field admits an exclusive write.
                unsafe { slot_field.write(slot) };
                // SAFETY: (1) Readers no longer borrow the old, owned SDS.
                unsafe { ffi::sdsfree(old) };
                return;
            }
            RecordEdit::Payload(payload) => {
                assert!(flags.contains(RecordFlags::PAYLOAD_SLOT));
                let new = payload.map_or(ptr::null_mut(), new_payload);
                // SAFETY: (1) The reserved payload slot is initialized and exclusively accessible.
                let payload_field = unsafe { field!(p, payload) };
                // SAFETY: (1) The aligned field holds the old payload pointer and admits an exclusive write.
                let old = unsafe { payload_field.replace(new) };
                if let Some(old) = NonNull::new(old) {
                    // SAFETY: (1) The payload belonged to this record and is no longer reachable from it.
                    let old = unsafe { Box::from_raw(old.as_ptr()) };
                    let data = ptr::slice_from_raw_parts_mut(old.data.cast::<u8>(), old.len + 1);
                    // SAFETY: (1) The unlinked payload owns the boxed slice, including its terminator.
                    drop(unsafe { Box::from_raw(data) });
                }
                flags.set(RecordFlags::HAS_PAYLOAD, payload.is_some());
            }
            RecordEdit::SortValues(values) => {
                // SAFETY: (1) The vector is initialized and the caller exclusively owns its storage.
                let vector = unsafe { field!(p, sortVector) }.cast::<RSSortingVector>();
                // SAFETY: (1) The aligned vector field admits an exclusive write.
                let old = unsafe { vector.replace(values) };
                drop(old);
                flags.insert(RecordFlags::HAS_SORT_VECTOR);
            }
            RecordEdit::Delete => flags.insert(RecordFlags::DELETED),
        }
        // SAFETY: (1) No reader accesses the record's flags while the caller holds the spec write lock.
        unsafe { RSDocumentMetadata::set_flags_raw(p, flags.bits().into()) };
    }

    /// Whether the document expiration is set (nonzero) and no later than `now_ns`.
    ///
    /// # Safety
    /// 1. `pointer` is [valid] for an initialized record pinned throughout this call.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn is_expired(pointer: NonNull<RSDocumentMetadata>, now_ns: i64) -> bool {
        let p = pointer.as_ptr();
        // SAFETY: (1) The initialized timestamp is aligned for atomic access and pinned by the caller.
        let timestamp = unsafe { field!(p, expirationTimeNs) };
        // SAFETY: (1) The pinned, aligned timestamp is accessed atomically.
        let expiration = unsafe { AtomicI64::from_ptr(timestamp) }.load(Ordering::Relaxed);
        expiration != 0 && expiration <= now_ns
    }

    /// Sets the document expiration in nanoseconds independently of the field TTLs.
    ///
    /// # Safety
    /// 1. `pointer` is [valid] for an initialized record pinned throughout this call.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub unsafe fn set_expiration(pointer: NonNull<RSDocumentMetadata>, timestamp: i64) {
        let p = pointer.as_ptr();
        // SAFETY: (1) The initialized timestamp is aligned for atomic access and pinned by the caller.
        let field = unsafe { field!(p, expirationTimeNs) };
        // SAFETY: (1) The pinned, aligned timestamp is accessed atomically.
        unsafe { AtomicI64::from_ptr(field) }.store(timestamp, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    proptest! {
        #![proptest_config(ProptestConfig {
            // Miri interprets each case slowly, so it checks only a few.
            cases: if cfg!(miri) { 8 } else { 256 },
            failure_persistence: None,
            ..ProptestConfig::default()
        })]

        #[test]
        fn packed_bitfields_match_the_c_layout(
            max_term_frequency in 0..1u32 << 24,
            flags: u8,
            doc_len in 0..1u32 << 24,
            document_type in 0..3u32,
        ) {
            let document_type = DocumentType::from(document_type);
            prop_assert_eq!(
                pack_bitfields(
                    max_term_frequency,
                    RecordFlags::from_bits_retain(flags),
                    doc_len,
                    document_type,
                ),
                RSDocumentMetadata::new_bitfield_1(
                    max_term_frequency,
                    flags.into(),
                    doc_len,
                    document_type,
                ),
            );
        }
    }
}

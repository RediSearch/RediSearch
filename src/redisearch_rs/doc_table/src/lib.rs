/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! An index's document membership, metadata, key lookup and expiration state.
//!
//! # Behavior changes from C
//!
//! - Loading a legacy table no longer counts the sort values of its deleted records,
//!   which C added to the sortables size and never subtracted.

#![warn(
    clippy::unwrap_used,
    clippy::dbg_macro,
    clippy::todo,
    clippy::unimplemented,
    clippy::print_stdout,
    clippy::panic,
    clippy::unnecessary_safety_comment,
    clippy::ptr_as_ptr,
    clippy::borrow_as_ptr,
    clippy::ref_as_ptr,
    clippy::indexing_slicing
)]

mod key_map;
mod legacy;

use std::{iter, num::NonZeroUsize, ptr::NonNull};

use deleted_docs::DeletedDocs;
use document::DocumentType;
use document_metadata::{NewRecord, OwnedDocumentMetadata, RecordEdit, RecordHeader, RecordView};
use ffi::RSDocumentMetadata;
use rdb_io::RdbIO;
use rqe_core::DocId;
use slots_tracker::{SlotRange, slot_ranges};
use sorting_vector::RSSortingVector;
use ttl_table::{FieldExpirations, TimeToLiveTable};

pub use document_metadata::RecordFlags;
pub use key_map::DocKeyMap;
pub use legacy::LegacyLoadError;

/// Maximum additional buckets in the proportional part of a growth step.
const MAX_GROWTH: usize = 1_048_576;

/// Size of the former C `DocTable` struct on the Redis ABI: eleven words plus the
/// 64-bit key-map state. FT.INFO keeps reporting it so its memory figures stay the same.
const C_TABLE_HEADER_BYTES: usize = 11 * size_of::<usize>() + size_of::<u64>();

/// Size of the former C `PendingSlotDeletion` node: its ranges and successor pointers
/// and its ID cutoff. Reported for each pending deletion, as C did.
const C_PENDING_DELETION_BYTES: usize = 2 * size_of::<usize>() + size_of::<DocId>();

/// Size of the `num_ranges` header of the C `RedisModuleSlotRangeArray` a pending
/// deletion held, reported in front of its ranges, as C did.
const C_SLOT_RANGE_ARRAY_HEADER_BYTES: usize = size_of::<i32>();

/// Whether starting the key map requires a background task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MapActivation {
    /// A task is already building the map, or the map is ready.
    Unchanged,
    /// There are no existing records to add.
    Ready,
    /// A background task must add existing records.
    NeedsBackfill,
}

/// Key lookups may only use a fully populated map.
enum KeyMapState {
    /// No lookup has needed the map yet.
    Inactive,
    /// New insertions coexist with incremental backfill.
    Building(DocKeyMap),
    /// Every live document is represented in the map.
    Ready(DocKeyMap),
}

impl KeyMapState {
    const fn map(&self) -> Option<&DocKeyMap> {
        match self {
            Self::Inactive => None,
            Self::Building(map) | Self::Ready(map) => Some(map),
        }
    }

    const fn map_mut(&mut self) -> Option<&mut DocKeyMap> {
        match self {
            Self::Inactive => None,
            Self::Building(map) | Self::Ready(map) => Some(map),
        }
    }

    fn remove<'k>(&mut self, key: impl FnOnce() -> &'k [u8], id: DocId) {
        match self {
            Self::Inactive => {}
            Self::Building(map) => {
                map.remove(key(), id);
            }
            Self::Ready(map) => {
                let removed = map.remove(key(), id);
                debug_assert!(removed, "ready key map must contain every live record");
            }
        }
    }
}

/// A key-map task's position. The parked record survives deletion between batches.
#[derive(Default)]
pub struct KeyMapCursor {
    /// Position once the first nonzero batch starts.
    buckets: Option<std::ops::Range<usize>>,
    /// Strong reference to the next record when pausing mid-bucket.
    parked: Option<OwnedDocumentMetadata>,
}

/// An announced slot deletion. Records added after its cutoff survive cleanup.
pub struct PendingDeletion {
    /// Slot ranges supplied by the storage layer.
    slots: Box<[SlotRange]>,
    /// Inclusive upper bound on the IDs affected by this request.
    cutoff: DocId,
}

impl PendingDeletion {
    /// Returns whether this request hides an ID in the supplied slot.
    #[inline]
    pub fn covers(&self, id: DocId, slot: u16) -> bool {
        id <= self.cutoff && slot_ranges::contains_slot(&self.slots, slot)
    }

    /// Report the legacy allocation footprint of the node and its flexible range array.
    fn memory_usage(&self) -> usize {
        C_PENDING_DELETION_BYTES + C_SLOT_RANGE_ARRAY_HEADER_BYTES + size_of_val(&*self.slots)
    }
}

/// A key lookup ran while the key map was absent or still being built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the document key map is not ready")]
pub struct KeyMapNotReady;

/// Document records arranged by ID, with intrusive collision chains.
///
/// A linked record carries exactly one table reference, regardless of its position in
/// the bucket. The borrowed table pins every link, so lookup need not retain the
/// intermediate records. Borrowing the result explicitly takes one strong reference.
pub struct DocTable {
    /// Bucket heads; the length is the addressable bucket count.
    buckets: Vec<Option<NonNull<RSDocumentMetadata>>>,
    /// Maximum number of buckets before IDs start colliding.
    max_size: NonZeroUsize,
    /// Highest assigned ID, even if it has since been deleted.
    max_id: DocId,
    /// Number of linked records, excluding the unused ID zero.
    len: usize,
    /// Reported bytes allocated for records, keys and payloads.
    record_bytes: usize,
    /// Legacy tables report key lengths instead of the allocator footprint of each key.
    legacy_key_accounting: bool,
    /// Reported bytes allocated for sort values.
    sortables_bytes: usize,
    /// Accelerated key lookup, allocated on first use.
    keys: KeyMapState,
    /// Per-field expirations, allocated only while the index has field TTLs.
    fields: Option<Box<TimeToLiveTable>>,
    /// Pending requests own pinned nodes so that cleanup tasks may hold a pointer.
    #[expect(
        clippy::vec_box,
        reason = "cleanup holds a stable address for each request"
    )]
    pending: Vec<Box<PendingDeletion>>,
    /// Removed IDs retained for in-process GC, when enabled.
    deleted_ids: Option<Box<DeletedDocs>>,
}

impl DocTable {
    /// Creates an empty table with initially addressable buckets.
    pub fn new(capacity: usize, max_size: NonZeroUsize, track_deleted: bool) -> Self {
        Self {
            buckets: vec![None; capacity],
            max_size,
            max_id: 0,
            len: 0,
            record_bytes: 0,
            legacy_key_accounting: false,
            sortables_bytes: 0,
            keys: KeyMapState::Inactive,
            fields: None,
            pending: Vec::new(),
            deleted_ids: track_deleted.then(|| Box::new(DeletedDocs::new())),
        }
    }

    /// Number of live documents, including those pending slot deletion.
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Whether the table holds no records.
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Number of addressable buckets.
    pub const fn capacity(&self) -> usize {
        self.buckets.len()
    }

    /// Greatest ID assigned so far.
    pub const fn max_id(&self) -> DocId {
        self.max_id
    }

    /// Maximum bucket count before IDs start to collide.
    pub const fn max_size(&self) -> usize {
        self.max_size.get()
    }

    /// Reported bytes for the table's header, buckets, records and pending deletions.
    pub fn memory_usage(&self) -> usize {
        C_TABLE_HEADER_BYTES
            + size_of_val(self.buckets.as_slice())
            + self.record_bytes
            + self.pending.iter().map(|p| p.memory_usage()).sum::<usize>()
    }

    /// Bytes reported separately for sort vectors.
    pub const fn sortables_memory_usage(&self) -> usize {
        self.sortables_bytes
    }

    /// Bucket an ID maps to, with a direct path before IDs wrap.
    pub const fn bucket_index(&self, id: DocId) -> usize {
        let max_size = self.max_size.get() as u64;
        match id.checked_sub(max_size) {
            None => id as usize,
            Some(wrapped) => (wrapped % max_size) as usize,
        }
    }

    /// The head pointer of an allocated bucket, without a strong reference.
    pub fn bucket_head(&self, bucket: usize) -> Option<NonNull<RSDocumentMetadata>> {
        self.buckets.get(bucket).copied().flatten()
    }

    fn assigned_id_bucket(&self, id: DocId) -> Option<usize> {
        if !(1..=self.max_id).contains(&id) {
            return None;
        }
        Some(self.bucket_index(id))
    }

    #[inline]
    fn find(&self, id: DocId) -> Option<(NonNull<RSDocumentMetadata>, RecordHeader)> {
        // A bucket links only assigned IDs, so the ID comparison rejects any other ID.
        let mut next = self.bucket_head(self.bucket_index(id));
        while let Some(pointer) = next {
            // SAFETY: (1) The table borrow pins all linked records and excludes edits.
            let view = unsafe { OwnedDocumentMetadata::header(pointer) };
            if view.id == id {
                return (!view.flags.contains(RecordFlags::DELETED)).then_some((pointer, view));
            }
            next = view.next;
        }
        None
    }

    /// Whether the ID is physically linked, regardless of pending slot deletions.
    pub fn exists(&self, id: DocId) -> bool {
        self.find(id).is_some()
    }

    /// The record if the document is present and no pending slot deletion hides it.
    fn visible(&self, id: DocId) -> Option<NonNull<RSDocumentMetadata>> {
        let (pointer, view) = self.find(id)?;
        (!(self.has_pending() && self.is_pending(id, view.slot))).then_some(pointer)
    }

    /// Whether readers may see the document, without taking a reference.
    pub fn is_visible(&self, id: DocId) -> bool {
        self.visible(id).is_some()
    }

    /// Takes a strong reference if the document is present and visible to readers.
    pub fn borrow(&self, id: DocId) -> Option<OwnedDocumentMetadata> {
        let pointer = self.visible(id)?;
        // SAFETY: (1) The table's reference pins the found record until after retain.
        Some(unsafe { OwnedDocumentMetadata::retain(pointer) })
    }

    /// Iterates physical membership without performing per-ID lookups or filtering slots.
    pub fn live_ids(&self) -> impl Iterator<Item = DocId> + '_ {
        let assigned = 1..=self.max_id;
        self.records_in_buckets(0..usize::MAX)
            .filter(|(_, header)| !header.flags.contains(RecordFlags::DELETED))
            .map(|(_, header)| header.id)
            .filter(move |id| assigned.contains(id))
    }

    /// Every record linked in `buckets`, clamped to the capacity, including deleted ones.
    /// Slot cleanup visits whole buckets this way.
    pub fn records_in_buckets(
        &self,
        buckets: std::ops::Range<usize>,
    ) -> impl Iterator<Item = (NonNull<RSDocumentMetadata>, RecordHeader)> + '_ {
        let end = buckets.end.min(self.capacity());
        let heads = self
            .buckets
            .get(buckets.start.min(end)..end)
            .unwrap_or_default();
        heads.iter().flatten().flat_map(|&head| {
            let mut next = Some(head);
            iter::from_fn(move || {
                let pointer = next?;
                // SAFETY: (1) Every record is linked and pinned by the table borrow.
                let header = unsafe { OwnedDocumentMetadata::header(pointer) };
                next = header.next;
                Some((pointer, header))
            })
        })
    }

    /// Assigns a fresh ID and returns a strong reference in addition to the table's reference.
    pub fn put(
        &mut self,
        key: &[u8],
        score: f32,
        flags: RecordFlags,
        payload: Option<&[u8]>,
        document_type: DocumentType,
    ) -> OwnedDocumentMetadata {
        let id = self
            .max_id
            .checked_add(1)
            .expect("document IDs must not wrap");
        let payload = payload.filter(|p| !p.is_empty());
        let bucket = self.bucket_index(id);
        self.grow_for(bucket)
            .expect("configured bucket count fits memory");
        let record = OwnedDocumentMetadata::new(NewRecord {
            id,
            key,
            score,
            flags,
            payload,
            document_type,
            max_term_frequency: 1,
            doc_len: 0,
            sorting_vector: RSSortingVector::empty(),
            byte_offsets: None,
        });
        // SAFETY: (1) `record` owns a strong reference throughout retain.
        let borrowed = unsafe { OwnedDocumentMetadata::retain(record.pointer()) };
        self.link(bucket, record);
        self.max_id = id;
        borrowed
    }

    fn grow_for(&mut self, bucket: usize) -> Result<(), LegacyLoadError> {
        let old = self.capacity();
        if bucket >= old {
            let want = (old
                + 1
                + if old == 0 {
                    1
                } else {
                    (old / 2).min(MAX_GROWTH)
                })
            .min(self.max_size.get())
            .max(bucket + 1);
            self.resize(want)?;
            tracing::info!("DocTable capacity increase from {old} to {want}");
        }
        Ok(())
    }

    fn resize(&mut self, capacity: usize) -> Result<(), LegacyLoadError> {
        self.buckets
            .try_reserve_exact(capacity.saturating_sub(self.capacity()))
            .map_err(|_| LegacyLoadError::AllocationOverflow)?;
        self.buckets.resize(capacity, None);
        Ok(())
    }

    fn link(&mut self, bucket: usize, record: OwnedDocumentMetadata) {
        let pointer = record.pointer();
        // SAFETY: (1, 2) `record` pins this initialized node, which is not yet shared.
        let view = unsafe { OwnedDocumentMetadata::view(pointer) };
        self.record_bytes += self.record_size(pointer, &view);
        self.sortables_bytes += view.sortables_bytes;
        if let Some(map) = self.keys.map_mut() {
            // SAFETY: (1) `record` pins the node and its key.
            map.insert(
                unsafe { OwnedDocumentMetadata::key(pointer) },
                view.header.id,
            );
        }
        let head = self
            .buckets
            .get_mut(bucket)
            .expect("bucket allocated before link");
        // SAFETY: (1) The table mutably owns the chain and `record` pins the new head.
        unsafe { OwnedDocumentMetadata::replace_next(pointer, *head) };
        *head = Some(record.into_pointer());
        self.len += 1;
    }

    fn record_size(&self, pointer: NonNull<RSDocumentMetadata>, view: &RecordView) -> usize {
        let metadata = if view.header.flags.contains(RecordFlags::PAYLOAD_SLOT) {
            OwnedDocumentMetadata::FULL_RECORD_BYTES
        } else {
            OwnedDocumentMetadata::LEAN_RECORD_BYTES
        };
        metadata + self.key_size(pointer, view) + Self::payload_size(view.payload_len)
    }

    fn key_size(&self, pointer: NonNull<RSDocumentMetadata>, view: &RecordView) -> usize {
        if self.legacy_key_accounting {
            // SAFETY: (1) Callers pass a pinned record with an unchanged key.
            unsafe { OwnedDocumentMetadata::key(pointer) }.len()
        } else {
            view.key_bytes
        }
    }

    fn payload_size(len: Option<usize>) -> usize {
        len.map_or(0, |len| OwnedDocumentMetadata::PAYLOAD_HEADER_BYTES + len)
    }

    /// Unlinks a physical member and transfers the table's strong reference to the caller.
    pub fn delete(&mut self, id: DocId) -> Option<OwnedDocumentMetadata> {
        let bucket = self.assigned_id_bucket(id)?;
        let mut next = self.bucket_head(bucket);
        let mut previous = None;
        while let Some(pointer) = next {
            // SAFETY: (1) The table pins each linked record while searching.
            let header = unsafe { OwnedDocumentMetadata::header(pointer) };
            next = header.next;
            if header.id != id {
                previous = Some(pointer);
                continue;
            }
            // SAFETY: (1, 2) The table pins the matched record, and this read precedes mutation.
            let view = unsafe { OwnedDocumentMetadata::view(pointer) };
            // SAFETY: (1) The table pins the record; its key is unchanged.
            self.keys
                .remove(|| unsafe { OwnedDocumentMetadata::key(pointer) }, id);
            self.record_bytes -= self.record_size(pointer, &view);
            self.sortables_bytes -= view.sortables_bytes;
            if let Some(previous) = previous {
                // SAFETY: (1) Both nodes are pinned and this borrow owns the chain exclusively.
                unsafe { OwnedDocumentMetadata::replace_next(previous, next) };
            } else {
                *self
                    .buckets
                    .get_mut(bucket)
                    .expect("found record is in an allocated bucket") = next;
            }
            // SAFETY: (1) The table reference still pins the unlinked record and no reader owns the link.
            unsafe { OwnedDocumentMetadata::replace_next(pointer, None) };
            // SAFETY: (1) The deletion caller exclusively accesses metadata fields under the write lock.
            unsafe { OwnedDocumentMetadata::edit(pointer, RecordEdit::Delete) };
            self.update_fields(id, FieldExpirations::new());
            if let Some(deleted) = &mut self.deleted_ids {
                deleted.record(id);
            }
            self.len -= 1;
            // SAFETY: (1, 2) The record is live and its one unlinked table reference is transferred.
            return Some(unsafe { OwnedDocumentMetadata::from_raw(pointer) });
        }
        None
    }

    /// Updates a linked record's binary key after Redis renames the key.
    pub fn rename(&mut self, id: DocId, key: &[u8]) {
        let Some((pointer, _)) = self.find(id) else {
            return;
        };
        // SAFETY: (1, 2) `find` found a linked record, whose old key is read under the write lock.
        let old = unsafe { OwnedDocumentMetadata::view(pointer) };
        let old_bytes = self.key_size(pointer, &old);
        // SAFETY: (1) The table pins the record; its key is unchanged.
        self.keys
            .remove(|| unsafe { OwnedDocumentMetadata::key(pointer) }, id);
        // SAFETY: (1) The table owns the record and mutation is exclusive after the key borrow ends.
        unsafe { OwnedDocumentMetadata::edit(pointer, RecordEdit::Rename(key)) };
        // SAFETY: (1, 2) The newly written key is pinned and only borrowed to read its size.
        let new = unsafe { OwnedDocumentMetadata::view(pointer) };
        self.record_bytes = self.record_bytes - old_bytes + self.key_size(pointer, &new);
        if let Some(map) = self.keys.map_mut() {
            map.insert(key, id);
        }
    }

    /// Copies or clears a payload without changing whether its storage is reserved.
    pub fn set_payload(&mut self, id: DocId, payload: Option<&[u8]>) -> bool {
        let Some((pointer, header)) = self.find(id) else {
            return false;
        };
        if !header.flags.contains(RecordFlags::PAYLOAD_SLOT) {
            return false;
        }
        // SAFETY: (1, 2) The table pins the record under the write borrow, before editing it.
        let view = unsafe { OwnedDocumentMetadata::view(pointer) };
        let old_bytes = Self::payload_size(view.payload_len);
        // SAFETY: (1) The write borrow excludes edits/readers of the pinned metadata and it has a slot.
        unsafe { OwnedDocumentMetadata::edit(pointer, RecordEdit::Payload(payload)) };
        self.record_bytes =
            self.record_bytes - old_bytes + Self::payload_size(payload.map(<[u8]>::len));
        true
    }

    /// Installs a sorting vector and updates the separately reported size.
    pub fn set_sorting_vector(&mut self, id: DocId, values: RSSortingVector) -> bool {
        let Some((pointer, _)) = self.find(id) else {
            return false;
        };
        // SAFETY: (1, 2) The record is pinned and not yet being edited.
        let view = unsafe { OwnedDocumentMetadata::view(pointer) };
        let old = view.sortables_bytes;
        let new = values.get_memory_size();
        // SAFETY: (1) The table pins the record and this borrow is exclusive.
        unsafe { OwnedDocumentMetadata::edit(pointer, RecordEdit::SortValues(values)) };
        self.sortables_bytes = self.sortables_bytes - old + new;
        true
    }

    /// Stops recording removed IDs for in-process GC.
    pub fn stop_tracking_deleted(&mut self) {
        self.deleted_ids = None;
    }

    /// Removed IDs GC has not yet pruned, when tracking is enabled.
    pub fn deleted_ids(&self) -> Option<&DeletedDocs> {
        self.deleted_ids.as_deref()
    }

    /// Mutable deletion history under the table's write lock.
    pub fn deleted_ids_mut(&mut self) -> Option<&mut DeletedDocs> {
        self.deleted_ids.as_deref_mut()
    }

    /// Registers a slot request with the current maximum ID as its cutoff.
    pub fn add_pending(&mut self, ranges: &[SlotRange]) -> NonNull<PendingDeletion> {
        self.pending.push(Box::new(PendingDeletion {
            slots: ranges.into(),
            cutoff: self.max_id,
        }));
        NonNull::from_ref(
            self.pending
                .last()
                .expect("request was just allocated")
                .as_ref(),
        )
    }

    /// Removes a pending request by its stable identity. Returns whether it was registered.
    pub fn remove_pending(&mut self, request: NonNull<PendingDeletion>) -> bool {
        let Some(position) = self
            .pending
            .iter()
            .position(|p| NonNull::from_ref(p.as_ref()) == request)
        else {
            return false;
        };
        self.pending.swap_remove(position);
        true
    }

    /// Whether the table holds any pending requests.
    pub const fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Whether readers should hide an ID in the supplied slot until cleanup.
    #[inline(never)]
    pub fn is_pending(&self, id: DocId, slot: u16) -> bool {
        self.pending.iter().any(|request| request.covers(id, slot))
    }

    /// Enables accelerated key lookup, or requests backfill if records are already present.
    pub fn start_key_map(&mut self) -> MapActivation {
        if !matches!(self.keys, KeyMapState::Inactive) {
            return MapActivation::Unchanged;
        }
        if self.is_empty() {
            self.keys = KeyMapState::Ready(DocKeyMap::default());
            MapActivation::Ready
        } else {
            self.keys = KeyMapState::Building(DocKeyMap::default());
            MapActivation::NeedsBackfill
        }
    }

    /// Whether key lookup can use the map without scanning existing records.
    pub const fn key_map_ready(&self) -> bool {
        matches!(self.keys, KeyMapState::Ready(_))
    }

    /// Reported bytes of the optional key map, including spare buckets.
    pub fn key_map_memory_usage(&self) -> usize {
        self.keys.map().map_or(0, DocKeyMap::memory_usage)
    }

    /// Returns a visible document matching the full binary key.
    ///
    /// # Errors
    /// [`KeyMapNotReady`] while the key map is absent or still being built, where C asserts,
    /// so that a lookup the map can't answer never reads as an absent key.
    pub fn id_by_key(&self, key: &[u8]) -> Result<Option<DocId>, KeyMapNotReady> {
        let KeyMapState::Ready(map) = &self.keys else {
            return Err(KeyMapNotReady);
        };
        let id = map.get_id(key, |id| {
            self.find(id).is_some_and(|(pointer, header)| {
                // SAFETY: (1) The table pins this record and its key, which is not edited during the borrow.
                let candidate = unsafe { OwnedDocumentMetadata::key(pointer) };
                candidate == key && !self.is_pending(id, header.slot)
            })
        });
        Ok((id != 0).then_some(id))
    }

    /// Visits up to `budget` documents or empty buckets, returning whether backfill finished.
    ///
    /// # Safety
    /// 1. This cursor is initially empty and is subsequently used only with this table.
    pub unsafe fn build_key_map_batch(&mut self, cursor: &mut KeyMapCursor, budget: usize) -> bool {
        let capacity = self.capacity();
        let KeyMapState::Building(map) = &mut self.keys else {
            return self.key_map_ready();
        };
        if budget == 0 {
            return false;
        }
        let buckets = cursor.buckets.get_or_insert_with(|| {
            map.ensure_capacity(self.len);
            0..capacity
        });
        let head = |bucket| self.buckets.get(bucket).copied().flatten();
        let parked = cursor.parked.take();
        let mut current = parked
            .as_ref()
            .map(OwnedDocumentMetadata::pointer)
            .filter(|&pointer| {
                // SAFETY: (1) The cursor pins a record from this table (caller condition 1);
                // this write borrow excludes changes to the record while reading.
                !unsafe { OwnedDocumentMetadata::header(pointer) }
                    .flags
                    .contains(RecordFlags::DELETED)
            })
            .or_else(|| head(buckets.start));
        for _ in 0..budget {
            if let Some(pointer) = current {
                // SAFETY: (1) The cursor/table pin every record visited under the write lock.
                let header = unsafe { OwnedDocumentMetadata::header(pointer) };
                // SAFETY: (1) The same borrow pins the record's key and excludes mutation.
                let key = unsafe { OwnedDocumentMetadata::key(pointer) };
                map.insert_if_absent(key, header.id);
                current = header.next;
            }
            if current.is_none() {
                buckets.next();
                if buckets.start == buckets.end {
                    self.keys = match std::mem::replace(&mut self.keys, KeyMapState::Inactive) {
                        KeyMapState::Building(map) => KeyMapState::Ready(map),
                        _ => unreachable!("key map must be building"),
                    };
                    return true;
                }
                current = head(buckets.start);
            }
        }
        cursor.parked = current.map(|pointer| {
            // SAFETY: (1) Every visited record is pinned by the table or this call's cursor.
            unsafe { OwnedDocumentMetadata::retain(pointer) }
        });
        false
    }

    /// Borrows the optional per-field TTL table for query predicates.
    pub fn field_ttls(&self) -> Option<&TimeToLiveTable> {
        self.fields.as_deref()
    }

    /// Replaces the per-field expirations independently of the whole-document timestamp.
    pub fn update_fields(&mut self, id: DocId, field_expirations: FieldExpirations) {
        if let Some(fields) = &mut self.fields {
            fields.remove(id);
        }
        if field_expirations.is_empty() {
            if self.fields.as_ref().is_some_and(|fields| fields.is_empty()) {
                self.fields = None;
            }
        } else {
            self.fields
                .get_or_insert_with(|| Box::new(TimeToLiveTable::new(self.max_size)))
                .add(id, field_expirations);
        }
    }

    /// Discards both document-level and field-level expiration state.
    pub fn clear_expirations(&mut self) {
        for (pointer, _) in self.records_in_buckets(0..usize::MAX) {
            // SAFETY: (1) The table pins every visited record during iteration.
            unsafe { OwnedDocumentMetadata::set_expiration(pointer, 0) };
        }
        self.fields = None;
    }

    /// Restores the temporary table used to upgrade a legacy index. An incomplete record is never linked.
    pub fn load_legacy(
        &mut self,
        io: &mut impl RdbIO,
        encoding: i32,
        max_configured: usize,
    ) -> Result<(), LegacyLoadError> {
        assert!(
            self.is_empty(),
            "legacy tables are loaded into an empty table"
        );
        let header = legacy::Header::read(io, encoding, max_configured)?;
        self.legacy_key_accounting = true;
        if let Some(limit) = NonZeroUsize::new(header.max_size) {
            self.max_size = limit;
        }
        self.max_id = header.max_id;
        if self.max_id > header.max_size as u64 {
            self.resize(header.max_size)?;
        }
        for index in 1..header.count {
            let record = legacy::Record::read(io, encoding, index)?;
            if record.flags.contains(RecordFlags::DELETED) {
                continue;
            }
            let bucket = self.bucket_index(record.id);
            self.grow_for(bucket)?;
            let metadata = OwnedDocumentMetadata::new(NewRecord {
                id: record.id,
                key: &record.key,
                score: record.score,
                flags: record.flags,
                payload: record.payload.as_deref(),
                document_type: DocumentType::Hash,
                max_term_frequency: record.max_term_frequency,
                doc_len: record.doc_len,
                sorting_vector: record.sorting_vector,
                byte_offsets: record.byte_offsets,
            });
            self.link(bucket, metadata);
        }
        Ok(())
    }
}

impl Drop for DocTable {
    fn drop(&mut self) {
        for head in &mut self.buckets {
            let mut next = head.take();
            while let Some(pointer) = next {
                // SAFETY: (1) The owned table pins this node, and readers do not access its link.
                next = unsafe { OwnedDocumentMetadata::replace_next(pointer, None) };
                // SAFETY: (1, 2) The linked node is live and the table releases its strong reference once.
                drop(unsafe { OwnedDocumentMetadata::from_raw(pointer) });
            }
        }
    }
}

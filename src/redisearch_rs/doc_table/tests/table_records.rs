/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Production metadata allocation, field projection and destruction.

// These tests use the actual C SDS implementation and DMD_Free, which Miri cannot execute.
#![cfg(not(miri))]

use std::{
    io::Cursor,
    mem::{MaybeUninit, offset_of},
    num::NonZeroUsize,
    slice,
    sync::{Mutex, Once},
};

use byte_offsets_ffi::{
    RSBYTEOFFSET_EOF, RSByteOffset_Iterate, RSByteOffsetIterator, RSByteOffsetIterator_Next,
};
use doc_table::{DocTable, RecordFlags};
use document::DocumentType;
use document_metadata::{DocumentMetadata, OwnedDocumentMetadata};
use ffi::{RSDocumentMetadata, RSPayload};
use rdb_io::RdbIO;
use redisearch_rs as _;
use sorting_vector::RSSortingVector;
use tracing_subscriber::fmt::MakeWriter;

redis_mock::mock_or_stub_missing_redis_c_symbols!();

fn init_redis() {
    static REDIS: Once = Once::new();
    REDIS.call_once(redis_mock::init_redis_module_mock);
}

/// Leaves room for every fixture ID without invoking the server's growth logger.
fn table() -> DocTable {
    init_redis();
    DocTable::new(16, NonZeroUsize::new(16).unwrap(), false)
}

/// Checks the payload as the C destructor sees it, including the trailing NUL.
fn assert_payload(record: &OwnedDocumentMetadata, expected: &[u8]) {
    let pointer = record.pointer();
    // SAFETY: (1) The live record isn't being edited; the header is in its prefix.
    let header = unsafe { OwnedDocumentMetadata::header(pointer) };
    assert_eq!(
        header.flags,
        RecordFlags::PAYLOAD_SLOT | RecordFlags::HAS_PAYLOAD
    );
    // SAFETY: PAYLOAD_SLOT guarantees a full record, and the pinned record cannot change here.
    let payload = unsafe { pointer.as_ref() }.payload;
    // SAFETY: HAS_PAYLOAD guarantees a live payload owned by the pinned record.
    let payload = unsafe { payload.as_ref() }.unwrap();
    assert_eq!(payload.len, expected.len());
    // SAFETY: The live buffer contains the binary payload and its trailing NUL.
    let bytes = unsafe { slice::from_raw_parts(payload.data.cast::<u8>(), payload.len + 1) };
    assert_eq!(bytes.split_last(), Some((&0, expected)));
}

fn put_lean(table: &mut DocTable) -> OwnedDocumentMetadata {
    table.put(
        b"{lean}\0short",
        0.25,
        RecordFlags::empty(),
        None,
        DocumentType::Json,
    )
}

#[test]
fn lean_record_has_no_payload_slot() {
    let mut table = table();
    let empty_bytes = table.memory_usage();
    let lean = put_lean(&mut table);
    assert_eq!(
        table.memory_usage() - empty_bytes,
        offset_of!(RSDocumentMetadata, payload) + 12 + 2
    );
    assert!(!table.set_payload(lean.id(), Some(b"no slot")));
    // SAFETY: (1, 2) The handle pins the initialized prefix and no edit occurs in this scope.
    let view = unsafe { DocumentMetadata::from_ptr(lean.pointer().as_ptr()) };
    assert_eq!(view.type_(), DocumentType::Json);
    assert!(view.sorting_vector().is_empty());
}

#[test]
fn lean_record_keeps_its_id_and_updates_its_slot_on_rename() {
    let mut table = table();
    let lean = put_lean(&mut table);
    let (id, pointer) = (lean.id(), lean.pointer());
    let short_bytes = table.memory_usage();
    // SAFETY: (1) The retained record is initialized and no other thread can edit it.
    assert_eq!(unsafe { OwnedDocumentMetadata::header(pointer) }.slot, 4872);

    let long_key = b"{moved}\0a binary key too long for an SDS5 header";
    table.rename(id, long_key);
    // SAFETY: (1) The rename ended and no edit occurs while the header is read.
    assert_eq!(unsafe { OwnedDocumentMetadata::header(pointer) }.slot, 1999);
    // SAFETY: (1) The retained record pins its key.
    assert_eq!(unsafe { OwnedDocumentMetadata::key(pointer) }, long_key);
    assert_eq!(
        table.memory_usage() - short_bytes,
        long_key.len() + 4 - (12 + 2)
    );
    assert_eq!(lean.id(), id);
}

#[test]
fn deleting_a_lean_record_marks_it_and_releases_its_bytes() {
    let mut table = table();
    let empty_bytes = table.memory_usage();
    let lean = put_lean(&mut table);
    let removed = table.delete(lean.id()).unwrap();
    // SAFETY: (1) Delete transferred the table's reference; no writer can access the removed record.
    let header = unsafe { OwnedDocumentMetadata::header(removed.pointer()) };
    assert_eq!(header.flags, RecordFlags::DELETED);
    assert_eq!(table.memory_usage(), empty_bytes);
}

#[test]
fn replacing_and_clearing_payload_updates_bytes_but_preserves_the_slot() {
    let mut table = table();
    let record = table.put(
        b"payload",
        1.0,
        RecordFlags::empty(),
        Some(b"x\0y"),
        DocumentType::Hash,
    );
    let id = record.id();
    let pointer = record.pointer();
    let with_initial = table.memory_usage();
    assert_payload(&record, b"x\0y");
    assert!(table.set_payload(id, Some(b"longer\0data")));
    assert_payload(&record, b"longer\0data");
    assert_eq!(table.memory_usage() - with_initial, 8);

    assert!(table.set_payload(id, None));
    // SAFETY: (1) The live record is not being edited.
    let header = unsafe { OwnedDocumentMetadata::header(pointer) };
    assert_eq!(header.flags, RecordFlags::PAYLOAD_SLOT);
    assert_eq!(
        with_initial - table.memory_usage(),
        size_of::<RSPayload>() + 3
    );
    assert!(table.set_payload(id, Some(b"freed on drop")));
    drop(record);
    drop(table);
}

#[test]
fn restored_offsets_and_sort_values_remain_owned_until_the_table_drops() {
    let mut table = table();
    let mut bytes = Vec::new();
    let mut cursor = Cursor::new(&mut bytes);
    let mut io = &mut cursor;
    io.write_u64(2);
    io.write_u64(9);
    io.write_u64(16);
    io.write_buffer(b"legacy");
    io.write_u64(9);
    io.write_u64(RecordFlags::HAS_OFFSETS.bits().into());
    io.write_u64(4);
    io.write_u64(11);
    io.write_f32(0.125);
    // Field 7, token positions 3 through 4, two byte deltas (11 and 4).
    io.write_buffer(&[1, 7, 0, 0, 0, 3, 0, 0, 0, 4, 0, 0, 0, 2, 11, 4]);
    io.set_position(0);
    table.load_legacy(&mut io, 12, 16).unwrap();
    let record = table.borrow(9).unwrap();
    let pointer = record.pointer();
    let mut sort = RSSortingVector::new(2);
    sort.try_insert_string(1, b"value".to_vec()).unwrap();
    let sort_bytes = sort.get_memory_size();
    let before_sort = table.memory_usage();
    assert!(table.set_sorting_vector(record.id(), sort));
    assert_eq!(table.sortables_memory_usage(), sort_bytes);
    assert_eq!(table.memory_usage(), before_sort);

    // SAFETY: (1) The initialized record is pinned by the handle and no edit occurs here.
    let header = unsafe { OwnedDocumentMetadata::header(pointer) };
    assert_eq!(
        header.flags,
        RecordFlags::PAYLOAD_SLOT | RecordFlags::HAS_OFFSETS | RecordFlags::HAS_SORT_VECTOR
    );
    // SAFETY: The legacy record reserves a payload slot, so the whole allocation is initialized.
    let metadata = unsafe { pointer.as_ref() };
    assert_eq!((metadata.maxTermFreq(), metadata.docLen()), (4, 11));
    let mut iter = MaybeUninit::<RSByteOffsetIterator>::uninit();
    // SAFETY: HAS_OFFSETS guarantees live owned offsets, pinned and unchanged by this record
    // while the cursor is used. The cursor storage is local and writable.
    let found = unsafe { RSByteOffset_Iterate(metadata.byteOffsets.cast(), 7, iter.as_mut_ptr()) };
    assert_eq!(found, 0);
    let positions: Vec<u32> = std::iter::from_fn(|| {
        // SAFETY: The cursor was initialized above and its offsets are still live.
        let position = unsafe { RSByteOffsetIterator_Next(iter.as_mut_ptr()) };
        (position != RSBYTEOFFSET_EOF).then_some(position)
    })
    .collect();
    assert_eq!(positions, [11, 15]);
    drop(record);
    drop(table);
}

#[test]
fn lean_record_expiration_round_trips() {
    let mut table = table();
    let lean = put_lean(&mut table);
    let pointer = lean.pointer();
    // SAFETY: The handle pins the record, whose timestamp is accessed atomically.
    unsafe { OwnedDocumentMetadata::set_expiration(pointer, 17) };
    // SAFETY: As above.
    assert!(unsafe { OwnedDocumentMetadata::is_expired(pointer, 17) });
    table.clear_expirations();
    // SAFETY: As above.
    assert!(!unsafe { OwnedDocumentMetadata::is_expired(pointer, 17) });
}

#[test]
fn bucket_growth_is_logged() {
    init_redis();
    // Collects the formatted tracing output.
    static LOGGED: Mutex<Vec<u8>> = Mutex::new(Vec::new());
    let subscriber = tracing_subscriber::fmt()
        .with_writer(|| LOGGED.make_writer())
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .finish();
    let mut table = DocTable::new(0, NonZeroUsize::new(16).unwrap(), false);
    tracing::subscriber::with_default(subscriber, || drop(put_lean(&mut table)));
    let logged = String::from_utf8(LOGGED.lock().unwrap().clone()).unwrap();
    assert_eq!(
        logged.trim(),
        format!(
            "INFO DocTable capacity increase from 0 to {}",
            table.capacity()
        )
    );
}

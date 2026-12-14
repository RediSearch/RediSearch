/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// These tests use the C SDS implementation and DMD_Free, which Miri cannot execute.
#![cfg(not(miri))]

use std::{
    io::Cursor,
    num::NonZeroUsize,
    slice,
    sync::{
        Once,
        atomic::{AtomicU16, Ordering},
    },
};

use doc_table::{
    DocTable, KeyMapCursor, KeyMapNotReady, LegacyLoadError, MapActivation, RecordFlags,
};
use document::DocumentType;
use document_metadata::OwnedDocumentMetadata;
use ffi::RSDocumentMetadata;
use rdb_io::RdbIO;
use redisearch_rs as _;
use slots_tracker::SlotRange;
use sorting_vector::RSSortingVector;
use ttl_table::{FieldExpiration, FieldExpirations};

redis_mock::mock_or_stub_missing_redis_c_symbols!();

fn table(capacity: usize, limit: usize, track_deleted: bool) -> DocTable {
    static REDIS: Once = Once::new();
    REDIS.call_once(redis_mock::init_redis_module_mock);
    DocTable::new(capacity, NonZeroUsize::new(limit).unwrap(), track_deleted)
}

// The helpers below read a record that its handle pins and that no table edit
// changes while they run.

fn key(record: &OwnedDocumentMetadata) -> &[u8] {
    // SAFETY: The handle pins the record and its key for the borrow.
    unsafe { OwnedDocumentMetadata::key(record.pointer()) }
}

fn flags(record: &OwnedDocumentMetadata) -> RecordFlags {
    // SAFETY: The handle pins the record's initialized prefix.
    unsafe { OwnedDocumentMetadata::header(record.pointer()) }.flags
}

fn slot(record: &OwnedDocumentMetadata) -> u16 {
    // SAFETY: The handle pins the record's initialized prefix.
    unsafe { OwnedDocumentMetadata::header(record.pointer()) }.slot
}

fn key_bytes(record: &OwnedDocumentMetadata) -> usize {
    // SAFETY: The handle pins the record and its key.
    unsafe { OwnedDocumentMetadata::view(record.pointer()) }.key_bytes
}

fn payload(record: &OwnedDocumentMetadata) -> Option<Vec<u8>> {
    if !flags(record).contains(RecordFlags::HAS_PAYLOAD) {
        return None;
    }
    // SAFETY: HAS_PAYLOAD implies a full record, which the handle pins.
    let payload = unsafe { record.pointer().as_ref() }.payload;
    // SAFETY: HAS_PAYLOAD guarantees a live payload owned by the record.
    let payload = unsafe { payload.as_ref() }.unwrap();
    // SAFETY: The payload buffer holds `len` bytes.
    Some(unsafe { slice::from_raw_parts(payload.data.cast::<u8>(), payload.len) }.to_vec())
}

fn frequencies(record: &OwnedDocumentMetadata) -> (u32, u32) {
    let pointer = record.pointer().as_ptr();
    // SAFETY: The bitfields are in the initialized prefix the handle pins.
    let max_term_frequency = unsafe { RSDocumentMetadata::maxTermFreq_raw(pointer) };
    // SAFETY: As above.
    let doc_len = unsafe { RSDocumentMetadata::docLen_raw(pointer) };
    (max_term_frequency, doc_len)
}

fn ref_count(record: &OwnedDocumentMetadata) -> u16 {
    // SAFETY: The handle pins the record, whose count is only accessed atomically.
    let count = unsafe { &raw mut (*record.pointer().as_ptr()).ref_count };
    // SAFETY: The count is aligned and live while the handle exists.
    unsafe { AtomicU16::from_ptr(count) }.load(Ordering::Relaxed)
}

fn put(table: &mut DocTable, key: &[u8]) -> OwnedDocumentMetadata {
    table.put(key, 1.0, RecordFlags::empty(), None, DocumentType::Hash)
}

proptest::proptest! {
    #[test]
    fn assigned_ids_and_live_membership_match_a_model(
        limit in 1..9usize,
        operations in proptest::collection::vec(proptest::option::of(0..24u64), 1..100),
    ) {
        use std::collections::BTreeSet;
        let mut table = table(0, limit, false);
        let mut live = BTreeSet::new();
        let mut last = 0u64;
        for operation in operations {
            if let Some(id) = operation {
                assert_eq!(table.delete(id).is_some(), live.remove(&id));
            } else {
                last += 1;
                assert_eq!(put(&mut table, &last.to_le_bytes()).id(), last);
                live.insert(last);
            }
            assert_eq!(table.len(), live.len());
            assert_eq!(table.max_id(), last);
            let mut iterated: Vec<_> = table.live_ids().collect();
            iterated.sort_unstable();
            assert!(iterated.into_iter().eq(live.iter().copied()));
            for id in 0..=last + 1 {
                assert_eq!(table.exists(id), live.contains(&id));
            }
        }
        let empty = self::table(table.capacity(), limit, false);
        for id in live {
            assert!(table.delete(id).is_some());
        }
        assert_eq!(table.memory_usage(), empty.memory_usage());
        assert_eq!(table.sortables_memory_usage(), empty.sortables_memory_usage());
    }
}

#[test]
fn retained_metadata_outlives_unlink_and_table() {
    let mut table = table(1, 1, false);
    let first = put(&mut table, b"first");
    let second = put(&mut table, b"second\0key");
    let borrowed = table.borrow(2).unwrap();
    let unlinked = table.delete(2).unwrap();
    assert!(table.borrow(2).is_none());
    drop(unlinked);
    drop(second);
    drop(table);
    assert_eq!(key(&borrowed), b"second\0key");
    assert!(flags(&borrowed).contains(RecordFlags::DELETED));
    assert_eq!(key(&first), b"first");
    assert_eq!(ref_count(&first), 1);
}

#[test]
fn bucket_growth_preserves_heads_and_stops_at_the_limit() {
    let mut table = table(0, 8, false);
    for (id, capacity) in [2, 4, 4, 7, 7, 7, 8, 8, 8].into_iter().enumerate() {
        let id = id as u64 + 1;
        let record = put(&mut table, &id.to_le_bytes());
        assert_eq!(table.capacity(), capacity);
        assert_eq!(table.bucket_head((id % 8) as usize), Some(record.pointer()));
    }
    assert_eq!(table.max_size(), 8);
    assert_eq!(table.bucket_index(8), 0);
    assert_eq!(table.bucket_index(11), 3);
    assert_eq!(table.bucket_index(6), 6);
}

#[test]
fn payload_updates_keep_the_slot_and_account_only_owned_bytes() {
    let mut table = table(4, 4, false);
    put(&mut table, b"lean");
    let reserved = table.put(
        b"reserved",
        1.0,
        RecordFlags::PAYLOAD_SLOT,
        None,
        DocumentType::Hash,
    );
    let header = OwnedDocumentMetadata::PAYLOAD_HEADER_BYTES;
    let base = table.memory_usage();
    assert!(!table.set_payload(1, Some(b"x")));
    assert!(table.set_payload(2, Some(b"a\0b")));
    assert_eq!(table.memory_usage(), base + header + 3);
    assert!(table.set_payload(2, Some(b"x")));
    assert_eq!(table.memory_usage(), base + header + 1);
    assert!(table.set_payload(2, None));
    assert_eq!(table.memory_usage(), base);
    assert!(flags(&reserved).contains(RecordFlags::PAYLOAD_SLOT));
    assert!(table.set_payload(2, Some(b"")));
    assert_eq!(payload(&reserved).as_deref(), Some(b"".as_slice()));
    assert_eq!(table.memory_usage(), base + header);
    let supplied = table.put(
        b"k",
        1.0,
        RecordFlags::empty(),
        Some(b"ab"),
        DocumentType::Hash,
    );
    assert_eq!(payload(&supplied).as_deref(), Some(b"ab".as_slice()));
    assert_eq!(
        table.memory_usage(),
        base + header
            + OwnedDocumentMetadata::FULL_RECORD_BYTES
            + key_bytes(&supplied)
            + header
            + 2
    );
}

#[test]
fn deletions_and_sortables_update_memory_counters() {
    let mut table = table(1000, 1000, true);
    assert_eq!(table.memory_usage(), 8096);
    let record = put(&mut table, b"a\0b");
    let lean = OwnedDocumentMetadata::LEAN_RECORD_BYTES;
    assert_eq!(table.memory_usage(), 8096 + lean + key_bytes(&record));
    let mut values = RSSortingVector::new(2);
    values.try_insert_num(1, 2.5).unwrap();
    let bytes = values.get_memory_size();
    assert!(table.set_sorting_vector(1, values));
    assert_eq!(table.sortables_memory_usage(), bytes);
    assert!(table.set_sorting_vector(1, RSSortingVector::empty()));
    assert_eq!(table.sortables_memory_usage(), 0);
    let replacement = RSSortingVector::new(3);
    let replacement_bytes = replacement.get_memory_size();
    assert!(table.set_sorting_vector(1, replacement));
    assert_eq!(table.sortables_memory_usage(), replacement_bytes);
    table.rename(1, b"longer-key");
    assert_eq!(table.memory_usage(), 8096 + lean + key_bytes(&record));
    drop(table.delete(1).unwrap());
    assert_eq!(table.memory_usage(), 8096);
    assert_eq!(table.sortables_memory_usage(), 0);
    table.deleted_ids_mut().unwrap().record(9);
    assert_eq!(
        table.deleted_ids().unwrap().iter().collect::<Vec<_>>(),
        [1, 9]
    );
    table.stop_tracking_deleted();
    put(&mut table, b"key");
    drop(table.delete(2).unwrap());
    assert!(table.deleted_ids().is_none());
}

#[test]
fn key_map_backfill_resumes_after_mutations() {
    let mut table = table(1, 1, false);
    assert_eq!(table.key_map_memory_usage(), 0);
    for key in [b"a", b"b", b"c", b"d"] {
        put(&mut table, key);
    }
    assert_eq!(table.start_key_map(), MapActivation::NeedsBackfill);
    assert!(!table.key_map_ready());
    assert!(table.key_map_memory_usage() > 1);
    let mut cursor = KeyMapCursor::default();
    // SAFETY: This empty cursor is used only with this table in the entire test.
    assert!(!unsafe { table.build_key_map_batch(&mut cursor, 1) });
    drop(table.delete(3).unwrap());
    table.rename(2, b"b\0");
    put(&mut table, b"e");
    // SAFETY: The cursor still belongs to this table.
    assert!(unsafe { table.build_key_map_batch(&mut cursor, 8) });
    assert!(table.key_map_ready());
    assert_eq!(table.id_by_key(b"a"), Ok(Some(1)));
    assert_eq!(table.id_by_key(b"b\0"), Ok(Some(2)));
    assert_eq!(table.id_by_key(b"b"), Ok(None));
    assert_eq!(table.id_by_key(b"c"), Ok(None));
    assert_eq!(table.id_by_key(b"d"), Ok(Some(4)));
    assert_eq!(table.id_by_key(b"e"), Ok(Some(5)));
    let renamed = slot(&table.borrow(2).unwrap());
    let hidden = table.add_pending(&[SlotRange {
        start: renamed,
        end: renamed,
    }]);
    assert_eq!(table.id_by_key(b"b\0"), Ok(None));
    assert!(table.remove_pending(hidden));
    assert_eq!(table.id_by_key(b"b\0"), Ok(Some(2)));
    let ready_bytes = table.key_map_memory_usage();
    for id in 6..70 {
        put(&mut table, b"reused");
        assert_eq!(table.id_by_key(b"reused"), Ok(Some(id)));
        drop(table.delete(id).unwrap());
    }
    assert_eq!(table.key_map_memory_usage(), ready_bytes);
}

#[test]
fn cancelling_backfill_releases_the_parked_record() {
    let mut table = table(1, 1, false);
    let parked = put(&mut table, b"oldest");
    put(&mut table, b"newest");
    table.start_key_map();
    let mut cursor = KeyMapCursor::default();
    // SAFETY: The empty cursor is used only with this table.
    assert!(!unsafe { table.build_key_map_batch(&mut cursor, 1) });
    // The table, the cursor and this handle each hold the oldest record.
    assert_eq!(ref_count(&parked), 3);
    drop(table);
    assert_eq!(ref_count(&parked), 2);
    drop(cursor);
    assert_eq!(ref_count(&parked), 1);
}

#[test]
fn overlapping_slot_deletions_keep_independent_cutoffs() {
    let mut table = table(2, 2, false);
    let a = slot(&put(&mut table, b"{a}0"));
    let early = table.add_pending(&[SlotRange { start: a, end: a }]);
    put(&mut table, b"{a}1");
    let b = slot(&put(&mut table, b"{b}0"));
    let later = table.add_pending(&[
        SlotRange { start: a, end: a },
        SlotRange { start: b, end: b },
    ]);
    put(&mut table, b"{a}2");

    assert!(table.has_pending());
    let usage = table.memory_usage();
    assert!(table.borrow(4).is_some());
    assert!(table.borrow(2).is_none());
    assert!(table.borrow(3).is_none());
    // Each request reports its C node, the range count and four bytes per range.
    assert!(table.remove_pending(later));
    assert_eq!(table.memory_usage(), usage - 36);
    assert!(table.borrow(1).is_none());
    assert!(table.borrow(2).is_some());
    assert!(table.borrow(3).is_some());
    assert!(table.remove_pending(early));
    assert_eq!(table.memory_usage(), usage - 36 - 32);
    assert!(!table.has_pending());
    assert!(table.borrow(1).is_some());
}

#[test]
fn live_ids_match_physical_membership() {
    let mut table = table(0, 2, true);
    let records: Vec<_> = [b"a", b"b", b"c", b"d", b"e"]
        .into_iter()
        .map(|key| put(&mut table, key))
        .collect();
    let c = slot(&records[2]);
    // Only the third key is in the hidden slot.
    assert!(records.iter().filter(|record| slot(record) == c).count() == 1);
    let hidden = table.add_pending(&[SlotRange { start: c, end: c }]);
    drop(table.delete(4).unwrap());
    assert!(table.borrow(3).is_none());
    assert!(!table.is_visible(3) && !table.is_visible(4) && table.is_visible(5));
    // Bucket ranges clamp to the two buckets and include records a pending slot hides.
    let odd: Vec<_> = table.records_in_buckets(1..9).map(|(p, _)| p).collect();
    assert_eq!(odd, [5, 3, 1].map(|id| records[id - 1].pointer()));
    assert_eq!(table.records_in_buckets(0..9).count(), 4);
    let mut ids: Vec<_> = table.live_ids().collect();
    ids.sort_unstable();
    assert_eq!(ids, [1, 2, 3, 5]);
    assert!(table.remove_pending(hidden));
}

#[test]
fn document_expiry_and_field_expiry_are_independent() {
    let mut table = table(3, 3, false);
    put(&mut table, b"a");
    let mut fields = FieldExpirations::new();
    fields.push(FieldExpiration {
        index: 2,
        point: ffi::timespec {
            tv_sec: 11,
            tv_nsec: 21,
        },
    });
    table.update_fields(1, fields);
    let record = table.borrow(1).unwrap().pointer();
    // SAFETY: The table pins the record, whose timestamp is accessed atomically.
    let set = |ns| unsafe { OwnedDocumentMetadata::set_expiration(record, ns) };
    // SAFETY: As above.
    let expired = |now| unsafe { OwnedDocumentMetadata::is_expired(record, now) };
    set(17);
    assert!(!expired(16) && expired(17));
    set(0);
    assert!(!expired(20));
    assert_eq!(
        table.field_ttls().unwrap().field_expirations(1).unwrap()[0].index,
        2
    );
    set(12);
    table.update_fields(1, FieldExpirations::new());
    assert!(table.field_ttls().is_none());
    assert!(expired(20));
    table.clear_expirations();
    assert!(!expired(20));
}

fn load(
    table: &mut DocTable,
    encoding: i32,
    fixture: impl FnOnce(&mut dyn RdbIO),
) -> Result<(), LegacyLoadError> {
    let mut bytes = Vec::new();
    let mut cursor = Cursor::new(&mut bytes);
    fixture(&mut &mut cursor);
    cursor.set_position(0);
    table.load_legacy(&mut &mut cursor, encoding, 2)
}

#[test]
fn legacy_records_follow_the_saved_encoding() {
    let mut table = table(1, 7, false);
    load(&mut table, 7, |io| {
        io.write_u64(2);
        io.write_u64(1);
        io.write_buffer(b"key\0");
        io.write_u64(RecordFlags::HAS_PAYLOAD.bits().into());
        io.write_u64(7);
        io.write_f32(0.5);
        io.write_buffer(b"a\0b\0");
    })
    .unwrap();
    let handle = table.borrow(1).unwrap();
    assert_eq!(key(&handle), b"key");
    assert_eq!(payload(&handle).as_deref(), Some(b"a\0b".as_slice()));
    assert_eq!(frequencies(&handle), (7, 7));

    let cases = [
        (1, &[][..], b"key".as_slice(), (1, 1)),
        (10, &[4, 11][..], b"key\0".as_slice(), (4, 11)),
    ];
    for (encoding, normalization, expected_key, expected_frequencies) in cases {
        let mut table = self::table(1, 7, false);
        load(&mut table, encoding, |io| {
            io.write_u64(2);
            io.write_u64(2);
            io.write_buffer(b"key\0");
            io.write_u64(RecordFlags::PAYLOAD_SLOT.bits().into());
            for &value in normalization {
                io.write_u64(value);
            }
            io.write_f32(0.25);
        })
        .unwrap();
        let handle = table.borrow(1).unwrap();
        assert!(flags(&handle).contains(RecordFlags::PAYLOAD_SLOT));
        assert_eq!(key(&handle), expected_key, "encoding {encoding}");
        assert_eq!(
            frequencies(&handle),
            expected_frequencies,
            "encoding {encoding}"
        );
    }

    let mut table = self::table(1, 7, false);
    load(&mut table, 12, |io| {
        io.write_u64(2);
        io.write_u64(9);
        io.write_u64(3);
        io.write_buffer(b"key\0");
        io.write_u64(7);
        io.write_u64(RecordFlags::HAS_SORT_VECTOR.bits().into());
        io.write_u64(4);
        io.write_u64(11);
        io.write_f32(0.125);
        io.write_u64(2);
        io.write_u64(0);
        io.write_u64(1);
        io.write_f64(3.0);
    })
    .unwrap();
    assert_eq!(table.capacity(), 3);
    assert_eq!(table.max_id(), 9);
    let handle = table.borrow(7).unwrap();
    assert_eq!(key(&handle), b"key\0");
    assert_eq!(frequencies(&handle), (4, 11));
    let mut sorted = RSSortingVector::new(2);
    sorted.try_insert_num(1, 3.0).unwrap();
    assert_eq!(table.sortables_memory_usage(), sorted.get_memory_size());
}

#[test]
fn legacy_keys_are_counted_by_length_on_every_change() {
    let mut table = table(1, 7, false);
    let empty = table.memory_usage();
    load(&mut table, 7, |io| {
        io.write_u64(2);
        io.write_u64(1);
        io.write_buffer(b"key\0");
        io.write_u64(0);
        io.write_u64(7);
        io.write_f32(0.5);
    })
    .unwrap();
    let loaded = table.memory_usage();
    table.rename(1, b"longer-key");
    assert_eq!(table.memory_usage(), loaded + 7);
    table.rename(1, b"key");
    assert_eq!(table.memory_usage(), loaded);
    drop(table.delete(1).unwrap());
    assert_eq!(table.memory_usage(), empty);
}

#[test]
fn payload_flag_is_cleared_without_a_payload() {
    let mut table = table(4, 4, false);
    for payload in [None, Some(b"".as_slice())] {
        let record = table.put(
            b"key",
            1.0,
            RecordFlags::HAS_PAYLOAD,
            payload,
            DocumentType::Hash,
        );
        assert!(!flags(&record).contains(RecordFlags::HAS_PAYLOAD));
        assert_eq!(self::payload(&record), None);
    }
}

#[test]
fn legacy_bucket_capacity_changes_only_when_needed() {
    for (ids, capacity) in [(vec![7], 2), (vec![7, 5], 6)] {
        let mut table = table(0, 7, false);
        load(&mut table, 12, |io| {
            io.write_u64(ids.len() as u64 + 1);
            io.write_u64(7);
            io.write_u64(7);
            for id in ids {
                io.write_buffer(b"key");
                io.write_u64(id);
                io.write_u64(0);
                io.write_u64(1);
                io.write_u64(1);
                io.write_f32(1.0);
            }
        })
        .unwrap();
        assert_eq!(table.capacity(), capacity);
    }

    let mut table = table(0, 7, false);
    load(&mut table, 12, |io| {
        io.write_u64(1);
        io.write_u64(0);
        io.write_u64(0);
    })
    .unwrap();
    assert!(table.is_empty());
    assert_eq!(table.max_size(), 7);
    assert!(matches!(
        load(&mut table, 12, |io| {
            io.write_u64(2);
            io.write_u64(1);
            io.write_u64(0);
        }),
        Err(LegacyLoadError::ZeroCapacity)
    ));
    for (max_id, max_size) in [(u64::MAX, 7), (7, u64::MAX / 2)] {
        let result = load(&mut table, 12, |io| {
            io.write_u64(1);
            io.write_u64(max_id);
            io.write_u64(max_size);
        });
        assert!(matches!(result, Err(LegacyLoadError::AllocationOverflow)));
    }
}

#[test]
fn legacy_load_discards_deleted_records_and_rejects_decode_errors() {
    for encoding in [12, 13] {
        let mut table = table(1, 1, false);
        load(&mut table, encoding, |io| {
            io.write_u64(3);
            io.write_u64(2);
            io.write_u64(1);
            for id in [1, 2] {
                io.write_buffer(b"key");
                io.write_u64(id);
                io.write_u64(
                    (RecordFlags::HAS_PAYLOAD
                        | RecordFlags::DELETED
                        | RecordFlags::HAS_SORT_VECTOR)
                        .bits()
                        .into(),
                );
                io.write_u64(1);
                io.write_u64(1);
                io.write_f32(0.5);
                if encoding == 13 {
                    io.write_buffer(b"discarded\0");
                }
                io.write_u64(2);
                io.write_u64(1);
                io.write_f64(2.5);
                io.write_u64(0);
            }
        })
        .unwrap();
        assert!(table.is_empty());
        assert!(table.deleted_ids().is_none());
        // Unlike C, the discarded records' sort values are not counted.
        assert_eq!(table.sortables_memory_usage(), 0);
    }

    let mut table = table(1, 1, false);
    assert!(matches!(
        load(&mut table, 7, |io| {
            io.write_u64(2);
            io.write_u64(1);
            io.write_buffer(b"");
        }),
        Err(LegacyLoadError::RecordIo { index: 1, .. })
    ));
    assert!(table.is_empty());
}

#[test]
fn legacy_read_failure_does_not_commit_the_incomplete_record() {
    let mut table = table(1, 1, false);
    let before = table.memory_usage();
    assert!(matches!(
        load(&mut table, 12, |io| {
            io.write_u64(2);
            io.write_u64(1);
            io.write_u64(1);
            io.write_buffer(b"key");
            io.write_u64(1);
            io.write_u64(
                (RecordFlags::HAS_PAYLOAD | RecordFlags::HAS_SORT_VECTOR)
                    .bits()
                    .into(),
            );
            io.write_u64(4);
            io.write_u64(7);
            io.write_f32(0.5);
            io.write_buffer(b"a\0b\0");
            io.write_u64(1);
            io.write_u64(2);
        }),
        Err(LegacyLoadError::RecordIo { index: 1, .. })
    ));
    assert_eq!(table.memory_usage(), before);
    assert!(!table.exists(1));
    assert_eq!(table.sortables_memory_usage(), 0);
}

#[test]
fn key_lookup_without_a_ready_map_is_an_error() {
    let mut table = table(1, 1, false);
    put(&mut table, b"key");
    assert_eq!(table.id_by_key(b"key"), Err(KeyMapNotReady));
}

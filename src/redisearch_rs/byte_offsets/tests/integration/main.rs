/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use byte_offsets::{ByteOffsets, ByteOffsetsBuilder};
use varint::VectorWriter;

/// Build field ranges independently of the byte encoder.
fn document(fields: &[(u16, u32, &[u32])]) -> ByteOffsets {
    let mut offsets = ByteOffsetsBuilder::default();
    let mut writer = VectorWriter::new(16);
    for &(id, first, values) in fields {
        offsets.add_field(id, first, values.len() as u32);
        for &value in values {
            writer.write(value).unwrap();
        }
    }
    offsets.finish(writer)
}

/// Produce the legacy framing without using the loader's implementation.
fn record(fields: &[(u8, u32, u32)], bytes: &[u8]) -> Vec<u8> {
    let mut record = vec![fields.len() as u8];
    for &(id, first, last) in fields {
        record.push(id);
        record.extend(first.to_be_bytes());
        record.extend(last.to_be_bytes());
    }
    record.extend((bytes.len() as u32).to_be_bytes());
    record.extend(bytes);
    record
}

#[test]
fn missing_field_has_no_iterator() {
    let offsets = document(&[(4, 1, &[17, 38])]);
    assert!(offsets.iter(99).is_none());
}

#[test]
fn field_after_empty_field_reads_its_own_offsets() {
    let offsets = document(&[(4, 1, &[17, 38]), (8, 12, &[]), (1, 23, &[2])]);
    assert_eq!(offsets.iter(8).unwrap().next(), None);
    assert_eq!(offsets.iter(1).unwrap().take(2).collect::<Vec<_>>(), [2]);
}

#[test]
fn loaded_empty_field_has_no_offsets() {
    let empty = ByteOffsets::load(&record(&[(8, 12, 11)], &[])).unwrap();
    assert_eq!(empty.iter(8).unwrap().next(), None);
}

#[test]
fn first_matching_field_is_selected() {
    let offsets = document(&[(4, 10, &[30]), (7, 1, &[10]), (7, 5, &[20])]);
    let iter = offsets.iter(7).unwrap();
    assert_eq!(iter.position(), 0);
    assert_eq!(iter.take(2).collect::<Vec<_>>(), [10]);
}

#[test]
fn positions_follow_the_selected_field() {
    let offsets = document(&[(3, 1, &[90]), (9, 123, &[7, 19]), (4, 200, &[0])]);
    let mut iter = offsets.iter(9).unwrap();
    assert_eq!(iter.position(), 122);
    assert_eq!(iter.next(), Some(7));
    assert_eq!(iter.position(), 123);
    assert_eq!(iter.next(), Some(19));
    assert_eq!(iter.position(), 124);
    assert_eq!(iter.next(), None);
    assert_eq!(iter.position(), 125);
}

#[test]
fn exhaustion_is_permanent() {
    for (name, fields, id, eof_position) in [
        (
            "empty before data",
            vec![(1, 7, &[][..]), (2, 20, &[5][..])],
            1,
            7,
        ),
        ("empty at stream end", vec![(1, 7, &[][..])], 1, 6),
        (
            "range before stream end",
            vec![(1, 7, &[5][..]), (2, 20, &[2][..])],
            1,
            8,
        ),
        ("range at stream end", vec![(1, 7, &[5][..])], 1, 7),
    ] {
        let offsets = document(&fields);
        let mut iter = offsets.iter(id).unwrap();
        assert!(iter.by_ref().take(2).count() < 2, "{name}");
        assert_eq!(iter.position(), eof_position, "{name}");
        assert_eq!(iter.next(), None, "{name}");
        assert_eq!(iter.position(), eof_position, "{name}");
    }
}

#[test]
fn legacy_records_load_their_fields_and_offsets() {
    let encoded = record(
        &[(17, 0x12345678, 0x12345679), (2, 0xabcdef01, 0xabcdef00)],
        &[5, 9],
    );
    let offsets = ByteOffsets::load(&encoded).unwrap();
    let mut iter = offsets.iter(17).unwrap();
    assert_eq!(iter.position(), 0x12345677);
    assert_eq!(iter.next(), Some(5));
    assert_eq!(iter.next(), Some(14));
    assert_eq!(iter.next(), None);
    assert_eq!(offsets.iter(2).unwrap().position(), 0xabcdef00);
}

#[test]
fn trailing_bytes_are_ignored() {
    let mut encoded = record(&[(17, 1, 3)], &[5, 9]);
    encoded.extend([88, 99]);
    let offsets = ByteOffsets::load(&encoded).unwrap();
    assert_eq!(
        offsets.iter(17).unwrap().take(3).collect::<Vec<_>>(),
        [5, 14]
    );
}

#[test]
fn empty_record_has_no_fields() {
    assert!(
        ByteOffsets::load(&record(&[], &[]))
            .unwrap()
            .iter(0)
            .is_none()
    );
}

#[test]
fn truncated_records_are_rejected() {
    let encoded = record(&[(3, 8, 9); u8::MAX as usize], &[]);
    assert!(ByteOffsets::load(&encoded[..encoded.len() - 1]).is_err());
    assert!(ByteOffsets::load(&[0, 255, 255, 255, 255]).is_err());
}

#[test]
fn malformed_varints_end_iteration() {
    for (name, bytes) in [
        ("truncated", &[0x80][..]),
        ("overlong", &[0xff, 0xff, 0xff, 0xff, 0xff, 0][..]),
    ] {
        let offsets = ByteOffsets::load(&record(&[(1, 1, 1), (2, 8, 8)], bytes)).unwrap();
        assert_eq!(offsets.iter(1).unwrap().next(), None, "{name}");
        assert_eq!(offsets.iter(2).unwrap().next(), None, "{name}");
    }
}

#[test]
fn five_byte_deltas_wrap_to_u32() {
    let input = record(&[(1, 1, 1)], &[0xff, 0xff, 0xff, 0xff, 0x7f]);
    let offsets = ByteOffsets::load(&input).unwrap();
    assert_eq!(offsets.iter(1).unwrap().next(), Some(0x1020_407f));
}

// Proptest needs host randomness and filesystem access unavailable under Miri.
#[cfg(not(miri))]
mod properties {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn legacy_records_require_the_full_frame(
            fields in prop::collection::vec(any::<(u8, u32, u32)>(), 0..8),
            data in prop::collection::vec(any::<u8>(), 0..64),
        ) {
            let input = record(&fields, &data);
            for len in 0..input.len() {
                prop_assert!(ByteOffsets::load(&input[..len]).is_err(), "prefix {}", len);
            }
            prop_assert!(ByteOffsets::load(&input).is_ok());
        }

        #[test]
        fn legacy_fields_preserve_positions_and_deltas(
            id in any::<u8>(), first in 1u32..u32::MAX - 32,
            deltas in prop::collection::vec(0u8..128, 0..32),
        ) {
            let input = record(&[(id, first, first + deltas.len() as u32 - 1)], &deltas);
            let offsets = ByteOffsets::load(&input).unwrap();
            let mut iter = offsets.iter(u16::from(id)).unwrap();
            let mut sum = 0;
            for (index, delta) in deltas.iter().enumerate() {
                sum += u32::from(*delta);
                prop_assert_eq!(iter.next(), Some(sum));
                prop_assert_eq!(iter.position(), first + index as u32);
            }
            prop_assert_eq!(iter.next(), None);
        }

        #[test]
        fn field_offsets_match_written_values(
            values in prop::collection::vec(prop::collection::vec(any::<u32>(), 0..20), 1..8),
            gap in 1u32..100,
        ) {
            let mut first = 1;
            let fields: Vec<_> = values.iter().enumerate().map(|(id, values)| {
                let field = (id as u16 * 3, first, values.as_slice());
                first += values.len() as u32 + gap;
                field
            }).collect();
            let offsets = document(&fields);
            for (field, expected) in fields.iter().zip(&values) {
                prop_assert_eq!(offsets.iter(field.0).unwrap().take(expected.len() + 1).collect::<Vec<_>>(), expected.clone());
            }
        }

        #[test]
        fn accepted_legacy_records_can_be_iterated(bytes in prop::collection::vec(any::<u8>(), 0..100)) {
            if let Ok(offsets) = ByteOffsets::load(&bytes) {
                for id in 0..=255 {
                    if let Some(iter) = offsets.iter(id) {
                        prop_assert!(iter.take(bytes.len() + 1).count() <= bytes.len());
                    }
                }
            }
        }

        #[test]
        fn arbitrary_offset_data_cannot_yield_more_offsets_than_bytes(
            bytes in prop::collection::vec(any::<u8>(), 0..100),
        ) {
            let offsets = ByteOffsets::load(&record(&[(1, 1, 100), (2, 300, 400)], &bytes)).unwrap();
            for id in [1, 2] {
                prop_assert!(offsets.iter(id).unwrap().take(bytes.len() + 1).count() <= bytes.len());
            }
        }
    }
}

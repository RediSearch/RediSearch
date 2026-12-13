/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use slots_tracker::SlotRange;
use slots_tracker::slot_ranges::{contains_slot, deserialize, serialize, serialized_size};

#[test]
fn serialization_is_little_endian() {
    let ranges = [
        SlotRange {
            start: 0x1234,
            end: 0xabcd,
        },
        SlotRange {
            start: u16::MAX,
            end: 1,
        },
    ];
    let bytes = [2, 0, 0, 0, 0x34, 0x12, 0xcd, 0xab, 0xff, 0xff, 1, 0];
    assert_eq!(&*serialize(&ranges), &bytes);
    assert_eq!(deserialize(&bytes).unwrap().collect::<Vec<_>>(), ranges);
}

#[test]
fn decodes_unaligned_bytes() {
    #[repr(align(4))]
    struct Aligned([u8; 9]);
    let bytes = Aligned([0xff, 1, 0, 0, 0, 0x34, 0x12, 0xcd, 0xab]);
    assert_eq!(
        deserialize(&bytes.0[1..]).unwrap().collect::<Vec<_>>(),
        [SlotRange {
            start: 0x1234,
            end: 0xabcd
        }]
    );
}

#[test]
fn largest_count_uses_wide_size_arithmetic() {
    assert_eq!(serialized_size(u32::MAX), 17_179_869_184);
}

#[test]
fn zero_count_decodes_to_empty_iterator() {
    assert_eq!(deserialize(&[0; 4]).unwrap().len(), 0);
}

#[test]
fn malformed_lengths_are_rejected() {
    for (name, bytes) in [
        ("empty", &b""[..]),
        ("short header", &[0, 0, 0]),
        ("truncated range", &[1, 0, 0, 0, 1, 2, 3]),
        ("trailing byte", &[0, 0, 0, 0, 0]),
        ("huge count", &[255, 255, 255, 255]),
    ] {
        assert!(deserialize(bytes).is_none(), "{name}");
    }
}

#[test]
fn membership_includes_endpoints_and_excludes_gaps() {
    let ranges = [
        SlotRange {
            start: 100,
            end: 200,
        },
        SlotRange { start: 0, end: 0 },
        SlotRange {
            start: u16::MAX,
            end: u16::MAX,
        },
        SlotRange {
            start: 350,
            end: 300,
        },
    ];
    for (slot, expected) in [
        (0, true),
        (99, false),
        (100, true),
        (150, true),
        (200, true),
        (201, false),
        (325, false),
        (65535, true),
    ] {
        assert_eq!(contains_slot(&ranges, slot), expected, "slot {slot}");
    }
    assert!(!contains_slot(&[], 0));
}

// Proptest persists failures to the file system, which Miri's isolation forbids.
#[cfg(not(miri))]
mod properties {
    use super::*;
    use proptest::prelude::*;

    fn ranges() -> impl Strategy<Value = Vec<SlotRange>> {
        prop::collection::vec((any::<u16>(), any::<u16>()), 0..64).prop_map(|pairs| {
            pairs
                .into_iter()
                .map(|(start, end)| SlotRange { start, end })
                .collect()
        })
    }

    proptest! {
        #[test]
        fn round_trip_preserves_every_range(ranges in ranges()) {
            let bytes = serialize(&ranges);
            let decoded = deserialize(&bytes).unwrap().collect::<Vec<_>>();
            prop_assert_eq!(decoded, ranges);
        }

        #[test]
        fn size_matches_range_count(ranges in ranges()) {
            let expected = 4 + ranges.len() * 4;
            prop_assert_eq!(serialized_size(ranges.len() as u32), expected);
            prop_assert_eq!(serialize(&ranges).len(), expected);
        }

        #[test]
        fn deserialization_rejects_inexact_lengths(ranges in ranges(), extra in prop::collection::vec(any::<u8>(), 1..8)) {
            let bytes = serialize(&ranges);
            prop_assert!(deserialize(&bytes[..bytes.len() - 1]).is_none());
            let mut trailing = bytes.into_vec();
            trailing.extend(extra);
            prop_assert!(deserialize(&trailing).is_none());
        }

        #[test]
        fn membership_is_inclusive_union(ranges in ranges(), arbitrary in any::<u16>()) {
            for slot in std::iter::once(arbitrary).chain(ranges.iter().flat_map(|r| [r.start, r.end, r.start.wrapping_sub(1), r.end.wrapping_add(1)])) {
                let expected = ranges.iter().any(|r| (r.start..=r.end).contains(&slot));
                prop_assert_eq!(contains_slot(&ranges, slot), expected);
            }
        }
    }
}

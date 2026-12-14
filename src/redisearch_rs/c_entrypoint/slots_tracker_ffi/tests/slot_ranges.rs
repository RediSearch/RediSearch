/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use redis_mock::allocator::free_shim;
use slots_tracker::{SlotRange, SlotRangeArray};
use slots_tracker_ffi::{
    SlotRangeArray_Clone, SlotRangeArray_SizeOf, SlotRangesArray_Deserialize,
    SlotRangesArray_Serialize,
};
use std::ptr;

redis_mock::mock_or_stub_missing_redis_c_symbols!();

/// An initialized native array with one trailing range.
#[derive(Debug, PartialEq, Eq)]
#[repr(C)]
struct Native {
    /// Number of initialized trailing ranges.
    count: i32,
    /// Storage for the single range used by these ownership tests.
    ranges: [SlotRange; 1],
}

#[test]
fn returned_ranges_outlive_their_source() {
    let expected = Native {
        count: 1,
        ranges: [SlotRange {
            start: 0x1234,
            end: 0xabcd,
        }],
    };
    let (cloned, serialized, snapshot) = {
        let source = Box::new(Native {
            count: expected.count,
            ranges: expected.ranges,
        });
        let source_pointer = ptr::from_ref(source.as_ref()).cast::<SlotRangeArray>();
        // SAFETY: 1, 2. `source` holds an aligned initialized header and one immutable trailing range.
        let cloned = unsafe { SlotRangeArray_Clone(source_pointer) };
        // SAFETY: 1, 2. The same initialized source remains live and immutable for this call.
        let serialized = unsafe { SlotRangesArray_Serialize(source_pointer) };
        // SAFETY: Serialize transfers an initialized eight-byte buffer; copy it before source drops.
        let snapshot = unsafe { serialized.cast::<[u8; 8]>().read() };
        (cloned, serialized, snapshot)
    };
    // SAFETY: Serialize transfers an owned buffer of exactly eight initialized bytes.
    assert_eq!(
        unsafe { std::slice::from_raw_parts(serialized.cast::<u8>(), SlotRangeArray_SizeOf(1)) },
        &snapshot
    );
    // SAFETY: Clone transfers an aligned initialized header and one trailing range.
    assert_eq!(unsafe { cloned.cast::<Native>().as_ref() }, Some(&expected));
    for pointer in [cloned.cast(), serialized.cast()] {
        // SAFETY: 1. Each result transfers a distinct live allocation from MockAllocator to C.
        unsafe { free_shim(pointer) };
    }
}

#[test]
fn unaligned_serialized_input_is_copied_into_owned_ranges() {
    let decoded = {
        #[repr(align(4))]
        struct UnalignedInput([u8; 9]);
        let mut source = Box::new(UnalignedInput([0; 9]));
        source.0[1..].copy_from_slice(&[1, 0, 0, 0, 0x34, 0x12, 0xcd, 0xab]);
        // SAFETY: 1. The offset slice is initialized and immutable for this call; byte alignment suffices.
        unsafe { SlotRangesArray_Deserialize(source.0[1..].as_ptr().cast(), 8) }
    };
    assert_eq!(
        // SAFETY: Deserialize transfers an aligned initialized header and one trailing range.
        unsafe { decoded.cast::<Native>().as_ref() },
        Some(&Native {
            count: 1,
            ranges: [SlotRange {
                start: 0x1234,
                end: 0xabcd,
            }],
        })
    );
    // SAFETY: 1. Deserialize transfers a live allocation from MockAllocator to C.
    unsafe { free_shim(decoded.cast()) };
}

#[test]
fn null_buffer_with_zero_length_is_rejected() {
    // SAFETY: 1. Zero length permits a null buffer and performs no memory access.
    assert!(unsafe { SlotRangesArray_Deserialize(ptr::null(), 0) }.is_null());
}

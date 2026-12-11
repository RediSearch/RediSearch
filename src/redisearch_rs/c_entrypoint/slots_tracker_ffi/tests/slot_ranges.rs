/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use slots_tracker::{SlotRange, SlotRangeArray};
use slots_tracker_ffi::{
    SlotRangeArray_Clone, SlotRangeArray_ContainsSlot, SlotRangeArray_SizeOf,
    SlotRangesArray_Deserialize, SlotRangesArray_Serialize,
};
use std::ptr;

#[test]
fn returned_ranges_outlive_their_source() {
    #[repr(C)]
    struct Native {
        count: i32,
        ranges: [SlotRange; 1],
    }
    let expected = [1, 0, 0, 0, 0x34, 0x12, 0xcd, 0xab];
    let (cloned, serialized) = {
        let source = Box::new(Native {
            count: 1,
            ranges: [SlotRange {
                start: 0x1234,
                end: 0xabcd,
            }],
        });
        let source_pointer = ptr::from_ref(source.as_ref()).cast::<SlotRangeArray>();
        // SAFETY: 1, 2. `source` holds an aligned initialized header and one immutable trailing range.
        let cloned = unsafe { SlotRangeArray_Clone(source_pointer) };
        // SAFETY: 1, 2. The same initialized source remains live and immutable for this call.
        let serialized = unsafe { SlotRangesArray_Serialize(source_pointer) };
        (cloned, serialized)
    };
    // SAFETY: Clone transfers a Box of two initialized native words with exclusive ownership.
    let cloned = unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(cloned.cast::<u32>(), 2)) };
    // SAFETY: Serialize transfers a Box of exactly eight bytes; it has no other owner.
    let serialized =
        unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(serialized.cast::<u8>(), 8)) };
    assert_eq!(&*serialized, &expected);
    assert_eq!(SlotRangeArray_SizeOf(1), expected.len());
    // SAFETY: 1, 2. `cloned` owns an initialized aligned header and one immutable trailing range.
    assert!(unsafe { SlotRangeArray_ContainsSlot(cloned.as_ptr().cast(), 0x5678) });

    let decoded = {
        #[repr(align(4))]
        struct UnalignedInput([u8; 9]);
        let mut source = Box::new(UnalignedInput([0; 9]));
        source.0[1..].copy_from_slice(&expected);
        // SAFETY: 1. The offset slice is initialized and immutable for this call; byte alignment suffices.
        unsafe { SlotRangesArray_Deserialize(source.0[1..].as_ptr().cast(), 8) }
    };
    // SAFETY: Deserialize transfers a Box of two initialized native words with exclusive ownership.
    let decoded = unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(decoded.cast::<u32>(), 2)) };
    assert_eq!(decoded, cloned);
}

#[test]
fn null_buffer_with_zero_length_is_rejected() {
    // SAFETY: 1. Zero length permits a null buffer and performs no memory access.
    assert!(unsafe { SlotRangesArray_Deserialize(ptr::null(), 0) }.is_null());
}

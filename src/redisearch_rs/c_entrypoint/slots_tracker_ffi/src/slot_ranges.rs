/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! C-owned slot-range arrays and byte buffers.

use super::parse_slot_ranges;
use slots_tracker::{SlotRange, SlotRangeArray, slot_ranges};
use std::{ffi::c_char, ptr};

const _: () = assert!(align_of::<SlotRangeArray>() <= align_of::<u32>());

/// Internal argument carrying the coordinator's requested slots.
#[cheadergen::config(export)]
pub const SLOTS_STR: &str = "_SLOTS_INFO";

/// Transfers initialized native words to C, which frees them with `rm_free`.
pub(super) fn into_slot_range_array(
    ranges: impl ExactSizeIterator<Item = SlotRange>,
) -> *mut SlotRangeArray {
    let count = i32::try_from(ranges.len()).expect("range count must fit in the native i32 count");
    let words: Box<[u32]> = std::iter::once(count as u32)
        .chain(ranges.map(|range| zerocopy::transmute!(range)))
        .collect();
    Box::into_raw(words).cast()
}

/// Returns the native and serialized size of an array with `num_ranges` ranges.
#[unsafe(no_mangle)]
pub const extern "C" fn SlotRangeArray_SizeOf(num_ranges: u32) -> usize {
    slot_ranges::serialized_size(num_ranges)
}

/// Returns an independent native array owned by C and freed with `rm_free`.
///
/// # Panics
///
/// Panics if `src` is null or its count is negative, aborting at this C boundary.
///
/// # Safety
///
/// 1. `src` must point to an aligned, initialized [`SlotRangeArray`] with a nonnegative count.
/// 2. Its header and trailing ranges must be [valid] for reads and remain immutable during this call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn SlotRangeArray_Clone(src: *const SlotRangeArray) -> *mut SlotRangeArray {
    // SAFETY: 1, 2. The source satisfies the native array and read-lifetime requirements.
    let ranges = unsafe { parse_slot_ranges(src) };
    into_slot_range_array(ranges.iter().copied())
}

/// Returns an independent little-endian byte buffer owned by C and freed with `rm_free`.
///
/// Its length is [`SlotRangeArray_SizeOf`] applied to the source count.
///
/// # Panics
///
/// Panics if `slot_range_array` is null or its count is negative, aborting at this C boundary.
///
/// # Safety
///
/// 1. `slot_range_array` must point to an aligned, initialized [`SlotRangeArray`] with a nonnegative count.
/// 2. Its header and trailing ranges must be [valid] for reads and remain immutable during this call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn SlotRangesArray_Serialize(
    slot_range_array: *const SlotRangeArray,
) -> *mut c_char {
    // SAFETY: 1, 2. The source satisfies the native array and read-lifetime requirements.
    let ranges = unsafe { parse_slot_ranges(slot_range_array) };
    Box::into_raw(slot_ranges::serialize(ranges)).cast()
}

/// Returns an independent native array owned by C and freed with `rm_free`, or null on malformed input.
///
/// Serialized bytes need no native alignment. A null `buf` with zero `buf_len` is not dereferenced;
/// like any input shorter than the header, it returns null.
///
/// # Panics
///
/// Panics if the decoded range count exceeds [`i32::MAX`], aborting at this C boundary.
///
/// # Safety
///
/// 1. For a nonzero `buf_len`, `buf` must be non-null and [valid] for reads of `buf_len` initialized
///    bytes in one allocation, remain immutable during this call, and `buf_len` must not exceed
///    [`isize::MAX`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn SlotRangesArray_Deserialize(
    buf: *const c_char,
    buf_len: usize,
) -> *mut SlotRangeArray {
    let bytes = if buf_len == 0 {
        &[]
    } else {
        super::debug_assert_slice_metadata(buf, buf_len);
        // SAFETY: 1. A nonempty buffer is readable, initialized, immutable and fits within isize.
        unsafe { std::slice::from_raw_parts(buf.cast::<u8>(), buf_len) }
    };
    let Some(ranges) = slot_ranges::deserialize(bytes) else {
        return ptr::null_mut();
    };
    into_slot_range_array(ranges)
}

/// Returns whether any range includes `slot`, including either endpoint.
///
/// # Panics
///
/// Panics if `slot_ranges` is null or its count is negative, aborting at this C boundary.
///
/// # Safety
///
/// 1. `slot_ranges` must point to an aligned, initialized [`SlotRangeArray`] with a nonnegative count.
/// 2. Its header and trailing ranges must be [valid] for reads and remain immutable during this call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn SlotRangeArray_ContainsSlot(
    slot_ranges: *const SlotRangeArray,
    slot: u16,
) -> bool {
    // SAFETY: 1, 2. The source satisfies the native array and read-lifetime requirements.
    let ranges = unsafe { parse_slot_ranges(slot_ranges) };
    slot_ranges::contains_slot(ranges, slot)
}

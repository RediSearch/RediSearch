/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! C handles for document byte offsets, writers and borrowed cursors.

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

use byte_offsets::{ByteOffsets, ByteOffsetsBuilder, OffsetIterator};
use c_ffi_utils::opaque::Size;
use redis_module::Status;
use std::{ffi::c_char, ptr, slice};
use varint::VectorWriter;

/// Document offsets owned by C and released by [`RSByteOffsets_Free`].
pub struct RSByteOffsets(ByteOffsets);

/// Field ranges owned by the indexing context until the document is committed.
pub struct RSByteOffsetsBuilder(ByteOffsetsBuilder);

/// Stack storage for an [`OffsetIterator`] that borrows document byte offsets.
#[cheadergen::config(export)]
#[repr(C, align(8))]
pub struct RSByteOffsetIterator(Size<32>);

const _: () = {
    assert!(size_of::<RSByteOffsetIterator>() == size_of::<OffsetIterator<'_>>());
    assert!(align_of::<RSByteOffsetIterator>() == align_of::<OffsetIterator<'_>>());
};

/// Sentinel returned by [`RSByteOffsetIterator_Next`] when exhausted.
#[cheadergen::config(export)]
pub const RSBYTEOFFSET_EOF: u32 = u32::MAX;

#[track_caller]
fn debug_assert_non_null<T>(pointer: *const T) {
    debug_assert!(!pointer.is_null());
}

/// Create an empty builder. Consume it with [`ByteOffsetWriter_Move`] or [`RSByteOffsetsBuilder_Free`].
#[unsafe(no_mangle)]
pub extern "C" fn NewByteOffsets() -> *mut RSByteOffsetsBuilder {
    Box::into_raw(Box::new(
        RSByteOffsetsBuilder(ByteOffsetsBuilder::default()),
    ))
}

/// Release a builder when indexing abandons the document.
///
/// # Safety
/// 1. `builder` must be the non-null pointer from [`NewByteOffsets`], still solely owned by the caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSByteOffsetsBuilder_Free(builder: *mut RSByteOffsetsBuilder) {
    debug_assert_non_null(builder);
    // SAFETY: 1. The caller transfers the builder box without any active borrows.
    drop(unsafe { Box::from_raw(builder) });
}

/// Release document byte offsets and their storage.
///
/// # Safety
/// 1. `offsets` must be the non-null pointer returned by [`ByteOffsetWriter_Move`] or
///    [`LoadByteOffsets`], still owned by the caller with no active borrows or iterators.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSByteOffsets_Free(offsets: *mut RSByteOffsets) {
    debug_assert_non_null(offsets);
    // SAFETY: 1. The caller transfers the sole ownership of a live Rust box.
    drop(unsafe { Box::from_raw(offsets) });
}

/// Append a completed field's token range, as in [`ByteOffsetsBuilder::add_field`].
///
/// # Safety
/// 1. `builder` must point to a live [`RSByteOffsetsBuilder`] exclusively accessible for this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSByteOffsets_AddField(
    builder: *mut RSByteOffsetsBuilder,
    id: u16,
    first: u32,
    count: u32,
) {
    // SAFETY: 1. The live allocation is uniquely borrowed by this call.
    let builder = unsafe { builder.as_mut() }.expect("offset builder is non-null");
    builder.0.add_field(id, first, count);
}

/// Load owned document offsets from a legacy record. Return null on truncation or null data.
///
/// # Safety
/// 1. If `data` is non-null, `len` must be at most [`isize::MAX`] and `data` must be [valid] for
///    reads of `len` initialized bytes in a single allocation, with no writes during this call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn LoadByteOffsets(data: *const c_char, len: usize) -> *mut RSByteOffsets {
    if data.is_null() {
        return ptr::null_mut();
    }
    // SAFETY: 1. The caller provides a readable initialized range, borrowed for this call.
    let bytes = unsafe { slice::from_raw_parts(data.cast::<u8>(), len) };
    ByteOffsets::load(bytes).map_or(ptr::null_mut(), |offsets| {
        Box::into_raw(Box::new(RSByteOffsets(offsets)))
    })
}

/// Consume the builder and writer, clear the writer slot and return the finished document offsets.
///
/// # Safety
/// 1. `slot` must be exclusively accessible and hold a pointer to a boxed [`VectorWriter`]
///    solely owned by the slot.
/// 2. `builder` must be the non-null pointer from [`NewByteOffsets`], still solely owned by the
///    caller and disjoint from the slot and its writer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ByteOffsetWriter_Move(
    slot: *mut *mut VectorWriter,
    builder: *mut RSByteOffsetsBuilder,
) -> *mut RSByteOffsets {
    // SAFETY: 1. The initialized slot is uniquely borrowed by this call.
    let slot = unsafe { slot.as_mut() }.expect("writer slot is non-null");
    let writer = std::mem::take(slot);
    debug_assert_non_null(writer);
    // SAFETY: 1. The cleared slot transferred ownership of the live Rust box.
    let writer = unsafe { Box::from_raw(writer) };
    debug_assert_non_null(builder);
    // SAFETY: 2. The caller transfers the builder box without any active borrows.
    let builder = unsafe { Box::from_raw(builder) };
    Box::into_raw(Box::new(RSByteOffsets(builder.0.finish(*writer))))
}

/// Initialize a cursor for `id`, returning `REDISMODULE_ERR` if the field is absent.
///
/// # Safety
/// 1. `offsets` must point to live [`RSByteOffsets`] kept immutable for as long as the cursor is used.
/// 2. `out` must point to aligned, exclusively writable storage for an [`RSByteOffsetIterator`],
///    disjoint from the document. It may be uninitialized.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSByteOffset_Iterate(
    offsets: *const RSByteOffsets,
    id: u16,
    out: *mut RSByteOffsetIterator,
) -> i32 {
    debug_assert_non_null(out);
    // SAFETY: 1. The caller keeps the document alive and shared for the resulting iterator.
    let offsets = unsafe { offsets.as_ref() }.expect("document offsets are non-null");
    let Some(iter) = offsets.0.iter(id) else {
        return Status::Err as i32;
    };
    // SAFETY: 2. The destination is writable with matching size and alignment. The cursor needs no drop.
    unsafe { out.cast::<OffsetIterator<'_>>().write(iter) };
    Status::Ok as i32
}

/// Advance the cursor, or return [`RSBYTEOFFSET_EOF`].
///
/// # Safety
/// 1. `iter` must point to an exclusively accessible cursor initialized by a successful
///    [`RSByteOffset_Iterate`]. The document it borrows must remain live and immutable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSByteOffsetIterator_Next(iter: *mut RSByteOffsetIterator) -> u32 {
    // SAFETY: 1. Iterate stored a live OffsetIterator, and this call has exclusive access to it.
    let iter =
        unsafe { iter.cast::<OffsetIterator<'_>>().as_mut() }.expect("cursor is initialized");
    iter.next().unwrap_or(RSBYTEOFFSET_EOF)
}

/// Read the cursor's token position, as in [`OffsetIterator::position`].
///
/// # Safety
/// 1. `iter` must point to a cursor initialized by a successful [`RSByteOffset_Iterate`],
///    with neither the cursor nor its live document mutated during this call.
#[unsafe(no_mangle)]
pub const unsafe extern "C" fn RSByteOffsetIterator_Pos(iter: *const RSByteOffsetIterator) -> u32 {
    // SAFETY: 1. Iterate stored a live OffsetIterator that remains shared for this call.
    let iter =
        unsafe { iter.cast::<OffsetIterator<'_>>().as_ref() }.expect("cursor is initialized");
    iter.position()
}

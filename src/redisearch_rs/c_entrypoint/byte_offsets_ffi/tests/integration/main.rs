/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use byte_offsets_ffi::*;
use redis_module::Status;
use std::mem::MaybeUninit;
use varint::VectorWriter;

#[test]
fn cursor_reads_moved_offsets_after_writer_is_consumed() {
    let builder = NewByteOffsets();
    let mut writer = VectorWriter::new(16);
    writer.write(513).unwrap();
    let mut writer = Box::into_raw(Box::new(writer));
    // SAFETY: 1. This test owns the builder with no active borrows.
    unsafe { RSByteOffsets_AddField(builder, 3, 11, 1) };
    // SAFETY: 1, 2. The slot owns the writer box and the test transfers its separate builder box.
    let offsets = unsafe { ByteOffsetWriter_Move(&raw mut writer, builder) };
    assert!(writer.is_null());

    {
        let mut cursor = MaybeUninit::<RSByteOffsetIterator>::uninit();
        let cursor = cursor.as_mut_ptr();
        // SAFETY: 1, 2. The document outlives the cursor unchanged, and the cursor slot is
        // aligned, writable and independent of the document.
        assert_eq!(
            unsafe { RSByteOffset_Iterate(offsets, 3, cursor) },
            Status::Ok as i32
        );
        // SAFETY: 1. Successful iteration initialized the cursor; both objects still live.
        assert_eq!(unsafe { RSByteOffsetIterator_Next(cursor) }, 513);
        // SAFETY: 1. The initialized cursor and its document are shared for this read.
        assert_eq!(unsafe { RSByteOffsetIterator_Pos(cursor) }, 11);
    }
    // SAFETY: 1. The cursor is gone and this test still owns the document.
    unsafe { RSByteOffsets_Free(offsets) };
}

#[test]
fn legacy_loader_returns_a_handle_only_for_complete_records() {
    let truncated = [1u8];
    for (name, ptr, len) in [
        ("null", std::ptr::null(), 0),
        ("truncated", truncated.as_ptr().cast(), truncated.len()),
    ] {
        // SAFETY: 1. The pointer is null or points to the live, shared `truncated` array.
        assert!(unsafe { LoadByteOffsets(ptr, len) }.is_null(), "{name}");
    }
    let empty = [0u8; 5];
    // SAFETY: 1. The pointer and length describe the live, shared `empty` array.
    let offsets = unsafe { LoadByteOffsets(empty.as_ptr().cast(), empty.len()) };
    assert!(!offsets.is_null());
    // SAFETY: 1. The loader returned this owned handle, and it has no active borrows.
    unsafe { RSByteOffsets_Free(offsets) };
}

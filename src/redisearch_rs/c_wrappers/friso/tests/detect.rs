/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Native Friso cannot run under Miri.
#![cfg(not(miri))]

use friso::Task;
use std::ffi::CString;
use tokenize_cn::Segments;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

#[test]
fn detect_mode_preserves_offsets_after_incomplete_lookahead() {
    redis_mock::init_redis_module_mock();
    let mut task = Task::new(Some(c"tests/fixtures/detect.ini"));
    let input = CString::new(["火".as_bytes(), &[0xe7, 0x8c]].concat()).unwrap();
    // SAFETY: 1. The input is initialized, NUL-terminated, and lives through the source borrow.
    unsafe { task.bind(input.as_ptr().cast_mut()) };
    // SAFETY: 1. The bound input remains live, readable and unchanged during segmentation.
    let mut source = unsafe { task.source() };
    assert_eq!(source.next().unwrap().raw, 0.."火".len());
    assert_eq!(source.word(), "火".as_bytes());
    assert!(source.next().is_none());
}

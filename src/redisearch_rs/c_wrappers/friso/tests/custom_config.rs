/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Native Friso cannot run under Miri. This test gets its own binary because the first
// task fixes the dictionary configuration for the process.
#![cfg(not(miri))]

use friso::Task;
use tokenize_cn::Segments;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

#[test]
fn uses_the_custom_dictionary_without_splitting_letter_digit_terms() {
    redis_mock::init_redis_module_mock();
    let mut task = Task::new(Some(c"tests/fixtures/friso.ini"));
    let text = c"火星猫 qq2013";
    // SAFETY: 1. Static text is readable through its NUL during the bind.
    unsafe { task.bind(text.as_ptr().cast_mut()) };
    // SAFETY: 1. The same static text stays readable and unchanged throughout the scan.
    let mut source = unsafe { task.source() };
    assert_eq!(source.next().unwrap().raw, 0..9);
    assert_eq!(source.word(), "火星猫".as_bytes());
    assert_eq!(source.next().unwrap().raw, 10..16);
    assert_eq!(source.word(), b"qq2013");
    assert!(source.next().is_none());
    drop(source);
    let mut later = Task::new(None);
    drop(task);
    // SAFETY: 1. Static text remains readable through its NUL during the call.
    unsafe { later.bind(text.as_ptr().cast_mut()) };
    // SAFETY: 1. The bound static text remains readable and unchanged during the scan.
    let mut source = unsafe { later.source() };
    assert_eq!(source.next().unwrap().raw, 0..9);
    assert_eq!(source.word(), "火星猫".as_bytes());
    drop(source);
    drop(later);

    let mut fresh = Task::new(None);
    // SAFETY: 1. Static text remains readable through its NUL during the call.
    unsafe { fresh.bind(text.as_ptr().cast_mut()) };
    // SAFETY: 1. The bound static text remains readable and unchanged during the scan.
    let mut source = unsafe { fresh.source() };
    source.next().unwrap();
    assert_ne!(source.word(), "火星猫".as_bytes());
}

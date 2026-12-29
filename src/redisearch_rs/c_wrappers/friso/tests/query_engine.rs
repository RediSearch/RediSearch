/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Native Friso cannot run under Miri. The first task fixes the dictionary for the process,
// so this test runs in its own binary.
#![cfg(not(miri))]

use friso::{Task, release_query_engine};
use tokenize_cn::Segments;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

#[test]
fn retains_query_dictionary_after_every_task_is_freed_until_cleanup() {
    redis_mock::init_redis_module_mock();
    let query = Task::new(Some(c"tests/fixtures/friso.ini"));
    query.retain_for_queries();
    drop(query);

    let text = c"火星猫";
    let mut next_query = Task::new(None);
    // SAFETY: 1. Static text is readable through its NUL during the bind.
    unsafe { next_query.bind(text.as_ptr().cast_mut()) };
    // SAFETY: 1. The bound static text remains readable and unchanged during the scan.
    let mut source = unsafe { next_query.source() };
    source.next().unwrap();
    assert_eq!(source.word(), "火星猫".as_bytes());
    drop(source);
    drop(next_query);

    release_query_engine();
    let mut fresh = Task::new(None);
    // SAFETY: 1. Static text is readable through its NUL during the bind.
    unsafe { fresh.bind(text.as_ptr().cast_mut()) };
    // SAFETY: 1. The bound static text remains readable and unchanged during the scan.
    let mut source = unsafe { fresh.source() };
    source.next().unwrap();
    assert_ne!(source.word(), "火星猫".as_bytes());
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use criterion::{Criterion, criterion_group, criterion_main};
use friso::Task;
use std::{hint::black_box, mem::MaybeUninit, ptr};
use tokenize_cn::Cursor;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

fn scanning(criterion: &mut Criterion) {
    // Criterion starts worker threads when it analyzes the first sample set. Start and join a
    // thread before timing either backend so glibc uses the same allocator path for both.
    std::thread::scope(|scope| {
        scope.spawn(|| {});
    });
    redis_mock::init_redis_module_mock();
    // SAFETY: Redis allocation is initialized and null resources need no lifetime.
    let owner = unsafe { ffi::NewChineseTokenizer(ptr::null_mut(), ptr::null_mut(), 0) };
    // SAFETY: The factory returned a live owner for both benchmark callbacks and eventual Free.
    let callbacks = unsafe { owner.as_ref() }.expect("Chinese tokenizer allocation");
    let start = callbacks.Start.expect("Start callback");
    let next = callbacks.Next.expect("Next callback");
    let reset = callbacks.Reset.expect("Reset callback");
    let free = callbacks.Free.expect("Free callback");
    let mut task = Task::new(None);
    let mut cursor = Cursor::default();
    for (name, mut input) in [
        (
            "chinese",
            "太初，上帝创造了天地。大地空虚混沌，还没有成形。"
                .repeat(4)
                .into_bytes(),
        ),
        (
            "mixed_escapes",
            "同时支持对 UTF-8/GBK 编码的切分，hello\\-world \\:\\:支持 foo\\ bar."
                .repeat(4)
                .into_bytes(),
        ),
    ] {
        let len = input.len();
        input.push(0);
        let text = input.as_mut_ptr().cast();
        let mut group = criterion.benchmark_group(name);
        group.bench_function("c", |b| {
            b.iter(|| {
                // SAFETY: The live owner is used sequentially, with null borrowed resources.
                unsafe { reset(owner, ptr::null_mut(), ptr::null_mut(), 0) };
                // SAFETY: The exclusive Vec contains len initialized bytes and a terminator.
                unsafe { start(owner, text, len, 0) };
                let mut token = MaybeUninit::<ffi::Token>::zeroed();
                // SAFETY: Owner and document remain live and token is exclusive writable storage.
                while unsafe { next(owner, token.as_mut_ptr()) } != 0 {
                    // SAFETY: Successful Next sets these fields and lends their backing bytes.
                    black_box(unsafe { token.assume_init_ref() });
                }
            });
        });
        group.bench_function("rust", |b| {
            b.iter(|| {
                // SAFETY: 1. The input is initialized and ends with a NUL.
                unsafe { task.bind(text) };
                let mut position = 0;
                loop {
                    // SAFETY: 1. Input remains unchanged and readable during each source borrow.
                    let mut source = unsafe { task.source() };
                    let Some(token) = cursor.next(&input[..len], &mut source, position) else {
                        break;
                    };
                    position = token.position;
                    black_box(&token);
                }
            });
        });
        group.finish();
    }
    // SAFETY: The benchmark owns the factory result and no callback still borrows it.
    unsafe { free(owner) };
}

criterion_group!(benches, scanning);
criterion_main!(benches);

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
use std::hint::black_box;
use tokenize_cn::Cursor;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

fn scanning(criterion: &mut Criterion) {
    // Match the allocator path used after Criterion starts its analysis workers.
    std::thread::scope(|scope| {
        scope.spawn(|| {});
    });
    redis_mock::init_redis_module_mock();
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
}

criterion_group!(benches, scanning);
criterion_main!(benches);

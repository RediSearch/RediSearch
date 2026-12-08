/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use criterion::{Criterion, criterion_group, criterion_main};
use friso::Dictionary;
use std::hint::black_box;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

fn loading(c: &mut Criterion) {
    redis_mock::init_redis_module_mock();
    let mut group = c.benchmark_group("builtin_dictionary");
    group.bench_function("c", |b| {
        b.iter(|| {
            let dictionary = Dictionary::default();
            // SAFETY: 1. Default creates an initialized native dictionary using the mock allocator
            // initialized above. 2. This iteration holds its only handle until loading returns.
            black_box(unsafe { ffi::ChineseDictLoad(dictionary.as_ptr()) });
        })
    });
    group.bench_function("rust", |b| {
        b.iter(|| {
            let mut dictionary = Dictionary::default();
            dictionary
                .load_builtin()
                .expect("compiled dictionary is valid");
            black_box(dictionary);
        })
    });
    group.finish();
}

criterion_group!(benches, loading);
criterion_main!(benches);

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use criterion::{Criterion, criterion_group, criterion_main};
use quantile::QuantStream;
use std::{hint::black_box, num::NonZeroUsize};

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

const COUNT: u32 = 10_000;

fn shuffled(count: u32) -> Vec<f64> {
    (0..count).map(|i| f64::from(i * 997 % count)).collect()
}

fn stream(c: &mut Criterion) {
    let ascending: Vec<f64> = (0..COUNT).map(f64::from).collect();
    let descending = ascending.iter().rev().copied().collect();
    let duplicates = (0..COUNT).map(|i| f64::from(i % 3)).collect();
    for (name, capacity, targets, values) in [
        ("small", 500, &[][..], shuffled(24)),
        ("ascending", 500, &[][..], ascending),
        ("shuffled", 500, &[][..], shuffled(COUNT)),
        ("descending", 500, &[][..], descending),
        ("duplicates", 500, &[][..], duplicates),
        ("targeted", 500, &[0.5, 0.9, 0.99][..], shuffled(COUNT)),
        ("small_buffer", 7, &[][..], shuffled(COUNT)),
    ] {
        let mut group = c.benchmark_group(name);
        group.bench_function("c", |b| {
            b.iter(|| {
                // SAFETY: targets is readable for its length, capacity is positive,
                // and the new stream is exclusively used here and freed exactly once.
                #[expect(clippy::multiple_unsafe_ops_per_block)]
                unsafe {
                    let stream = ffi::NewQuantileStream(targets.as_ptr(), targets.len(), capacity);
                    for &value in &values {
                        ffi::QS_Insert(stream, black_box(value));
                    }
                    for q in [0.5, 0.9, 0.99] {
                        black_box(ffi::QS_Query(stream, q));
                    }
                    ffi::QS_Free(stream);
                }
            })
        });
        group.bench_function("rust", |b| {
            b.iter(|| {
                let mut stream = QuantStream::new(targets, NonZeroUsize::new(capacity).unwrap());
                for &value in &values {
                    stream.insert(black_box(value));
                }
                for q in [0.5, 0.9, 0.99] {
                    black_box(stream.query(q));
                }
            })
        });
        group.finish();
    }
}

criterion_group!(benches, stream);
criterion_main!(benches);

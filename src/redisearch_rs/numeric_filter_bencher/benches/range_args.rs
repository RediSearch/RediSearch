/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{ffi::CStr, hint::black_box, ptr};

use criterion::{Criterion, criterion_group, criterion_main};
use numeric_filter::{Side, Sign, parse_bound};

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

fn range_args(c: &mut Criterion) {
    for (name, token) in [
        ("integer", c"1400"),
        ("exclusive_decimal", c"(-20.125"),
        ("scientific", c"1.2345678901234e-200"),
        ("unbounded", c"+inf"),
    ] {
        let mut group = c.benchmark_group(name);
        group.bench_function("c", |b| {
            b.iter(|| {
                let (mut inclusive, mut value) = (true, 0.0);
                // SAFETY: token is a terminated upper bound, and both outputs are writable.
                // The valid bounds never use the error pointer.
                let status = unsafe {
                    ffi::parseDoubleRange(
                        black_box(token.as_ptr()),
                        &mut inclusive,
                        &mut value,
                        0,
                        1,
                        ptr::null_mut(),
                    )
                };
                black_box((status, value, inclusive));
            });
        });
        group.bench_function("rust", |b| {
            b.iter(|| {
                // SAFETY: token keeps the NUL-terminated buffer alive for this iteration.
                let text = unsafe { CStr::from_ptr(black_box(token.as_ptr())) };
                black_box(parse_bound(text.to_bytes(), Side::Upper, Sign::Keep))
            });
        });
    }
}

criterion_group!(benches, range_args);
criterion_main!(benches);

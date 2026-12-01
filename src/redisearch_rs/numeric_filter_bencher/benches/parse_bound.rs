/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{ffi::CStr, hint::black_box};

use criterion::{Criterion, criterion_group, criterion_main};
use numeric_filter::{Endpoint, Inclusivity, Polarity, parse_bound};

extern crate redisearch_rs as _;

redis_mock::mock_or_stub_missing_redis_c_symbols!();

fn parse_c(input: &CStr, endpoint: Endpoint, polarity: Polarity) -> (i32, f64, bool) {
    let mut inclusive = true;
    let mut value = 0.;
    let is_min = i32::from(matches!(endpoint, Endpoint::Lower));
    let sign = if matches!(polarity, Polarity::Negated) {
        -1
    } else {
        1
    };
    // SAFETY: The input is NUL-terminated; both outputs are initialized and exclusive.
    // All benchmark inputs are valid bounds, so the error output is not used.
    let status = unsafe {
        ffi::parseDoubleRange(
            input.as_ptr(),
            &mut inclusive,
            &mut value,
            is_min,
            sign,
            std::ptr::null_mut(),
        )
    };
    (status, value, inclusive)
}

fn benchmarks(criterion: &mut Criterion) {
    use Endpoint::*;
    use Polarity::*;

    for (name, input, endpoint, polarity) in [
        ("integer", c"12345", Lower, AsWritten),
        ("fraction", c"(-12.3456", Upper, AsWritten),
        ("exponent", c"1.23456789e-23", Lower, Negated),
        ("infinity", c"+iNF", Lower, Negated),
        ("nan_payload", c"-NaN(payload_1)", Upper, AsWritten),
    ] {
        let bytes = input.to_bytes();
        let (status, c_value, c_inclusive) = parse_c(input, endpoint, polarity);
        let (rust_value, rust_inclusive) =
            parse_bound(bytes, endpoint, polarity).expect("valid fixture");
        assert_eq!(status, 0);
        assert!(c_value == rust_value || (c_value.is_nan() && rust_value.is_nan()));
        assert_eq!(c_value.is_sign_negative(), rust_value.is_sign_negative());
        assert_eq!(c_inclusive, rust_inclusive == Inclusivity::Inclusive);

        let mut group = criterion.benchmark_group(name);
        group.bench_function("c", |b| {
            b.iter(|| parse_c(black_box(input), black_box(endpoint), black_box(polarity)))
        });
        group.bench_function("rust", |b| {
            b.iter(|| parse_bound(black_box(bytes), black_box(endpoint), black_box(polarity)))
        });
        group.finish();
    }
}

criterion_group!(benches, benchmarks);
criterion_main!(benches);

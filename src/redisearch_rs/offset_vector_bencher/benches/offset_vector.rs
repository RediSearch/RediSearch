/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{hint::black_box, ptr};

use criterion::{Criterion, criterion_group, criterion_main};
use index_result::{OffsetIterator, RSIndexResult, RSOffsetSlice, RSQueryTerm, YieldedValues};
use varint::VectorWriter;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

/// Build a term with both one-byte and multi-byte deltas.
fn term(id: i32, first: u32, len: u32) -> RSIndexResult<'static> {
    let mut offsets = VectorWriter::new(len as usize);
    for i in 0..len {
        offsets
            .write(first + i * 3 + (i / 8) * 200)
            .expect("writes into a vector cannot fail");
    }
    RSIndexResult::build_term()
        .owned_record(
            Some(RSQueryTerm::new("token", id, 0)),
            RSOffsetSlice::from_slice(offsets.bytes()).to_owned(),
        )
        .build()
}

/// Consume the old callback stream using the same offset checksum as the Rust loop.
fn sum_c(result: &RSIndexResult<'_>) -> u64 {
    // SAFETY: The result and all its children, offsets and terms live until the callback is freed.
    let iter = unsafe { ffi::RSIndexResult_IterateOffsets(ptr::from_ref(result).cast()) };
    let next = iter.Next.expect("C initializes Next");
    let free = iter.Free.expect("C initializes Free");
    let mut sum = 0;
    loop {
        // SAFETY: The context came from the constructor and remains live; term output is optional.
        let position = unsafe { next(iter.ctx, ptr::null_mut()) };
        if position == ffi::RS_OFFSETVECTOR_EOF {
            break;
        }
        sum += u64::from(position);
    }
    // SAFETY: This is the original live context and this is its only Free call.
    unsafe { free(iter.ctx) };
    sum
}

/// Consume the new stream without retaining its terms, as scoring does.
fn sum_rust(result: &RSIndexResult<'_>) -> u64 {
    OffsetIterator::new(result)
        .map(|next| u64::from(next.position))
        .sum()
}

fn benchmarks(c: &mut Criterion) {
    let a = term(1, 2, 24);
    let b = term(2, 3, 31);
    let d = term(3, 1, 40);
    let mut inner = RSIndexResult::build_union(2).build();
    inner.push_borrowed(&a, YieldedValues::new());
    inner.push_borrowed(&b, YieldedValues::new());
    let mut nested = RSIndexResult::build_intersect(2).build();
    nested.push_borrowed(&inner, YieldedValues::new());
    nested.push_borrowed(&d, YieldedValues::new());

    for (name, result) in [("term", &a), ("nested", &nested)] {
        assert_eq!(sum_c(result), sum_rust(result));
        let mut group = c.benchmark_group(name);
        group.bench_function("c", |b| b.iter(|| black_box(sum_c(black_box(result)))));
        group.bench_function("rust", |b| {
            b.iter(|| black_box(sum_rust(black_box(result))))
        });
        group.finish();
    }
}

criterion_group!(benches, benchmarks);
criterion_main!(benches);

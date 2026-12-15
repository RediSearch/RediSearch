/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use index_result::{RSIndexResult, RSOffsetSlice, RSQueryTerm, YieldedValues};
use varint::VectorWriter;

fn term(id: i32, first: u32, stride: u32) -> RSIndexResult<'static> {
    let mut offsets = VectorWriter::new(24);
    for i in 0..24 {
        offsets
            .write(first + i * stride)
            .expect("writing to a vector cannot fail");
    }
    RSIndexResult::build_term()
        .owned_record(
            Some(RSQueryTerm::new("token", id, 0)),
            RSOffsetSlice::from_slice(offsets.bytes()).to_owned(),
        )
        .build()
}

fn benchmarks(criterion: &mut Criterion) {
    let (first, second, third) = (term(0, 4, 16), term(1, 14, 16), term(2, 20, 20));
    let mut union = RSIndexResult::build_union(2).build();
    for child in [&first, &third] {
        union.push_borrowed(child, YieldedValues::new());
    }
    let mut nested = RSIndexResult::build_intersect(2).build();
    for child in [&union, &second] {
        nested.push_borrowed(child, YieldedValues::new());
    }

    criterion.bench_function("scoring_distance/nested/rust", |b| {
        b.iter(|| black_box(&nested).min_offset_delta());
    });
    let mut out = [None; 2];
    criterion.bench_function("matched_terms/nested_capped/rust", |b| {
        b.iter(|| {
            let mut len = 0;
            for (slot, term) in out.iter_mut().zip(black_box(&nested).matched_terms()) {
                *slot = Some(term);
                len += 1;
            }
            black_box(&out);
            len
        })
    });
}

criterion_group!(benches, benchmarks);
criterion_main!(benches);

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#![warn(
    clippy::unwrap_used,
    clippy::dbg_macro,
    clippy::todo,
    clippy::unimplemented,
    clippy::print_stdout,
    clippy::panic,
    clippy::unnecessary_safety_comment,
    clippy::ptr_as_ptr,
    clippy::borrow_as_ptr,
    clippy::ref_as_ptr,
    clippy::indexing_slicing
)]

use criterion::{Criterion, criterion_group, criterion_main};
use slots_tracker::{
    SlotRange,
    slot_ranges::{contains_slot, deserialize, serialize},
};
use std::hint::black_box;

fn slot_ranges(c: &mut Criterion) {
    for count in [0_u16, 1, 16, 256] {
        let ranges: Vec<_> = (0..count)
            .map(|i| SlotRange {
                start: i * 8,
                end: i * 8 + 3,
            })
            .collect();
        let bytes = serialize(&ranges);
        let mut group = c.benchmark_group(format!("serialize/{count}"));
        group.bench_function("rust", |b| b.iter(|| serialize(black_box(&ranges))));
        group.finish();

        let mut group = c.benchmark_group(format!("deserialize/{count}"));
        group.bench_function("rust", |b| {
            b.iter(|| {
                deserialize(black_box(&bytes))
                    .expect("valid encoded ranges")
                    .collect::<Box<[_]>>()
            })
        });
        group.finish();

        for (name, slot) in [
            ("last", ranges.last().map_or(0, |r| r.end)),
            ("miss", u16::MAX),
        ] {
            let mut group = c.benchmark_group(format!("contains/{name}/{count}"));
            group.bench_function("rust", |b| {
                b.iter(|| contains_slot(black_box(&ranges), black_box(slot)))
            });
            group.finish();
        }
    }
}

criterion_group!(benches, slot_ranges);
criterion_main!(benches);

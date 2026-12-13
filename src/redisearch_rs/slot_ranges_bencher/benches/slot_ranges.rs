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
use std::{ffi::c_void, hint::black_box, ptr::NonNull};

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

/// Owns a result allocated through the C baseline's mocked Redis allocator.
struct CAllocation(NonNull<c_void>);

impl CAllocation {
    /// Takes ownership of a non-null result, mapping a decode failure to [`None`].
    ///
    /// # Safety
    ///
    /// 1. A non-null `pointer` must be a live, exclusively owned allocation from the mocked Redis allocator.
    unsafe fn from_raw(pointer: *mut c_void) -> Option<Self> {
        NonNull::new(pointer).map(Self)
    }
}

impl Drop for CAllocation {
    fn drop(&mut self) {
        redis_mock::allocator::free_shim(self.0.as_ptr());
    }
}

fn slot_ranges(c: &mut Criterion) {
    for count in [0_u16, 1, 16, 256] {
        let ranges: Vec<_> = (0..count)
            .map(|i| SlotRange {
                start: i * 8,
                end: i * 8 + 3,
            })
            .collect();
        let bytes = serialize(&ranges);
        let mut native = vec![u32::from(count)];
        native.extend(ranges.iter().map(|r| {
            let [a, b] = r.start.to_ne_bytes();
            let [c, d] = r.end.to_ne_bytes();
            u32::from_ne_bytes([a, b, c, d])
        }));
        let aligned_bytes: Vec<_> = bytes
            .chunks_exact(4)
            .map(|word| u32::from_ne_bytes(word.try_into().expect("encoded words have four bytes")))
            .collect();
        let source = native.as_ptr();
        let mut group = c.benchmark_group(format!("serialize/{count}"));
        group.bench_function("c", |b| {
            b.iter(|| {
                // SAFETY: `native` is aligned and contains its count followed by initialized endpoint pairs.
                let pointer = unsafe { ffi::SlotRangesArray_Serialize(black_box(source.cast())) };
                // SAFETY: 1. The C call returned a fresh allocation through the mocked Redis allocator.
                unsafe { CAllocation::from_raw(pointer.cast()) }.expect("C serialization allocates")
            })
        });
        group.bench_function("rust", |b| b.iter(|| serialize(black_box(&ranges))));
        group.finish();

        let mut group = c.benchmark_group(format!("deserialize/{count}"));
        group.bench_function("c", |b| {
            b.iter(|| {
                // SAFETY: `aligned_bytes` stores the encoded bytes in aligned u32 words and remains live.
                let pointer = unsafe {
                    ffi::SlotRangesArray_Deserialize(
                        black_box(aligned_bytes.as_ptr().cast()),
                        black_box(bytes.len()),
                    )
                };
                // SAFETY: 1. A non-null result is a fresh allocation through the mocked Redis allocator.
                unsafe { CAllocation::from_raw(pointer.cast()) }.expect("valid encoded ranges")
            })
        });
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
            group.bench_function("c", |b| {
                b.iter(|| {
                    // SAFETY: `native` remains an aligned initialized array for the whole benchmark.
                    unsafe {
                        ffi::SlotRangeArray_ContainsSlot(black_box(source.cast()), black_box(slot))
                    }
                })
            });
            group.bench_function("rust", |b| {
                b.iter(|| contains_slot(black_box(&ranges), black_box(slot)))
            });
            group.finish();
        }
    }
}

criterion_group!(benches, slot_ranges);
criterion_main!(benches);

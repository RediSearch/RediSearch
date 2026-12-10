/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use byte_offsets::ByteOffsets;
use criterion::{Criterion, criterion_group, criterion_main};
use std::{hint::black_box, mem::MaybeUninit, ptr::NonNull};
use varint::VectorWriter;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

/// Complete legacy framing and valid varints, so both decoders see the same document.
struct Fixture(Vec<u8>);

impl Fixture {
    fn new(tokens: u32) -> Self {
        let mut bytes = vec![4];
        let mut writer = VectorWriter::new(16);
        for id in 0u8..4 {
            let first = 1 + u32::from(id) * (tokens + 100);
            bytes.push(id);
            bytes.extend(first.to_be_bytes());
            bytes.extend((first + tokens - 1).to_be_bytes());
            for token in 0..tokens {
                writer.write(token * 7).expect("Vec writes cannot fail");
            }
        }
        bytes.extend((writer.bytes_len() as u32).to_be_bytes());
        bytes.extend(writer.bytes());
        Self(bytes)
    }
}

/// Own the old C map; only validated fixtures can reach its unchecked iterator.
struct COffsets(NonNull<ffi::RSByteOffsets>);

impl COffsets {
    fn load(fixture: &Fixture) -> Option<Self> {
        let mut buffer = ffi::Buffer {
            data: fixture.0.as_ptr().cast_mut().cast(),
            cap: fixture.0.len(),
            offset: 0,
        };
        // SAFETY: buffer borrows the fixture's complete initialized record for this call;
        // LoadByteOffsets copies it and does not mutate its bytes or retain the buffer.
        let offsets = unsafe { ffi::LoadByteOffsets(&raw mut buffer) };
        NonNull::new(offsets).map(Self)
    }

    fn sum(&self, field: u16) -> u64 {
        let mut iter = MaybeUninit::<ffi::RSByteOffsetIterator>::uninit();
        // SAFETY: self owns the immutable map, and iter is aligned writable storage.
        let status = unsafe {
            ffi::RSByteOffset_Iterate(self.0.as_ptr(), u32::from(field), iter.as_mut_ptr())
        };
        assert_eq!(status, 0, "benchmark field exists");
        let mut sum = 0;
        loop {
            // SAFETY: Iterate initialized iter in place. It has not moved, its owner lives,
            // and Fixture constructs complete encodings for every stored token.
            let value = unsafe { ffi::RSByteOffsetIterator_Next(iter.as_mut_ptr()) };
            if value == u32::MAX {
                return sum;
            }
            sum += u64::from(value);
        }
    }
}

impl Drop for COffsets {
    fn drop(&mut self) {
        // SAFETY: this unique map came from LoadByteOffsets and no iterator outlives sum.
        unsafe { ffi::RSByteOffsets_Free(self.0.as_ptr()) };
    }
}

fn benchmarks(c: &mut Criterion) {
    // C loading allocates offset bytes that RSOffsetVector_FreeData releases through Rust's
    // system allocator. The mock shims add a header, so use the same libc allocator on both sides.
    // SAFETY: no benchmark object or other thread exists yet; malloc matches this C signature.
    unsafe { RedisModule_Alloc = libc::malloc };
    // SAFETY: calloc matches the C signature; allocation starts only after this setup.
    unsafe { RedisModule_Calloc = libc::calloc };
    // SAFETY: realloc matches the C signature and will only receive libc allocations.
    unsafe { RedisModule_Realloc = libc::realloc };
    // SAFETY: free matches the C signature and will only receive libc allocations.
    unsafe { RedisModule_Free = libc::free };
    for tokens in [8, 256] {
        let fixture = Fixture::new(tokens);
        let old = COffsets::load(&fixture).expect("complete fixture");
        let new = ByteOffsets::load(&fixture.0).expect("complete fixture");
        for field in [0, 3] {
            let mut group = c.benchmark_group(format!("iterate/{tokens}/{field}"));
            group.bench_function("c", |b| b.iter(|| black_box(old.sum(black_box(field)))));
            group.bench_function("rust", |b| {
                b.iter(|| {
                    black_box(
                        new.iter(black_box(field))
                            .expect("field exists")
                            .map(u64::from)
                            .sum::<u64>(),
                    )
                });
            });
            group.finish();
        }
        let mut group = c.benchmark_group(format!("load/{tokens}"));
        group.bench_function("c", |b| {
            b.iter(|| {
                let offsets = COffsets::load(black_box(&fixture)).expect("complete fixture");
                black_box(&offsets);
            });
        });
        group.bench_function("rust", |b| {
            b.iter(|| {
                let offsets = ByteOffsets::load(black_box(&fixture.0)).expect("complete fixture");
                black_box(&offsets);
            });
        });
        group.finish();
    }
}

criterion_group!(benches, benchmarks);
criterion_main!(benches);

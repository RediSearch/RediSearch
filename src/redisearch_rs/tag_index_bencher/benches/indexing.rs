/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{ffi::CStr, hint::black_box, ptr::null_mut};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use tag_index::{DocIdEncoding, InMemoryMode, Tag, TagIndex};

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

struct CTagIndex(*mut ffi::TagIndex);

impl Drop for CTagIndex {
    fn drop(&mut self) {
        // SAFETY: this guard owns the allocation returned by NewTagIndex.
        unsafe { ffi::TagIndex_Free(self.0) };
    }
}

fn indexing(c: &mut Criterion) {
    let documents = [
        [c"red", c"infrared", c"blue", c"red"],
        [c"green", c"blue-green", c"navy", c"green"],
        [c"blue", c"light-blue", c"red", c"blue"],
    ];
    let mut original_tags = documents.map(|doc| doc.map(CStr::as_ptr));
    let tags = documents.map(|doc| doc.map(|tag| Tag::new(tag.to_bytes()).unwrap()));
    const N: u64 = 96;
    for (name, with_suffix) in [
        ("memory_postings", false),
        ("memory_postings_with_suffix", true),
    ] {
        let mut group = c.benchmark_group(name);
        group.throughput(Throughput::Elements(N));
        group.bench_function("c", |b| {
            b.iter(|| {
                // SAFETY: a null disk handle selects memory mode, which does not use the field ID.
                let owner = CTagIndex(unsafe { ffi::NewTagIndex(null_mut(), 0, with_suffix) });
                let index = owner.0;
                // SAFETY: counters, bitfields and nullable pointers can be zeroed.
                let mut stats: ffi::IndexStats = unsafe { std::mem::zeroed() };
                for id in 1..=N {
                    let values = black_box(&mut original_tags[id as usize % documents.len()]);
                    let ctx = ffi::TagIndexIndexCtx {
                        batch: null_mut(),
                        values: values.as_mut_ptr(),
                        n: values.len(),
                        docId: id,
                        hasFieldExpiration: false,
                        stats: &mut stats,
                    };
                    // SAFETY: inputs remain live and memory mode needs no Redis context.
                    unsafe { ffi::TagIndex_Index(null_mut(), index, &ctx) };
                    // SAFETY: the index, strings and statistics are still live for commit.
                    unsafe { ffi::TagIndex_Commit(index, ctx.values, ctx.n, ctx.stats) };
                }
                black_box((stats.numRecords, stats.invertedSize))
            })
        });
        group.bench_function("rust", |b| {
            b.iter(|| {
                let mut index = TagIndex::<InMemoryMode>::new(with_suffix);
                let (mut records, mut bytes) = (0, 0);
                for id in 1..=N {
                    let values = black_box(&tags[id as usize % documents.len()]);
                    let delta = index.index(values, id, false, DocIdEncoding::Varint);
                    records += delta.num_records + index.commit(values);
                    bytes += delta.size_delta;
                }
                black_box((records, bytes))
            })
        });
    }
}

criterion_group!(benches, indexing);
criterion_main!(benches);

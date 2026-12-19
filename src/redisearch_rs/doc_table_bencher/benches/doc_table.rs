/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{hint::black_box, num::NonZeroUsize};

use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use doc_table::{DocTable, KeyMapCursor, RecordFlags};
use doc_table_bencher as _;
use document::DocumentType;
use document_metadata::OwnedDocumentMetadata;
use redis_module::raw;
use redisearch_rs as _;

redis_mock::mock_or_stub_missing_redis_c_symbols!();

const RECORDS: usize = 4096;
type RustTable = DocTable;

fn insert_rust(table: &mut RustTable, key: &[u8]) -> OwnedDocumentMetadata {
    table.put(key, 1.0, RecordFlags::empty(), None, DocumentType::Hash)
}

fn rust_fixture(buckets: usize, keys: &[[u8; 8]]) -> RustTable {
    let mut table = RustTable::new(buckets, NonZeroUsize::new(buckets).unwrap(), false);
    for key in keys {
        drop(insert_rust(&mut table, key));
    }
    table
}

fn benches(c: &mut Criterion) {
    // SAFETY: Criterion invokes setup before any table operations and runs the cases sequentially.
    unsafe {
        raw::RedisModule_ClusterKeySlotC = Some(redis_mock::cluster::RedisModule_ClusterKeySlotC);
    }
    let keys: Vec<_> = (1..=RECORDS as u64).map(u64::to_le_bytes).collect();
    let ids = [7, 13, 39, 997, 1021, 4001];
    for (name, buckets) in [("dense_lookup", RECORDS + 1), ("chained_lookup", 127)] {
        let mut group = c.benchmark_group(name);
        group.bench_function("rust", |b| {
            let table = rust_fixture(buckets, &keys);
            b.iter(|| {
                for &id in &ids {
                    drop(black_box(table.borrow(black_box(id))));
                }
            })
        });
    }
    let mut group = c.benchmark_group("insert_delete");
    group.bench_function("rust", |b| {
        let mut table = RustTable::new(127, NonZeroUsize::new(127).unwrap(), false);
        let mut id = 0;
        b.iter(|| {
            id += 1;
            drop(black_box(insert_rust(&mut table, black_box(b"bench\0key"))));
            drop(black_box(table.delete(id)));
        });
    });
    group.finish();

    let mut group = c.benchmark_group("key_map_backfill");
    group.bench_function("rust", |b| {
        b.iter_batched_ref(
            || rust_fixture(127, &keys),
            |table| {
                table.start_key_map();
                let mut cursor = KeyMapCursor::default();
                // SAFETY: The fresh cursor is only used for this backfill.
                while !unsafe { table.build_key_map_batch(&mut cursor, 128) } {}
            },
            BatchSize::LargeInput,
        )
    });
}

criterion_group!(doc_table, benches);
criterion_main!(doc_table);

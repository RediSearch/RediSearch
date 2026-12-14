/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{
    hint::black_box,
    num::NonZeroUsize,
    ptr::{self, NonNull},
};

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

struct CTable(ffi::DocTable);

impl CTable {
    fn new(buckets: usize) -> Self {
        // SAFETY: The benchmark initializes the Redis API tables before constructing either table.
        Self(unsafe { ffi::NewDocTable(buckets, buckets, false) })
    }

    fn put(&mut self, key: &[u8]) -> OwnedDocumentMetadata {
        // SAFETY: This table is live, has an exclusive borrow, and the input key is readable for its length.
        let pointer = unsafe {
            ffi::DocTable_Put(
                &mut self.0,
                key.as_ptr().cast(),
                key.len(),
                1.0,
                0,
                ptr::null(),
                0,
                DocumentType::Hash,
            )
        };
        // SAFETY: (1) Put transfers a caller reference in addition to the table reference.
        unsafe { take_c_record(pointer) }.expect("insertion returns a caller reference")
    }

    fn borrow(&self, id: u64) -> Option<OwnedDocumentMetadata> {
        // SAFETY: The table is pinned by this borrow and is never concurrently mutated.
        let pointer = unsafe { ffi::DocTable_Borrow(&self.0, id) };
        // SAFETY: (1) Borrow returns either null or a new caller reference.
        unsafe { take_c_record(pointer.cast_mut()) }
    }

    fn delete(&mut self, id: u64) -> Option<OwnedDocumentMetadata> {
        // SAFETY: This table is live and exclusively borrowed.
        let pointer = unsafe { ffi::DocTable_DeleteById(&mut self.0, id) };
        // SAFETY: (1) Delete returns either null or the transferred table reference.
        unsafe { take_c_record(pointer) }
    }

    fn backfill(&mut self) {
        // SAFETY: The benchmark does not share this live table across threads.
        unsafe { ffi::DocTable_StartKeyMap(&mut self.0) };
        let mut cursor = ffi::DocTableKeyMapIterator {
            next: ptr::null_mut(),
            bucket: 0,
            endBucket: 0,
            initialized: false,
        };
        // SAFETY: The initialized cursor belongs only to this exclusively borrowed table.
        while !unsafe { ffi::DocTable_BuildKeyMapBatch(&mut self.0, &mut cursor, 128) } {}
    }
}

impl Drop for CTable {
    fn drop(&mut self) {
        // SAFETY: This is the one owner of the live C table.
        unsafe { ffi::DocTable_Free(&mut self.0) };
    }
}

/// Wraps a C operation's retained record so drop releases exactly that reference.
///
/// # Safety
/// 1. `pointer` is null or [valid] and transfers one strong reference.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe fn take_c_record(pointer: *mut ffi::RSDocumentMetadata) -> Option<OwnedDocumentMetadata> {
    NonNull::new(pointer).map(|pointer| {
        // SAFETY: (1) The non-null pointer transfers a live reference to this wrapper.
        unsafe { OwnedDocumentMetadata::from_raw(pointer) }
    })
}

fn insert_rust(table: &mut RustTable, key: &[u8]) -> OwnedDocumentMetadata {
    table.put(key, 1.0, RecordFlags::empty(), None, DocumentType::Hash)
}

fn c_fixture(buckets: usize, keys: &[[u8; 8]]) -> CTable {
    let mut table = CTable::new(buckets);
    for key in keys {
        drop(table.put(key));
    }
    table
}

fn rust_fixture(buckets: usize, keys: &[[u8; 8]]) -> RustTable {
    let mut table = RustTable::new(buckets, NonZeroUsize::new(buckets).unwrap(), false);
    for key in keys {
        drop(insert_rust(&mut table, key));
    }
    table
}

fn benches(c: &mut Criterion) {
    // SAFETY: Criterion invokes setup before any table operations and runs the paired cases sequentially.
    unsafe {
        raw::RedisModule_ClusterKeySlotC = Some(redis_mock::cluster::RedisModule_ClusterKeySlotC);
    }
    let keys: Vec<_> = (1..=RECORDS as u64).map(u64::to_le_bytes).collect();
    let ids = [7, 13, 39, 997, 1021, 4001];
    for (name, buckets) in [("dense_lookup", RECORDS + 1), ("chained_lookup", 127)] {
        let mut group = c.benchmark_group(name);
        group.bench_function("c", |b| {
            let table = c_fixture(buckets, &keys);
            b.iter(|| {
                for &id in &ids {
                    drop(black_box(table.borrow(black_box(id))));
                }
            })
        });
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
    group.bench_function("c", |b| {
        let mut table = CTable::new(127);
        let mut id = 0;
        b.iter(|| {
            id += 1;
            drop(black_box(table.put(black_box(b"bench\0key"))));
            drop(black_box(table.delete(id)));
        });
    });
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
    group.bench_function("c", |b| {
        b.iter_batched_ref(
            || c_fixture(127, &keys),
            CTable::backfill,
            BatchSize::LargeInput,
        )
    });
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

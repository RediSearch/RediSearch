/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Link both Rust-provided and C-provided symbols
extern crate redisearch_rs;
// Mock or stub the ones that aren't provided by the line above
redis_mock::mock_or_stub_missing_redis_c_symbols!();

// Benchmarks for a `TupleRangeTree`: inserting, splitting, finding, and the keys themselves.

use std::time::Duration;

use criterion::measurement::WallTime;
use criterion::{BatchSize, BenchmarkGroup, Criterion, criterion_group, criterion_main};
use inverted_index::codec::tuple::Slot;
use numeric_range_tree::{RangeWindow, TupleKey, TupleRangeTree};

/// A key of two TAG slots and a NUMERIC one.
fn key(a: u32, b: u32, value: f64) -> TupleKey {
    TupleKey::new(&[Slot::Tag(a), Slot::Tag(b), Slot::Numeric(value)]).unwrap()
}

/// The key of document `d`: 20 outer values, 5 inner ones and 40 numbers, in no key order.
fn key_of(d: u32) -> TupleKey {
    key(
        d % 20 + 1,
        d % 5 + 1,
        f64::from(d.wrapping_mul(2_654_435_761) % 4000) / 10.0,
    )
}

fn build(docs: u32) -> TupleRangeTree {
    let mut tree = TupleRangeTree::with_compression(false);
    for d in 1..=docs {
        tree.add(d.into(), key_of(d), false, false, 0);
    }
    tree
}

fn bench_insert(group: &mut BenchmarkGroup<'_, WallTime>) {
    let setup = || build(1000);
    let measure = |mut tree: TupleRangeTree| tree.add(1001, key_of(1001), false, false, 0);
    assert!(!measure(setup()).changed);
    group.bench_function("Insert/no split", |b| {
        b.iter_batched(setup, measure, BatchSize::SmallInput)
    });
    group.bench_function("Insert/batch 20k", |b| b.iter(|| build(20_000)));
}

fn bench_split(group: &mut BenchmarkGroup<'_, WallTime>) {
    // The first document whose insertion splits the root.
    let mut tree = TupleRangeTree::with_compression(false);
    let mut d = 0;
    while tree.num_leaves() == 1 {
        d += 1;
        tree.add(d.into(), key_of(d), false, false, 0);
    }
    let setup = move || build(d - 1);
    let measure = move |mut tree: TupleRangeTree| {
        let result = tree.add(d.into(), key_of(d), false, false, 0);
        (result, tree)
    };
    assert!(measure(setup()).0.changed);
    group.bench_function("Split/first", |b| {
        b.iter_batched(setup, measure, BatchSize::SmallInput)
    });
}

fn bench_find(group: &mut BenchmarkGroup<'_, WallTime>) {
    let tree = build(20_000);
    assert!(tree.num_leaves() > 4);
    let find = |a: u32| {
        tree.find_key_nodes(
            key(a, 0, f64::NEG_INFINITY),
            key(a, u32::MAX, f64::INFINITY),
            true,
            RangeWindow::UNBOUNDED,
        )
    };
    assert!(!find(7).is_empty());
    group.bench_function("Find/one prefix", |b| b.iter(|| find(7)));
    group.bench_function("Find/every prefix", |b| {
        b.iter(|| (1..=20).map(|a| find(a).len()).sum::<usize>())
    });
}

fn bench_keys(group: &mut BenchmarkGroup<'_, WallTime>) {
    group.bench_function("Key/build 1000", |b| {
        b.iter(|| (1..=1000).map(key_of).collect::<Vec<_>>())
    });
    let keys: Vec<_> = (1..=1000).map(key_of).collect();
    group.bench_function("Key/sort 1000", |b| {
        b.iter_batched(
            || keys.clone(),
            |mut k| {
                k.sort();
                k
            },
            BatchSize::SmallInput,
        )
    });
    group.bench_function("Key/next_up 1000", |b| {
        b.iter(|| keys.iter().map(|k| k.next_up()).collect::<Vec<_>>())
    });
}

fn benchmark_tuple(c: &mut Criterion) {
    let mut group = c.benchmark_group("Tuple");
    group.measurement_time(Duration::from_secs(3));
    group.warm_up_time(Duration::from_millis(500));

    bench_insert(&mut group);
    bench_split(&mut group);
    bench_find(&mut group);
    bench_keys(&mut group);

    group.finish();
}

criterion_group!(benches, benchmark_tuple);
criterion_main!(benches);

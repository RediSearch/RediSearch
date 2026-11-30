/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Hybrid benchmark for the Rust `VectorTopKIterator`.
//!
//! Drives the same HNSW index with a sorted-id child filter through both
//! execution modes (unfiltered / batches / adhoc-BF).
//!
//! Groups:
//!
//! - `vector_top_k_unfiltered`              — pure KNN yielding a score metric.
//! - `vector_top_k_hybrid/batches`           — hybrid, batches mode forced.
//! - `vector_top_k_hybrid/adhoc`             — hybrid, adhoc-BF mode forced.
//! - `vector_top_k_hybrid/adhoc_child_sweep` — adhoc-BF, child size swept at a fixed `k`.
//! - `vector_top_k_hybrid/mode_comparison`   — both modes across child sizes.
//!
//! Swept over index size and top-k width at a fixed vector dimension.

// Pull in the lib to ensure FFI stubs and mock allocator symbols are linked;
// they come from the crate's `mock_or_stub_missing_redis_c_symbols!` expansion.
use vector_score_source_bencher as _;

use std::cell::UnsafeCell;
use std::ffi::c_void;
use std::hint::black_box;
use std::num::NonZeroUsize;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use ffi::{
    HNSWParams, QueryRequestLimits, QueryRequestTimeoutKind_QUERY_REQUEST_TIMEOUT_UNARMED,
    VecSearchMode_EMPTY_MODE, VecSearchMode_HYBRID_ADHOC_BF, VecSearchMode_HYBRID_BATCHES,
    VecSimAlgo_VecSimAlgo_HNSWLIB, VecSimIndex, VecSimIndex_AddVector, VecSimIndex_Free,
    VecSimIndex_New, VecSimMetric_VecSimMetric_L2, VecSimParams, VecSimQuantType_VecSimQuant_NONE,
    VecSimQueryParams, VecSimType_VecSimType_FLOAT32,
};
use rqe_iterators::{IdList, RQEIterator};
use rqe_iterators_test_utils::MockExpirationChecker;
use top_k::{Ascending, TopKIterator, TopKMode};
use vector_score_source::VectorScoreSource;

const DIM: usize = 128;

/// Create an HNSW index, populate it with `n` random FLOAT32 vectors, and
/// return the raw pointer. Caller frees via `VecSimIndex_Free`.
unsafe fn make_index(n: usize) -> *mut VecSimIndex {
    let params = VecSimParams {
        algo: VecSimAlgo_VecSimAlgo_HNSWLIB,
        algoParams: ffi::AlgoParams {
            hnswParams: HNSWParams {
                type_: VecSimType_VecSimType_FLOAT32,
                dim: DIM,
                metric: VecSimMetric_VecSimMetric_L2,
                multi: false,
                initialCapacity: n,
                blockSize: 1024,
                M: 16,
                efConstruction: 200,
                efRuntime: 10,
                epsilon: 0.01,
                quantType: VecSimQuantType_VecSimQuant_NONE,
                quantParams: std::ptr::null(),
            },
        },
        logCtx: std::ptr::null_mut(),
    };
    // SAFETY: `params` is fully initialised.
    let index = unsafe { VecSimIndex_New(&params) };
    assert!(!index.is_null(), "VecSimIndex_New failed");

    let mut rng_state: u64 = 0xDEAD_BEEF_1234_5678;
    for label in 1..=n {
        let vec: Vec<f32> = (0..DIM)
            .map(|_| {
                rng_state ^= rng_state << 13;
                rng_state ^= rng_state >> 7;
                rng_state ^= rng_state << 17;
                (rng_state as f32) / (u64::MAX as f32)
            })
            .collect();
        // SAFETY: `index` is valid; `vec` is `DIM` f32s.
        unsafe {
            VecSimIndex_AddVector(index, vec.as_ptr() as *const c_void, label);
        }
    }
    index
}

/// Generate a single random query vector of `DIM` f32s.
fn random_query(seed: u64) -> Vec<f32> {
    let mut s = seed;
    (0..DIM)
        .map(|_| {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            (s as f32) / (u64::MAX as f32)
        })
        .collect()
}

/// Generate `count` sorted child IDs drawn uniformly from `[1, n]`.
fn child_ids(n: usize, count: usize) -> Vec<usize> {
    let step = (n / count).max(1);
    (0..count).map(|i| (i * step + 1).min(n)).collect()
}

/// Reinterpret `&[f32]` as `Vec<u8>` (byte blob for VectorScoreSource).
fn query_bytes(v: &[f32]) -> Vec<u8> {
    let mut bytes = vec![0u8; v.len() * 4];
    for (i, f) in v.iter().enumerate() {
        bytes[i * 4..i * 4 + 4].copy_from_slice(&f.to_ne_bytes());
    }
    bytes
}

/// Run one vector top-k scan with the given explicit mode, returning result count.
fn run_rust(
    index: *mut VecSimIndex,
    query: &[f32],
    k: NonZeroUsize,
    ids: &[u64],
    mode: TopKMode,
) -> usize {
    // Declared before the source so it outlives every result that borrows it.
    // A zeroed key is enough: the metrics path stores the pointer and never
    // dereferences it.
    // SAFETY: `RLookupKey` is plain data whose all-zero state is valid.
    let mut own_key: ffi::RLookupKey = unsafe { std::mem::zeroed() };

    // Pin the source's HYBRID_POLICY to match the forced `mode`, so
    // `batch_strategy` follows the same path as production instead of the
    // unset-policy heuristic.
    // SAFETY: zeroed is a valid bit pattern; only `searchMode` is then set.
    let mut query_params: VecSimQueryParams = unsafe { std::mem::zeroed() };
    query_params.searchMode = match mode {
        TopKMode::Unfiltered => VecSearchMode_EMPTY_MODE,
        TopKMode::AdhocBF => VecSearchMode_HYBRID_ADHOC_BF,
        _ => VecSearchMode_HYBRID_BATCHES,
    };
    // SAFETY: zero is a valid representation of the C timeout object. The benchmark keeps this
    // storage alive and UNARMED until `source` is dropped.
    let timeout = UnsafeCell::new(unsafe { std::mem::zeroed::<QueryRequestLimits>() });
    // SAFETY: the timeout storage is initialized and not yet borrowed by the source.
    unsafe {
        (*timeout.get()).timeout.kind = QueryRequestTimeoutKind_QUERY_REQUEST_TIMEOUT_UNARMED;
    }

    // SAFETY: `index` and `timeout` live for the duration of this benchmark invocation.
    let source = unsafe {
        VectorScoreSource::new(
            std::ptr::NonNull::new(index).unwrap(),
            query_bytes(query),
            query_params,
            k.get(),
            std::ptr::NonNull::new(timeout.get()).expect("stack timeout is non-null"),
            ids.len(),
            0,
            MockExpirationChecker::new(std::collections::HashSet::new()),
        )
    };
    // Yield the vector score under a lookup key, as a real query does; without
    // one the score push is skipped entirely.
    let mut source = source;
    *source.own_key = (&raw mut own_key).cast();

    let child = (mode != TopKMode::Unfiltered)
        .then(|| Box::new(IdList::<true>::new(ids.to_vec())) as Box<dyn RQEIterator>);
    // Capture only the child's yielded metrics on a match, rather than
    // deep-copying its whole scoring subtree.
    let mut it =
        TopKIterator::new_with_mode(source, child, k, Ascending, mode).with_trim_deep_results(true);
    let mut count = 0usize;
    while it.read().unwrap().is_some() {
        count += 1;
    }
    count
}

/// Validate that the iterator produces the expected result count before the
/// timed loop starts — catches iterator bugs and mode mismatches that would
/// otherwise silently produce nonsense timings.
fn preflight(index: *mut VecSimIndex, query: &[f32], k: NonZeroUsize, ids: &[u64], mode: TopKMode) {
    let expected = k.get().min(ids.len());
    let count = run_rust(index, query, k, ids, mode);
    assert_eq!(
        count,
        expected,
        "Rust iterator produced {count} results (expected {expected}) \
         for k={k}, ids.len()={len}, mode={mode:?}",
        len = ids.len()
    );
}

fn bench_unfiltered(c: &mut Criterion) {
    let mut group = c.benchmark_group("vector_top_k_unfiltered");
    const N: usize = 10_000;
    // SAFETY: make_index + VecSimIndex_Free are paired.
    let index = unsafe { make_index(N) };
    let query = random_query(99);
    for k in [10, 100, 1000].map(|k| NonZeroUsize::new(k).unwrap()) {
        let run = || run_rust(index, &query, k, &[], TopKMode::Unfiltered);
        assert_eq!(run(), k.get());
        group.bench_function(BenchmarkId::from_parameter(format!("n{N}_k{k}")), |b| {
            b.iter(|| black_box(run()));
        });
    }
    // SAFETY: `index` was created with make_index.
    unsafe { VecSimIndex_Free(index) };
    group.finish();
}

// ── Batches ────────────────────────────────────────────────────────────────

fn bench_batches(c: &mut Criterion) {
    let mut group = c.benchmark_group("vector_top_k_hybrid/batches");

    for n in [10_000usize, 100_000] {
        // SAFETY: make_index + VecSimIndex_Free are paired.
        let index = unsafe { make_index(n) };

        for k in [10usize, 100].map(|k| NonZeroUsize::new(k).unwrap()) {
            // Mode is forced to Batches regardless of heuristics.
            let child_count = (n / 10).max(k.get());
            let ids: Vec<u64> = child_ids(n, child_count)
                .iter()
                .map(|&id| id as u64)
                .collect();
            let query = random_query(99);
            let param_str = format!("n{n}_k{k}");

            preflight(index, &query, k, &ids, TopKMode::ForcedBatches);

            group.bench_with_input(BenchmarkId::from_parameter(&param_str), &(n, k), |b, _| {
                b.iter(|| black_box(run_rust(index, &query, k, &ids, TopKMode::ForcedBatches)))
            });
        }

        // SAFETY: `index` was created with make_index.
        unsafe { VecSimIndex_Free(index) };
    }

    group.finish();
}

// ── Adhoc BF ─────────────────────────────────────────────────────────────────

fn bench_adhoc(c: &mut Criterion) {
    let mut group = c.benchmark_group("vector_top_k_hybrid/adhoc");

    for n in [10_000usize, 100_000] {
        // SAFETY: make_index + VecSimIndex_Free are paired.
        let index = unsafe { make_index(n) };

        for k in [10usize, 100].map(|k| NonZeroUsize::new(k).unwrap()) {
            // Mode is forced to AdhocBF regardless of heuristics.
            let child_count = k.get() * 5;
            let ids: Vec<u64> = child_ids(n, child_count)
                .iter()
                .map(|&id| id as u64)
                .collect();
            let query = random_query(7);
            let param_str = format!("n{n}_k{k}");

            preflight(index, &query, k, &ids, TopKMode::AdhocBF);

            group.bench_with_input(BenchmarkId::from_parameter(&param_str), &(n, k), |b, _| {
                b.iter(|| black_box(run_rust(index, &query, k, &ids, TopKMode::AdhocBF)))
            });
        }

        // SAFETY: `index` was created with make_index.
        unsafe { VecSimIndex_Free(index) };
    }

    group.finish();
}

/// Index size for the child sweep. The adhoc-selected region here is any child
/// below 7% of this, so every [`SWEEP_CHILDREN`] entry stays inside it.
const SWEEP_N: usize = 100_000;

/// Child result counts spanning the adhoc-selected region at [`SWEEP_N`].
const SWEEP_CHILDREN: &[usize] = &[1, 10, 100, 1_000, 6_900];

/// Sweep child size at a fixed `k`, in forced adhoc-BF mode.
///
/// The `adhoc` group ties child size to `k` (`child = k * 5`), which cannot
/// separate the two cost models the implementations have: the Rust iterator's
/// overhead falls on every candidate it examines, while the C reader's falls on
/// every candidate it *retains* — it allocates a result per insert while the heap
/// fills. Their ratio therefore tracks the retention rate rather than the child
/// size, and only a sweep at fixed `k` shows that.
fn bench_adhoc_child_sweep(c: &mut Criterion) {
    let mut group = c.benchmark_group("vector_top_k_hybrid/adhoc_child_sweep");

    // SAFETY: make_index + VecSimIndex_Free are paired.
    let index = unsafe { make_index(SWEEP_N) };
    let query = random_query(7);

    for k in [10usize, 100].map(|k| NonZeroUsize::new(k).unwrap()) {
        for &child_count in SWEEP_CHILDREN {
            let ids: Vec<u64> = child_ids(SWEEP_N, child_count)
                .iter()
                .map(|&id| id as u64)
                .collect();
            let param_str = format!("k{k}_child{child_count}");

            preflight(index, &query, k, &ids, TopKMode::AdhocBF);

            group.bench_with_input(BenchmarkId::new("rust", &param_str), &(), |b, _| {
                b.iter(|| black_box(run_rust(index, &query, k, &ids, TopKMode::AdhocBF)))
            });
        }
    }

    // SAFETY: `index` was created with make_index.
    unsafe { VecSimIndex_Free(index) };
    group.finish();
}

// ── Adhoc vs Batches mode comparison ─────────────────────────────────────────
//
// At a fixed index size and top-k, sweep child-filter selectivity across the
// crossover where the cheaper mode flips (see `MODE_CASES`):
//
//   adhoc_favored   — tiny filter: AdhocBF does few vector lookups while Batches
//                     burns many HNSW rounds clearing a sparse pass filter.
//   balanced        — comparable cost near the natural crossover point.
//   batches_favored — loose filter: AdhocBF scans most of the index while
//                     Batches' first HNSW candidates mostly pass.

struct ModeCase {
    label: &'static str,
    child_count: usize,
}

const MODE_CASES: &[ModeCase] = &[
    ModeCase {
        label: "adhoc_favored",
        child_count: 500,
    },
    ModeCase {
        label: "balanced",
        child_count: 8_000,
    },
    ModeCase {
        label: "batches_favored",
        child_count: 70_000,
    },
];

fn bench_mode_comparison(c: &mut Criterion) {
    let mut group = c.benchmark_group("vector_top_k_hybrid/mode_comparison");

    const N: usize = 100_000;
    let k = NonZeroUsize::new(100).unwrap();

    // SAFETY: make_index + VecSimIndex_Free are paired.
    let index = unsafe { make_index(N) };
    let query = random_query(42);

    for case in MODE_CASES {
        let ids: Vec<u64> = child_ids(N, case.child_count)
            .iter()
            .map(|&id| id as u64)
            .collect();

        preflight(index, &query, k, &ids, TopKMode::AdhocBF);
        preflight(index, &query, k, &ids, TopKMode::ForcedBatches);

        group.bench_with_input(BenchmarkId::new("adhoc", case.label), &(), |b, _| {
            b.iter(|| black_box(run_rust(index, &query, k, &ids, TopKMode::AdhocBF)));
        });

        group.bench_with_input(BenchmarkId::new("batches", case.label), &(), |b, _| {
            b.iter(|| black_box(run_rust(index, &query, k, &ids, TopKMode::ForcedBatches)));
        });
    }

    // SAFETY: `index` was created with make_index.
    unsafe { VecSimIndex_Free(index) };

    group.finish();
}

criterion_group!(
    benches,
    bench_unfiltered,
    bench_batches,
    bench_adhoc,
    bench_adhoc_child_sweep,
    bench_mode_comparison
);
criterion_main!(benches);

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Benchmark score skipping under a top-K sorter.

use criterion::{Criterion, criterion_group, criterion_main};
use rqe_iterators_bencher::benchers;

fn benchmark_score_skipping(c: &mut Criterion) {
    benchers::score_skipping::Bencher.bench(c);
    benchers::score_skipping::RamBencher.bench(c);
    benchers::score_skipping::RamDocTableBencher.bench(c);
}

criterion_group!(benches, benchmark_score_skipping);
criterion_main!(benches);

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

use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use std::hint::black_box;
use stopwords::StopWordList;
use tokenize::Scanner;

fn scanning(c: &mut Criterion) {
    for (name, input) in [
        (
            "ascii",
            "The quick BROWN fox jumps over the lazy dog."
                .as_bytes()
                .to_vec(),
        ),
        (
            "escapes",
            b"HELLO\\-world foo\\ bar a\\\\b ,---\tEND".to_vec(),
        ),
        ("unicode", "İstanbul ΣΊΓΜΑ ПРИВЕТ שלום".as_bytes().to_vec()),
        ("long", "Escaped\\ words\\ and\\ İ".repeat(128).into_bytes()),
        ("empty", vec![]),
        ("nul", b"before\0ignored".to_vec()),
    ] {
        for (mode, filter) in [("unfiltered", false), ("stopwords", true)] {
            let words = StopWordList::default();
            let mut group = c.benchmark_group(format!("{name}/{mode}"));
            group.bench_function("rust", |b| {
                b.iter_batched(
                    || {
                        let mut bytes = input.clone();
                        bytes.push(0);
                        bytes
                    },
                    |mut bytes| {
                        let text = bytes
                            .get_mut(..input.len())
                            .expect("setup copied the input");
                        for token in Scanner::new(black_box(text), filter.then_some(&words)) {
                            black_box(&*token.normalized);
                        }
                    },
                    BatchSize::SmallInput,
                )
            });
            group.finish();
        }
    }
}

criterion_group!(benches, scanning);
criterion_main!(benches);

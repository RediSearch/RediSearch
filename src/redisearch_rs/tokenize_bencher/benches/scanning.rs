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
use language::Language;
use std::hint::black_box;
use stemmer::SnowballStemmer;
use stopwords::StopWordList;
use tokenize::{Config, Cursor, Options, Phonetics, Scanner};

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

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
            let words = StopWordList::new([
                b"the".as_slice(),
                b"over",
                b"hello-world",
                "İstanbul".as_bytes(),
                b"before",
            ]);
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
            let mut stemmer =
                SnowballStemmer::new(Language::English).expect("English stemming is available");
            let config = Config {
                min_stem_len: 4,
                min_phonetic_len: 3,
            };
            let mut group = c.benchmark_group(format!("{name}/{mode}/pipeline"));
            group.bench_function("rust", |b| {
                b.iter_batched(
                    || input.clone(),
                    |mut text| {
                        let mut cursor = Cursor::default();
                        cursor.start(Options {
                            phonetics: Phonetics::Enabled,
                            ..Options::default()
                        });
                        while let Some(token) = cursor.next(
                            black_box(&mut text),
                            filter.then_some(&words),
                            Some(&mut stemmer),
                            &config,
                        ) {
                            black_box(token);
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

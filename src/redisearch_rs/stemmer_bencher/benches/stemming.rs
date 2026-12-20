/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use criterion::{Criterion, criterion_group, criterion_main};
use language::Language;
use std::hint::black_box;
use stemmer::SnowballStemmer;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

fn stemming(c: &mut Criterion) {
    for (name, language, words) in [
        (
            "changed",
            Language::English,
            vec!["running".into(), "arbitrary".into(), "worlds".into()],
        ),
        (
            "unchanged",
            Language::English,
            vec!["world".into(), "cat".into(), "a".into()],
        ),
        (
            "case",
            Language::English,
            vec!["WORLD".into(), "World".into()],
        ),
        ("empty", Language::English, vec![String::new()]),
        (
            "multibyte",
            Language::Russian,
            vec!["машины".into(), "работающий".into()],
        ),
        (
            "long_multibyte",
            Language::Russian,
            vec![format!("{}машины", "я".repeat(1024)), "дом".into()],
        ),
        (
            "tagalog",
            Language::Tagalog,
            vec!["kumakain".into(), "mabilis".into()],
        ),
        (
            "malay",
            Language::Malay,
            vec!["makanan".into(), "berjalan".into()],
        ),
    ] {
        let mut stemmer = SnowballStemmer::new(language).expect("benchmark algorithm is available");
        let mut group = c.benchmark_group(name);
        group.throughput(criterion::Throughput::Elements(words.len() as u64));
        group.bench_function("rust", |b| {
            b.iter(|| {
                for word in &words {
                    black_box(
                        stemmer
                            .stem(black_box(word.as_bytes()))
                            .expect("benchmark words are short enough to stem"),
                    );
                }
            })
        });
    }
}

criterion_group!(benches, stemming);
criterion_main!(benches);

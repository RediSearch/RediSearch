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
use std::hint::black_box;
use varint::VectorWriter;

/// A complete legacy record with four fields and `tokens` offsets per field.
fn fixture(tokens: u32) -> Vec<u8> {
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
    bytes
}

fn benchmarks(c: &mut Criterion) {
    for tokens in [8, 256] {
        let fixture = fixture(tokens);
        let offsets = ByteOffsets::load(&fixture).expect("complete fixture");
        for field in [0, 3] {
            c.bench_function(&format!("iterate/{tokens}/{field}/rust"), |b| {
                b.iter(|| {
                    black_box(
                        offsets
                            .iter(black_box(field))
                            .expect("field exists")
                            .map(u64::from)
                            .sum::<u64>(),
                    )
                });
            });
        }
        c.bench_function(&format!("load/{tokens}/rust"), |b| {
            b.iter(|| {
                black_box(&ByteOffsets::load(black_box(&fixture)).expect("complete fixture"));
            });
        });
    }
}

criterion_group!(benches, benchmarks);
criterion_main!(benches);

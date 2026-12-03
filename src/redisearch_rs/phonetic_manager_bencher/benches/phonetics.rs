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

use criterion::{Criterion, criterion_group, criterion_main};
use phonetic_manager::{expand_both, expand_primary};
use std::{hint::black_box, ptr};

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

/// The code requests made by the C call sites.
#[derive(Clone, Copy)]
enum Mode {
    Primary,
    Both,
}

fn phonetics(c: &mut Criterion) {
    for (name, input) in [
        ("short", b"Smith".to_vec()),
        ("127_bytes", vec![b'a'; 127]),
        ("128_bytes", vec![b'a'; 128]),
        ("long", vec![b'a'; 8192]),
        ("no_code", b"123456".to_vec()),
        ("empty", vec![]),
        ("embedded_nul", b"Smith\0Jones".to_vec()),
        ("non_ascii", b"\xff\x80Schmidt".to_vec()),
    ] {
        for (mode_name, mode) in [("primary", Mode::Primary), ("both", Mode::Both)] {
            let mut group = c.benchmark_group(format!("{name}/{mode_name}"));
            group.bench_function("c", |b| {
                b.iter(|| {
                    let input = black_box(input.as_slice());
                    let (mut primary, mut secondary) = (ptr::null_mut(), ptr::null_mut());
                    // SAFETY: input spans its length; the initialized output slots are disjoint,
                    // and the optional secondary slot and ignored context may be NULL.
                    unsafe {
                        ffi::PhoneticManager_ExpandPhonetics(
                            ptr::null_mut(),
                            input.as_ptr().cast(),
                            input.len(),
                            &raw mut primary,
                            match mode {
                                Mode::Primary => ptr::null_mut(),
                                Mode::Both => &raw mut secondary,
                            },
                        );
                    }
                    black_box((primary, secondary));
                    for code in [primary, secondary] {
                        // SAFETY: each code is NULL or uniquely owned, and the C manager uses
                        // the same configured allocator as the Double Metaphone backend.
                        unsafe { ffi::DoubleMetaphone_Free(code) };
                    }
                })
            });
            group.bench_function("rust", |b| match mode {
                Mode::Primary => b.iter(|| drop(black_box(expand_primary(black_box(&input))))),
                Mode::Both => b.iter(|| drop(black_box(expand_both(black_box(&input))))),
            });
            group.finish();
        }
    }
}

criterion_group!(benches, phonetics);
criterion_main!(benches);

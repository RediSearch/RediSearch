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
use std::{hint::black_box, mem::MaybeUninit, ptr};
use stopwords::StopWordList;
use tokenize::Scanner;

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
            let stopwords = [
                b"the".as_slice(),
                b"over",
                b"hello-world",
                "İstanbul".as_bytes(),
                b"before",
            ];
            let words = StopWordList::new(stopwords);
            // From creates Ownership::Borrowed: the C constructor's StopWordList_Ref is
            // a no-op, so this stack list needs no matching Unref and outlives the owner.
            let mut c_words: stopwords_ffi::StopWordList = StopWordList::new(stopwords).into();
            let c_list = if filter {
                ptr::from_mut(&mut c_words).cast()
            } else {
                ptr::null_mut()
            };
            // SAFETY: 1. c_list is null or points to the aligned, initialized c_words,
            // readable until after Free; Borrowed ownership makes Ref a no-op.
            // 2. The null stemmer disables stemming and needs no retained allocation.
            let owner = unsafe { ffi::NewSimpleTokenizer(ptr::null_mut(), c_list, 0) };
            assert!(!owner.is_null());
            // SAFETY: 1. NewSimpleTokenizer allocated a non-null, aligned owner with an
            // initialized RSTokenizer prefix, readable for size_of::<RSTokenizer>().
            // 2. That C struct has no Drop; copying it only reads its fields, and all
            // callbacks use the original owner rather than transferring its ownership.
            let tokenizer = unsafe { owner.read() };
            // SAFETY: 1. Every field of ffi::Token is an integer or raw pointer, for
            // which all-zero bits are valid; zeroed initializes the entire value.
            let mut token = unsafe { MaybeUninit::<ffi::Token>::zeroed().assume_init() };
            let mut group = c.benchmark_group(format!("{name}/{mode}"));
            group.bench_function("c", |b| {
                b.iter_batched(
                    || {
                        let mut bytes = input.clone();
                        bytes.push(0);
                        bytes
                    },
                    |mut bytes| {
                        // SAFETY: 1. owner is the live, aligned constructor result and is
                        // used exclusively by this serial benchmark iteration.
                        // 2. bytes owns input.len() writable bytes plus a NUL terminator,
                        // remains live through Next, and options allow in-place writes.
                        unsafe {
                            tokenizer.Start.expect("NewSimpleTokenizer sets Start")(
                                owner,
                                bytes.as_mut_ptr().cast(),
                                input.len(),
                                0,
                            )
                        };
                        // SAFETY: 1. Start initialized the exclusive live owner with this
                        // iteration's writable bytes, which outlive the whole loop.
                        // 2. token is aligned, initialized and exclusive; each previous
                        // allocatedTok was freed and cleared before reuse. No stemmer
                        // or phonetic option can retain any other output allocation.
                        while unsafe {
                            tokenizer.Next.expect("NewSimpleTokenizer sets Next")(
                                owner,
                                &raw mut token,
                            )
                        } != 0
                        {
                            // SAFETY: 1. Successful Next sets tok to a non-null byte-aligned
                            // pointer to tokLen initialized readable bytes, either within
                            // the live input or its still-owned allocatedTok (also for
                            // empty input). The extent fits the allocation and isize::MAX.
                            // 2. This shared slice is used only before the next callback
                            // or free, and no mutation occurs while black_box borrows it.
                            black_box(unsafe {
                                std::slice::from_raw_parts(
                                    token.tok.cast::<u8>(),
                                    token.tokLen as usize,
                                )
                            });
                            if !token.allocatedTok.is_null() {
                                redis_mock::allocator::free_shim(token.allocatedTok.cast());
                                token.allocatedTok = ptr::null_mut();
                            }
                        }
                    },
                    BatchSize::SmallInput,
                )
            });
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
            // SAFETY: 1. owner is the live original NewSimpleTokenizer allocation and
            // is transferred to its matching Free callback exactly once, exclusively.
            // 2. No token allocations remain; Free does not access the expired input,
            // the null stemmer, or take ownership of the still-live borrowed c_words.
            unsafe { tokenizer.Free.expect("NewSimpleTokenizer sets Free")(owner) };
        }
    }
}

criterion_group!(benches, scanning);
criterion_main!(benches);

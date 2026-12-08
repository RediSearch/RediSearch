/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Every test calls the native Snowball backend, which Miri cannot run.
#![cfg(not(miri))]

use language_ffi::RSLanguage;
use std::ffi::CStr;
use stemmer_ffi::{NewStemmer, ResetStemmer, StemmerType::SnowballStemmer};

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

#[test]
fn stem_callback_reports_logical_length_and_nul_terminates() {
    let owner = NewStemmer(SnowballStemmer, RSLanguage::English);
    // SAFETY: NewStemmer returned an owned, initialized stemmer, exclusively used here.
    let stemmer = unsafe { owner.as_ref() }.unwrap();
    let stem = |word: &str| {
        let mut len = usize::MAX;
        // SAFETY: 1. The context is exclusively owned. 2. word is readable.
        // 3. len is aligned, writable, and disjoint from the input and context.
        let result = unsafe {
            stemmer.Stem.unwrap()(stemmer.ctx, word.as_ptr().cast(), word.len(), &mut len)
        };
        // SAFETY: a non-null result is NUL-terminated and readable until the next call.
        (!result.is_null()).then(|| (unsafe { CStr::from_ptr(result) }.to_owned(), len))
    };
    // The length excludes the terminator, so C never subtracts one.
    assert_eq!(stem("going"), Some((c"+go".to_owned(), 3)));
    // An unchanged stem returns null.
    assert_eq!(stem("world"), None);
    // SAFETY: 1. The owner is transferred exactly once; no result remains borrowed.
    unsafe { stemmer.Free.unwrap()(owner) };
}

#[test]
fn native_backend_stems_like_the_callback() {
    let owner = NewStemmer(SnowballStemmer, RSLanguage::English);
    // SAFETY: NewStemmer returned an owned, initialized stemmer, exclusively used here.
    let stemmer = unsafe { owner.as_mut() }.unwrap();
    // SAFETY: 1. NewStemmer built this context, which only the callbacks have touched.
    let native = unsafe { stemmer.native() };
    let expansion = native.stem(b"going").unwrap().unwrap();
    assert_eq!(expansion.as_bytes(), b"+go");
    assert!(native.stem(b"world").unwrap().is_none());
    // SAFETY: 1. The owner is transferred exactly once; no result remains borrowed.
    unsafe { stemmer.Free.unwrap()(owner) };
}

#[test]
fn languages_without_algorithm_have_no_stemmer() {
    assert!(NewStemmer(SnowballStemmer, RSLanguage::Chinese).is_null());
}

#[test]
fn stemmer_reuse_requires_matching_language() {
    let languages = || (0..=RSLanguage::Unset as usize).map(|i| RSLanguage::from_repr(i).unwrap());
    for language in languages() {
        let owner = NewStemmer(SnowballStemmer, language);
        if owner.is_null() {
            continue;
        }
        // SAFETY: the constructor returned an initialized owner used exclusively here.
        let ctx = unsafe { owner.as_ref() }.unwrap().ctx;
        for requested in languages() {
            assert_eq!(
                // SAFETY: 1. The owner is live.
                unsafe { ResetStemmer(owner, SnowballStemmer, requested) } != 0,
                language == requested,
                "{language:?} -> {requested:?}"
            );
            // SAFETY: the owner is still live and exclusively accessible after reset.
            assert_eq!(unsafe { owner.as_ref() }.unwrap().ctx, ctx);
        }
        // SAFETY: the owner is still live and exclusively accessible.
        let free = unsafe { owner.as_ref() }.unwrap().Free.unwrap();
        // SAFETY: 1. The owner is transferred exactly once.
        unsafe { free(owner) };
    }
}

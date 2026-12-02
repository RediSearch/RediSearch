/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#![expect(
    clippy::multiple_unsafe_ops_per_block,
    reason = "FFI test operations share the resource-lifetime invariant documented at each block"
)]

use std::{mem::MaybeUninit, ptr, slice, sync::Arc};
use tokenize_ffi::*;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

#[test]
fn start_continues_positions_and_reset_restarts_them() {
    let mut text = b"FIRST second".to_vec();
    let text_ptr = text.as_mut_ptr();
    // SAFETY: Null resources need no retention; this test owns the returned tokenizer.
    let owner = unsafe { NewSimpleTokenizer(ptr::null_mut(), ptr::null_mut(), TOKENIZE_NOMODIFY) };
    let mut output = MaybeUninit::<Token>::uninit();
    let token = output.as_mut_ptr();
    // SAFETY: Live exclusive owner, non-overlapping writable document and uninitialized output.
    // Phonetics is disabled, so no read of the uninitialized phonetics field is permitted.
    unsafe {
        ((*owner).Start.unwrap())(owner, text_ptr.cast(), text.len(), 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token), 1);
        assert_eq!(
            slice::from_raw_parts((*token).tok.cast::<u8>(), (*token).tokLen as usize),
            b"first"
        );
        assert_eq!((*token).raw, text_ptr.cast());
        assert_eq!((*token).rawLen, 5);
        assert_eq!((*token).flags, TokenFlags::CopyStem as u32);
        assert!((*token).stem.is_null());
        assert_eq!((*token).stemLen, 0);
        assert!((*token).allocatedTok.is_null());
        let first = (*token).tok.cast::<u8>();
        assert_eq!(((*owner).Next.unwrap())(owner, token), 2);
        assert_eq!(slice::from_raw_parts(first, 5), b"first");
        assert_eq!((*token).raw, text_ptr.add(6).cast());
        assert_eq!(((*owner).Next.unwrap())(owner, token), 0);
        ((*owner).Start.unwrap())(owner, text_ptr.cast(), 0, 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token), 3);
        assert_eq!((*token).tokLen, 0);
        assert_eq!((*token).tok, text_ptr.cast());
        assert_eq!(((*owner).Next.unwrap())(owner, token), 0);
        ((*owner).Reset.unwrap())(owner, ptr::null_mut(), ptr::null_mut(), TOKENIZE_NOMODIFY);
        ((*owner).Start.unwrap())(owner, text_ptr.cast(), text.len(), 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token), 1);
        drop(text);
        ((*owner).Free.unwrap())(owner);
    }
}

// Phonetic expansion executes C Double Metaphone, which Miri cannot interpret.
#[cfg(not(miri))]
#[test]
fn phonetics_uses_normalized_growth_without_following_document_bytes() {
    use std::ffi::{CStr, CString};

    init_c_allocator();
    for (name, input, following) in [
        ("middle", "lead İİİİSmith next", Some(b"next".as_slice())),
        ("end", "lead İİİİSmith", None),
    ] {
        let mut text = input.as_bytes().to_vec();
        let original = text.as_mut_ptr();
        // SAFETY: 1. Both borrowed resources are null, so no resource must be retained.
        let owner = unsafe { NewSimpleTokenizer(ptr::null_mut(), ptr::null_mut(), 0) };
        // SAFETY: 1. Token contains only integers and raw pointers, all valid when zeroed.
        let mut token = unsafe { MaybeUninit::<Token>::zeroed().assume_init() };
        // SAFETY: 1. This test exclusively owns the live constructor result, aligned
        // initialized output, and disjoint writable document for all callbacks. Each
        // initialized token slice is read only until the next callback. Phonetic codes
        // use the initialized system allocator and are released exactly once; the
        // expanded token's Box is reconstructed with its original length and alignment.
        unsafe {
            ((*owner).Start.unwrap())(owner, original.cast(), text.len(), TOKENIZE_PHONETICS);
            assert_eq!(((*owner).Next.unwrap())(owner, &mut token), 1, "{name}");
            assert_eq!(((*owner).Next.unwrap())(owner, &mut token), 2, "{name}");
            let normalized = "i\u{307}i\u{307}i\u{307}i\u{307}smith".as_bytes();
            assert_eq!(token.raw, original.add(5).cast(), "{name}");
            assert_eq!(token.rawLen, 13, "{name}");
            assert_eq!(token.tokLen as usize, normalized.len(), "{name}");
            assert_eq!(
                slice::from_raw_parts(token.tok.cast::<u8>(), normalized.len()),
                normalized,
                "{name}"
            );
            assert_eq!(CStr::from_ptr(token.phoneticsPrimary), c"<ASM0", "{name}");
            assert_eq!(token.tok, token.allocatedTok, "{name}");
            drop(Box::from_raw(ptr::slice_from_raw_parts_mut(
                token.allocatedTok.cast::<u8>(),
                normalized.len(),
            )));
            let has_next = ((*owner).Next.unwrap())(owner, &mut token) != 0;
            assert_eq!(has_next, following.is_some(), "{name}");
            if let Some(expected) = following {
                assert_eq!(token.raw, original.add(19).cast(), "{name}");
                assert_eq!(
                    slice::from_raw_parts(token.tok.cast::<u8>(), token.tokLen as usize),
                    expected,
                    "{name}"
                );
                assert_eq!(((*owner).Next.unwrap())(owner, &mut token), 0, "{name}");
            }
            drop(CString::from_raw(token.phoneticsPrimary));
            ((*owner).Free.unwrap())(owner);
        }
    }
}

#[test]
fn reset_and_free_release_retained_stopwords() {
    // SAFETY: owned transfers precisely the Arc reference reconstructed here.
    let first = unsafe {
        Arc::from_raw(stopwords_ffi::owned(stopwords::StopWordList::new([
            b"skip".as_slice(),
        ])))
    };
    // SAFETY: As above, this is the constructor's sole Arc reference.
    let second = unsafe { Arc::from_raw(stopwords_ffi::owned(stopwords::StopWordList::new([]))) };
    let list = Arc::as_ptr(&first).cast_mut();
    // SAFETY: The caller holds a live list reference and owns the tokenizer.
    let owner = unsafe { NewSimpleTokenizer(ptr::null_mut(), list, 0) };
    assert_eq!(Arc::strong_count(&first), 2);
    // SAFETY: Owner and both immutable lists remain live through Reset and Free.
    unsafe {
        for _ in 0..2 {
            ((*owner).Reset.unwrap())(owner, ptr::null_mut(), list, 0);
            assert_eq!(Arc::strong_count(&first), 2);
        }
        let mut text = b"skip KEEP".to_vec();
        let mut token = MaybeUninit::<Token>::uninit();
        ((*owner).Start.unwrap())(owner, text.as_mut_ptr().cast(), text.len(), 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token.as_mut_ptr()), 1);
        assert_eq!((*token.as_ptr()).tokLen, 4);
        assert_eq!(
            slice::from_raw_parts((*token.as_ptr()).tok.cast::<u8>(), 4),
            b"keep"
        );
        ((*owner).Reset.unwrap())(owner, ptr::null_mut(), Arc::as_ptr(&second).cast_mut(), 0);
        assert_eq!(Arc::strong_count(&first), 1);
        assert_eq!(Arc::strong_count(&second), 2);
        ((*owner).Free.unwrap())(owner);
    }
    assert_eq!(Arc::strong_count(&second), 1);
}

#[test]
fn unicode_growth_transfers_only_the_expanded_allocation() {
    let mut text = "İ,ẞ".as_bytes().to_vec();
    let original = text.as_mut_ptr();
    // SAFETY: Null resources and caller-owned returned owner.
    let owner = unsafe { NewSimpleTokenizer(ptr::null_mut(), ptr::null_mut(), 0) };
    let mut output = MaybeUninit::<Token>::uninit();
    let token = output.as_mut_ptr();
    // SAFETY: Live owner and disjoint writable input/output. Read only fields Next initializes.
    unsafe {
        ((*owner).Start.unwrap())(owner, original.cast(), text.len(), 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token), 1);
        assert_eq!(
            slice::from_raw_parts((*token).tok.cast::<u8>(), (*token).tokLen as usize),
            "i\u{307}".as_bytes()
        );
        assert_eq!((*token).rawLen, 2);
        assert_eq!(
            (*token).flags,
            TokenFlags::CopyStem as u32 | TokenFlags::CopyRaw as u32
        );
        assert_eq!((*token).tok, (*token).allocatedTok);
        let allocation = (*token).allocatedTok;
        assert_eq!(((*owner).Next.unwrap())(owner, token), 2);
        assert_eq!((*token).raw, original.add(3).cast());
        assert_eq!((*token).rawLen, 3);
        assert_eq!((*token).tok, original.add(3).cast());
        assert_eq!(
            slice::from_raw_parts((*token).tok.cast::<u8>(), (*token).tokLen as usize),
            "ß".as_bytes()
        );
        assert!((*token).allocatedTok.is_null());
        ((*owner).Free.unwrap())(owner);
        drop(text);
        assert_eq!(
            slice::from_raw_parts(allocation.cast::<u8>(), 3),
            "i\u{307}".as_bytes()
        );
        drop(Box::from_raw(ptr::slice_from_raw_parts_mut(
            allocation.cast::<u8>(),
            3,
        )));
    }
}

// Only the C backend tests install system allocator callbacks.
#[cfg(not(miri))]
fn init_c_allocator() {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    // SAFETY: All tests using C allocators call this Once before allocating, so no callback
    // write races with a read. System callbacks match Rust's system-backed token outputs.
    INSTALL.call_once(|| unsafe {
        redis_module::raw::RedisModule_Alloc = Some(libc::malloc);
        redis_module::raw::RedisModule_Calloc = Some(libc::calloc);
        redis_module::raw::RedisModule_Realloc = Some(libc::realloc);
        redis_module::raw::RedisModule_Free = Some(libc::free);
        redis_module::raw::RedisModule_Strdup = Some(libc::strdup);
    });
}

// The tokenizer pool executes C code that Miri cannot interpret.
#[cfg(not(miri))]
#[test]
fn pool_release_drops_stopwords_and_reuse_resets_filtering_and_positions() {
    use language_ffi::RSLanguage;

    unsafe extern "C" {
        fn mempool_free_global();
    }
    init_c_allocator();
    // SAFETY: Each constructor transfers precisely the Arc reference reconstructed here.
    let first = unsafe {
        Arc::from_raw(stopwords_ffi::owned(stopwords::StopWordList::new([
            b"skip".as_slice(),
        ])))
    };
    // SAFETY: As above, this is the constructor's sole Arc reference.
    let second = unsafe {
        Arc::from_raw(stopwords_ffi::owned(stopwords::StopWordList::new([
            b"keep".as_slice(),
        ])))
    };
    for (words, expected) in [(&first, b"keep"), (&second, b"skip")] {
        let mut text = b"skip KEEP".to_vec();
        let mut output = MaybeUninit::<Token>::uninit();
        // SAFETY: This is the only pool-using test, providing GIL-equivalent exclusion. Lists
        // and disjoint input/output remain live until the owner returns to its pool.
        unsafe {
            let owner = GetTokenizer(
                RSLanguage::English,
                ptr::null_mut(),
                Arc::as_ptr(words).cast_mut(),
            );
            assert_eq!(Arc::strong_count(words), 2);
            ((*owner).Start.unwrap())(owner, text.as_mut_ptr().cast(), text.len(), 0);
            assert_eq!(((*owner).Next.unwrap())(owner, output.as_mut_ptr()), 1);
            let token = output.as_ptr();
            assert_eq!((*token).pos, 1);
            assert_eq!(
                slice::from_raw_parts((*token).tok.cast::<u8>(), (*token).tokLen as usize),
                expected
            );
            assert_eq!(((*owner).Next.unwrap())(owner, output.as_mut_ptr()), 0);
            Tokenizer_Release(owner);
        }
        assert_eq!(Arc::strong_count(words), 1);
    }
    for _ in 0..2 {
        // SAFETY: This test exclusively owns both pools, and both owners are returned before
        // cleanup. The NUL-terminated text also satisfies the retained Chinese C backend.
        unsafe {
            let simple = GetTokenizer(RSLanguage::English, ptr::null_mut(), ptr::null_mut());
            let chinese = GetTokenizer(RSLanguage::Chinese, ptr::null_mut(), ptr::null_mut());
            for (owner, copy_raw) in [(chinese, true), (simple, false)] {
                let mut text = b"hello\0".to_vec();
                let mut output = MaybeUninit::<Token>::uninit();
                ((*owner).Start.unwrap())(owner, text.as_mut_ptr().cast(), text.len() - 1, 0);
                assert_eq!(((*owner).Next.unwrap())(owner, output.as_mut_ptr()), 1);
                let token = output.as_ptr();
                assert_eq!((*token).flags & TokenFlags::CopyRaw as u32 != 0, copy_raw);
                assert_eq!(
                    slice::from_raw_parts((*token).tok.cast::<u8>(), (*token).tokLen as usize),
                    b"hello"
                );
                assert_eq!(((*owner).Next.unwrap())(owner, output.as_mut_ptr()), 0);
                Tokenizer_Release(owner);
            }
        }
    }
    // SAFETY: Both owners were returned and no other test uses the global tokenizer pools.
    unsafe { mempool_free_global() };
}

// Snowball and Double Metaphone execute C code that Miri cannot interpret.
#[cfg(not(miri))]
#[test]
fn stemming_options_and_phonetic_thresholds_clear_only_recomputed_fields() {
    use language_ffi::RSLanguage;
    use std::ffi::{CStr, CString};
    use stemmer_ffi::{NewStemmer, StemmerType};
    init_c_allocator();
    let stemmer = NewStemmer(StemmerType::SnowballStemmer, RSLanguage::English);
    // SAFETY: The backend remains live until the tokenizer is freed.
    let owner = unsafe { NewSimpleTokenizer(stemmer, ptr::null_mut(), 0) };
    // SAFETY: Every Token field is a pointer or integer, valid when zeroed.
    let mut token = unsafe { MaybeUninit::<Token>::zeroed().assume_init() };
    // SAFETY: Live exclusive resources and initialized output; copied strings outlive each callback.
    unsafe {
        for (options, expected) in [(0, Some(c"+world")), (TOKENIZE_NOSTEM, None)] {
            let mut text = b"worlds".to_vec();
            ((*owner).Start.unwrap())(owner, text.as_mut_ptr().cast(), text.len(), options);
            assert_ne!(((*owner).Next.unwrap())(owner, &mut token), 0);
            assert_eq!(
                (!token.stem.is_null()).then(|| CStr::from_ptr(token.stem)),
                expected
            );
            assert_eq!(
                token.stemLen,
                expected.map_or(0, |s| s.to_bytes().len() as u32)
            );
        }
        token.phoneticsPrimary = CString::new("old code").unwrap().into_raw();
        let mut text = b"Smith a".to_vec();
        ((*owner).Start.unwrap())(
            owner,
            text.as_mut_ptr().cast(),
            text.len(),
            TOKENIZE_PHONETICS,
        );
        assert_ne!(((*owner).Next.unwrap())(owner, &mut token), 0);
        assert_eq!(CStr::from_ptr(token.phoneticsPrimary), c"<SM0");
        let primary = token.phoneticsPrimary;
        assert_ne!(((*owner).Next.unwrap())(owner, &mut token), 0);
        assert_eq!(token.phoneticsPrimary, primary);
        drop(CString::from_raw(primary));
        ((*stemmer).Free.unwrap())(stemmer);
        ((*owner).Free.unwrap())(owner);
    }
}

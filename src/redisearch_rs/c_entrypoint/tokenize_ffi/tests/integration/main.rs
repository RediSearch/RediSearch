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
fn vtable_writes_outputs_and_preserves_document_pointer_provenance() {
    let mut text = b"FIRST second\0".to_vec();
    let text_ptr = text.as_mut_ptr();
    // SAFETY: 1 of NewSimpleTokenizer: null resources need no borrowing or retention.
    let owner = unsafe { NewSimpleTokenizer(ptr::null_mut(), ptr::null_mut(), TOKENIZE_NOMODIFY) };
    let mut output = MaybeUninit::<Token>::uninit();
    let token = output.as_mut_ptr();
    // SAFETY: RSTokenizer rules 1, 2, 4, 5: owner comes from the constructor; the Vec and
    // MaybeUninit provide disjoint, aligned, live writable storage. No backends are enabled.
    // Next initializes every field read here; returned spans stay within the Vec, including
    // text_ptr.add(6). Rule 6: borrowed token bytes stay live until text is dropped, and Free
    // then consumes only the owner, without reading its expired document.
    unsafe {
        assert_eq!(((*owner).Next.unwrap())(owner, token), 0);
        ((*owner).Start.unwrap())(owner, ptr::null_mut(), 0, 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token), 0);
        ((*owner).Start.unwrap())(owner, text_ptr.cast(), text.len() - 1, 0);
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
        // Multi-value indexing writes its position gap through the shared C prefix.
        (*owner).ctx.lastOffset = 10;
        assert_eq!(((*owner).Next.unwrap())(owner, token), 11);
        assert_eq!((*token).pos, 11);
        assert_eq!(slice::from_raw_parts(first, 5), b"first");
        assert_eq!((*token).raw, text_ptr.add(6).cast());
        assert_eq!(((*owner).Next.unwrap())(owner, token), 0);
        ((*owner).Start.unwrap())(owner, text_ptr.cast(), 5, 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token), 12);
        assert_eq!((*token).pos, 12);
        assert_eq!((*token).tok, text_ptr.cast());
        assert_eq!((*token).tokLen, 5);
        assert_eq!(
            slice::from_raw_parts((*token).tok.cast::<u8>(), 5),
            b"first"
        );
        assert_eq!((*token).raw, text_ptr.cast());
        assert_eq!((*token).rawLen, 5);
        assert_eq!(((*owner).Next.unwrap())(owner, token), 0);
        ((*owner).Start.unwrap())(owner, text_ptr.cast(), 0, 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token), 13);
        assert_eq!((*token).pos, 13);
        assert_eq!((*token).tok, text_ptr.cast());
        assert_eq!((*token).tokLen, 0);
        assert_eq!((*token).raw, text_ptr.cast());
        assert_eq!((*token).rawLen, 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token), 0);
        ((*owner).Start.unwrap())(owner, text_ptr.cast(), text.len() - 1, 0);
        (*owner).ctx.lastOffset = u32::MAX;
        assert_eq!(((*owner).Next.unwrap())(owner, token), 0);
        drop(text);
        ((*owner).Free.unwrap())(owner);
    }
}

#[test]
fn reset_and_free_release_retained_stopwords() {
    // SAFETY: 1 of Arc::from_raw: owned returns Arc::into_raw's pointer with its sole strong
    // reference; this reconstruction uses the original type and consumes that reference once.
    let first = unsafe {
        Arc::from_raw(stopwords_ffi::owned(stopwords::StopWordList::new([
            b"skip".as_slice(),
        ])))
    };
    // SAFETY: 1 of Arc::from_raw: owned transfers the original Arc allocation's sole strong
    // reference, reconstructed once with its original type and allocator.
    let second = unsafe { Arc::from_raw(stopwords_ffi::owned(stopwords::StopWordList::new([]))) };
    let list = Arc::as_ptr(&first).cast_mut();
    // SAFETY: 1 of NewSimpleTokenizer: first keeps this constructor list live and immutable;
    // the null stemmer requires no borrow.
    let owner = unsafe { NewSimpleTokenizer(ptr::null_mut(), list, 0) };
    assert_eq!(Arc::strong_count(&first), 2);
    // SAFETY: RSTokenizer rules 1, 2, 4, 5: the constructor owner is exclusively accessed,
    // both Arcs keep their immutable lists live, and Vec/MaybeUninit storage is disjoint
    // and aligned. Next initializes the fields read; its returned slice is within text.
    // Rule 6: no allocated token is returned, and Free consumes the owner exactly once.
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
    // SAFETY: 1 of NewSimpleTokenizer: both resources are null, requiring no borrow.
    let owner = unsafe { NewSimpleTokenizer(ptr::null_mut(), ptr::null_mut(), 0) };
    let mut output = MaybeUninit::<Token>::uninit();
    let token = output.as_mut_ptr();
    // SAFETY: RSTokenizer rules 1, 2, 4, 5: the constructor owner, Vec and MaybeUninit are
    // live, aligned and disjoint; no backend is enabled, and Next initializes fields read.
    // Returned spans and original.add(3) remain in text. Rule 6 transfers the expanded
    // allocation to us: its three-byte slice is kept separately across callbacks, then
    // reconstructed once with Box::from_raw using its original length/type/allocator.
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

// Serializes tests that read or write the global configuration when they share a process.
#[cfg(not(miri))]
static CONFIG_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

// Tests that call native dependencies install system allocator callbacks.
#[cfg(not(miri))]
fn init_c_allocator() {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    // SAFETY: 1. Every allocator-using test calls this Once before reading the globals,
    // excluding concurrent writes. These libc functions match each callback's C ABI and
    // Rust's system-backed token allocations; the callbacks remain installed until exit.
    INSTALL.call_once(|| unsafe {
        redis_module::raw::RedisModule_Alloc = Some(libc::malloc);
        redis_module::raw::RedisModule_Calloc = Some(libc::calloc);
        redis_module::raw::RedisModule_Realloc = Some(libc::realloc);
        redis_module::raw::RedisModule_Free = Some(libc::free);
        redis_module::raw::RedisModule_Strdup = Some(libc::strdup);
    });
}

// Friso executes C code that Miri cannot interpret.
#[cfg(not(miri))]
#[test]
fn chinese_callbacks_preserve_caller_owned_token_storage() {
    init_c_allocator();
    let _config = CONFIG_LOCK.lock().unwrap();
    let mut text = b"  HeLLo\\ world\0".to_vec();
    let start = text.as_mut_ptr();
    let mut phonetics = *b"AB\0";
    let phonetics_ptr = phonetics.as_mut_ptr().cast();
    let mut output = MaybeUninit::<Token>::uninit();
    let token = output.as_mut_ptr();
    // SAFETY: NewChineseQueryTokenizer rule 1: allocator callbacks are installed and the test
    // archive supplies the default configuration. RSTokenizer rules 1–5: the owner is
    // exclusive, the terminated document and output are live, aligned and disjoint, and
    // Chinese callbacks do not use phonetics even when requested. Rule 6: read borrowed
    // bytes before the next callback; Free consumes the owner after the document drops.
    unsafe {
        let owner = NewChineseQueryTokenizer();
        (&raw mut (*token).phoneticsPrimary).write(phonetics_ptr);
        ((*owner).Start.unwrap())(owner, start.cast(), text.len() - 1, TOKENIZE_PHONETICS);
        (*owner).ctx.lastOffset = 9;
        assert_eq!(((*owner).Next.unwrap())(owner, token), 10);
        assert_eq!((*token).pos, 10);
        assert_eq!((*token).raw, start.add(2).cast());
        assert_eq!((*token).rawLen, 12);
        assert_eq!(
            slice::from_raw_parts((*token).tok.cast::<u8>(), (*token).tokLen as usize),
            b"hello world"
        );
        assert_eq!(
            (*token).flags,
            TokenFlags::CopyRaw as u32 | TokenFlags::CopyStem as u32
        );
        assert!((*token).stem.is_null());
        assert_eq!((*token).stemLen, 0);
        assert!((*token).allocatedTok.is_null());
        assert_eq!((*token).phoneticsPrimary, phonetics_ptr);
        assert_eq!(phonetics, *b"AB\0");
        assert_eq!(((*owner).Next.unwrap())(owner, token), 0);
        drop(text);
        ((*owner).Free.unwrap())(owner);
    }
    ChineseTokenizer_ReleaseQueryEngine();
}

// Friso executes C code that Miri cannot interpret.
#[cfg(not(miri))]
#[test]
fn chinese_reset_preserves_the_current_document_cursor() {
    init_c_allocator();
    let _config = CONFIG_LOCK.lock().unwrap();
    let mut text = b"hello,world\0".to_vec();
    let mut output = MaybeUninit::<Token>::uninit();
    let token = output.as_mut_ptr();
    // SAFETY: The initialized allocator, live NUL-terminated document, exclusive owner, and
    // disjoint writable output satisfy NewChineseQueryTokenizer and RSTokenizer rules 1–5. Each
    // token is read before reuse; Free consumes the owner before the document is dropped.
    unsafe {
        let owner = NewChineseQueryTokenizer();
        ((*owner).Start.unwrap())(owner, text.as_mut_ptr().cast(), text.len() - 1, 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token), 1);
        assert_eq!(
            slice::from_raw_parts((*token).tok.cast::<u8>(), (*token).tokLen as usize),
            b"hello"
        );
        ((*owner).Reset.unwrap())(owner, ptr::null_mut(), ptr::null_mut(), 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token), 1);
        assert_eq!(
            slice::from_raw_parts((*token).tok.cast::<u8>(), (*token).tokLen as usize),
            b"world"
        );
        assert_eq!((*token).pos, 1);
        ((*owner).Free.unwrap())(owner);
    }
    ChineseTokenizer_ReleaseQueryEngine();
}

// Query expansion calls native Friso, which Miri cannot interpret.
#[cfg(not(miri))]
#[test]
fn query_tokenizers_can_be_freed_between_searches_and_released_at_shutdown() {
    init_c_allocator();
    let _config = CONFIG_LOCK.lock().unwrap();
    let mut text = *b"hello\0";
    for _ in 0..2 {
        let mut output = MaybeUninit::<Token>::uninit();
        // SAFETY: NewChineseQueryTokenizer rule 1: allocators and default config are initialized.
        // RSTokenizer rules 1–6: the tokenizer is exclusive, text is writable and terminated,
        // output is disjoint and aligned, and borrowed token bytes are not used after Free.
        unsafe {
            let owner = NewChineseQueryTokenizer();
            ((*owner).Start.unwrap())(owner, text.as_mut_ptr().cast(), text.len() - 1, 0);
            assert_eq!(((*owner).Next.unwrap())(owner, output.as_mut_ptr()), 1);
            ((*owner).Free.unwrap())(owner);
        }
    }
    ChineseTokenizer_ReleaseQueryEngine();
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
    let _config = CONFIG_LOCK.lock().unwrap();
    // SAFETY: 1 of Arc::from_raw: owned transfers the original Arc allocation's sole strong
    // reference, reconstructed once with its original type and allocator.
    let first = unsafe {
        Arc::from_raw(stopwords_ffi::owned(stopwords::StopWordList::new([
            b"skip".as_slice(),
        ])))
    };
    // SAFETY: 1 of Arc::from_raw: owned transfers the original Arc allocation's sole strong
    // reference, reconstructed once with its original type and allocator.
    let second = unsafe {
        Arc::from_raw(stopwords_ffi::owned(stopwords::StopWordList::new([
            b"keep".as_slice(),
        ])))
    };
    for (words, expected) in [(&first, b"keep"), (&second, b"skip")] {
        let mut text = b"skip KEEP".to_vec();
        let mut output = MaybeUninit::<Token>::uninit();
        // SAFETY: GetTokenizer 1, 2 and Tokenizer_Release 1: this is the only pool-using test,
        // with initialized allocators and live immutable lists. RSTokenizer rules 1, 2, 4, 5:
        // the pool gives exclusive ownership; Vec/MaybeUninit storage is aligned, disjoint
        // and live; Next initializes the returned span before it is read. Rule 6: no allocated
        // token is returned, and Release consumes the owner before these buffers are dropped.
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
    let mut previous_chinese = ptr::null_mut();
    for iteration in 0..2 {
        // SAFETY: GetTokenizer 1, 2 and Tokenizer_Release 1: only this test accesses the pools,
        // allocator callbacks are installed, and resources are null. RSTokenizer rules 1–5:
        // pooled owners are exclusive; Vec and MaybeUninit are aligned, disjoint and live;
        // text has a NUL at len with no earlier NUL. Next initializes each span read here.
        // Rule 6: Chinese output is read before reuse; both owners are returned
        // before pool cleanup, with no outstanding token access.
        unsafe {
            let simple = GetTokenizer(RSLanguage::English, ptr::null_mut(), ptr::null_mut());
            let chinese = GetTokenizer(RSLanguage::Chinese, ptr::null_mut(), ptr::null_mut());
            if iteration == 1 {
                assert_eq!(chinese, previous_chinese);
                let mut output = MaybeUninit::<Token>::uninit();
                assert_eq!(((*chinese).Next.unwrap())(chinese, output.as_mut_ptr()), 0);
            }
            previous_chinese = chinese;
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
    // SAFETY: 1. Every retrieved owner has returned to its pool, no token is still accessed,
    // and this is the only test using pools. Installed allocators outlive pool destruction.
    unsafe { mempool_free_global() };
}

// Snowball and Double Metaphone execute C code that Miri cannot interpret.
#[cfg(not(miri))]
#[test]
fn output_stem_borrows_backend_and_phonetic_allocation_transfers_to_caller() {
    use language_ffi::RSLanguage;
    use std::ffi::{CStr, CString};
    use stemmer_ffi::{NewStemmer, StemmerType};
    init_c_allocator();
    let _config = CONFIG_LOCK.lock().unwrap();
    let stemmer = NewStemmer(StemmerType::SnowballStemmer, RSLanguage::English);
    // SAFETY: 1 of NewSimpleTokenizer: NewStemmer returned this exclusively borrowed backend;
    // it remains live through its last Next use. Null stopwords require no retention.
    let owner = unsafe { NewSimpleTokenizer(stemmer, ptr::null_mut(), 0) };
    // SAFETY: 1 of assume_init: Token contains only raw pointers and integers, all initialized
    // to their valid zero representation by zeroed; it has no references or enum fields.
    let mut token = unsafe { MaybeUninit::<Token>::zeroed().assume_init() };
    let previous = CString::new("old code").unwrap().into_raw();
    token.phoneticsPrimary = previous;
    // SAFETY: RSTokenizer rules 1, 2, 4, 5: the constructor owner and stemmer are exclusive,
    // text/output are aligned, disjoint and live, and phoneticsPrimary owns previous.
    // Configuration is not changed here and allocators are installed. Rule 6: each CStr read
    // uses a live NUL-terminated backend string or caller-owned allocation before its next
    // mutation/free. The last code is released by the Next that clears the field.
    // The stemmer is freed only after its last use; owner destruction does not access it.
    unsafe {
        let mut text = b"worlds".to_vec();
        ((*owner).Start.unwrap())(owner, text.as_mut_ptr().cast(), text.len(), 0);
        assert_ne!(((*owner).Next.unwrap())(owner, &mut token), 0);
        assert_eq!(CStr::from_ptr(token.stem), c"+world");
        assert_eq!(token.stemLen, 6);
        assert_ne!(token.flags & TokenFlags::CopyStem as u32, 0);
        assert_eq!(token.phoneticsPrimary, previous);
        assert_eq!(CStr::from_ptr(previous), c"old code");
        ((*owner).Start.unwrap())(owner, text.as_mut_ptr().cast(), text.len(), TOKENIZE_NOSTEM);
        assert_ne!(((*owner).Next.unwrap())(owner, &mut token), 0);
        assert!(token.stem.is_null());
        assert_eq!(token.stemLen, 0);
        assert_eq!(token.phoneticsPrimary, previous);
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
        // Digits have no code: the previous one is released and the field cleared.
        let mut text = b"12345".to_vec();
        ((*owner).Start.unwrap())(
            owner,
            text.as_mut_ptr().cast(),
            text.len(),
            TOKENIZE_PHONETICS,
        );
        assert_ne!(((*owner).Next.unwrap())(owner, &mut token), 0);
        assert!(token.phoneticsPrimary.is_null());
        ((*stemmer).Free.unwrap())(stemmer);
        ((*owner).Free.unwrap())(owner);
    }
}

// Snowball and Double Metaphone execute C that Miri cannot interpret.
#[cfg(not(miri))]
#[test]
fn length_thresholds_are_reread_on_every_next() {
    use language_ffi::RSLanguage;
    use std::ffi::{CStr, CString};
    use stemmer_ffi::{NewStemmer, StemmerType};
    init_c_allocator();
    let _config = CONFIG_LOCK.lock().unwrap();
    // SAFETY: CONFIG_LOCK excludes every other access to the global configuration.
    let (min_stem_len, min_phonetic_len) = unsafe {
        (
            ffi::RSGlobalConfig.iteratorsConfigParams.minStemLength,
            ffi::RSGlobalConfig.minPhoneticTermLen,
        )
    };
    let stemmer = NewStemmer(StemmerType::SnowballStemmer, RSLanguage::English);
    // SAFETY: 1 of NewSimpleTokenizer: NewStemmer returned this exclusively borrowed backend;
    // it remains live through its last Next use. Null stopwords require no retention.
    let owner = unsafe { NewSimpleTokenizer(stemmer, ptr::null_mut(), 0) };
    // SAFETY: 1 of assume_init: Token contains only raw pointers and integers, all initialized
    // to their valid zero representation by zeroed; it has no references or enum fields.
    let mut token = unsafe { MaybeUninit::<Token>::zeroed().assume_init() };
    // SAFETY: RSTokenizer rules 1, 2, 4, 5: the constructor owner and stemmer are exclusive,
    // text/output are aligned, disjoint and live, and phoneticsPrimary starts null.
    // CONFIG_LOCK excludes other configuration accesses, and allocators are installed.
    // Rule 6: each stem and phonetic code is read before the next Next call; the code is
    // reclaimed once with CString::from_raw. The stemmer is freed after its last use.
    unsafe {
        let mut text = b"worlds worlds worlds".to_vec();
        ffi::RSGlobalConfig.iteratorsConfigParams.minStemLength = 7;
        ((*owner).Start.unwrap())(owner, text.as_mut_ptr().cast(), text.len(), 0);
        assert_eq!(((*owner).Next.unwrap())(owner, &mut token), 1);
        assert!(token.stem.is_null());
        ffi::RSGlobalConfig.iteratorsConfigParams.minStemLength = 6;
        assert_eq!(((*owner).Next.unwrap())(owner, &mut token), 2);
        assert_eq!(
            slice::from_raw_parts(token.stem.cast::<u8>(), token.stemLen as usize),
            b"+world"
        );
        ffi::RSGlobalConfig.iteratorsConfigParams.minStemLength = 7;
        assert_eq!(((*owner).Next.unwrap())(owner, &mut token), 3);
        assert!(token.stem.is_null());
        assert_eq!(((*owner).Next.unwrap())(owner, &mut token), 0);

        let mut text = b"Smith Smith Smith".to_vec();
        ffi::RSGlobalConfig.minPhoneticTermLen = 6;
        ((*owner).Start.unwrap())(
            owner,
            text.as_mut_ptr().cast(),
            text.len(),
            TOKENIZE_PHONETICS | TOKENIZE_NOSTEM,
        );
        assert_eq!(((*owner).Next.unwrap())(owner, &mut token), 4);
        assert!(token.phoneticsPrimary.is_null());
        ffi::RSGlobalConfig.minPhoneticTermLen = 5;
        assert_eq!(((*owner).Next.unwrap())(owner, &mut token), 5);
        assert_eq!(CStr::from_ptr(token.phoneticsPrimary), c"<SM0");
        let primary = token.phoneticsPrimary;
        ffi::RSGlobalConfig.minPhoneticTermLen = 6;
        assert_eq!(((*owner).Next.unwrap())(owner, &mut token), 6);
        assert_eq!(token.phoneticsPrimary, primary);
        assert_eq!(((*owner).Next.unwrap())(owner, &mut token), 0);

        drop(CString::from_raw(primary));
        ((*owner).Free.unwrap())(owner);
        ((*stemmer).Free.unwrap())(stemmer);
        ffi::RSGlobalConfig.iteratorsConfigParams.minStemLength = min_stem_len;
        ffi::RSGlobalConfig.minPhoneticTermLen = min_phonetic_len;
    }
}

// The pool resets a reused owner, so a stale document is never read.
#[test]
fn next_after_exhaustion_or_reset_does_not_read_the_document() {
    // SAFETY: 1 of NewSimpleTokenizer: null resources require no borrow.
    let owner = unsafe { NewSimpleTokenizer(ptr::null_mut(), ptr::null_mut(), 0) };
    let mut token = MaybeUninit::<Token>::uninit();
    // SAFETY: RSTokenizer rules 1, 2, 5: the constructor owner is exclusive and text/output
    // are aligned, disjoint and live during scanning. After exhaustion and after Reset the
    // text is dropped: Next must return 0 without borrowing it. Free consumes the owner once.
    unsafe {
        let mut text = b"only".to_vec();
        ((*owner).Start.unwrap())(owner, text.as_mut_ptr().cast(), text.len(), 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token.as_mut_ptr()), 1);
        assert_eq!(((*owner).Next.unwrap())(owner, token.as_mut_ptr()), 0);
        drop(text);
        assert_eq!(((*owner).Next.unwrap())(owner, token.as_mut_ptr()), 0);

        let mut text = b"first second".to_vec();
        ((*owner).Start.unwrap())(owner, text.as_mut_ptr().cast(), text.len(), 0);
        assert_eq!(((*owner).Next.unwrap())(owner, token.as_mut_ptr()), 2);
        ((*owner).Reset.unwrap())(owner, ptr::null_mut(), ptr::null_mut(), 0);
        assert!((*owner).ctx.text.is_null());
        drop(text);
        assert_eq!(((*owner).Next.unwrap())(owner, token.as_mut_ptr()), 0);
        ((*owner).Free.unwrap())(owner);
    }
}

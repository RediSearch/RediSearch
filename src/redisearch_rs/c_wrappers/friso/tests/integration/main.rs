/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// These tests invoke native Friso, which Miri cannot execute.
#![cfg(not(miri))]

use cndict_loader::Record;
use friso::Dictionary;
use std::{
    ffi::{CStr, CString},
    slice,
    sync::Once,
};
use tokenize_cn::Segments;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

/// Initialize the mock API once before parallel tests allocate native strings.
fn init_redis() {
    static INIT: Once = Once::new();
    INIT.call_once(redis_mock::init_redis_module_mock);
}

fn dictionary() -> Dictionary {
    init_redis();
    Dictionary::default()
}

/// Inspect a native entry while borrowing its dictionary-owned strings.
fn entry<'dictionary>(
    dictionary: &'dictionary Dictionary,
    lexicon: u32,
    word: &CStr,
) -> (u32, Option<Vec<&'dictionary CStr>>) {
    // SAFETY: 1. dictionary owns initialized native storage borrowed for this lookup.
    // 2. Test lexicons are 0 or 11, within Friso's table. 3. word is a live CStr;
    // lookup reads its bytes without mutating them or the shared dictionary.
    let pointer =
        unsafe { ffi::friso_dic_get(dictionary.as_ptr(), lexicon, word.as_ptr().cast_mut()) };
    // SAFETY: 1. A non-null result is aligned, initialized and owned by dictionary.
    // 2. The shared dictionary borrow prevents mutation or freeing during the reference.
    let entry = unsafe { pointer.as_ref() }.expect("the inserted word exists");
    // SAFETY: 1. A non-null syn points to the entry's initialized, aligned array.
    // 2. The dictionary borrow keeps that array alive and unchanged.
    let synonyms = unsafe { entry.syn.as_ref() }.map(|array| {
        // SAFETY: 1. Friso allocates aligned, non-null storage with length initialized pointers,
        // within one allocation smaller than isize::MAX. 2. dictionary keeps it live and immutable.
        let items = unsafe { slice::from_raw_parts(array.items, array.length as usize) };
        items
            .iter()
            .map(|&pointer| {
                // SAFETY: 1. Each pointer owns initialized bytes through a NUL in one allocation.
                // 2. The dictionary borrow keeps those bytes live and immutable.
                unsafe { CStr::from_ptr(pointer.cast()) }
            })
            .collect()
    });
    (entry.fre, synonyms)
}

#[test]
fn ignores_unsupported_lexicons() {
    let mut dictionary = dictionary();
    for lexicon in [12, 31, 255] {
        dictionary.insert(Record {
            lexicon,
            term: c"ignored",
            synonyms: vec![c"one", c"two"],
            frequency: 100,
        });
    }
    // SAFETY: 1. dictionary owns initialized Friso storage. 2. This test has exclusive access.
    assert_eq!(unsafe { ffi::friso_all_dic_size(dictionary.as_ptr()) }, 0);
}

#[test]
fn owns_copies_of_terms_and_synonyms() {
    let mut dictionary = dictionary();
    insert_copies(&mut dictionary);
    assert_eq!(
        entry(&dictionary, 0, c"词"),
        (0x12345678, Some(vec![c"同义"]))
    );
}

/// Drop the source strings before the caller inspects or replaces their copies.
fn insert_copies(dictionary: &mut Dictionary) {
    let term = c"词".to_owned();
    let synonym = c"同义".to_owned();
    dictionary.insert(Record {
        lexicon: 0,
        term: &term,
        synonyms: vec![&synonym],
        frequency: 0x12345678,
    });
}

#[test]
fn replaces_existing_entries() {
    let mut dictionary = dictionary();
    insert_copies(&mut dictionary);
    dictionary.insert(Record {
        lexicon: 0,
        term: c"词",
        synonyms: vec![],
        frequency: 7,
    });
    assert_eq!(entry(&dictionary, 0, c"词"), (7, None));
}

#[test]
fn embedded_view_has_the_compiled_blob_extent() {
    let (input, _) = friso::embedded_data();
    // SAFETY: 1. The generated C length is initialized and immutable for the process lifetime.
    let compressed_length = unsafe { ffi::ChineseDictCompressedLength };
    assert_eq!(input.len(), size_of::<u32>() + compressed_length);
}

#[test]
fn loads_builtin_words_frequencies_and_synonyms() {
    let mut dictionary = dictionary();
    dictionary.load_builtin().unwrap();
    // lex-chars.lex supplies this frequency independently of the decoder.
    assert_eq!(entry(&dictionary, 0, c"退"), (28211, None));
    // lex-en.lex supplies these synonyms in this order.
    assert_eq!(
        entry(&dictionary, 11, c"decimal").1,
        Some(vec![c"decimals", c"fraction"])
    );
}

#[test]
fn replacing_a_released_document_restarts_segmentation() {
    init_redis();
    let mut task = friso::Task::new(None);
    let old = CString::new("alpha beta").unwrap();
    // SAFETY: 1. The CString is live through both the bind and the source borrow below.
    unsafe { task.bind(old.as_ptr().cast_mut()) };
    {
        // SAFETY: 1. The previous bind points to the live and unchanged CString.
        let mut source = unsafe { task.source() };
        assert_eq!(source.next().unwrap().raw, 0..5);
    }
    drop(old);
    let new = c"那時";
    // SAFETY: 1. The new CStr is static; replacing the binding does not read the old pointer.
    unsafe { task.bind(new.as_ptr().cast_mut()) };
    // SAFETY: 1. The new binding points into the unchanged static CStr.
    let mut source = unsafe { task.source() };
    assert_eq!(source.next().unwrap().raw, 0..6);
    assert_eq!(source.word(), "那时".as_bytes());
    assert!(source.next().is_none());
}

#[test]
fn keeps_mixed_letter_digit_terms_unsplit() {
    init_redis();
    let mut task = friso::Task::new(None);
    let text = c"qq2013";
    // SAFETY: 1. The CStr is live through the bind and source borrow.
    unsafe { task.bind(text.as_ptr().cast_mut()) };
    // SAFETY: 1. The bound CStr remains live and unchanged during the scan.
    let mut source = unsafe { task.source() };
    assert_eq!(source.next().unwrap().raw, 0..6);
    assert_eq!(source.word(), b"qq2013");
    assert!(source.next().is_none());
}

#[test]
fn ignores_incomplete_utf8_at_the_end_of_input() {
    init_redis();
    let mut task = friso::Task::new(None);
    for character in ['é', '猫', '🐈'] {
        let mut buffer = [0; 4];
        let encoded = character.encode_utf8(&mut buffer).as_bytes();
        for tail in 1..encoded.len() {
            let input = CString::new([b"hello ", &encoded[..tail]].concat()).unwrap();
            // SAFETY: 1. The CString remains initialized and unchanged during this scan.
            unsafe { task.bind(input.as_ptr().cast_mut()) };
            // SAFETY: 1. The CString remains live through the source borrow.
            let mut source = unsafe { task.source() };
            assert_eq!(source.next().unwrap().raw, 0..5, "{character}: {tail}");
            assert_eq!(source.word(), b"hello");
            assert!(source.next().is_none(), "{character}: {tail}");
            assert_eq!(
                source.advance(0),
                input.as_bytes().len(),
                "{character}: {tail}"
            );
        }
    }
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use rdb_io::RdbIO;
use std::io::Cursor;
use stopwords::{LoadError, MAX_STOPWORDLIST_SIZE, StopWordList, TooManyStoredWords};

#[test]
fn empty_word_is_a_stopword() {
    let list = StopWordList::new([b"".as_slice()]);
    assert_eq!(list.len(), 1);
    assert!(list.contains(b""));
}

#[test]
fn membership_requires_a_whole_word() {
    let list = StopWordList::new([b"xy".as_slice()]);
    assert!(!list.contains(b"x"));
    assert!(!list.contains(b"xyz"));
}

#[test]
fn empty_list_contains_nothing() {
    let empty = StopWordList::new([]);
    assert!(empty.is_empty());
    assert!(!empty.contains(b""));
}

#[test]
fn input_limit_counts_duplicates() {
    let mut words =
        std::iter::repeat_n(b"same".as_slice(), MAX_STOPWORDLIST_SIZE).chain([b"extra".as_slice()]);
    let list = StopWordList::new(&mut words);
    assert_eq!(list.len(), 1);
    assert!(list.contains(b"same"));
    assert!(!list.contains(b"extra"));
    assert_eq!(words.next(), Some(b"extra".as_slice()));
}

#[test]
fn stored_words_are_not_normalized() {
    let list = StopWordList::from_stored(2, [b"UPPER".as_slice(), b"a\0b"]).unwrap();
    assert_eq!(
        list.iter().collect::<Vec<_>>(),
        [b"UPPER".to_vec(), b"a\0b".to_vec()]
    );
    assert!(!list.contains(b"UPPER"));
}

#[test]
fn stored_count_bounds_the_words_read() {
    let mut words = [b"a".as_slice(), b"b", b"c"].into_iter();
    let list = StopWordList::from_stored(2, &mut words).unwrap();
    assert_eq!(
        list.iter().collect::<Vec<_>>(),
        [b"a".to_vec(), b"b".to_vec()]
    );
    assert_eq!(words.next(), Some(b"c".as_slice()));
}

#[test]
fn stored_count_over_the_limit_is_rejected_before_reading() {
    for count in [MAX_STOPWORDLIST_SIZE as u64 + 1, u64::MAX] {
        let mut words = std::iter::repeat_n(b"word".as_slice(), MAX_STOPWORDLIST_SIZE + 1);
        let result = StopWordList::from_stored(count, &mut words);
        assert_eq!(result.err(), Some(TooManyStoredWords { count }));
        assert_eq!(words.len(), MAX_STOPWORDLIST_SIZE + 1);
    }
}

#[test]
fn stored_count_at_the_limit_is_accepted() {
    // Only the declared count is checked, so no words need to follow it.
    let list = StopWordList::from_stored(MAX_STOPWORDLIST_SIZE as u64, [b"word".as_slice()]);
    assert_eq!(list.map(|list| list.len()), Ok(1));
}

#[test]
fn key_lengths_use_low_sixteen_bits() {
    for length in [65535, 65536, 65537] {
        // A leading NUL leaves normalization unchanged without scanning a long word under Miri.
        let mut word = vec![b'x'; length];
        word[0] = 0;
        let list = StopWordList::new([word.as_slice()]);
        assert_eq!(list.iter().next().unwrap(), word[..length % 65536]);
        assert!(list.contains(&word));
    }
}

#[test]
fn default_words() {
    let list = StopWordList::default();
    let expected: Vec<_> = concat!(
        "a an and are as at be but by for if in into is it no not of on or such ",
        "that the their then there these they this to was will with",
    )
    .split_ascii_whitespace()
    .map(str::as_bytes)
    .collect();
    assert_eq!(list.len(), expected.len());
    assert_eq!(list.iter().collect::<Vec<_>>(), expected);
    for word in [b"THE".as_slice(), b"a", b"with"] {
        assert!(list.contains(word));
    }
    assert!(!list.contains(b"redis"));
}

#[test]
fn info_string_quotes_and_joins_sorted_words() {
    for (name, words, expected) in [
        ("empty", vec![], b"".as_slice()),
        ("single", vec![b"FOO".as_slice()], b"\"foo\""),
        (
            "unsorted duplicates",
            vec![b"zebra".as_slice(), b"APPLE", b"mango", b"apple"],
            b"\"apple\",\"mango\",\"zebra\"",
        ),
    ] {
        assert_eq!(StopWordList::new(words).info_string(), expected, "{name}");
    }
}

/// The serialized form of `words`: their count, then each word, in the given order.
fn stored_bytes(words: &[&[u8]]) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut cursor = Cursor::new(&mut bytes);
    (&mut cursor).write_u64(words.len() as u64);
    for word in words {
        (&mut cursor).write_buffer(word);
    }
    bytes
}

fn load(mut bytes: Vec<u8>) -> Result<StopWordList, LoadError> {
    StopWordList::load(&mut &mut Cursor::new(&mut bytes))
}

#[test]
fn save_writes_sorted_stored_keys() {
    let words = [b"zebra".as_slice(), b"APPLE", b"a\0b", b"\xff"];
    let list = StopWordList::from_stored(words.len() as u64, words).unwrap();
    let mut saved = Vec::new();
    list.save(&mut &mut Cursor::new(&mut saved));
    assert_eq!(saved, stored_bytes(&[b"APPLE", b"a\0b", b"zebra", b"\xff"]));
}

#[test]
fn load_rejects_truncated_input() {
    let valid = stored_bytes(&[b"first", b"second"]);
    for end in 0..valid.len() {
        assert!(
            matches!(load(valid[..end].to_vec()), Err(LoadError::Io(_))),
            "{end}"
        );
    }
}

#[test]
fn load_rejects_an_oversized_count() {
    let count = MAX_STOPWORDLIST_SIZE + 1;
    let result = load(stored_bytes(&vec![b"word".as_slice(); count]));
    assert!(matches!(
        result,
        Err(LoadError::TooManyWords(TooManyStoredWords { count: c })) if c == count as u64
    ));
}

#[cfg(not(miri))]
mod properties {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeSet;

    proptest! {
        #[test]
        fn stored_keys_and_membership_match_normalized_set(
            words in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..32), 0..50),
            query in prop::collection::vec(any::<u8>(), 0..32),
        ) {
            let list = StopWordList::new(words.iter().map(Vec::as_slice));
            let expected: BTreeSet<_> = words.iter()
                .map(|word| string_utils::unicode::tolower_bytes(word).into_owned()).collect();
            prop_assert_eq!(list.iter().collect::<BTreeSet<_>>(), expected.clone());
            for word in &words {
                prop_assert!(list.contains(word));
            }
            prop_assert_eq!(list.contains(&query), expected.contains(string_utils::unicode::tolower_bytes(&query).as_ref()));
        }

        #[test]
        fn construction_limits_mixed_duplicates(
            words in prop::collection::vec(b'A'..b'Q', MAX_STOPWORDLIST_SIZE - 2..=MAX_STOPWORDLIST_SIZE + 2),
        ) {
            let expected: BTreeSet<_> = words.iter().take(MAX_STOPWORDLIST_SIZE).map(|word| vec![word.to_ascii_lowercase()]).collect();
            let mut input = words.iter();
            let mut consumed = 0;
            let list = StopWordList::new(std::iter::from_fn(|| {
                input.next().map(|word| {
                    consumed += 1;
                    std::slice::from_ref(word)
                })
            }));
            prop_assert_eq!(consumed, words.len().min(MAX_STOPWORDLIST_SIZE));
            prop_assert_eq!(input.copied().collect::<Vec<_>>(), words.iter().skip(MAX_STOPWORDLIST_SIZE).copied().collect::<Vec<_>>());
            prop_assert_eq!(list.len(), expected.len());
            prop_assert_eq!(list.iter().collect::<BTreeSet<_>>(), expected);
        }

        #[test]
        fn iteration_matches_sorted_unique_words(words in prop::collection::vec(
            prop::collection::vec(any::<u8>(), 0..32), 0..50,
        )) {
            let list = StopWordList::from_stored(words.len() as u64, &words).unwrap();
            let expected: BTreeSet<_> = words.into_iter().collect();
            prop_assert_eq!(list.len(), expected.len());
            prop_assert_eq!(list.iter().collect::<Vec<_>>(), expected.into_iter().collect::<Vec<_>>());
        }

    }

    proptest! {
        // Each case serializes up to a full list of long words; fewer cases keep the suite fast.
        #![proptest_config(ProptestConfig::with_cases(32))]
        #[test]
        fn rdb_round_trips_stored_keys(words in prop::collection::vec(
            prop::collection::vec(any::<u8>(), 0..300), 0..=MAX_STOPWORDLIST_SIZE,
        )) {
            let list = StopWordList::from_stored(words.len() as u64, &words).unwrap();
            let mut bytes = Vec::new();
            list.save(&mut &mut Cursor::new(&mut bytes));
            let restored = load(bytes).unwrap();
            prop_assert_eq!(restored.iter().collect::<Vec<_>>(), list.iter().collect::<Vec<_>>());
        }
    }
}

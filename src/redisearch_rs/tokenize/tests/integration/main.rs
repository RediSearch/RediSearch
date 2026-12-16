/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::borrow::Cow;
use stopwords::StopWordList;
use tokenize::{Config, Cursor, Options, PhoneticCode, Phonetics, Scanner, Stemming};

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

const CONFIG: Config = Config {
    min_stem_len: 4,
    min_phonetic_len: 3,
};

#[test]
fn escaped_separators_and_controls_are_normalized() {
    for (name, input, expected) in [
        (
            "escapes",
            b"Hello\\-WORLD foo\\ bar x\\\\ y\\".as_slice(),
            vec![b"hello-world".as_slice(), b"foo bar", b"x\\", b"y"],
        ),
        (
            "controls",
            b"A\nB a\\\tb\rC \x7f\\",
            vec![b"ab".as_slice(), b"abc"],
        ),
        ("separators", b" ,.-\t_foo__,,", vec![b"_foo__".as_slice()]),
    ] {
        let mut input = input.to_vec();
        let got: Vec<_> = Scanner::new(&mut input, None)
            .map(|token| token.normalized.into_owned())
            .collect();
        assert_eq!(got, expected, "{name}");
    }
}

#[test]
fn empty_input_yields_one_token_even_if_it_is_a_stopword() {
    let stopwords = StopWordList::new([b"".as_slice()]);
    let mut backing = [b'x'];
    let pointer = backing.as_ptr();
    let mut scanner = Scanner::new(&mut backing[..0], Some(&stopwords));
    let token = scanner.next().unwrap();
    assert_eq!(&*token.normalized, b"");
    assert_eq!(token.normalized.as_ptr(), pointer);
    assert_eq!(token.raw, 0..0);
    assert!(scanner.next().is_none());
}

#[test]
fn stopwords_are_filtered_after_normalization() {
    let stopwords = StopWordList::new([b"".as_slice(), b"the", "İ".as_bytes()]);
    let mut input = "THE,İ \n\\; Keep".as_bytes().to_vec();
    let got: Vec<_> = Scanner::new(&mut input, Some(&stopwords))
        .map(|token| token.normalized.into_owned())
        .collect();
    assert_eq!(got, [b";".as_slice(), b"keep"]);
}

#[test]
fn nonempty_input_without_terms_yields_no_tokens() {
    let stopwords = StopWordList::new([b"the".as_slice()]);
    let mut input = b"\\\r\n ,the".to_vec();
    assert!(Scanner::new(&mut input, Some(&stopwords)).next().is_none());
}

#[test]
fn nul_terminates_scanning_even_when_escaped() {
    for (name, input, expected) in [
        (
            "nul",
            b"first\0ignored".as_slice(),
            vec![b"first".as_slice()],
        ),
        (
            "escaped nul",
            b"first\\\0ignored",
            vec![b"first".as_slice()],
        ),
        ("leading nul is not empty", b"\0suffix", vec![]),
    ] {
        let mut input = input.to_vec();
        let got: Vec<_> = Scanner::new(&mut input, None)
            .map(|token| token.normalized.into_owned())
            .collect();
        assert_eq!(got, expected, "{name}");
    }
}

#[test]
fn lowercase_without_growth_borrows_the_input() {
    for (name, input, expected) in [
        ("ascii", b"HELLO".as_slice(), b"hello".as_slice()),
        ("unicode shrink", "ẞ".as_bytes(), "ß".as_bytes()),
        ("per-character sigma", "ΣΟΣ".as_bytes(), "σοσ".as_bytes()),
        ("unchanged unicode", "שלום".as_bytes(), "שלום".as_bytes()),
        (
            "growth balanced by shrink",
            "İẞ".as_bytes(),
            "i\u{307}ß".as_bytes(),
        ),
        ("malformed payload", b"\xc1\x81", b"a".as_slice()),
        ("dangling lead", b"A\xf0\x90", b"a\xf0\x90".as_slice()),
        (
            "unchanged dangling lead",
            b"a\xf0\x90",
            b"a\xf0\x90".as_slice(),
        ),
        ("overlong nul truncates", b"a\xc0\x80b", b"a".as_slice()),
    ] {
        let mut text = input.to_vec();
        let base = text.as_ptr();
        let token = Scanner::new(&mut text, None).next().unwrap();
        assert_eq!(&*token.normalized, expected, "{name}");
        assert!(matches!(token.normalized, Cow::Borrowed(_)), "{name}");
        assert_eq!(token.raw, 0..input.len(), "{name}");
        assert_eq!(token.normalized.as_ptr(), base, "{name}");
    }
}

#[test]
fn lowercase_growth_owns_its_bytes() {
    for input in ["İ", "\\İ"] {
        let mut text = input.as_bytes().to_vec();
        let token = Scanner::new(&mut text, None).next().unwrap();
        assert_eq!(&*token.normalized, "i\u{307}".as_bytes());
        assert!(matches!(token.normalized, Cow::Owned(_)));
        assert_eq!(token.raw, 0..input.len());
    }
}

#[test]
fn growing_tokens_preserve_raw_offsets_and_following_text() {
    for (name, input, next) in [
        ("middle", "first İX next", Some(b"next".as_slice())),
        ("end", "first İX", None),
    ] {
        let mut text = input.as_bytes().to_vec();
        let mut scanner = Scanner::new(&mut text, None);
        let first = scanner.next().unwrap();
        assert_eq!(&*first.normalized, b"first", "{name}");
        let token = scanner.next().unwrap();
        assert_eq!(token.raw, 6..9, "{name}");
        assert_eq!(&*token.normalized, "i\u{307}x".as_bytes(), "{name}");
        assert!(matches!(token.normalized, Cow::Owned(_)), "{name}");
        assert_eq!(
            scanner.next().map(|t| t.normalized.into_owned()),
            next.map(<[u8]>::to_vec),
            "{name}"
        );
        assert!(scanner.next().is_none(), "{name}");
        assert_eq!(&*first.normalized, b"first", "{name}");
    }
}

#[test]
fn cursor_start_continues_positions_and_reset_restarts_them() {
    let words = StopWordList::new([b"skip".as_slice()]);
    let mut cursor = Cursor::default();
    let mut text = b"SKIP first second".to_vec();
    assert!(!cursor.is_scanning());
    assert!(
        cursor
            .next(&mut text, Some(&words), None, &CONFIG)
            .is_none()
    );
    cursor.start(Options::default());
    for (expected, raw, position) in [(b"first".as_slice(), 5..10, 1), (b"second", 11..17, 2)] {
        assert!(cursor.is_scanning());
        let token = cursor.next(&mut text, Some(&words), None, &CONFIG).unwrap();
        assert_eq!(&*token.term.normalized, expected);
        assert_eq!(token.term.raw, raw);
        assert_eq!(token.position, position);
        assert!(token.stem.is_none());
        assert!(matches!(token.phonetic, PhoneticCode::Unchanged));
    }
    assert!(!cursor.is_scanning());
    assert!(
        cursor
            .next(&mut text, Some(&words), None, &CONFIG)
            .is_none()
    );
    cursor.start(Options::default());
    assert_eq!(
        cursor.next(&mut [], None, None, &CONFIG).unwrap().position,
        3
    );
    assert!(cursor.next(&mut [], None, None, &CONFIG).is_none());
    cursor.reset(Options {
        stemming: Stemming::Disabled,
        phonetics: Phonetics::Enabled,
    });
    assert!(matches!(cursor.options().stemming, Stemming::Disabled));
    assert!(matches!(cursor.options().phonetics, Phonetics::Enabled));
    cursor.start(Options::default());
    assert!(matches!(cursor.options().stemming, Stemming::Enabled));
    assert!(matches!(cursor.options().phonetics, Phonetics::Disabled));
    assert_eq!(
        cursor
            .next(&mut text, None, None, &CONFIG)
            .unwrap()
            .position,
        1
    );
    cursor.set_position(10);
    assert_eq!(
        cursor
            .next(&mut text, None, None, &CONFIG)
            .unwrap()
            .position,
        11
    );
}

#[test]
fn position_overflow_stops_scanning_until_reset() {
    let mut cursor = Cursor::default();
    let mut text = b"last overflow remaining".to_vec();
    cursor.start(Options::default());
    cursor.set_position(u32::MAX - 1);
    let token = cursor.next(&mut text, None, None, &CONFIG).unwrap();
    assert_eq!(token.position, u32::MAX);
    assert_eq!(&*token.term.normalized, b"last");
    assert!(cursor.next(&mut text, None, None, &CONFIG).is_none());
    assert!(!cursor.is_scanning());
    assert!(cursor.next(&mut text, None, None, &CONFIG).is_none());
    cursor.reset(Options::default());
    cursor.start(Options::default());
    assert_eq!(
        cursor
            .next(&mut text, None, None, &CONFIG)
            .unwrap()
            .position,
        1
    );
    cursor.set_position(u32::MAX);
    assert!(cursor.next(&mut text, None, None, &CONFIG).is_none());
}

// Snowball and Double Metaphone execute C that Miri cannot interpret, even through safe APIs.
#[cfg(not(miri))]
#[test]
fn expansion_options_and_normalized_length_thresholds() {
    use language::Language;
    use stemmer::SnowballStemmer;

    let mut stemmer = SnowballStemmer::new(Language::English).unwrap();
    let mut cursor = Cursor::default();
    for (name, stemming, min_stem_len, expected) in [
        (
            "at threshold",
            Stemming::Enabled,
            6,
            Some(b"+world".as_slice()),
        ),
        ("below threshold", Stemming::Enabled, 7, None),
        ("disabled", Stemming::Disabled, 6, None),
    ] {
        cursor.start(Options {
            stemming,
            phonetics: Phonetics::Disabled,
        });
        let mut text = b"worlds".to_vec();
        let config = Config {
            min_stem_len,
            min_phonetic_len: 3,
        };
        let token = cursor
            .next(&mut text, None, Some(&mut stemmer), &config)
            .unwrap();
        assert_eq!(token.stem.map(|s| s.as_bytes()), expected, "{name}");
        assert!(matches!(token.phonetic, PhoneticCode::Unchanged));
    }
    for (name, input, phonetics, min_phonetic_len, expected) in [
        (
            "at threshold",
            "Smith",
            Phonetics::Enabled,
            5,
            Some(Some(c"<SM0")),
        ),
        ("below threshold", "Smith", Phonetics::Enabled, 6, None),
        ("disabled", "Smith", Phonetics::Disabled, 5, None),
        ("no code", "04", Phonetics::Enabled, 2, Some(None)),
    ] {
        cursor.start(Options {
            phonetics,
            ..Options::default()
        });
        let mut text = input.as_bytes().to_vec();
        let config = Config {
            min_stem_len: 4,
            min_phonetic_len,
        };
        let token = cursor.next(&mut text, None, None, &config).unwrap();
        assert!(token.stem.is_none());
        let code = match &token.phonetic {
            PhoneticCode::Unchanged => None,
            PhoneticCode::Recomputed(code) => Some(code.as_deref()),
        };
        assert_eq!(code, expected, "{name}");
    }
}

// Double Metaphone executes C that Miri cannot interpret.
#[cfg(not(miri))]
#[test]
fn phonetics_uses_normalized_growth_without_following_document_bytes() {
    let config = Config {
        min_stem_len: 4,
        min_phonetic_len: 17,
    };
    for input in ["lead İİİİSmith next", "lead İİİİSmith"] {
        let mut text = input.as_bytes().to_vec();
        let mut cursor = Cursor::default();
        cursor.start(Options {
            phonetics: Phonetics::Enabled,
            ..Options::default()
        });
        assert_eq!(
            cursor
                .next(&mut text, None, None, &config)
                .unwrap()
                .position,
            1
        );
        let token = cursor.next(&mut text, None, None, &config).unwrap();
        assert_eq!(token.term.raw, 5..18);
        assert_eq!(token.position, 2);
        assert_eq!(
            &*token.term.normalized,
            "i\u{307}i\u{307}i\u{307}i\u{307}smith".as_bytes()
        );
        match token.phonetic {
            PhoneticCode::Recomputed(Some(code)) => assert_eq!(&*code, c"<ASM0"),
            _ => panic!("growing token must recompute its code"),
        }
        let following = cursor.next(&mut text, None, None, &config);
        if input.ends_with("next") {
            let token = following.unwrap();
            assert_eq!(token.term.raw, 19..23);
            assert_eq!(&*token.term.normalized, b"next");
            assert_eq!(token.position, 3);
            assert!(matches!(token.phonetic, PhoneticCode::Unchanged));
        } else {
            assert!(following.is_none());
        }
        assert!(cursor.next(&mut text, None, None, &CONFIG).is_none());
    }
}

// Proptest uses native process/filesystem facilities that Miri cannot run.
#[cfg(not(miri))]
mod properties {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn scanning_arbitrary_bytes_terminates_and_keeps_raw_spans(original in prop::collection::vec(any::<u8>(), 0..256)) {
            let mut text = original.clone();
            let mut scanner = Scanner::new(&mut text, None);
            let mut last_end = 0;
            let mut count = 0;
            for token in scanner.by_ref() {
                prop_assert!(token.raw.start >= last_end);
                prop_assert!(token.raw.end <= original.len());
                prop_assert!(token.raw.start <= token.raw.end);
                prop_assert!(!token.normalized.is_empty() || original.is_empty());
                last_end = token.raw.end;
                count += 1;
                prop_assert!(count <= original.len() + 1);
            }
            prop_assert!(scanner.next().is_none());
        }

        #[test]
        fn cursor_resumption_matches_continuous_scanning(original in prop::collection::vec(any::<u8>(), 0..256)) {
            let stopwords = StopWordList::default();
            let mut text = original.clone();
            let expected: Vec<_> = Scanner::new(&mut text, Some(&stopwords))
                .map(|token| (token.raw, token.normalized.into_owned())).collect();
            let mut text = original;
            let mut cursor = Cursor::default();
            cursor.start(Options::default());
            let mut got = Vec::new();
            while let Some(token) = cursor.next(&mut text, Some(&stopwords), None, &CONFIG) {
                prop_assert_eq!(token.position as usize, got.len() + 1);
                got.push((token.term.raw, token.term.normalized.into_owned()));
                prop_assert!(got.len() <= text.len() + 1);
            }
            prop_assert_eq!(got, expected);
        }

        #[test]
        fn escaped_ascii_fragments_fold_to_their_literals(parts in prop::collection::vec(
            prop_oneof![
                (b'A'..=b'Z').prop_map(|b| (vec![b], vec![b.to_ascii_lowercase()])),
                Just((b"\\-".to_vec(), b"-".to_vec())),
                Just((b"\\ ".to_vec(), b" ".to_vec())),
                Just((b"\\\\".to_vec(), b"\\".to_vec())),
                Just((b"\r".to_vec(), vec![]))
            ], 1..64)) {
            let mut text: Vec<u8> = parts.iter().flat_map(|(raw, _)| raw.iter().copied()).collect();
            let expected: Vec<u8> = parts.iter().flat_map(|(_, norm)| norm.iter().copied()).collect();
            let result = Scanner::new(&mut text, None).next();
            if expected.is_empty() {
                prop_assert!(result.is_none());
            } else {
                let token = result.unwrap();
                prop_assert_eq!(&*token.normalized, expected);
                prop_assert!(matches!(token.normalized, Cow::Borrowed(_)));
            }
        }
    }
}

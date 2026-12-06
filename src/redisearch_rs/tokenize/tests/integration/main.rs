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
use tokenize::Scanner;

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
    let mut scanner = Scanner::new(&mut [], Some(&stopwords));
    let token = scanner.next().unwrap();
    assert_eq!(&*token.normalized, b"");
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
fn lowercase_expansion_owns_only_growing_tokens() {
    for (name, input, expected, owned) in [
        ("ascii", b"HELLO".as_slice(), b"hello".as_slice(), false),
        ("unicode shrink", "ẞ".as_bytes(), "ß".as_bytes(), false),
        (
            "per-character sigma",
            "ΣΟΣ".as_bytes(),
            "σοσ".as_bytes(),
            false,
        ),
        (
            "unchanged unicode",
            "שלום".as_bytes(),
            "שלום".as_bytes(),
            false,
        ),
        (
            "growth balanced by shrink",
            "İẞ".as_bytes(),
            "i\u{307}ß".as_bytes(),
            false,
        ),
        (
            "unicode growth",
            "İ".as_bytes(),
            "i\u{307}".as_bytes(),
            true,
        ),
        (
            "escaped growth",
            "\\İ".as_bytes(),
            "i\u{307}".as_bytes(),
            true,
        ),
        ("malformed payload", b"\xc1\x81", b"a".as_slice(), false),
        (
            "dangling lead",
            b"A\xf0\x90",
            b"a\xf0\x90".as_slice(),
            false,
        ),
        (
            "unchanged dangling lead",
            b"a\xf0\x90",
            b"a\xf0\x90".as_slice(),
            false,
        ),
        (
            "overlong nul truncates",
            b"a\xc0\x80b",
            b"a".as_slice(),
            false,
        ),
    ] {
        let mut text = input.to_vec();
        let base = text.as_ptr();
        let token = Scanner::new(&mut text, None).next().unwrap();
        assert_eq!(&*token.normalized, expected, "{name}");
        assert_eq!(matches!(token.normalized, Cow::Owned(_)), owned, "{name}");
        assert_eq!(token.raw, 0..input.len(), "{name}");
        if !owned {
            assert_eq!(token.normalized.as_ptr(), base, "{name}");
        }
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
        fn resuming_at_suffix_offsets_matches_continuous_scanning(original in prop::collection::vec(any::<u8>(), 0..256)) {
            let stopwords = StopWordList::default();
            let mut text = original.clone();
            let expected: Vec<_> = Scanner::new(&mut text, Some(&stopwords))
                .map(|token| (token.raw, token.normalized.into_owned())).collect();
            let mut text = original;
            let mut offset = Some(0);
            let mut got = Vec::new();
            while let Some(start) = offset {
                let mut scanner = Scanner::new(&mut text[start..], Some(&stopwords));
                if let Some(token) = scanner.next() {
                    got.push((start + token.raw.start..start + token.raw.end, token.normalized.into_owned()));
                }
                offset = scanner.next_offset().map(|next| start + next);
                prop_assert!(offset.is_none_or(|next| next > start));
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

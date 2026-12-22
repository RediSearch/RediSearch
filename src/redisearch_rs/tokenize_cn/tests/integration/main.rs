/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use proptest::prelude::*;
use std::vec::IntoIter;
use tokenize_cn::{Cursor, ESCAPE_CAPACITY, Kind, Segment, Segments};

/// Replay segments after each simulated advance over escaping bytes.
struct Replay<'text> {
    items: IntoIter<(Segment, &'text [u8])>,
    word: &'text [u8],
    index: usize,
}

impl<'text> Replay<'text> {
    fn new(items: impl IntoIterator<Item = (Segment, &'text [u8])>) -> Self {
        Self {
            items: items.into_iter().collect::<Vec<_>>().into_iter(),
            word: b"",
            index: 0,
        }
    }
}

impl Segments for Replay<'_> {
    fn next(&mut self) -> Option<Segment> {
        let (segment, word) = self
            .items
            .find(|(segment, _)| segment.raw.start >= self.index)?;
        self.index = segment.raw.end;
        self.word = word;
        Some(segment)
    }

    fn word(&self) -> &[u8] {
        self.word
    }

    fn advance(&mut self, bytes: u8) -> usize {
        self.index += usize::from(bytes);
        self.index
    }
}

fn segment(start: usize, raw_len: usize, kind: Kind, word: &[u8]) -> (Segment, &[u8]) {
    let raw = start..start + raw_len;
    (Segment { kind, raw }, word)
}

/// Scan a normalized term with leading and trailing skipped segments.
fn assert_normalized_scan(len: usize, skipped: usize, offset: u32) {
    let input = format!("{}{}.", ".".repeat(skipped), "Ａ".repeat(len)).into_bytes();
    let word = &b"aaaaaa"[..len];
    let kinds = [Kind::Ignored, Kind::Punctuation];
    let ignored = (0..skipped).map(|start| segment(start, 1, kinds[start % 2], b"."));
    let tail = segment(skipped + len * 3, 1, Kind::Ignored, b".");
    let term = segment(skipped, len * 3, Kind::Word, word);
    let mut segments = Replay::new(ignored.chain([term, tail]));
    let mut cursor = Cursor::default();
    let token = cursor.next(&input, &mut segments, offset).unwrap();
    let position = offset.wrapping_add(1);
    assert_eq!((token.word, token.raw), (word, skipped..input.len() - 1));
    assert_eq!(token.position, position);
    assert!(cursor.next(&input, &mut segments, position).is_none());
}

#[test]
fn normalized_words_preserve_raw_byte_spans() {
    assert_normalized_scan(2, 0, 0);
}

#[test]
fn ignored_segments_do_not_advance_positions() {
    assert_normalized_scan(1, 2, 16);
}

#[test]
fn joins_escaped_separators_and_flushes_at_end() {
    let input = b"\\:hello\\-\\";
    let mut segments = Replay::new([
        segment(0, 1, Kind::Punctuation, b"\\"),
        segment(1, 1, Kind::Punctuation, b":"),
        segment(2, 5, Kind::Word, b"hello"),
        segment(7, 1, Kind::Punctuation, b"\\"),
        segment(8, 1, Kind::Punctuation, b"-"),
        segment(9, 1, Kind::Punctuation, b"\\"),
    ]);
    let mut cursor = Cursor::default();
    let token = cursor.next(input, &mut segments, 0).unwrap();
    assert_eq!(token.word, b":hello-");
    assert_eq!(token.raw, 0..input.len());
    assert!(cursor.next(input, &mut segments, 1).is_none());

    let input = b"world\\  end";
    let mut segments = Replay::new([
        segment(0, 5, Kind::Word, b"world"),
        segment(5, 1, Kind::Punctuation, b"\\"),
        segment(8, 3, Kind::Word, b"end"),
    ]);
    let token = cursor.next(input, &mut segments, 0).unwrap();
    assert_eq!(token.word, b"world ");
    assert_eq!(token.raw, 0..5);
    assert_eq!(cursor.next(input, &mut segments, 1).unwrap().word, b"end");
}

#[test]
fn escaped_separator_follows_the_raw_span_after_normalization_shortens_a_segment() {
    let input = "ＡＢ\\-x".as_bytes();
    let mut segments = Replay::new([
        segment(0, 6, Kind::Word, b"ab"),
        segment(8, 1, Kind::Word, b"x"),
    ]);
    let mut cursor = Cursor::default();
    let token = cursor.next(input, &mut segments, 0).unwrap();
    assert_eq!(token.word, b"ab-x");
}

proptest! {
    // Keep Miri isolated from the filesystem and bound the number of trials it interprets.
    #![proptest_config(if cfg!(miri) {
        ProptestConfig { cases: 4, failure_persistence: None, ..ProptestConfig::default() }
    } else {
        ProptestConfig::default()
    })]
    #[test]
    fn bounded_joined_terms_resume_scanning(
        suffix in 1usize..7,
        offset in prop_oneof![any::<u32>(), (u32::MAX - 2)..=u32::MAX],
    ) {
        for tail in 1..=8 {
            let mut input = b"aaaaaaaaaaaaaaaaaaaa\\ ".repeat(12);
            input.extend(std::iter::repeat_n(b'b', tail));
            let escape = input.len();
            input.extend(b"\\-sentinel ");
            let resume = input.len();
            input.extend("Ａ".repeat(suffix).bytes());
            let word = &b"aaaaaa"[..suffix];
            let mut segments = Replay::new(
                (0..12)
                    .map(|i| segment(i * 22, 20, Kind::Word, &input[..20]))
                    .chain([
                        segment(12 * 22, tail, Kind::Word, &input[12 * 22..escape]),
                        segment(escape, 1, Kind::Punctuation, b"\\"),
                        segment(escape + 2, 8, Kind::Word, b"sentinel"),
                        segment(resume, input.len() - resume, Kind::Word, word),
                    ]),
            );
            let mut cursor = Cursor::default();
            let token = cursor.next(&input, &mut segments, offset).unwrap();
            let mut expected = b"aaaaaaaaaaaaaaaaaaaa ".repeat(12);
            expected.extend(std::iter::repeat_n(b'b', tail));
            expected.extend(b"-sentinel");
            assert_eq!(token.word, &expected[..ESCAPE_CAPACITY]);
            let mut position = token.position;
            if tail >= 4 {
                let token = cursor.next(&input, &mut segments, position).unwrap();
                assert_eq!(token.word, b"-sentinel");
                position = token.position;
            }
            let ending = cursor.next(&input, &mut segments, position).unwrap();
            assert_eq!((ending.word, ending.raw), (word, resume..input.len()));
            assert_eq!(ending.position, offset.wrapping_add(if tail >= 4 { 3 } else { 2 }));
        }
    }
}

#[test]
fn positions_continue_from_the_callers_offset() {
    let mut cursor = Cursor::default();
    assert!(cursor.next(b"", &mut Replay::new([]), 16).is_none());
    assert_normalized_scan(1, 1, u32::MAX);
}

#[test]
fn stops_at_embedded_nul() {
    let input = b"left\\-right\0after";
    let mut segments = Replay::new([
        segment(0, 4, Kind::Word, b"left"),
        segment(6, 5, Kind::Word, b"right"),
    ]);
    let mut cursor = Cursor::default();
    let token = cursor.next(input, &mut segments, 0).unwrap();
    assert_eq!(token.word, b"left-right");
    assert_eq!(token.raw, 0..input.len());
    assert!(cursor.next(input, &mut segments, 1).is_none());
}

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

//! Token selection and escape joining over dictionary segments.

use std::ops::Range;
use toksep::is_separator;

/// How a segment participates in tokenization.
#[derive(Clone, Copy)]
pub enum Kind {
    /// A term with normalized bytes supplied by the segmenter.
    Word,
    /// Punctuation, discarded unless it participates in an escape.
    Punctuation,
    /// A stopword, unit, English punctuation word or generated synonym to discard.
    Ignored,
}

/// The kind and source span of a segment.
pub struct Segment {
    /// How to handle this segment.
    pub kind: Kind,
    /// Byte range in the original input.
    pub raw: Range<usize>,
}

/// A segmentation cursor over the NUL-terminated prefix of the document.
pub trait Segments {
    /// Advance to the next segment, or return [`None`] at exhaustion.
    fn next(&mut self) -> Option<Segment>;
    /// Borrow the normalized bytes of the current segment.
    fn word(&self) -> &[u8];
    /// Skip consumed escape bytes and return the resulting input offset.
    fn advance(&mut self, bytes: u8) -> usize;
}

/// A term ready for indexing or query expansion.
pub struct Token<'cursor> {
    /// Normalized term, reused by the next scan.
    pub word: &'cursor [u8],
    /// Byte range of the source term for offsets and highlighting.
    pub raw: Range<usize>,
    /// One-based position, including the caller's previous offset.
    pub position: u32,
}

/// Maximum bytes retained when joining escaped segments.
pub const ESCAPE_CAPACITY: usize = 256;

/// Scratch storage for escaped terms. Ordinary terms borrow the segmenter's bytes.
pub struct Cursor {
    escaped: [u8; ESCAPE_CAPACITY],
}

impl Default for Cursor {
    fn default() -> Self {
        Self {
            escaped: [0; ESCAPE_CAPACITY],
        }
    }
}

impl Cursor {
    /// Return the next term, continuing after `previous_position`. `text` contains the original
    /// bytes, including any suffix after a NUL that the segmenter does not read.
    pub fn next<'cursor>(
        &'cursor mut self,
        text: &[u8],
        segments: &'cursor mut impl Segments,
        previous_position: u32,
    ) -> Option<Token<'cursor>> {
        let mut raw: Option<Range<usize>> = None;
        let mut len = 0;
        while let Some(segment) = segments.next() {
            match segment.kind {
                Kind::Ignored => continue,
                Kind::Punctuation => {
                    if segments.word().first() != Some(&b'\\') {
                        continue;
                    }
                    let Some(separator) = text
                        .get(segment.raw.start + 1)
                        .copied()
                        .filter(|&b| is_separator(b))
                    else {
                        continue;
                    };
                    if self.append_escape(text, segments, &mut len, separator, 1) {
                        raw.get_or_insert(segment.raw);
                        continue;
                    }
                }
                Kind::Word => {}
            }

            let end = segment.raw.end;
            let trailing_escape = match text.get(end..) {
                Some([b'\\', separator, ..]) if is_separator(*separator) => Some(*separator),
                _ => None,
            };
            if raw.is_none() && trailing_escape.is_none() {
                return Some(Token {
                    raw: segment.raw,
                    word: segments.word(),
                    position: previous_position.wrapping_add(1),
                });
            }
            // When a subsequent word joins, the legacy raw span ends at the document boundary.
            raw = Some(raw.map_or(segment.raw, |first| first.start..text.len()));
            if let Some(separator) = trailing_escape {
                let word = segments.word();
                if self.append(&mut len, word)
                    && self.append_escape(text, segments, &mut len, separator, 2)
                {
                    continue;
                }
                break;
            }
            self.append(&mut len, segments.word());
            break;
        }

        Some(Token {
            raw: raw?,
            word: self.escaped.get(..len).expect("length capped by append"),
            position: previous_position.wrapping_add(1),
        })
    }

    /// Copy as much as fits and report whether the whole piece was copied.
    fn append(&mut self, len: &mut usize, bytes: &[u8]) -> bool {
        let count = bytes.len().min(self.escaped.len() - *len);
        let end = *len + count;
        self.escaped
            .get_mut(*len..end)
            .expect("append stays within the escape buffer")
            .copy_from_slice(
                bytes
                    .get(..count)
                    .expect("count is at most the input length"),
            );
        *len = end;
        count == bytes.len()
    }

    /// Skip the escape only if it fit, and continue joining unless the next byte separates words.
    fn append_escape(
        &mut self,
        text: &[u8],
        segments: &mut impl Segments,
        len: &mut usize,
        byte: u8,
        skip: u8,
    ) -> bool {
        self.append(len, &[byte])
            && text
                .get(segments.advance(skip))
                .is_some_and(|&b| !is_separator(b))
    }
}

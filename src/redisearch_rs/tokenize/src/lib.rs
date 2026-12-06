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

//! Simple text tokenization over arbitrary, mutable document bytes.

use std::{borrow::Cow, ops::Range};
use stopwords::StopWordList;
use string_utils::unicode::tolower_bytes;

/// A normalized term and its location in the original document allocation.
pub struct Token<'document> {
    /// Borrows document storage unless lowercase expansion requires more bytes.
    pub normalized: Cow<'document, [u8]>,
    /// Original byte offsets, before escape removal and case folding.
    pub raw: Range<usize>,
}

/// Normalizes non-stopword tokens in one document, stopping at the first NUL.
///
/// Separators and normalized-empty spans do not produce tokens; a genuinely empty
/// document produces one empty token, bypassing stopword filtering.
pub struct Scanner<'document> {
    remaining: Option<&'document mut [u8]>,
    offset: usize,
    stopwords: Option<&'document StopWordList>,
    empty_input: bool,
}

impl<'document> Scanner<'document> {
    /// Borrow the document and optional stopwords for the duration of scanning.
    pub const fn new(
        text: &'document mut [u8],
        stopwords: Option<&'document StopWordList>,
    ) -> Self {
        Self {
            empty_input: text.is_empty(),
            remaining: Some(text),
            offset: 0,
            stopwords,
        }
    }

    /// Offset of the unscanned suffix, or [`None`] once no bytes remain.
    ///
    /// Resuming with a new scanner over that suffix produces suffix-relative raw offsets.
    pub fn next_offset(&self) -> Option<usize> {
        self.remaining.as_ref().map(|_| self.offset)
    }
}

impl<'document> Iterator for Scanner<'document> {
    type Item = Token<'document>;

    #[inline]
    #[expect(
        clippy::indexing_slicing,
        reason = "Normalization borrows only when its output fits the token"
    )]
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let text = self.remaining.take()?;
            let raw_len = toksep::token_len(text.iter().copied());
            let (raw, rest) = text.split_at_mut(raw_len);
            let start = self.offset;
            self.offset += raw_len;
            if let Some((separator, rest)) = rest.split_first_mut()
                && *separator != 0
                && !rest.is_empty()
            {
                self.offset += 1;
                self.remaining = Some(rest);
            }
            let normalized = match normalize(raw) {
                Normalized::InPlace(len) => Cow::Borrowed(&raw[..len]),
                Normalized::Owned(bytes) => Cow::Owned(bytes),
            };
            if !self.empty_input
                && (normalized.is_empty()
                    || self
                        .stopwords
                        .is_some_and(|words| words.contains(&normalized)))
            {
                continue;
            }
            return Some(Token {
                normalized,
                raw: start..start + raw_len,
            });
        }
    }
}

/// Either a compacted prefix length or an expansion too large for the input storage.
enum Normalized {
    InPlace(usize),
    Owned(Vec<u8>),
}

/// Remove escapes and controls, then lowercase, allocating only when the result grows.
#[inline]
#[expect(
    clippy::indexing_slicing,
    reason = "Compaction writes at most one byte per byte read; folded copies fit the compacted slice"
)]
fn normalize(bytes: &mut [u8]) -> Normalized {
    let mut written = 0;
    let mut escaped = false;
    for read in 0..bytes.len() {
        let byte = bytes[read];
        if byte.is_ascii_control() || (byte == b' ' && !escaped) {
            escaped = false;
        } else if byte == b'\\' && !escaped {
            escaped = true;
        } else {
            bytes[written] = byte;
            written += 1;
            escaped = false;
        }
    }
    let bytes = &mut bytes[..written];
    if bytes.is_ascii() {
        bytes.make_ascii_lowercase();
        return Normalized::InPlace(written);
    }
    match tolower_bytes(bytes) {
        Cow::Borrowed(prefix) => Normalized::InPlace(prefix.len()),
        Cow::Owned(folded) if folded.len() > written => Normalized::Owned(folded),
        Cow::Owned(folded) => {
            bytes[..folded.len()].copy_from_slice(&folded);
            Normalized::InPlace(folded.len())
        }
    }
}

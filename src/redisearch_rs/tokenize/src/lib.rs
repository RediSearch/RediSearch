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

use std::{borrow::Cow, ffi::CStr, ops::Range};
use stemmer::{SnowballStemmer, StemExpansion};
use stopwords::StopWordList;
use string_utils::unicode::tolower_bytes;

/// A normalized term and its location in the original document allocation.
pub struct Token<'document> {
    /// Borrows document storage unless lowercase expansion requires more bytes.
    /// A borrowed slice begins at [`Self::raw`]'s start, including for an empty token.
    pub normalized: Cow<'document, [u8]>,
    /// Original byte offsets, before escape removal and case folding.
    pub raw: Range<usize>,
}

/// Normalizes non-stopword tokens in one document, stopping at the first NUL.
///
/// Separators and normalized-empty spans do not produce tokens; a genuinely empty
/// document produces one empty token, bypassing stopword filtering.
/// Scanning rewrites each token's bytes in place; afterwards their contents are unspecified.
pub struct Scanner<'document, 'stopwords> {
    remaining: ScanState<'document>,
    offset: usize,
    stopwords: Option<&'stopwords StopWordList>,
}

/// Empty documents yield once; ordinary spans must pass normalization and filtering.
enum ScanState<'document> {
    Empty(&'document mut [u8]),
    Text(&'document mut [u8]),
    Done,
}

impl<'document, 'stopwords> Scanner<'document, 'stopwords> {
    /// Borrow the document and optional stopwords for the duration of scanning.
    pub const fn new(
        text: &'document mut [u8],
        stopwords: Option<&'stopwords StopWordList>,
    ) -> Self {
        Self {
            remaining: if text.is_empty() {
                ScanState::Empty(text)
            } else {
                ScanState::Text(text)
            },
            offset: 0,
            stopwords,
        }
    }

    /// Offset of the unscanned suffix, or [`None`] once scanning has ended.
    const fn next_offset(&self) -> Option<usize> {
        match self.remaining {
            ScanState::Text(_) => Some(self.offset),
            ScanState::Empty(_) | ScanState::Done => None,
        }
    }
}

impl<'document> Iterator for Scanner<'document, '_> {
    type Item = Token<'document>;

    #[inline]
    #[expect(
        clippy::indexing_slicing,
        reason = "Normalization borrows only when its output fits the token"
    )]
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let text = match std::mem::replace(&mut self.remaining, ScanState::Done) {
                ScanState::Empty(text) => {
                    return Some(Token {
                        normalized: Cow::Borrowed(text),
                        raw: 0..0,
                    });
                }
                ScanState::Text(text) => text,
                ScanState::Done => return None,
            };
            let raw_len = toksep::token_len(text.iter().copied());
            let (raw, rest) = text.split_at_mut(raw_len);
            let start = self.offset;
            self.offset += raw_len;
            if let Some((separator, rest)) = rest.split_first_mut()
                && *separator != 0
                && !rest.is_empty()
            {
                self.offset += 1;
                self.remaining = ScanState::Text(rest);
            }
            let normalized = match normalize(raw) {
                Normalized::InPlace(len) => Cow::Borrowed(&raw[..len]),
                Normalized::Owned(bytes) => Cow::Owned(bytes),
            };
            if normalized.is_empty()
                || self
                    .stopwords
                    .is_some_and(|words| words.contains(&normalized))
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

/// Whether tokens may produce stems.
#[derive(Clone, Copy, Default)]
pub enum Stemming {
    /// Attempt stemming when a backend is supplied and the term meets its minimum length.
    #[default]
    Enabled,
    /// Do not produce stems.
    Disabled,
}

/// Whether tokens may replace the caller's phonetic code.
#[derive(Clone, Copy, Default)]
pub enum Phonetics {
    /// Recompute phonetics for terms meeting the minimum length.
    Enabled,
    /// Leave the previous phonetic code unchanged.
    #[default]
    Disabled,
}

/// Per-document stemming and phonetic expansion policy.
#[derive(Clone, Copy, Default)]
pub struct Options {
    /// Whether to attempt stemming when a backend is supplied.
    pub stemming: Stemming,
    /// Whether eligible tokens replace the previous phonetic code.
    pub phonetics: Phonetics,
}

/// Minimum normalized byte lengths at which expansion is attempted.
pub struct Config {
    /// Inclusive lower bound for stemming.
    pub min_stem_len: usize,
    /// Inclusive lower bound for phonetic expansion.
    pub min_phonetic_len: usize,
}

/// Whether a token leaves the previous code untouched or replaces it (possibly with no code).
pub enum PhoneticCode {
    /// Do not replace the previous token's code.
    Unchanged,
    /// Replace the previous code with this result, even when no code was produced.
    Recomputed(Option<Box<CStr>>),
}

/// One indexed token, borrowing only this call's document and stemmer.
pub struct IndexedToken<'document, 'stemmer> {
    /// Normalized bytes and their absolute location in the document.
    pub term: Token<'document>,
    /// One-based position, continuing across documents until reset.
    pub position: u32,
    /// Stem storage borrowed until the next use of the supplied stemmer.
    pub stem: Option<StemExpansion<'stemmer>>,
    /// Whether and how to update the phonetic code.
    pub phonetic: PhoneticCode,
}

/// Resumable scanning and expansion state with no retained document or stemmer references.
#[derive(Default)]
pub struct Cursor {
    next: Option<usize>,
    position: u32,
    options: Options,
}

impl Cursor {
    /// Start another document, continuing positions from the previous document.
    pub const fn start(&mut self, options: Options) {
        self.next = Some(0);
        self.options = options;
    }

    /// Restart positions and replace expansion options.
    pub const fn reset(&mut self, options: Options) {
        self.position = 0;
        self.options = options;
    }

    /// Whether the current document may still produce terms.
    ///
    /// Returns `false` before the first [`Self::start`] and once [`Self::next`] has returned
    /// [`None`], until the next [`Self::start`].
    pub const fn is_scanning(&self) -> bool {
        self.next.is_some()
    }

    /// Expansion options selected for the current document.
    pub const fn options(&self) -> Options {
        self.options
    }

    /// Set the position preceding the next token, for gaps between multi-value fields.
    pub const fn set_position(&mut self, position: u32) {
        self.position = position;
    }

    /// Scan the next term with absolute raw offsets and apply its expansion policy.
    ///
    /// Pass the same document until the next [`Self::start`], without changing its length
    /// or unscanned bytes between calls. Scanning rewrites token bytes in place.
    /// Returns [`None`] and stops scanning if the next position would exceed [`u32::MAX`];
    /// use [`Self::reset`] to restart numbering.
    /// Stemming errors suppress the stem; disabled or too-short phonetic expansion leaves
    /// the caller's previous code unchanged rather than replacing it with an empty code.
    pub fn next<'document, 'stemmer>(
        &mut self,
        text: &'document mut [u8],
        stopwords: Option<&StopWordList>,
        stemmer: Option<&'stemmer mut SnowballStemmer>,
        config: &Config,
    ) -> Option<IndexedToken<'document, 'stemmer>> {
        let offset = self.next.take()?;
        let position = self.position.checked_add(1)?;
        let mut scanner = Scanner::new(text.get_mut(offset..)?, stopwords);
        let mut term = scanner.next()?;
        self.next = scanner.next_offset().map(|next| offset + next);
        term.raw = offset + term.raw.start..offset + term.raw.end;
        self.position = position;
        let stem = match (self.options.stemming, stemmer) {
            (Stemming::Enabled, Some(stemmer)) if term.normalized.len() >= config.min_stem_len => {
                stemmer.stem(&term.normalized).ok().flatten()
            }
            _ => None,
        };
        let phonetic = match self.options.phonetics {
            Phonetics::Enabled if term.normalized.len() >= config.min_phonetic_len => {
                PhoneticCode::Recomputed(phonetic_manager::expand_primary(&term.normalized))
            }
            _ => PhoneticCode::Unchanged,
        };
        Some(IndexedToken {
            term,
            position: self.position,
            stem,
            phonetic,
        })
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

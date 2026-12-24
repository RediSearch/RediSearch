/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! A query term being evaluated at query time.
//!
//! This crate defines [`RSQueryTerm`], an opaque struct shared
//! between C and Rust across the FFI boundary. The C-callable constructor
//! (`NewQueryTerm`) is provided by the `query_term_ffi` crate.

use nul_terminated_bytes::NulTerminatedBytes;

/// Flags associated with query tokens and terms.
///
/// Extension-set token flags — up to 31 bits are available for extensions,
/// since 1 bit is reserved for the `expanded` flag on [`RSToken`].
///
/// [`RSToken`]: https://github.com/RediSearch/RediSearch
#[cheadergen::config(export)]
pub type RSTokenFlags = u32;

/// Where the pipeline loads the string of a tag reader's query term, for a
/// tag clause that loads the tag it matched (`$yield_value_as`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct YieldTarget {
    /// The index of the clause's yield request: the key the string is loaded
    /// under.
    pub yield_request_idx: u32,
    /// The reader's position among the readers the clause tried to open,
    /// counted from 0 in that order. Every attempt takes one, so a tag
    /// without postings leaves a gap and `{a|a}` takes two.
    pub tag_term_value_idx: u32,
}

/// A single term being evaluated at query time.
///
/// Each term carries scoring metadata ([`idf`](RSQueryTerm::idf),
/// [`bm25_idf`](RSQueryTerm::bm25_idf)) and a unique
/// [`id`](RSQueryTerm::id) assigned during query parsing.
///
#[derive(PartialEq, Debug)]
pub struct RSQueryTerm {
    /// The term string as raw bytes with a trailing NUL, or `None` if the token
    /// had a null string pointer.
    string: Option<NulTerminatedBytes>,
    /// Inverse document frequency of the term in the index.
    ///
    /// See <https://en.wikipedia.org/wiki/Tf%E2%80%93idf>.
    idf: f64,
    /// Each term in the query gets an incremental id.
    id: i32,
    /// Flags given by the engine or by the query expander.
    flags: RSTokenFlags,
    /// Inverse document frequency for BM25 scoring.
    bm25_idf: f64,
    /// Where the pipeline loads this term's string, for the term of a tag
    /// reader whose clause loads the matched tag (`$yield_value_as`).
    yield_target: Option<YieldTarget>,
}

impl RSQueryTerm {
    /// Create a new [`RSQueryTerm`] from a UTF-8 string slice, copying it into
    /// a Rust-owned [`NulTerminatedBytes`] allocation.
    ///
    /// The resulting term has `idf = 1.0` and `bm25_idf = 0.0`.
    pub fn new(s: &str, id: i32, flags: RSTokenFlags) -> Box<Self> {
        Self::new_bytes(s.as_bytes(), id, flags)
    }

    /// Create a new [`RSQueryTerm`] from a raw byte slice, copying it into a
    /// Rust-owned [`NulTerminatedBytes`] allocation.
    ///
    /// Bytes are stored as-is without any UTF-8 validation or conversion.
    /// This is intended for the FFI path, where the C tokenizer may produce
    /// byte sequences that are not valid UTF-8 (e.g. after case-folding
    /// applied to some Unicode codepoints).
    pub fn new_bytes(s: &[u8], id: i32, flags: RSTokenFlags) -> Box<Self> {
        Self::new_bytes_with_yield_target(s, id, flags, None)
    }

    /// Like [`new_bytes`](Self::new_bytes), for the query term of a tag reader
    /// whose clause loads the tag it matched (`$yield_value_as`): see
    /// [`yield_target`](Self::yield_target).
    pub fn new_bytes_with_yield_target(
        s: &[u8],
        id: i32,
        flags: RSTokenFlags,
        yield_target: Option<YieldTarget>,
    ) -> Box<Self> {
        Box::new(Self {
            string: Some(NulTerminatedBytes::from(s)),
            idf: 1.0,
            id,
            flags,
            bm25_idf: 0.0,
            yield_target,
        })
    }

    /// Create a new [`RSQueryTerm`] with a null string pointer.
    ///
    /// This is used when creating terms from tokens that have null string pointers.
    pub fn new_null_str(id: i32, flags: RSTokenFlags) -> Box<Self> {
        Box::new(Self {
            string: None,
            idf: 1.0,
            id,
            flags,
            bm25_idf: 0.0,
            yield_target: None,
        })
    }

    /// Get the inverse document frequency (IDF) for TF-IDF scoring.
    pub const fn idf(&self) -> f64 {
        self.idf
    }

    /// Set the inverse document frequency (IDF) for TF-IDF scoring.
    pub const fn set_idf(&mut self, value: f64) {
        self.idf = value;
    }

    /// Get the BM25 IDF value for BM25 scoring.
    pub const fn bm25_idf(&self) -> f64 {
        self.bm25_idf
    }

    /// Set the BM25 IDF value for BM25 scoring.
    pub const fn set_bm25_idf(&mut self, value: f64) {
        self.bm25_idf = value;
    }

    /// Derive both IDF variants for a term indexed under `term_docs` of the
    /// index's `total_docs` documents, and store them on the term.
    ///
    /// The two are always set together — a term reader cannot know which
    /// scorer will read it — so deriving them here keeps every call site from
    /// having to know that [`idf`](Self::idf) and
    /// [`bm25_idf`](Self::bm25_idf) come from the same pair of counts.
    pub fn set_idfs(&mut self, total_docs: usize, term_docs: usize) {
        self.idf = idf::calculate_idf(total_docs, term_docs);
        self.bm25_idf = idf::calculate_idf_bm25(total_docs, term_docs);
    }

    /// Get the term ID.
    ///
    /// Each term in the query gets an incremental ID assigned during parsing.
    pub const fn id(&self) -> i32 {
        self.id
    }

    /// Where the pipeline loads this term's string, or [`None`] for a term
    /// whose string is not loaded.
    pub const fn yield_target(&self) -> Option<YieldTarget> {
        self.yield_target
    }

    /// Get the term string length in bytes, excluding the trailing NUL.
    pub fn len(&self) -> usize {
        self.as_bytes().map_or(0, <[u8]>::len)
    }

    /// Check if the term string is empty (null or zero length).
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Get the term as a byte slice (excluding the trailing NUL), if the string
    /// is non-null.
    pub fn as_bytes(&self) -> Option<&[u8]> {
        self.string.as_deref()
    }
}

// `f64` does not implement `Eq` (NaN != NaN), but IDF values in a query term
// are never NaN in practice, so the reflexivity requirement holds.
impl Eq for RSQueryTerm {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_output() {
        let term = RSQueryTerm::new("hello", 1, 0);
        let debug = format!("{term:?}");
        assert!(debug.contains("hello"));
        assert!(debug.contains("RSQueryTerm"));
    }

    #[test]
    fn debug_null_str() {
        let term = RSQueryTerm::new_null_str(0, 0);
        let debug = format!("{term:?}");
        assert!(debug.contains("None"));
    }

    #[test]
    fn partial_eq_same_content() {
        let a = RSQueryTerm::new("hello", 1, 0);
        let b = RSQueryTerm::new("hello", 1, 0);
        assert_eq!(*a, *b);
    }

    #[test]
    fn partial_eq_different_content() {
        let a = RSQueryTerm::new("hello", 1, 0);
        let b = RSQueryTerm::new("world", 1, 0);
        assert_ne!(*a, *b);
    }

    #[test]
    fn partial_eq_different_id() {
        let a = RSQueryTerm::new("hello", 1, 0);
        let b = RSQueryTerm::new("hello", 2, 0);
        assert_ne!(*a, *b);
    }

    #[test]
    fn only_the_yield_target_constructor_marks_a_term() {
        assert_eq!(RSQueryTerm::new("blue", 0, 0).yield_target(), None);
        let target = YieldTarget {
            yield_request_idx: 2,
            tag_term_value_idx: 5,
        };
        let term = RSQueryTerm::new_bytes_with_yield_target(b"blue", 0, 0, Some(target));
        assert_eq!(term.yield_target(), Some(target));
        assert_eq!(term.as_bytes(), Some(&b"blue"[..]));
    }

    #[test]
    fn new_bytes_accepts_non_utf8() {
        // 0xFF and 0xFE are not valid UTF-8; new_bytes must not panic and
        // must store the bytes as-is without any replacement.
        let term = RSQueryTerm::new_bytes(&[0xFF, 0xFE], 1, 0);
        assert!(!term.is_empty());
        assert_eq!(term.as_bytes(), Some(&[0xFF, 0xFEu8][..]));
    }
}

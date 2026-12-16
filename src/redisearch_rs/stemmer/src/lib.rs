/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Stemming for indexing.
//!
//! A stem is indexed next to the word it came from, as an extra term marked with
//! [`STEM_PREFIX`] so that queries can match stems and literal words separately.
//! [`SnowballStemmer`] produces those terms with the Snowball algorithms.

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

mod snowball;

pub use snowball::{SnowballStemmer, StemError};

/// Distinguishes indexed stems from literal terms.
pub const STEM_PREFIX: u8 = b'+';

/// Reusable storage in which [`SnowballStemmer`] builds the term a stem is indexed under.
///
/// Public so that the rules deciding when a stem is indexed can be tested on stems
/// Snowball never produces, such as ones containing NUL bytes, and without calling C.
#[derive(Default)]
pub struct StemBuffer {
    /// [`STEM_PREFIX`], the stem and a NUL terminator.
    bytes: Vec<u8>,
}

impl StemBuffer {
    /// Builds the term `stem` of `original` is indexed under, or returns [`None`] when
    /// the stem would only duplicate `original`.
    ///
    /// A stem duplicates `original` when both have the same length and are equal up to
    /// their first common NUL byte, ignoring ASCII case.
    pub fn update(&mut self, original: &[u8], stem: &[u8]) -> Option<StemExpansion<'_>> {
        let duplicate = original.len() == stem.len()
            && original
                .iter()
                .zip(stem)
                .find(|&(&a, &b)| a == 0 || !a.eq_ignore_ascii_case(&b))
                .is_none_or(|(a, b)| a == b);
        if duplicate {
            return None;
        }
        self.bytes.clear();
        self.bytes.push(STEM_PREFIX);
        self.bytes.extend_from_slice(stem);
        self.bytes.push(0);
        Some(StemExpansion {
            bytes_with_nul: &self.bytes,
        })
    }
}

/// A stem as indexed: [`STEM_PREFIX`] followed by the stem bytes.
///
/// The bytes may contain NULs, so the terminator only serves consumers that need
/// one; the term itself is [`as_bytes`](Self::as_bytes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StemExpansion<'a> {
    bytes_with_nul: &'a [u8],
}

impl<'a> StemExpansion<'a> {
    /// The indexed term, without the NUL terminator.
    pub const fn as_bytes(&self) -> &'a [u8] {
        self.bytes_with_nul
            .split_last()
            .expect("an expansion always ends with a NUL terminator")
            .1
    }

    /// The indexed term followed by a NUL terminator.
    pub const fn as_bytes_with_nul(&self) -> &'a [u8] {
        self.bytes_with_nul
    }
}

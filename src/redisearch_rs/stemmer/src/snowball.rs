/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [Snowball](https://snowballstem.org/) stemming.
//!
//! Snowball stemmers strip suffixes by hand-written per-language rules rather than
//! dictionary lookup, so a stem need not be a real word ("arbitrary" stems to
//! "arbitrari"). A suffix is only removed when it lies far enough past the word's
//! first vowel-consonant boundaries, which keeps short words such as "sing" intact.
//!
//! The algorithms work on bytes in their configured encoding, UTF-8 here, and do not
//! fold case, so callers are expected to lowercase words first.

use std::ptr::NonNull;

use language::Language;

use crate::{StemBuffer, StemExpansion};

/// Why [`SnowballStemmer::stem`] could not stem a word.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum StemError {
    /// Snowball takes word lengths as [`i32`].
    #[error("word of {len} bytes is longer than Snowball accepts")]
    WordTooLong { len: usize },
    /// Snowball could not grow its working buffer to hold the word or its stem.
    #[error("Snowball failed to allocate while stemming")]
    AllocationFailed,
}

/// Stems UTF-8 words with the Snowball algorithm for one language.
pub struct SnowballStemmer {
    /// Owned; deleted on drop.
    sb: NonNull<ffi::sb_stemmer>,
    buffer: StemBuffer,
}

impl SnowballStemmer {
    /// Returns [`None`] when Snowball has no algorithm for `language`.
    pub fn new(language: Language) -> Option<Self> {
        // SAFETY: the algorithm name is NUL-terminated, and a NULL encoding selects UTF-8.
        let sb =
            unsafe { ffi::sb_stemmer_new(language.snowball_stemmer().as_ptr(), std::ptr::null()) };
        Some(Self {
            sb: NonNull::new(sb)?,
            buffer: StemBuffer::default(),
        })
    }

    /// Stems `word` and returns the term to index next to it, as
    /// [`StemBuffer::update`] builds it.
    pub fn stem(&mut self, word: &[u8]) -> Result<Option<StemExpansion<'_>>, StemError> {
        let len = word
            .len()
            .try_into()
            .map_err(|_| StemError::WordTooLong { len: word.len() })?;
        // SAFETY: `self.sb` is live and exclusively borrowed, and `word` spans `len` bytes.
        let stem = unsafe { ffi::sb_stemmer_stem(self.sb.as_ptr(), word.as_ptr(), len) };
        if stem.is_null() {
            return Err(StemError::AllocationFailed);
        }
        // SAFETY: a successful stem call just set the length of its result.
        let stem_len = unsafe { ffi::sb_stemmer_length(self.sb.as_ptr()) };
        let stem_len = usize::try_from(stem_len).expect("Snowball stem lengths are non-negative");
        // SAFETY: Snowball keeps the `stem_len` initialized bytes at `stem` until the next stem
        // call or deletion, neither of which can happen while `self` is borrowed here.
        let stem = unsafe { std::slice::from_raw_parts(stem, stem_len) };
        Ok(self.buffer.update(word, stem))
    }
}

impl Drop for SnowballStemmer {
    fn drop(&mut self) {
        // SAFETY: `self.sb` came from `sb_stemmer_new` and is deleted only here.
        unsafe { ffi::sb_stemmer_delete(self.sb.as_ptr()) };
    }
}

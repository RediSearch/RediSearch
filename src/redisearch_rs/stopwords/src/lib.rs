/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Case-insensitive stopword sets with deterministic byte ordering.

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

use rdb_io::RdbIO;
use string_utils::unicode::tolower_bytes;
use trie_rs::TrieMap;

/// Maximum number of input words consumed when constructing a stopword list.
pub const MAX_STOPWORDLIST_SIZE: usize = 1024;

/// A serialized stopword list declares more than [`MAX_STOPWORDLIST_SIZE`] words.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("Stopword list size ({count}) exceeds maximum allowed ({MAX_STOPWORDLIST_SIZE})")]
pub struct TooManyStoredWords {
    /// The declared number of words.
    pub count: u64,
}

/// Why [`StopWordList::load`] could not restore a list.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    /// The persistence stream could not be read.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// The declared word count was rejected before any word was read.
    #[error("RDB Load: {0}")]
    TooManyWords(#[from] TooManyStoredWords),
}

/// English stopwords used when an index does not supply its own list.
pub const DEFAULT_STOPWORDS: &[&[u8]] = &[
    b"a", b"is", b"the", b"an", b"and", b"are", b"as", b"at", b"be", b"but", b"by", b"for", b"if",
    b"in", b"into", b"it", b"no", b"not", b"of", b"on", b"or", b"such", b"that", b"their", b"then",
    b"there", b"these", b"they", b"this", b"to", b"was", b"will", b"with",
];

/// An immutable set of normalized stopwords, including non-UTF-8 byte strings.
///
/// Normalization follows [`tolower_bytes`]. Stored and lookup keys keep only the
/// low sixteen bits of the normalized byte length: a normalized query of 65,537
/// bytes starting with `a` matches the stopword `a`.
pub struct StopWordList {
    words: TrieMap<()>,
}

impl StopWordList {
    /// Normalize and deduplicate the first [`MAX_STOPWORDLIST_SIZE`] input words.
    /// Duplicate words count toward the input limit.
    pub fn new<'a>(words: impl IntoIterator<Item = &'a [u8]>) -> Self {
        let words = words.into_iter().take(MAX_STOPWORDLIST_SIZE);
        Self::from_keys(words.map(tolower_bytes))
    }

    /// Restore `count` stored keys without normalizing them again.
    ///
    /// `count` is checked before `words` is touched, so an oversized serialized
    /// list is rejected without reading any of its keys. Only the first `count`
    /// items of `words` are consumed.
    pub fn from_stored(
        count: u64,
        words: impl IntoIterator<Item = impl AsRef<[u8]>>,
    ) -> Result<Self, TooManyStoredWords> {
        let count = usize::try_from(count)
            .ok()
            .filter(|&count| count <= MAX_STOPWORDLIST_SIZE)
            .ok_or(TooManyStoredWords { count })?;
        Ok(Self::from_keys(words.into_iter().take(count)))
    }

    fn from_keys(words: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Self {
        let mut list = Self {
            words: TrieMap::new(),
        };
        for word in words {
            list.words.insert(stored_key(word.as_ref()), ());
        }
        list
    }

    /// Whether `term` belongs to this set after [normalization](Self).
    #[inline]
    pub fn contains(&self, term: &[u8]) -> bool {
        if self.is_empty() {
            return false;
        }
        self.words.find(stored_key(&tolower_bytes(term))).is_some()
    }

    /// The number of unique stored words.
    pub const fn len(&self) -> usize {
        self.words.n_unique_keys()
    }

    /// Whether no words are stored.
    pub const fn is_empty(&self) -> bool {
        self.words.n_unique_keys() == 0
    }

    /// Yield the exact stored keys in byte lexicographic order.
    pub fn iter(&self) -> impl Iterator<Item = Vec<u8>> + '_ {
        self.words.iter().map(|(word, ())| word)
    }

    /// Write the word count, then each stored key in [`iter`](Self::iter) order.
    pub fn save(&self, io: &mut impl RdbIO) {
        io.write_u64(self.len() as u64);
        for word in self.iter() {
            io.write_buffer(&word);
        }
    }

    /// Read a list written by [`save`](Self::save), through [`from_stored`](Self::from_stored).
    ///
    /// # Errors
    /// [`LoadError::TooManyWords`] for an oversized count, and [`LoadError::Io`]
    /// when the stream fails or ends before the declared number of words.
    pub fn load(io: &mut impl RdbIO) -> Result<Self, LoadError> {
        let count = io.read_u64()?;
        // A read failure ends the words early and is reported in place of the
        // partial list.
        let mut read_error = None;
        let words = std::iter::from_fn(|| {
            io.read_buffer()
                .map_err(|error| read_error = Some(error))
                .ok()
        });
        let list = Self::from_stored(count, words)?;
        match read_error {
            Some(error) => Err(error.into()),
            None => Ok(list),
        }
    }

    /// Render the stored keys for `INFO`: each in double quotes, comma-separated,
    /// in [`iter`](Self::iter) order.
    pub fn info_string(&self) -> Vec<u8> {
        let mut result = Vec::new();
        for word in self.iter() {
            if !result.is_empty() {
                result.push(b',');
            }
            result.push(b'"');
            result.extend(word);
            result.push(b'"');
        }
        result
    }
}

impl Default for StopWordList {
    fn default() -> Self {
        Self::new(DEFAULT_STOPWORDS.iter().copied())
    }
}

/// Truncate `word` to the low sixteen bits of its length, wrapping rather than
/// capping, so that lookups and persisted lists behave exactly as they did when
/// keys were stored with a 16-bit length. Neither RDB strings nor [`TrieMap`]
/// need the limit.
fn stored_key(word: &[u8]) -> &[u8] {
    word.split_at(usize::from(word.len() as u16)).0
}

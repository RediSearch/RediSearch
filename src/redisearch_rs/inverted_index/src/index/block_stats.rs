/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use term_score_bound::Extremes;

use super::ExpirationBits;

/// What a term score reads from a document besides the posting itself, as the doc table
/// stores it: given with each term posting written through
/// [`InvertedIndex::add_term_record`](super::InvertedIndex::add_term_record), so the block
/// it lands in can bound the scores of its entries.
#[cheadergen::config(export)]
#[derive(Debug, Clone, Copy, PartialEq)]
#[repr(C)]
pub struct DocStats {
    /// The document's length, saturated as the doc table saturates it.
    pub doc_len: u32,
    /// The highest frequency of any term in the document, saturated as the doc table
    /// saturates it.
    pub max_term_freq: u32,
    /// The document's score.
    pub score: f32,
}

/// The extremes, over the entries of one block, of what their term scores depend on: enough
/// to bound the score of every entry in the block under each built-in scorer, through
/// [`term_score_bound::TermBound::bound`].
///
/// Each extreme only ever loosens while the block holds an entry it covers: a block that lost
/// entries keeps the extremes of the entries it had, which still bound those left.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BlockStats {
    /// The highest term frequency.
    pub max_freq: u32,
    /// The shortest document length.
    pub min_doc_len: u32,
    /// The lowest highest-term-frequency of a document.
    pub min_max_term_freq: u32,
    /// The highest document score; [`f32::INFINITY`] once a NaN score was included, since a
    /// NaN orders above nothing.
    pub max_doc_score: f32,
}

impl BlockStats {
    /// The stats of a block nothing is known about: they bound every possible entry, so a
    /// block holding them is never skipped.
    pub const UNKNOWN: Self = Self {
        max_freq: u32::MAX,
        min_doc_len: 0,
        min_max_term_freq: 0,
        max_doc_score: f32::INFINITY,
    };

    /// The stats of a block without entries, which including an entry replaces.
    pub const EMPTY: Self = Self {
        max_freq: 0,
        min_doc_len: u32::MAX,
        min_max_term_freq: u32::MAX,
        max_doc_score: f32::NEG_INFINITY,
    };

    /// Loosen the stats so that they cover an entry with frequency `freq` in a document with
    /// `doc`'s statistics.
    pub fn include(&mut self, freq: u32, doc: &DocStats) {
        self.max_freq = self.max_freq.max(freq);
        self.min_doc_len = self.min_doc_len.min(doc.doc_len);
        self.min_max_term_freq = self.min_max_term_freq.min(doc.max_term_freq);
        // `f32::max` would drop a NaN; a NaN score bounds nothing, so it bounds as +inf.
        let score = if doc.score.is_nan() {
            f32::INFINITY
        } else {
            doc.score
        };
        self.max_doc_score = self.max_doc_score.max(score);
    }

    /// Stats covering every entry either `self` or `other` covers.
    pub fn merge(self, other: Self) -> Self {
        Self {
            max_freq: self.max_freq.max(other.max_freq),
            min_doc_len: self.min_doc_len.min(other.min_doc_len),
            min_max_term_freq: self.min_max_term_freq.min(other.min_max_term_freq),
            // Neither side holds a NaN: `include` turns one into +inf.
            max_doc_score: self.max_doc_score.max(other.max_doc_score),
        }
    }

    /// The extremes to bound the block's scores from, with the doc scores raised to at least
    /// `raised_score`: a score raised in place, after the block took its entries, is missing
    /// from [`Self::max_doc_score`].
    pub const fn extremes(&self, raised_score: f32) -> Extremes {
        Extremes {
            max_freq: self.max_freq,
            min_max_term_freq: self.min_max_term_freq,
            min_doc_len: self.min_doc_len,
            max_score: self.max_doc_score.max(raised_score),
        }
    }
}

impl Default for BlockStats {
    fn default() -> Self {
        Self::UNKNOWN
    }
}

/// What an [`InvertedIndex`](super::InvertedIndex) keeps for each of its blocks outside
/// [`IndexBlock`](super::IndexBlock), whose size is pinned so that queries which never read a
/// block do not pay for it. One side array holds both, since a second one would grow the index
/// type past its size assert.
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct BlockExtras {
    /// The block's entries that belong to a field with a field-level expiration.
    pub(crate) expiration: ExpirationBits,
    /// The extremes the block's term scores depend on; [`BlockStats::UNKNOWN`] for a block
    /// whose entries were written without [`DocStats`].
    pub(crate) stats: BlockStats,
}

impl BlockExtras {
    /// The extras of a block with `expiration` and nothing known about its scores.
    pub(crate) const fn with_expiration(expiration: ExpirationBits) -> Self {
        Self {
            expiration,
            stats: BlockStats::UNKNOWN,
        }
    }

    /// Whether the extras say nothing a missing entry would not: no expiring entry and no
    /// stats. An index whose every block has such extras keeps no side array.
    pub(crate) fn is_default(&self) -> bool {
        self.expiration.is_empty() && self.stats == BlockStats::UNKNOWN
    }

    /// Heap bytes the extras own.
    pub(crate) fn mem_usage(&self) -> usize {
        self.expiration.mem_usage()
    }
}

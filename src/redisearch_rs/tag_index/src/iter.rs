/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Iterators over the contents of a [`TagIndex`].
//!
//! [`TagIndexIterator`] walks the tag *values* — the keys of the values trie —
//! optionally filtered by a pattern and bounded by a timeout.
//!
//! [`SuffixEntryIterator`] walks the suffix trie instead, which both modes share
//! and which holds no postings either way.

use ffi::timespec;
use lending_iterator::LendingIterator as _;
use trie_rs::iter::{LendingIter, PatternLendingIter, filter::VisitAll};

use crate::{InMemoryMode, SuffixData, Tag, TagIndex, TagIndexMode};

/// Which subset of tag values a [filtered iterator](TagIndex::value_iter_filtered) walks.
pub use trie_rs::iter::PatternMode as IterMode;

/// An iterator over the values (tags) stored in a [`TagIndex`], returned by
/// [`TagIndex::value_iter`] and [`TagIndex::value_iter_filtered`].
pub struct TagIndexIterator<'ti, Value> {
    iter: PatternLendingIter<'ti, 'ti, Value>,
}

/// A [`TagIndexIterator`] over a memory-mode index, yielding each tag's postings
/// alongside it.
pub type MemTagIndexIterator<'ti> = TagIndexIterator<'ti, <InMemoryMode as TagIndexMode>::Value>;

impl<'ti, Value> TagIndexIterator<'ti, Value> {
    /// Advance to the next tag and its dictionary payload, or return `None`
    /// when exhausted or stopped by the deadline or stop predicate.
    ///
    /// The tag borrows from this call, not from the trie itself. It is invalidated by the next call.
    pub fn advance(&mut self) -> Option<(Tag<'_>, &Value)> {
        let (k, v) = self.iter.next()?;
        // SAFETY: this walks a `TagIndex` values trie, which is only ever
        // populated through `Tag`-typed keys (see `TagIndex::index`), so every
        // key it yields satisfies `Tag`'s NUL-free invariant.
        Some((unsafe { Tag::new_unchecked(k) }, v))
    }

    /// Set the deadline honored while iterating, or clear it with `None`.
    pub fn set_timeout(&mut self, timeout: Option<timespec>) {
        self.iter.set_timeout(crate::expansion_deadline(timeout));
    }

    /// Poll the supplied limit while walking, including between matches.
    pub fn set_stop_check(&mut self, stop: &'ti (dyn Fn() -> bool + Sync)) {
        self.iter.set_stop_check(stop);
    }
}

impl<M: TagIndexMode> TagIndex<M> {
    /// Iterate over dictionary entries in lexicographical order of the tag.
    pub fn value_iter(&self) -> TagIndexIterator<'_, M::Value> {
        TagIndexIterator {
            iter: self.values.lending_iter().into(),
        }
    }

    /// Iterate over entries whose tag matches `pattern` under `iter_mode`.
    pub fn value_iter_filtered<'a>(
        &'a self,
        pattern: Tag<'a>,
        iter_mode: IterMode,
    ) -> TagIndexIterator<'a, M::Value> {
        TagIndexIterator {
            iter: self
                .values
                .pattern_lending_iter(crate::dictionary_key(pattern.as_bytes()), iter_mode),
        }
    }
}

/// An iterator over the entries of a [`TagIndex`]'s
/// [suffix index](crate::TagSuffixIndex), returned by
/// [`TagIndex::suffix_value_iter`].
///
/// Yields the suffixes only — the suffix trie's payload is internal bookkeeping —
/// and is the same in both storage modes, which share the suffix trie.
pub struct SuffixEntryIterator<'ti> {
    iter: LendingIter<'ti, SuffixData, VisitAll>,
}

impl<'ti> SuffixEntryIterator<'ti> {
    /// Advance to the next suffix-trie entry, honoring the optional timeout.
    /// `None` at the end of the iteration, or when the timeout is reached.
    ///
    /// The suffix is borrowed from trie-internal storage and is invalidated by the
    /// next call. It is one suffix of an indexed tag, not necessarily a whole tag.
    pub fn advance(&mut self) -> Option<Tag<'_>> {
        let (k, _) = self.iter.next()?;
        // SAFETY: `TagSuffixIndex::add` keys this trie by `&bytes[start..]` slices
        // of a `Tag`, and a slice of NUL-free bytes is NUL-free.
        Some(unsafe { Tag::new_unchecked(k) })
    }

    /// Set the deadline honored while iterating, or clear it with `None`.
    pub fn set_timeout(&mut self, timeout: Option<timespec>) {
        self.iter.set_timeout(crate::expansion_deadline(timeout));
    }
}

impl<Mode: TagIndexMode> TagIndex<Mode> {
    /// Iterate over all entries of the suffix index, in lexicographical order, or
    /// `None` when the index was created without `WITHSUFFIXTRIE`.
    pub fn suffix_value_iter(&self) -> Option<SuffixEntryIterator<'_>> {
        Some(SuffixEntryIterator {
            iter: self.suffix.as_ref()?.lending_iter(),
        })
    }
}

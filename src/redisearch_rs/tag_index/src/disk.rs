/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use lending_iterator::LendingIterator as _;
use rdb_io::RdbIO;
use trie_rdb::{RdbError, RdbOpts, WireFields, trie_map};

use crate::{Tag, TagIndex, dictionary_key};

const COUNT_OPTS: RdbOpts = RdbOpts {
    payloads: false,
    num_docs: true,
};

/// Disk postings live in the storage engine. The field owns just their dictionary.
pub struct OnDiskMode;

impl TagIndex<OnDiskMode> {
    /// Return the estimate without truncating an oversized query key.
    pub fn count(&self, tag: &[u8]) -> usize {
        self.values.find(tag).copied().unwrap_or_default()
    }

    /// Account for a successful disk batch. `tags` must already be deduplicated.
    pub fn commit(&mut self, tags: &[Tag<'_>]) -> usize {
        for tag in tags {
            let key = dictionary_key(tag.as_bytes());
            self.values
                .insert_with(key, |old| old.unwrap_or_default().wrapping_add(1));
        }
        self.add_tags_to_suffix(tags);
        tags.len()
    }

    /// Remove `count` compacted postings. Return true if the key ceased to exist.
    /// The caller supplies a positive count no greater than the stored count.
    pub fn decrement(&mut self, tag: &[u8], count: usize) -> bool {
        let key = dictionary_key(tag);
        let mut remaining = count;
        let added = self.values.insert_with(key, |old| {
            remaining = old.map_or(count, |old| {
                debug_assert!(count <= old);
                old.wrapping_sub(count)
            });
            remaining
        });
        debug_assert!(!added && count > 0);
        remaining == 0 && self.remove_value(tag)
    }

    /// Persist the dictionary using the SST TAG count layout.
    pub fn save(&self, io: &mut impl RdbIO) {
        trie_map::save_with(&self.values, io, COUNT_OPTS, |&count| WireFields {
            score: 0.0,
            payload: None,
            num_docs: count as u64,
        });
    }

    /// Restore dictionary counts and suffixes from the SST TAG count layout.
    ///
    /// # Errors
    /// Returns an [`RdbError`] if the data is truncated or contains invalid keys or counts.
    pub fn load(io: &mut impl RdbIO, with_suffix: bool) -> Result<Self, RdbError> {
        let values = trie_map::try_load_with(io, COUNT_OPTS, |key, entry| {
            if u16::try_from(key.len()).is_err() || Tag::new(key).is_none() || entry.num_docs == 0 {
                return Err(RdbError::InvalidEntry);
            }
            usize::try_from(entry.num_docs).map_err(|_| RdbError::InvalidEntry)
        })?;
        let mut index = Self::with_values(with_suffix, values);
        if let Some(suffix) = &mut index.suffix {
            let mut entries = index.values.lending_iter();
            while let Some((key, _)) = entries.next() {
                // The payload decoder already validated every key.
                suffix.add(Tag(key));
            }
        }
        Ok(index)
    }
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::ptr::NonNull;

use ffi::{RedisSearchDiskIndexSpec, t_fieldIndex};
use lending_iterator::LendingIterator as _;
use rdb_io::RdbIO;
use trie_rdb::{RdbError, RdbOpts, WireFields, trie_map};
use trie_rs::TrieMap;

use crate::{Tag, TagIndex, dictionary_key};

const COUNT_OPTS: RdbOpts = RdbOpts {
    payloads: false,
    num_docs: true,
};

/// Disk postings live in the storage engine. The field owns just their dictionary.
pub struct OnDiskMode {
    pub(crate) values: TrieMap<usize>,
    binding: Option<(NonNull<RedisSearchDiskIndexSpec>, t_fieldIndex)>,
}

impl TagIndex<OnDiskMode> {
    /// Create an empty, bound dictionary for disk postings.
    pub fn new(
        disk_spec: NonNull<RedisSearchDiskIndexSpec>,
        field_id: t_fieldIndex,
        with_suffix: bool,
    ) -> Self {
        let values = TrieMap::new();
        let binding = Some((disk_spec, field_id));
        Self::with_mode(with_suffix, OnDiskMode { values, binding })
    }

    /// Record the storage address, without opening storage or dereferencing it.
    pub fn bind(&mut self, disk: NonNull<RedisSearchDiskIndexSpec>, field: t_fieldIndex) {
        debug_assert!(self.mode.binding.is_none_or(|(old, _)| old == disk));
        self.mode.binding = Some((disk, field));
    }

    /// The storage address and field ID; callers establish validity before use.
    pub const fn binding(&self) -> Option<(NonNull<RedisSearchDiskIndexSpec>, t_fieldIndex)> {
        self.mode.binding
    }

    /// The number of distinct keys in the dictionary.
    pub const fn n_tags(&self) -> usize {
        self.mode.values.n_unique_keys()
    }

    /// Dictionary and suffix bytes, excluding the disk postings.
    pub const fn mem_usage(&self) -> usize {
        self.mode.values.mem_usage() + self.suffix_mem_usage()
    }

    /// Return the estimate without truncating an oversized query key.
    pub fn count(&self, tag: &[u8]) -> usize {
        if u16::try_from(tag.len()).is_err() {
            return 0;
        }
        self.mode.values.find(tag).copied().unwrap_or_default()
    }

    /// Account for a successful disk batch. `tags` must already be deduplicated.
    pub fn commit(&mut self, tags: &[Tag<'_>]) -> usize {
        let values = &mut self.mode.values;
        for tag in tags {
            let key = dictionary_key(tag.as_bytes());
            values.insert_with(key, |old| old.unwrap_or_default().wrapping_add(1));
        }
        self.add_tags_to_suffix(tags);
        tags.len()
    }

    /// Remove `count` compacted postings. Return true if the key ceased to exist.
    /// The caller supplies a positive count no greater than the stored count.
    pub fn decrement(&mut self, tag: &[u8], count: usize) -> bool {
        let key = dictionary_key(tag);
        let mut remaining = count;
        let added = self.mode.values.insert_with(key, |old| {
            remaining = old.map_or(count, |old| {
                debug_assert!(count <= old);
                old.wrapping_sub(count)
            });
            remaining
        });
        debug_assert!(!added && count > 0);
        if remaining != 0 {
            return false;
        }
        self.mode.values.remove(key);
        if let Some(suffix) = &mut self.suffix {
            suffix.remove(tag);
        }
        true
    }

    /// Persist the dictionary using the SST TAG count layout.
    pub fn save(&self, io: &mut impl RdbIO) {
        trie_map::save_with(&self.mode.values, io, COUNT_OPTS, |&count| WireFields {
            score: 0.0,
            payload: None,
            num_docs: count as u64,
        });
    }

    /// Restore dictionary counts and suffixes before binding the storage handle.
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
        let mode = OnDiskMode {
            values,
            binding: None,
        };
        let mut index = Self::with_mode(with_suffix, mode);
        if let Some(suffix) = &mut index.suffix {
            let mut entries = index.mode.values.lending_iter();
            while let Some((key, _)) = entries.next() {
                // The payload decoder already validated every key.
                suffix.add(Tag(key));
            }
        }
        Ok(index)
    }
}

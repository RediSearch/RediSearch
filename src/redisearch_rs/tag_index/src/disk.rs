/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{num::NonZeroUsize, ptr::NonNull};

use ffi::{RedisSearchDiskIndexSpec, t_fieldIndex};
use lending_iterator::LendingIterator as _;
use rdb_io::RdbIO;
use trie_rdb::{RdbError, RdbOpts, WireFields, trie_map};

use crate::{OnDiskMode, Tag, TagIndex};

// Older readers narrow disk dictionary keys to the C TrieMap's length type.
const MAX_LEGACY_TAG_LEN: usize = u16::MAX as usize;

const COUNT_OPTS: RdbOpts = RdbOpts {
    payloads: false,
    num_docs: true,
};

impl TagIndex<OnDiskMode> {
    /// Attach storage after [`Self::rdb_load`], using the field's current ID.
    pub fn bind_disk(
        &mut self,
        disk_spec: NonNull<RedisSearchDiskIndexSpec>,
        field_id: t_fieldIndex,
    ) {
        assert!(self.mode.binding.is_none_or(|(old, _)| old == disk_spec));
        self.mode.binding = Some((disk_spec, field_id));
    }

    /// Storage identity and field ID for the disk API, when attached.
    /// The storage adapter must validate the pointer before passing it to that API.
    pub const fn disk_binding(&self) -> Option<(NonNull<RedisSearchDiskIndexSpec>, t_fieldIndex)> {
        self.mode.binding
    }

    /// The disk reader's count hint; zero (missing or oversized) still opens a reader.
    pub fn count_hint(&self, bytes: &[u8]) -> usize {
        self.mode.values.find(bytes).map_or(0, |count| count.get())
    }

    /// Publish distinct, preprocessed tags after the batch commits.
    /// Oversized tags count as postings but are not registered in the tries.
    pub fn commit_staged(&mut self, tags: &[Tag<'_>]) -> usize {
        for &tag in tags {
            if tag.as_bytes().len() <= MAX_LEGACY_TAG_LEN {
                self.mode.values.insert_with(tag.as_bytes(), |old| {
                    old.map_or(NonZeroUsize::MIN, |n| {
                        n.checked_add(1)
                            .expect("tag count cannot exceed the document ID space")
                    })
                });
                if let Some(suffix) = &mut self.suffix {
                    suffix.add(tag);
                }
            }
        }
        tags.len()
    }

    /// Subtract postings removed by compaction; return whether the tag was removed.
    /// Oversized tags are not registered. Otherwise the decrement must not
    /// exceed the tag's current count.
    pub fn decrement_count(&mut self, tag: Tag<'_>, count: NonZeroUsize) -> bool {
        let key = tag.as_bytes();
        if key.len() > MAX_LEGACY_TAG_LEN {
            return false;
        }
        let current = self.mode.values.find_mut(key).expect("tag must exist");
        let remaining = current
            .get()
            .checked_sub(count.get())
            .expect("decrement exceeds count");
        if let Some(remaining) = NonZeroUsize::new(remaining) {
            *current = remaining;
            return false;
        }
        self.mode.values.remove(key);
        if let Some(suffix) = &mut self.suffix {
            suffix.remove(tag);
        }
        true
    }

    /// Save a disk dictionary, writing zero entries when `index` is absent.
    pub fn rdb_save(index: Option<&Self>, io: &mut impl RdbIO) {
        if let Some(index) = index {
            trie_map::save_with(&index.mode.values, io, COUNT_OPTS, |count| WireFields {
                score: 0.0,
                payload: None,
                num_docs: count.get() as u64,
            });
        } else {
            io.write_u64(0);
        }
    }

    /// Load an unbound dictionary, ignoring saved scores. `with_suffix` has the
    /// same meaning as in [`Self::new`].
    ///
    /// # Errors
    /// Failed reads, malformed keys, or counts that do not fit in [`NonZeroUsize`].
    pub fn rdb_load(io: &mut impl RdbIO, with_suffix: bool) -> Result<Self, RdbError> {
        let values = trie_map::try_load_with(io, COUNT_OPTS, |key, entry| {
            if key.len() > MAX_LEGACY_TAG_LEN || Tag::new(key).is_none() {
                return Err(RdbError::InvalidEntry);
            }
            usize::try_from(entry.num_docs)
                .ok()
                .and_then(NonZeroUsize::new)
                .ok_or(RdbError::InvalidEntry)
        })?;
        let mut index = Self::with_mode(
            with_suffix,
            OnDiskMode {
                values,
                binding: None,
            },
        );
        // Restore suffix member order from the dictionary, not from the wire.
        if let Some(suffix) = &mut index.suffix {
            let mut entries = index.mode.values.lending_iter();
            while let Some((key, _)) = entries.next() {
                suffix.add(Tag::new(key).ok_or(RdbError::InvalidEntry)?);
            }
        }
        Ok(index)
    }
}

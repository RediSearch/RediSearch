/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Key-to-document-ID lookup without owning another copy of document keys.

use ahash::RandomState;
use hashbrown::HashTable;
use rqe_core::DocId;

/// A candidate whose key remains owned by the document table.
struct Entry {
    hash: u64,
    id: DocId,
}

/// Spec-lock-protected lookup table. Full-hash collisions remain separate entries.
pub struct DocKeyMap {
    entries: HashTable<Entry>,
    hasher: RandomState,
}

impl Default for DocKeyMap {
    fn default() -> Self {
        Self {
            entries: HashTable::new(),
            hasher: RandomState::new(),
        }
    }
}

impl DocKeyMap {
    /// Hash a binary key using this table's private seed.
    fn hash(&self, key: &[u8]) -> u64 {
        self.hasher.hash_one(key)
    }

    /// Reserve room for at least `total_capacity` entries, preserving existing candidates.
    ///
    /// Backfill knows its live-document count and can avoid repeated full-table rehashes.
    pub fn ensure_capacity(&mut self, total_capacity: usize) {
        self.entries
            .reserve(total_capacity.saturating_sub(self.entries.len()), |e| {
                e.hash
            });
    }

    /// Insert an ID once. The caller must remove it before changing its key.
    pub fn insert(&mut self, key: &[u8], id: DocId) {
        self.insert_hashed(self.hash(key), id)
    }

    fn insert_hashed(&mut self, hash: u64, id: DocId) {
        debug_assert_ne!(id, 0);
        self.entries
            .insert_unique(hash, Entry { hash, id }, |e| e.hash);
    }

    /// Populate an ID during backfill, retaining a candidate already maintained by a writer.
    pub fn insert_if_absent(&mut self, key: &[u8], id: DocId) {
        self.insert_if_absent_hashed(self.hash(key), id)
    }

    fn insert_if_absent_hashed(&mut self, hash: u64, id: DocId) {
        debug_assert_ne!(id, 0);
        self.entries
            .entry(hash, |entry| entry.id == id, |entry| entry.hash)
            .or_insert(Entry { hash, id });
    }

    /// Remove exactly one candidate, including when full hashes collide.
    pub fn remove(&mut self, key: &[u8], id: DocId) -> bool {
        self.remove_hashed(self.hash(key), id)
    }

    fn remove_hashed(&mut self, hash: u64, id: DocId) -> bool {
        if let Ok(entry) = self.entries.find_entry(hash, |e| e.id == id) {
            entry.remove();
            true
        } else {
            false
        }
    }

    /// Find an ID by comparing candidate keys through their owning document table.
    fn find(&self, hash: u64, mut matches: impl FnMut(DocId) -> bool) -> DocId {
        self.entries
            .find(hash, |e| e.hash == hash && matches(e.id))
            .map_or(0, |e| e.id)
    }

    /// Resolve a borrowed key, checking full-key equality for matching hash candidates.
    pub fn get_id(&self, key: &[u8], matches: impl FnMut(DocId) -> bool) -> DocId {
        self.find(self.hash(key), matches)
    }

    /// Allocated bucket/control storage plus the table object, excluding document keys.
    pub fn memory_usage(&self) -> usize {
        size_of::<Self>() + self.entries.allocation_size()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_keys_select_independent_candidate_lists() {
        let mut map = DocKeyMap::default();
        assert_eq!(map.memory_usage(), size_of::<DocKeyMap>());
        map.insert(b"prefix\0old", 2);
        map.insert(b"prefix\0new", 5);
        assert_eq!(map.get_id(b"prefix\0old", |_| true), 2);
        assert_eq!(map.get_id(b"prefix\0new", |_| true), 5);
        assert!(!map.remove(b"prefix\0new", 19));
        assert!(map.remove(b"prefix\0old", 2));
        assert_eq!(map.get_id(b"prefix\0old", |_| true), 0);
        assert_eq!(map.get_id(b"prefix\0new", |_| true), 5);
    }

    #[test]
    fn colliding_candidates_survive_growth_and_independent_removal() {
        let mut map = DocKeyMap::default();
        // Full-hash collisions make this quadratic; 64 entries exercise multiple resizes.
        let count = 64;
        let removed = count / 2;
        let empty = map.memory_usage();
        assert_eq!(map.find(42, |_| true), 0);
        for id in 1..=count {
            map.insert_hashed(42, id);
        }
        assert!(map.memory_usage() > empty);
        for id in 1..=count {
            assert_eq!(map.find(42, |candidate| candidate == id), id);
        }
        assert_eq!(map.find(43, |_| true), 0);
        assert!(map.remove_hashed(42, removed));
        assert!(!map.remove_hashed(42, removed));
        assert_eq!(map.find(42, |id| id == removed), 0);
        assert_eq!(map.find(42, |id| id == removed + 1), removed + 1);
        for id in 1..=count {
            if id != removed {
                assert!(map.remove_hashed(42, id));
            }
        }
        assert_eq!(map.find(42, |_| true), 0);
        map.insert_hashed(42, count + 1);
        assert_eq!(map.find(42, |_| true), count + 1);
    }
    #[test]
    fn reserve_preserves_collisions_and_avoids_growth_during_backfill() {
        let mut map = DocKeyMap::default();
        map.insert_hashed(42, 1);
        map.insert_hashed(42, 2);
        map.ensure_capacity(64);
        let reserved = map.memory_usage();
        // A smaller request must neither shrink nor underflow the additional capacity.
        map.ensure_capacity(0);
        for id in 3..=64 {
            map.insert_hashed(id, id);
        }
        assert_eq!(map.memory_usage(), reserved);
        assert_eq!(map.find(42, |id| id == 1), 1);
        assert_eq!(map.find(42, |id| id == 2), 2);
        for id in 3..=64 {
            assert_eq!(map.find(id, |candidate| candidate == id), id);
        }
    }

    #[test]
    fn backfill_deduplicates_ids_without_merging_hash_collisions() {
        let mut map = DocKeyMap::default();
        map.insert_hashed(42, 1);
        map.insert_if_absent_hashed(42, 1);
        map.insert_if_absent_hashed(42, 2);
        map.insert_if_absent_hashed(42, 2);
        assert!(map.remove_hashed(42, 1));
        assert!(!map.remove_hashed(42, 1));
        assert_eq!(map.find(42, |_| true), 2);
        assert!(map.remove_hashed(42, 2));
        assert_eq!(map.find(42, |_| true), 0);
    }
}

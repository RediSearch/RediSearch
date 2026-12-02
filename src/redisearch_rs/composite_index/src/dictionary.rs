/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::collections::BTreeMap;

/// The ordinals of one TAG attribute: each value its records use, mapped to the number its
/// key slot holds.
///
/// Ordinals start at `1`, are handed out in increasing order and are never reused, even for
/// a value no record uses any more. A reader suspended between two lock acquisitions
/// filters records by the ordinals its query resolved; handing a value's ordinal to another
/// value would make that reader return the other value's records.
#[derive(Debug)]
pub struct Dictionary {
    /// Value to ordinal, in byte order, so that the values with a given prefix are one range.
    by_value: BTreeMap<Box<[u8]>, u32>,
    /// How many ordinals have been handed out. The next one is `issued + 1`.
    issued: u32,
    /// The largest ordinal the dictionary hands out: [`u32::MAX`], lowered by tests.
    max_ordinal: u32,
}

impl Default for Dictionary {
    fn default() -> Self {
        Self {
            by_value: BTreeMap::new(),
            issued: 0,
            max_ordinal: u32::MAX,
        }
    }
}

impl Dictionary {
    /// A dictionary that hands out ordinals up to `max` only, to reach exhaustion without
    /// interning billions of values.
    #[cfg(any(test, feature = "unittest"))]
    pub fn with_max_ordinal(max: u32) -> Self {
        Self {
            max_ordinal: max,
            ..Self::default()
        }
    }

    /// The number of distinct values interned.
    pub fn len(&self) -> usize {
        self.by_value.len()
    }

    /// Whether no value has been interned.
    pub fn is_empty(&self) -> bool {
        self.by_value.is_empty()
    }

    /// The ordinal of `value`, if it has been interned.
    pub fn get(&self, value: &[u8]) -> Option<u32> {
        self.by_value.get(value).copied()
    }

    /// Whether `n` more values can be interned before the ordinals run out.
    pub fn has_room_for(&self, n: usize) -> bool {
        u64::from(self.issued).saturating_add(n as u64) <= u64::from(self.max_ordinal)
    }

    /// The ordinal of `value`, interning it under the next ordinal if it is new. `None`
    /// once every ordinal has been handed out.
    pub fn intern(&mut self, value: &[u8]) -> Option<u32> {
        if let Some(&ordinal) = self.by_value.get(value) {
            return Some(ordinal);
        }
        if !self.has_room_for(1) {
            return None;
        }
        self.issued += 1;
        self.by_value.insert(value.into(), self.issued);
        Some(self.issued)
    }

    /// Heap and inline bytes the dictionary uses, approximately.
    pub fn memory_usage(&self) -> usize {
        let value_bytes: usize = self.by_value.keys().map(|v| v.len()).sum();
        let entry = std::mem::size_of::<Box<[u8]>>() + std::mem::size_of::<u32>();
        std::mem::size_of::<Self>() + value_bytes + self.by_value.len() * entry
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordinals_start_at_one_and_follow_first_use() {
        let mut dictionary = Dictionary::default();
        assert_eq!(dictionary.intern(b"b"), Some(1));
        assert_eq!(dictionary.intern(b"a"), Some(2));
        assert_eq!(
            dictionary.intern(b"b"),
            Some(1),
            "a known value keeps its ordinal"
        );
        assert_eq!(dictionary.get(b"a"), Some(2));
        assert_eq!(dictionary.get(b"c"), None);
        assert_eq!(dictionary.len(), 2);
    }

    #[test]
    fn the_empty_value_is_a_value() {
        let mut dictionary = Dictionary::default();
        assert_eq!(dictionary.intern(b""), Some(1));
        assert_eq!(dictionary.get(b""), Some(1));
    }

    #[test]
    fn no_ordinal_is_handed_out_past_the_maximum() {
        let mut dictionary = Dictionary::with_max_ordinal(2);
        assert!(dictionary.has_room_for(2));
        assert!(!dictionary.has_room_for(3));
        assert_eq!(dictionary.intern(b"a"), Some(1));
        assert_eq!(dictionary.intern(b"b"), Some(2));
        assert!(dictionary.has_room_for(0));
        assert!(!dictionary.has_room_for(1));
        assert_eq!(dictionary.intern(b"c"), None);
        // A known value needs no ordinal.
        assert_eq!(dictionary.intern(b"a"), Some(1));
    }

    #[test]
    fn the_last_u32_ordinal_is_usable() {
        let mut dictionary = Dictionary::default();
        dictionary.issued = u32::MAX - 1;
        assert_eq!(dictionary.intern(b"last"), Some(u32::MAX));
        assert_eq!(dictionary.intern(b"more"), None);
    }
}

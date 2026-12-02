/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{io::Cursor, ptr::NonNull};

use rdb_io::RdbIO;
use tag_index::{OnDiskMode, SuffixQuery, TagIndex};
use trie_rdb::RdbError;

use crate::util::as_tag as tag;

fn dictionary(entries: &[(&[u8], u64)]) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut io = &mut Cursor::new(&mut bytes);
    io.write_u64(entries.len() as u64);
    for &(key, count) in entries {
        io.write_buffer(&[key, &[0]].concat());
        io.write_f64(0.0);
        io.write_u64(count);
    }
    bytes
}

fn load(bytes: &mut Vec<u8>, suffix: bool) -> Result<TagIndex<OnDiskMode>, RdbError> {
    TagIndex::<OnDiskMode>::load(&mut &mut Cursor::new(bytes), suffix)
}

#[test]
fn decrement_removes_only_values_with_no_documents() {
    let mut index = load(&mut dictionary(&[]), true).unwrap();
    let empty_usage = index.mem_usage();
    assert_eq!(index.commit(&[tag(b"red"), tag(b"infrared"), tag(b"")]), 3);
    assert_eq!(index.commit(&[tag(b"red")]), 1);
    assert!(!index.decrement(b"red", 1));
    assert_eq!(index.count(b"red"), 1);
    assert!(index.decrement(b"red", 1));
    assert!(index.decrement(b"", 1));
    assert_eq!(index.n_tags(), 1);
    assert_eq!(index.count(b"red"), 0);
    let members = index.suffix_expand(SuffixQuery::Suffix(tag(b"red")), None);
    assert!(members.eq([c"infrared"]));
    let mut plain = load(&mut dictionary(&[]), false).unwrap();
    let empty_plain = plain.mem_usage();
    plain.commit(&[tag(b"infrared")]);
    assert!(plain.mem_usage() > empty_plain);
    assert!(index.mem_usage() > plain.mem_usage());
    assert!(index.decrement(b"infrared", 1));
    assert_eq!(index.mem_usage(), empty_usage);
}

#[test]
fn disk_counts_can_be_removed_and_dropped() {
    let mut index = load(&mut dictionary(&[(b"one", 7), (b"two", 1)]), false).unwrap();
    assert!(index.binding().is_none());
    assert_eq!(index.n_tags(), 2);
    assert!(index.decrement(b"one", 7));
    let mut values = index.value_iter();
    assert_eq!(values.advance(), Some((tag(b"two"), 1)));
    assert!(values.advance().is_none());
}

#[test]
fn dictionary_round_trip_restores_counts_and_suffixes() {
    let mut c_wire = dictionary(&[(b"", 1), (b"bluebird", 3), (b"bird", 2)]);
    let mut index = load(&mut c_wire, true).unwrap();
    assert_eq!(index.count(b""), 1);
    assert_eq!(index.count(b"bluebird"), 3);
    assert_eq!(index.count(b"missing"), 0);
    let terms = index.suffix_expand(SuffixQuery::Suffix(tag(b"bird")), None);
    assert!(terms.eq([c"bird", c"bluebird"]));
    let mut wire = Vec::new();
    index.save(&mut &mut Cursor::new(&mut wire));
    let expected = dictionary(&[(b"", 1), (b"bird", 2), (b"bluebird", 3)]);
    assert_eq!(wire, expected);
    let id = index.id();
    index.bind(NonNull::dangling(), 7);
    assert_eq!(index.id(), id);
    assert_eq!(index.binding().map(|(_, field)| field), Some(7));
    assert_eq!(index.count(b"bird"), 2);
}

#[test]
fn dictionary_load_rejects_embedded_nul() {
    let mut wire = dictionary(&[(b"one\0two", 1)]);
    assert!(matches!(load(&mut wire, true), Err(RdbError::InvalidEntry)));
}

// Proptest uses filesystem and entropy APIs that Miri does not support in isolation.
#[cfg(not(miri))]
proptest::proptest! {
    #[test]
    fn generated_dictionary_round_trips_counts_and_suffixes(
        entries in proptest::collection::btree_map(proptest::collection::vec(1u8..=255, 1..12), 1u64..1000, 1..12),
    ) {
        let wire_entries: Vec<_> = entries.iter().map(|(key, &count)| (key.as_slice(), count)).collect();
        let before = load(&mut dictionary(&wire_entries), true).unwrap();
        let mut wire = Vec::new();
        before.save(&mut &mut Cursor::new(&mut wire));
        let after = load(&mut wire, true).unwrap();
        proptest::prop_assert_eq!(after.n_tags(), entries.len());
        for (key, &count) in &entries {
            proptest::prop_assert_eq!(after.count(key), count as usize);
            let suffix = &key[key.len() - 1..];
            let mut actual: Vec<_> = after.suffix_expand(SuffixQuery::Suffix(tag(suffix)), None).map(|t| t.to_bytes()).collect();
            actual.sort_unstable();
            let expected: Vec<_> = entries.keys().filter(|k| k.ends_with(suffix)).map(Vec::as_slice).collect();
            proptest::prop_assert_eq!(actual, expected);
        }
    }
}

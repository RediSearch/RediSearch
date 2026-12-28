/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use dense_numeric::{BLOCK_SIZE, DenseStore, Detached};

const WIDTH: u64 = BLOCK_SIZE as u64;

#[test]
fn row_lookup_distinguishes_a_missing_value_from_an_absent_document() {
    let mut store = DenseStore::default();
    store.register(5, 6);
    let price = store.column(5).unwrap();
    for id in [WIDTH, 1, WIDTH - 1, WIDTH + 63, WIDTH + 64] {
        store.insert(id);
        assert!(store.row(id).unwrap().get(price).is_nan());
        assert!(store.write(5, id, id as f64));
    }
    assert!(store.row(0).is_none());
    assert!(store.row(WIDTH * 2).is_none());
    assert!(store.row(WIDTH + 1).is_none());
    assert!(!store.write(5, WIDTH + 1, 17.0));
    assert!(!store.write(5, WIDTH * 2, 17.0));
    assert!(!store.write(0, 1, 17.0));
    store.erase(WIDTH);
    assert!(store.row(WIDTH).is_none());
    for id in [1, WIDTH - 1, WIDTH + 63, WIDTH + 64] {
        assert_eq!(store.row(id).unwrap().get(price), id as f64);
    }
}

#[test]
fn adding_a_field_does_not_allocate_values_for_existing_chunks() {
    let mut store = DenseStore::default();
    store.register(2, 12);
    store.insert(1);
    store.insert(WIDTH);
    let first = store.column(2).unwrap();
    assert!(store.write(2, 1, 11.0));
    let bytes = store.memory_usage();
    store.register(8, 12);
    let second = store.column(8).unwrap();
    assert_eq!(store.memory_usage(), bytes);
    assert!(store.write(8, 1, f64::INFINITY));
    assert_eq!(store.memory_usage() - bytes, BLOCK_SIZE * size_of::<f64>());
    let row = store.row(1).unwrap();
    assert_eq!(row.get(first), 11.0);
    assert_eq!(row.get(second), f64::INFINITY);
    assert!(store.row(WIDTH).unwrap().get(second).is_nan());
    assert!(store.column(12).is_none());
}

#[test]
fn an_empty_tail_is_kept_until_a_later_chunk_exists() {
    let mut store = DenseStore::default();
    let mut batch = Detached::new(1);
    store.register(0, 1);
    store.insert(1);
    assert!(store.write(0, 1, 17.0));
    let bytes = store.memory_usage();
    store.erase(1);
    assert_eq!(store.pending(), 0);
    assert_eq!(store.detach(&mut batch, 1), 0);
    store.insert(WIDTH - 1);
    assert_eq!(store.memory_usage(), bytes);
    assert!(store.row(1).is_none());
    assert!(
        store
            .row(WIDTH - 1)
            .unwrap()
            .get(store.column(0).unwrap())
            .is_nan()
    );
    store.erase(WIDTH - 1);
    assert_eq!(store.pending(), 0);

    // Advancing can skip several directory entries.
    store.insert(3 * WIDTH);
    assert_eq!(store.pending(), 1);
    store.erase(3 * WIDTH);
    assert_eq!(store.detach(&mut batch, 1), 1);
    assert!(batch.bytes() > BLOCK_SIZE * size_of::<f64>());
    assert_eq!(store.pending(), 0);
    store.insert(3 * WIDTH + 1);
    assert!(store.write(0, 3 * WIDTH + 1, 34.0));
    batch.clear();
    assert_eq!(
        store
            .row(3 * WIDTH + 1)
            .unwrap()
            .get(store.column(0).unwrap()),
        34.0
    );
}

#[test]
fn gc_can_detach_holes_without_releasing_a_partially_live_chunk() {
    let mut store = DenseStore::default();
    store.register(0, 1);
    let mut batch = Detached::new(64);
    for block in 1..=66 {
        let id = block * WIDTH;
        store.insert(id);
        assert!(store.write(0, id, block as f64));
        if block != 37 {
            store.erase(id);
        }
    }
    store.insert(67 * WIDTH);
    let before = store.memory_usage();
    assert_eq!(store.pending(), 65);
    assert_eq!(store.detach(&mut batch, 64), 64);
    assert_eq!(store.pending(), 1);
    assert_eq!(before - store.memory_usage(), batch.bytes());
    assert!(store.row(65 * WIDTH).is_none());
    batch.clear();
    assert_eq!(store.detach(&mut batch, 64), 1);
    assert_eq!(store.pending(), 0);
    assert_eq!(
        store.row(37 * WIDTH).unwrap().get(store.column(0).unwrap()),
        37.0
    );
    drop(store);
    assert!(batch.bytes() > BLOCK_SIZE * size_of::<f64>());
}

#[cfg(not(miri))]
mod properties {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    proptest! {
        #[test]
        fn arbitrary_changes_agree_with_a_document_map(
            changes in prop::collection::vec((1u64..2048, any::<u64>(), 0u8..6), 1..120),
        ) {
            let mut store = DenseStore::default();
            store.register(4, 5);
            let column = store.column(4).unwrap();
            let mut docs = BTreeMap::new();
            let mut batch = Detached::new(2);
            let mut next_id = 0;
            for (id, bits, op) in changes {
                match op {
                    0 => {
                        batch.clear();
                        let before = store.memory_usage();
                        let limit = id as usize % 3;
                        let expected = store.pending().min(limit);
                        prop_assert_eq!(store.detach(&mut batch, limit), expected);
                        prop_assert_eq!(before - store.memory_usage(), batch.bytes());
                    }
                    1 | 2 if !docs.is_empty() => {
                        let victim = *docs.keys().nth(id as usize % docs.len()).unwrap();
                        store.erase(victim);
                        docs.remove(&victim);
                        prop_assert!(store.row(victim).is_none());
                    }
                    _ => {
                        next_id += 1 + id % 128;
                        let id = next_id;
                        store.insert(id);
                        let slot = docs.entry(id).or_insert(f64::NAN.to_bits());
                        if op != 3 {
                            *slot = bits;
                            prop_assert!(store.write(4, id, f64::from_bits(bits)));
                        }
                    }
                }
                for (&doc, &expected) in &docs {
                    prop_assert_eq!(store.row(doc).unwrap().get(column).to_bits(), expected);
                }
            }
        }
    }
}

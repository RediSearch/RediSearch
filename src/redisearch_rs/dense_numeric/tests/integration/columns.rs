/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use dense_numeric::{BLOCK_SIZE, DenseStore, Detached};
use std::num::NonZeroUsize;

const fn owner(id: usize) -> NonZeroUsize {
    NonZeroUsize::new(id).unwrap()
}

#[test]
fn registration_preserves_live_rows_and_skips_unused_tail_blocks() {
    let mut store = DenseStore::default();
    store.register(7, 9);
    for id in 1..=BLOCK_SIZE + 1 {
        let row = store.append(owner(id));
        assert_eq!(row, id - 1);
        assert!(store.write(7, row, id as f64));
    }
    assert_eq!(store.erase(0, owner(1)), Some(owner(BLOCK_SIZE + 1)));
    assert_eq!(store.empty_blocks(), 2);
    store.register(10, 11);
    assert_eq!(store.empty_blocks(), 2);
    assert_eq!(store.column(7).unwrap().get(0), (BLOCK_SIZE + 1) as f64);
    for row in 0..BLOCK_SIZE {
        assert!(store.column(10).unwrap().get(row).is_nan());
    }
    assert!(store.column(9).is_none());
    assert!(store.column(11).is_none());
    assert!(!store.write(9, 0, 1.0));
    assert!(!store.write(7, BLOCK_SIZE, 1.0));
    let row = store.append(owner(BLOCK_SIZE + 2));
    assert_eq!(store.empty_blocks(), 0);
    assert!(store.column(7).unwrap().get(row).is_nan());
    assert!(store.column(10).unwrap().get(row).is_nan());
}

#[test]
fn erasing_the_tail_moves_no_owner() {
    let mut store = DenseStore::default();
    store.register(0, 1);
    let row = store.append(owner(1));
    assert_eq!(store.erase(row, owner(1)), None);
    assert_eq!(store.empty_blocks(), 2);
}

#[test]
#[should_panic(expected = "invalid row owner")]
fn erase_rejects_a_stale_owner() {
    let mut store = DenseStore::default();
    store.register(0, 1);
    let row = store.append(owner(1));
    store.erase(row, owner(2));
}

#[test]
fn a_partial_batch_leaves_owner_blocks_reusable() {
    let mut store = DenseStore::default();
    store.register(1, 2);
    for id in 1..=BLOCK_SIZE + 1 {
        store.append(owner(id));
    }
    for id in (1..=BLOCK_SIZE + 1).rev() {
        store.erase(id - 1, owner(id));
    }
    let mut batch = Detached::new(3);
    let before = store.memory_usage();
    assert_eq!(store.detach(&mut batch, 3), 3);
    assert_eq!(store.memory_usage() + batch.bytes(), before);
    assert_eq!(
        batch.bytes(),
        (2 * size_of::<f64>() + size_of::<usize>()) * BLOCK_SIZE
    );
    assert_eq!(store.empty_blocks(), 1);
    let row = store.append(owner(2));
    assert!(store.write(1, row, -0.0));
    batch.clear();
    assert_eq!(batch.bytes(), 0);
    assert_eq!(store.detach(&mut batch, 1), 0);
    assert_eq!(
        store.column(1).unwrap().get(row).to_bits(),
        (-0.0_f64).to_bits()
    );
}

#[test]
#[should_panic(expected = "batch limit exceeds reserved capacity")]
fn detach_rejects_a_limit_that_would_allocate_under_the_lock() {
    let mut store = DenseStore::<NonZeroUsize>::default();
    store.detach(&mut Detached::new(0), 1);
}

fn detach_twice_without_clearing(owners_only: bool) {
    let mut store = DenseStore::default();
    store.register(0, 1);
    let row = store.append(owner(1));
    store.erase(row, owner(1));
    let mut batch = Detached::new(1);
    assert_eq!(store.detach(&mut batch, 1), 1);
    if owners_only {
        batch.clear();
        assert_eq!(store.detach(&mut batch, 1), 1);
    }
    store.detach(&mut batch, 1);
}

#[test]
#[should_panic(expected = "clear the previous GC batch")]
fn detach_rejects_a_batch_still_holding_values() {
    detach_twice_without_clearing(false);
}

#[test]
#[should_panic(expected = "clear the previous GC batch")]
fn detach_rejects_a_batch_still_holding_owners() {
    detach_twice_without_clearing(true);
}

#[cfg(not(miri))]
mod properties {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn compact_rows_match_swap_remove(
            changes in prop::collection::vec((any::<usize>(), any::<u64>(), 0usize..5), 1..200),
        ) {
            let mut store = DenseStore::default();
            store.register(5, 6);
            let mut rows = Vec::new();
            let mut batch = Detached::new(2);
            for id in 1..=BLOCK_SIZE {
                store.append(owner(id));
                rows.push((owner(id), f64::NAN));
            }
            for (i, (seed, bits, step)) in changes.into_iter().enumerate() {
                if step < 2 {
                    let id = owner(BLOCK_SIZE + i + 1);
                    let row = store.append(id);
                    prop_assert_eq!(row, rows.len());
                    prop_assert!(store.column(5).unwrap().get(row).is_nan());
                    let value = f64::from_bits(bits);
                    prop_assert!(store.write(5, row, value));
                    rows.push((id, value));
                } else if step < 4 {
                    let row = seed % rows.len();
                    let (id, _) = rows.swap_remove(row);
                    prop_assert_eq!(store.erase(row, id), rows.get(row).map(|r| r.0));
                } else {
                    batch.clear();
                    let limit = seed % 3;
                    let expected = store.empty_blocks().min(limit);
                    let before = store.memory_usage();
                    prop_assert_eq!(store.detach(&mut batch, limit), expected);
                    prop_assert_eq!(before - store.memory_usage(), batch.bytes());
                }
                let column = store.column(5).unwrap();
                for (row, &(_, expected)) in rows.iter().enumerate() {
                    prop_assert_eq!(column.get(row).to_bits(), expected.to_bits());
                }
            }
        }
    }
}

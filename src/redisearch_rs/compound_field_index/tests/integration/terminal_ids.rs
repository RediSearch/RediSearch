/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Terminal ids: each terminal gets the next one when it is created, no id is given out twice,
//! even after its terminal is dropped, and a saved index restores its terminals and counter.

use compound_field_index::{CompoundFieldIndex, RestoreError, TerminalId};

use crate::gc::{collect, finish};
use crate::util::{PARAMS, elements, item, materials, priced, tag};

const fn id(value: u64) -> TerminalId {
    TerminalId::new(value)
}

fn path(values: &[&str]) -> Vec<Vec<u8>> {
    values
        .iter()
        .map(|value| value.as_bytes().to_vec())
        .collect()
}

fn id_at(index: &CompoundFieldIndex, values: &[&str]) -> TerminalId {
    let path: Vec<&[u8]> = values.iter().map(|value| tag(value)).collect();
    index
        .routing()
        .get(&path)
        .expect("the terminal exists")
        .id()
}

/// Restores into a fresh [`priced`] index what `index` would save.
fn round_trip(index: &CompoundFieldIndex) -> CompoundFieldIndex {
    let mut restored = priced();
    for (id, path) in index.terminals_by_id() {
        let path: Vec<&[u8]> = path.iter().map(Vec::as_slice).collect();
        restored.restore_terminal(&path, id).unwrap();
    }
    restored
        .restore_next_terminal_id(index.next_terminal_id())
        .unwrap();
    restored
}

#[test]
fn terminals_get_ids_in_creation_order_and_keep_them() {
    let mut index = priced();
    assert_eq!(index.next_terminal_id(), id(0));
    index
        .index_document(
            1,
            &elements(&[item("red", "m", 1.0), item("blue", "s", 2.0)]),
            PARAMS,
        )
        .unwrap();
    // The same path again reaches the existing terminal.
    index
        .index_document(
            2,
            &elements(&[item("red", "m", 3.0), item("green", "l", 4.0)]),
            PARAMS,
        )
        .unwrap();

    assert_eq!(id_at(&index, &["red", "m"]), id(0));
    assert_eq!(id_at(&index, &["blue", "s"]), id(1));
    assert_eq!(id_at(&index, &["green", "l"]), id(2));
    assert_eq!(index.next_terminal_id(), id(3));
}

#[test]
fn the_id_of_a_dropped_terminal_is_not_given_out_again() {
    let mut index = priced();
    index
        .index_document(1, &elements(&[item("red", "m", 1.0)]), PARAMS)
        .unwrap();
    index
        .index_document(2, &elements(&[item("blue", "s", 2.0)]), PARAMS)
        .unwrap();
    // Document 2 goes, and its terminal with it.
    collect(&mut index, |doc| doc == 1);
    assert_eq!(finish(&mut index).terminals, 1);

    // The same path comes back as a new terminal, with a new id.
    index
        .index_document(3, &elements(&[item("blue", "s", 5.0)]), PARAMS)
        .unwrap();
    assert_eq!(id_at(&index, &["blue", "s"]), id(2));
    assert_eq!(id_at(&index, &["red", "m"]), id(0));
}

#[test]
fn terminals_are_listed_by_id_not_by_path() {
    let mut index = priced();
    index
        .index_document(
            1,
            &elements(&[item("red", "m", 1.0), item("blue", "s", 2.0)]),
            PARAMS,
        )
        .unwrap();
    assert_eq!(
        index.terminals_by_id(),
        vec![(id(0), path(&["red", "m"])), (id(1), path(&["blue", "s"]))]
    );
}

#[test]
fn a_restored_index_has_the_same_terminals_and_counter() {
    let mut index = priced();
    for (doc_id, items) in (1..).zip([
        [item("red", "m", 1.0)],
        [item("blue", "s", 2.0)],
        [item("green", "l", 3.0)],
    ]) {
        index
            .index_document(doc_id, &elements(&items), PARAMS)
            .unwrap();
    }
    // Drop the middle terminal, so the saved ids have a gap and the counter is above them all.
    collect(&mut index, |doc| doc != 2);
    finish(&mut index);

    let mut restored = round_trip(&index);
    assert_eq!(restored.terminals_by_id(), index.terminals_by_id());
    assert_eq!(restored.next_terminal_id(), id(3));
    // Restored terminals are empty: a disk index reads their postings from disk.
    let mut empty = true;
    restored
        .routing()
        .for_each_terminal(|_, terminal| empty &= terminal.is_empty());
    assert!(empty);
    assert_eq!(restored.num_records(), 0);

    // A new terminal after the restore gets a new id, not the dropped one's.
    restored
        .index_document(4, &elements(&[item("blue", "s", 4.0)]), PARAMS)
        .unwrap();
    assert_eq!(id_at(&restored, &["blue", "s"]), id(3));
    // A restored terminal is reached again by its path.
    restored
        .index_document(5, &elements(&[item("red", "m", 5.0)]), PARAMS)
        .unwrap();
    assert_eq!(id_at(&restored, &["red", "m"]), id(0));
    assert_eq!(restored.next_terminal_id(), id(4));
}

#[test]
fn a_tag_terminal_restores_like_a_numeric_one() {
    let mut index = materials();
    index.restore_terminal(&[tag("red")], id(4)).unwrap();
    index.restore_next_terminal_id(id(9)).unwrap();
    let terminal = index.routing().get(&[tag("red")]).unwrap();
    assert_eq!(terminal.id(), id(4));
    assert!(terminal.tag().is_some());
}

#[test]
fn restoring_rejects_a_path_of_the_wrong_depth() {
    let mut index = priced();
    assert_eq!(
        index.restore_terminal(&[tag("red")], id(0)),
        Err(RestoreError::WrongDepth {
            expected: 2,
            found: 1
        })
    );
    assert_eq!(index.routing().num_terminals(), 0);
    assert_eq!(index.next_terminal_id(), id(0));
}

#[test]
fn restoring_rejects_a_path_given_twice() {
    let mut index = priced();
    index
        .restore_terminal(&[tag("red"), tag("m")], id(0))
        .unwrap();
    assert_eq!(
        index.restore_terminal(&[tag("red"), tag("m")], id(1)),
        Err(RestoreError::DuplicatePath)
    );
    assert_eq!(id_at(&index, &["red", "m"]), id(0));
    assert_eq!(index.next_terminal_id(), id(1));
}

#[test]
fn restoring_rejects_an_id_used_twice_or_out_of_order() {
    let mut index = priced();
    index
        .restore_terminal(&[tag("red"), tag("m")], id(5))
        .unwrap();
    for repeated in [5, 2] {
        assert_eq!(
            index.restore_terminal(&[tag("blue"), tag("s")], id(repeated)),
            Err(RestoreError::IdNotIncreasing {
                id: repeated,
                next_free: 6
            })
        );
    }
    assert_eq!(index.routing().num_terminals(), 1);
}

#[test]
fn restoring_rejects_the_last_id() {
    let mut index = priced();
    assert_eq!(
        index.restore_terminal(&[tag("red"), tag("m")], id(u64::MAX)),
        Err(RestoreError::IdOutOfRange { id: u64::MAX })
    );
    assert_eq!(index.routing().num_terminals(), 0);
}

#[test]
fn restoring_rejects_a_counter_below_an_id_in_use() {
    let mut index = priced();
    index
        .restore_terminal(&[tag("red"), tag("m")], id(5))
        .unwrap();
    assert_eq!(
        index.restore_next_terminal_id(id(5)),
        Err(RestoreError::NextIdBehind {
            next: 5,
            next_free: 6
        })
    );
    assert_eq!(index.next_terminal_id(), id(6));
    index.restore_next_terminal_id(id(6)).unwrap();
}

#[test]
fn restoring_accepts_the_counter_ingest_leaves_after_the_last_id() {
    let mut index = priced();
    index
        .restore_terminal(&[tag("red"), tag("m")], id(u64::MAX - 1))
        .unwrap();
    index.restore_next_terminal_id(id(u64::MAX)).unwrap();
    assert_eq!(index.next_terminal_id(), id(u64::MAX));
    assert_eq!(id_at(&index, &["red", "m"]), id(u64::MAX - 1));
}

#[test]
fn drained_terminals_are_taken_once_in_id_order() {
    let mut index = priced();
    index.mark_numeric_terminal_drained(id(9));
    index.mark_numeric_terminal_drained(id(2));
    index.mark_numeric_terminal_drained(id(9));

    assert_eq!(index.take_drained_numeric_terminals(), [id(2), id(9)]);
    assert_eq!(index.take_drained_numeric_terminals(), []);
}

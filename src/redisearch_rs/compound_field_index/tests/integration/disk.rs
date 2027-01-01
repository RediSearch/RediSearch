/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! A disk index: documents are staged into disk writes, and once those commit, applied to the
//! RAM state the index keeps (tag value counts).

use compound_field_index::{
    CompoundFieldIndex, Element, FloatCompression, IndexError, RestoreError, Storage, TagLevel,
    TerminalId, TerminalKind,
};
use tag_index::{OnDiskMode, TagIndex};

use crate::util::{elements, item, tag, tag_value};

/// [`crate::util::priced`] on disk.
fn priced_on_disk() -> CompoundFieldIndex {
    CompoundFieldIndex::with_storage(
        vec![TagLevel::new(), TagLevel::new()],
        TerminalKind::Numeric(FloatCompression::Off),
        Storage::Disk,
    )
    .unwrap()
}

/// [`crate::util::materials`] on disk.
fn materials_on_disk() -> CompoundFieldIndex {
    CompoundFieldIndex::with_storage(vec![TagLevel::new()], TerminalKind::Tag, Storage::Disk)
        .unwrap()
}

fn material<'a>(color: &'a [&'a [u8]; 1], value: &'a str) -> Element<'a> {
    Element {
        path: color,
        value: tag_value(value),
    }
}

#[test]
fn numeric_values_are_staged_per_terminal_in_id_order() {
    let mut index = priced_on_disk();
    let items = [
        item("red", "M", 1.0),
        item("blue", "S", 2.0),
        item("red", "M", 3.0),
    ];
    let staged = index.stage_document(1, &elements(&items)).unwrap();

    assert_eq!(
        staged.numeric(),
        [
            (TerminalId::new(0), vec![1.0, 3.0]),
            (TerminalId::new(1), vec![2.0])
        ]
    );
    assert_eq!(staged.tag_keys().count(), 0);
    assert_eq!(staged.new_terminals(), 2);
    // A disk index counts its numeric values itself.
    assert_eq!(index.apply_staged(&staged).records, 0);
    let terminal = index.routing().get(&[tag("red"), tag("M")]).unwrap();
    assert!(terminal.is_on_disk());
    assert!(terminal.numeric_ptr().is_none());
    assert!(!terminal.is_empty(), "only the disk index knows its values");
}

#[test]
fn tag_keys_join_the_path_and_value_with_nul_once_per_pair() {
    let mut index = materials_on_disk();
    let red = [tag("red")];
    let doc = [
        material(&red, "silk"),
        material(&red, "silk"),
        material(&red, "wool"),
    ];
    let staged = index.stage_document(1, &doc).unwrap();

    let keys: Vec<Vec<u8>> = staged.tag_keys().collect();
    assert_eq!(keys, [b"red\0silk".to_vec(), b"red\0wool".to_vec()]);
    let terminal = index.routing().get(&[tag("red")]).unwrap();
    assert_eq!(terminal.disk_key_prefix(), Some(&b"red\0"[..]));
    // Nothing is counted before the batch commits.
    assert_eq!(terminal.disk_tags().unwrap().n_tags(), 0);

    assert_eq!(index.apply_staged(&staged).records, 2);
    let counts = index
        .routing()
        .get(&[tag("red")])
        .unwrap()
        .disk_tags()
        .unwrap();
    assert_eq!((counts.count(b"silk"), counts.count(b"wool")), (1, 1));
    assert_eq!(index.num_records(), 2);

    let staged = index.stage_document(2, &[material(&red, "silk")]).unwrap();
    index.apply_staged(&staged);
    let counts = index
        .routing()
        .get(&[tag("red")])
        .unwrap()
        .disk_tags()
        .unwrap();
    assert_eq!(counts.count(b"silk"), 2);
}

#[test]
fn a_rejected_document_changes_nothing() {
    let mut index = materials_on_disk();
    let nul = [&b"re\0d"[..]];
    let red = [tag("red")];
    let doc = [material(&red, "silk"), material(&nul, "silk")];
    assert_eq!(
        index.stage_document(1, &doc).unwrap_err(),
        IndexError::NulInRoutingValue { element: 1 }
    );
    assert_eq!(index.routing().num_terminals(), 0);
    assert_eq!(index.next_terminal_id(), TerminalId::new(0));

    let staged = index.stage_document(3, &[material(&red, "silk")]).unwrap();
    index.apply_staged(&staged);
    assert!(matches!(
        index.stage_document(3, &[material(&red, "silk")]),
        Err(IndexError::DocIdNotIncreasing { doc_id: 3, last: 3 })
    ));
}

#[test]
fn restored_tag_counts_count_as_records() {
    let mut index = materials_on_disk();
    index
        .restore_terminal(&[tag("red")], TerminalId::new(4))
        .unwrap();
    let mut counts = TagIndex::<OnDiskMode>::new(false);
    let silk = tag_index::Tag::new(b"silk").unwrap();
    counts.commit(&[silk]);
    counts.commit(&[silk]);

    index.restore_tag_counts(&[tag("red")], counts).unwrap();

    let terminal = index.routing().get(&[tag("red")]).unwrap();
    assert_eq!(terminal.disk_tags().unwrap().count(b"silk"), 2);
    assert_eq!(index.num_records(), 2);
    assert_eq!(
        index.restore_tag_counts(&[tag("red")], TagIndex::new(false)),
        Err(RestoreError::CountsAlreadyRestored)
    );
    assert_eq!(
        index.restore_tag_counts(&[tag("blue")], TagIndex::new(false)),
        Err(RestoreError::NoSuchTerminal)
    );
}

#[test]
fn counts_restore_only_into_a_disk_tag_terminal() {
    let mut index = priced_on_disk();
    index
        .restore_terminal(&[tag("red"), tag("M")], TerminalId::new(0))
        .unwrap();
    assert_eq!(
        index.restore_tag_counts(&[tag("red"), tag("M")], TagIndex::new(false)),
        Err(RestoreError::NotADiskTagTerminal)
    );
}

#[test]
#[should_panic(expected = "a disk index stages its documents")]
fn a_disk_index_does_not_write_documents_in_ram() {
    let mut index = priced_on_disk();
    let _ = index.index_document(1, &elements(&[item("red", "M", 1.0)]), crate::util::PARAMS);
}

/// Stages and applies `doc` as document `doc_id`, as a committed disk batch does.
fn commit(index: &mut CompoundFieldIndex, doc_id: u64, doc: &[Element<'_>]) {
    let staged = index.stage_document(doc_id, doc).unwrap();
    index.apply_staged(&staged);
}

#[test]
fn compaction_counts_tag_values_down_and_drops_an_emptied_terminal() {
    let mut index = materials_on_disk();
    let red = [tag("red")];
    let blue = [tag("blue")];
    commit(
        &mut index,
        1,
        &[material(&red, "silk"), material(&blue, "silk")],
    );
    commit(
        &mut index,
        2,
        &[material(&red, "silk"), material(&red, "wool")],
    );
    assert_eq!(index.num_records(), 4);
    let blue_alive = index.routing().get(&blue).unwrap().alive().clone();

    // One of red's two silk postings goes: the value stays.
    assert!(!index.decrement_disk_tag(b"red\0silk", 1));
    assert_eq!(
        index
            .routing()
            .get(&red)
            .unwrap()
            .disk_tags()
            .unwrap()
            .count(b"silk"),
        1
    );
    // Blue's only value goes, and blue with it.
    assert!(index.decrement_disk_tag(b"blue\0silk", 1));
    assert!(index.routing().get(&blue).is_none());
    assert!(
        !blue_alive.is_alive(),
        "blue's iterators must stop reading it"
    );
    // Red keeps wool after losing silk.
    assert!(index.decrement_disk_tag(b"red\0silk", 1));
    assert_eq!(
        index
            .routing()
            .get(&red)
            .unwrap()
            .disk_tags()
            .unwrap()
            .count(b"wool"),
        1
    );
    assert_eq!(index.num_records(), 1);
    assert_eq!(index.routing().num_terminals(), 1);
}

#[test]
#[should_panic(expected = "names no terminal")]
fn a_compacted_key_of_no_terminal_fails_a_debug_build() {
    let mut index = materials_on_disk();
    index.decrement_disk_tag(b"red\0silk", 1);
}

#[test]
#[should_panic(expected = "removes more postings than the value counts")]
fn compacting_more_postings_than_counted_fails_a_debug_build() {
    let mut index = materials_on_disk();
    let red = [tag("red")];
    commit(&mut index, 1, &[material(&red, "silk")]);
    index.decrement_disk_tag(b"red\0silk", 2);
}

#[test]
fn an_aborted_batch_leaves_no_new_tag_terminal_and_keeps_the_others() {
    let mut index = materials_on_disk();
    let red = [tag("red")];
    let blue = [tag("blue")];
    commit(&mut index, 1, &[material(&red, "silk")]);

    let staged = index
        .stage_document(2, &[material(&red, "wool"), material(&blue, "silk")])
        .unwrap();
    index.discard_staged(&staged);

    assert!(
        index.routing().get(&blue).is_none(),
        "blue was created for the aborted batch"
    );
    let counts = index.routing().get(&red).unwrap().disk_tags().unwrap();
    assert_eq!((counts.count(b"silk"), counts.count(b"wool")), (1, 0));
    // The aborted document's id may be staged again.
    commit(&mut index, 2, &[material(&blue, "silk")]);
    assert_eq!(index.num_records(), 2);
}

#[test]
fn an_aborted_batch_makes_its_numeric_terminals_drop_candidates() {
    let mut index = priced_on_disk();
    let items = [item("red", "M", 1.0)];
    let staged = index.stage_document(1, &elements(&items)).unwrap();
    index.discard_staged(&staged);
    assert_eq!(index.take_drained_numeric_terminals(), [TerminalId::new(0)]);
}

#[test]
fn restored_numeric_terminals_are_drop_candidates() {
    let mut index = priced_on_disk();
    for (id, color) in [(2, "red"), (5, "blue")] {
        index
            .restore_terminal(&[tag(color), tag("M")], TerminalId::new(id))
            .unwrap();
    }
    assert_eq!(
        index.take_drained_numeric_terminals(),
        [TerminalId::new(2), TerminalId::new(5)]
    );
}

#[test]
fn a_numeric_drop_removes_the_dropped_terminals_only() {
    let mut index = priced_on_disk();
    let items = [
        item("red", "M", 1.0),
        item("blue", "S", 2.0),
        item("green", "L", 3.0),
    ];
    commit(&mut index, 1, &elements(&items));
    for id in 0..3 {
        index.mark_numeric_terminal_drained(TerminalId::new(id));
    }
    let red_alive = index
        .routing()
        .get(&[tag("red"), tag("M")])
        .unwrap()
        .alive()
        .clone();

    let candidates = index.begin_numeric_drop();
    assert_eq!(candidates.len(), 3);
    // The disk index dropped red and blue, and kept green.
    let removed = index.finish_numeric_drop(&[TerminalId::new(0), TerminalId::new(1)]);

    assert_eq!(removed, 2);
    assert!(index.routing().get(&[tag("red"), tag("M")]).is_none());
    assert!(index.routing().get(&[tag("blue"), tag("S")]).is_none());
    assert!(index.routing().get(&[tag("green"), tag("L")]).is_some());
    assert!(!red_alive.is_alive());
    // A path dropped before gets a new terminal, with an id never given out.
    let again = [item("red", "M", 4.0)];
    let staged = index.stage_document(2, &elements(&again)).unwrap();
    assert_eq!(staged.numeric(), [(TerminalId::new(3), vec![4.0])]);
}

#[test]
fn a_write_staged_during_a_numeric_drop_keeps_the_terminal() {
    let mut index = priced_on_disk();
    let items = [item("red", "M", 1.0)];
    commit(&mut index, 1, &elements(&items));
    index.mark_numeric_terminal_drained(TerminalId::new(0));

    let candidates = index.begin_numeric_drop();
    // A document writes to red after the disk index freed red's storage, re-creating it.
    let again = [item("red", "M", 2.0)];
    commit(&mut index, 2, &elements(&again));
    assert_eq!(index.finish_numeric_drop(&candidates), 0);

    let red = index.routing().get(&[tag("red"), tag("M")]).unwrap();
    assert_eq!(red.id(), TerminalId::new(0));
    assert!(red.alive().is_alive());
}

#[test]
fn a_numeric_drop_ignores_ids_it_did_not_start_with() {
    let mut index = priced_on_disk();
    let items = [item("red", "M", 1.0)];
    commit(&mut index, 1, &elements(&items));
    assert!(index.begin_numeric_drop().is_empty());
    assert_eq!(index.finish_numeric_drop(&[TerminalId::new(0)]), 0);
    assert!(index.routing().get(&[tag("red"), tag("M")]).is_some());
}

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

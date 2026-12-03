/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Writing documents: the keys they make, and the documents the index rejects.

use crate::util::{Numeric, Tag, entries, key, tag};
use composite_index::{CompositeIndex, IndexError, Record, Value};
use inverted_index::codec::tuple::Slot;
use proptest::prelude::*;

/// `(metric, period) -> value`, the usual shape.
fn observations() -> CompositeIndex {
    CompositeIndex::new(&[Tag, Tag, Numeric], false).unwrap()
}

fn num(value: f64) -> Value<'static> {
    Value::Numeric(value)
}

#[test]
fn a_record_is_one_key_of_its_attributes_in_schema_order() {
    let mut index = observations();
    let delta = index
        .index_document(
            1,
            &[
                &[tag("headcount"), tag("2026-06"), num(340.0)],
                &[tag("revenue"), tag("fy2025"), num(3.1e9)],
                &[tag("headcount"), tag("2026-09"), num(410.0)],
            ],
        )
        .unwrap();
    assert_eq!(delta.records, 3);
    assert!(delta.size_delta > 0);
    // Ordinals follow first use, per attribute: headcount 1, revenue 2; 2026-06 1, fy2025 2,
    // 2026-09 3.
    assert_eq!(
        entries(&index),
        vec![
            (1, key(&[Slot::Tag(1), Slot::Tag(1), Slot::Numeric(340.0)])),
            (1, key(&[Slot::Tag(1), Slot::Tag(3), Slot::Numeric(410.0)])),
            (1, key(&[Slot::Tag(2), Slot::Tag(2), Slot::Numeric(3.1e9)])),
        ]
    );
    assert_eq!(index.dictionary(0).unwrap().get(b"revenue"), Some(2));
    assert_eq!(index.dictionary(1).unwrap().get(b"2026-09"), Some(3));
    assert_eq!(index.num_records(), 3);
}

#[test]
fn documents_share_the_ordinals_of_their_values() {
    let mut index = observations();
    index
        .index_document(1, &[&[tag("a"), tag("x"), num(1.0)]])
        .unwrap();
    index
        .index_document(
            2,
            &[
                &[tag("b"), tag("x"), num(2.0)],
                &[tag("a"), tag("x"), num(3.0)],
            ],
        )
        .unwrap();
    assert_eq!(
        entries(&index),
        vec![
            (1, key(&[Slot::Tag(1), Slot::Tag(1), Slot::Numeric(1.0)])),
            (2, key(&[Slot::Tag(1), Slot::Tag(1), Slot::Numeric(3.0)])),
            (2, key(&[Slot::Tag(2), Slot::Tag(1), Slot::Numeric(2.0)])),
        ]
    );
    assert_eq!(index.dictionary(0).unwrap().len(), 2);
    assert_eq!(index.dictionary(1).unwrap().len(), 1);
}

#[test]
fn numbers_may_come_before_tags() {
    let mut index = CompositeIndex::new(&[Numeric, Tag, Numeric], false).unwrap();
    index
        .index_document(1, &[&[num(-5.0), tag("t"), num(7.5)]])
        .unwrap();
    assert_eq!(
        entries(&index),
        vec![(
            1,
            key(&[Slot::Numeric(-5.0), Slot::Tag(1), Slot::Numeric(7.5)])
        )]
    );
    assert!(index.dictionary(0).is_none());
}

#[test]
fn a_document_without_records_indexes_nothing() {
    let mut index = observations();
    let delta = index.index_document(1, &[]).unwrap();
    assert_eq!(delta, Default::default());
    assert_eq!(index.num_records(), 0);
}

#[test]
fn a_record_repeated_in_a_document_is_one_entry() {
    let mut index = observations();
    let record: Record<'_> = &[tag("a"), tag("b"), num(1.0)];
    let delta = index.index_document(1, &[record, record]).unwrap();
    assert_eq!(delta.records, 1);
    assert_eq!(entries(&index).len(), 1);
}

#[test]
fn negative_zero_is_stored_as_zero() {
    let mut index = CompositeIndex::new(&[Tag, Numeric], false).unwrap();
    index
        .index_document(1, &[&[tag("a"), num(-0.0)], &[tag("a"), num(0.0)]])
        .unwrap();
    assert_eq!(
        entries(&index),
        vec![(1, key(&[Slot::Tag(1), Slot::Numeric(0.0)]))]
    );
}

#[test]
fn a_document_older_than_the_last_is_skipped_without_using_ordinals() {
    let mut index = observations();
    index
        .index_document(5, &[&[tag("a"), tag("b"), num(1.0)]])
        .unwrap();
    let delta = index
        .index_document(3, &[&[tag("new"), tag("b"), num(1.0)]])
        .unwrap();
    assert_eq!(delta, Default::default());
    assert_eq!(index.num_records(), 1);
    assert_eq!(index.dictionary(0).unwrap().get(b"new"), None);
}

#[test]
fn an_empty_tag_is_a_value_like_any_other() {
    let mut index = CompositeIndex::new(&[Tag, Numeric], false).unwrap();
    index.index_document(1, &[&[tag(""), num(1.0)]]).unwrap();
    assert_eq!(index.dictionary(0).unwrap().get(b""), Some(1));
}

#[test]
fn stats_follow_the_records_and_their_tag_combinations() {
    let mut index = observations();
    let empty = index.stats();
    assert_eq!((empty.records, empty.distinct_prefixes), (0, 0));
    index
        .index_document(
            1,
            &[
                &[tag("a"), tag("x"), num(1.0)],
                &[tag("a"), tag("x"), num(2.0)],
                &[tag("a"), tag("y"), num(3.0)],
            ],
        )
        .unwrap();
    index
        .index_document(2, &[&[tag("a"), tag("x"), num(4.0)]])
        .unwrap();
    let stats = index.stats();
    assert_eq!(stats.records, 4);
    assert_eq!(stats.distinct_prefixes, 2);
    assert!(stats.memory > empty.memory);
}

#[test]
fn a_schema_without_tags_has_one_combination() {
    let mut index = CompositeIndex::new(&[Numeric, Numeric], false).unwrap();
    index
        .index_document(1, &[&[num(1.0), num(2.0)], &[num(3.0), num(4.0)]])
        .unwrap();
    assert_eq!(index.stats().distinct_prefixes, 1);
}

#[test]
fn rejected_documents_leave_the_index_unchanged() {
    let good: Record<'_> = &[tag("a"), tag("b"), num(1.0)];
    let short = [tag("a"), tag("b")];
    let long = [tag("a"), tag("b"), num(1.0), num(2.0)];
    let number_for_tag = [tag("a"), num(1.0), num(1.0)];
    let tag_for_number = [tag("a"), tag("b"), tag("c")];
    let not_a_number = [tag("a"), tag("b"), num(f64::NAN)];
    let cases: Vec<(&str, Vec<Record<'_>>, IndexError)> = vec![
        (
            "too few values",
            vec![good, &short],
            IndexError::WrongArity {
                record: 1,
                expected: 3,
                got: 2,
            },
        ),
        (
            "too many values",
            vec![&long],
            IndexError::WrongArity {
                record: 0,
                expected: 3,
                got: 4,
            },
        ),
        (
            "a number for a TAG",
            vec![good, &number_for_tag],
            IndexError::WrongKind {
                record: 1,
                attribute: 1,
            },
        ),
        (
            "a tag for a NUMERIC",
            vec![&tag_for_number],
            IndexError::WrongKind {
                record: 0,
                attribute: 2,
            },
        ),
        (
            "NaN",
            vec![good, &not_a_number],
            IndexError::NotANumber {
                record: 1,
                attribute: 2,
            },
        ),
    ];
    for (name, records, error) in cases {
        let mut index = observations();
        index.index_document(1, &[good]).unwrap();
        let before = entries(&index);
        let stats = index.stats();
        assert_eq!(index.index_document(2, &records), Err(error), "{name}");
        assert_eq!(entries(&index), before, "{name}");
        assert_eq!(index.stats(), stats, "{name}");
        // The values of the rejected document took no ordinal.
        assert_eq!(index.dictionary(0).unwrap().len(), 1, "{name}");
    }
}

#[test]
fn a_document_needing_more_ordinals_than_are_left_is_rejected_whole() {
    let mut index = CompositeIndex::with_max_ordinal(&[Tag, Numeric], false, 3).unwrap();
    index
        .index_document(1, &[&[tag("a"), num(1.0)], &[tag("b"), num(2.0)]])
        .unwrap();
    let before = entries(&index);
    // Two new values, one ordinal left: nothing of the document is indexed, not even the
    // record of the known value or of the new one that would fit.
    assert_eq!(
        index.index_document(
            2,
            &[
                &[tag("a"), num(3.0)],
                &[tag("c"), num(4.0)],
                &[tag("d"), num(5.0)]
            ]
        ),
        Err(IndexError::OrdinalsExhausted { attribute: 0 })
    );
    assert_eq!(entries(&index), before);
    assert_eq!(index.dictionary(0).unwrap().get(b"c"), None);
    // The same value twice is one new value, and fits.
    index
        .index_document(3, &[&[tag("c"), num(6.0)], &[tag("c"), num(7.0)]])
        .unwrap();
    assert_eq!(index.num_records(), 4);
    // Every ordinal used: known values still index, new ones do not.
    index.index_document(4, &[&[tag("a"), num(8.0)]]).unwrap();
    assert_eq!(
        index.index_document(5, &[&[tag("e"), num(9.0)]]),
        Err(IndexError::OrdinalsExhausted { attribute: 0 })
    );
    assert_eq!(index.num_records(), 5);
}

#[test]
fn a_bad_record_is_reported_before_exhausted_ordinals() {
    let mut index = CompositeIndex::with_max_ordinal(&[Tag, Numeric], false, 1).unwrap();
    assert_eq!(
        index.index_document(
            1,
            &[
                &[tag("a"), num(1.0)],
                &[tag("b"), num(2.0)],
                &[tag("c"), num(f64::NAN)]
            ]
        ),
        Err(IndexError::NotANumber {
            record: 2,
            attribute: 1
        })
    );
    assert_eq!(index.num_records(), 0);
    assert!(index.dictionary(0).unwrap().is_empty());
}

#[test]
fn new_values_take_ordinals_in_the_order_of_first_use() {
    let mut index = CompositeIndex::new(&[Tag, Tag], false).unwrap();
    index
        .index_document(
            1,
            &[
                &[tag("b"), tag("y")],
                &[tag("a"), tag("y")],
                &[tag("b"), tag("x")],
            ],
        )
        .unwrap();
    let first = index.dictionary(0).unwrap();
    assert_eq!((first.get(b"b"), first.get(b"a")), (Some(1), Some(2)));
    let second = index.dictionary(1).unwrap();
    assert_eq!((second.get(b"y"), second.get(b"x")), (Some(1), Some(2)));
}

#[test]
fn each_tag_attribute_runs_out_of_ordinals_on_its_own() {
    let mut index = CompositeIndex::with_max_ordinal(&[Tag, Tag], false, 1).unwrap();
    index.index_document(1, &[&[tag("a"), tag("x")]]).unwrap();
    assert_eq!(
        index.index_document(2, &[&[tag("a"), tag("y")]]),
        Err(IndexError::OrdinalsExhausted { attribute: 1 })
    );
    assert_eq!(
        index.index_document(2, &[&[tag("b"), tag("x")]]),
        Err(IndexError::OrdinalsExhausted { attribute: 0 })
    );
    index.index_document(2, &[&[tag("a"), tag("x")]]).unwrap();
}

/// A document of `(metric, value)` pairs over a few metrics.
fn document() -> impl Strategy<Value = Vec<(u8, i32)>> {
    prop::collection::vec((0u8..6, -50i32..50), 0..8)
}

proptest! {
    /// Whatever the documents, the tree holds exactly the distinct `(document, metric,
    /// value)` triples, under the ordinals of the metrics' first use.
    #[test]
    fn the_tree_holds_each_distinct_record_once(documents in prop::collection::vec(document(), 0..12)) {
        let mut index = CompositeIndex::new(&[Tag, Numeric], false).unwrap();
        let mut expected = std::collections::BTreeSet::new();
        let mut ordinals = std::collections::HashMap::new();
        for (i, document) in documents.iter().enumerate() {
            let doc_id = i as u64 + 1;
            let names: Vec<String> = document.iter().map(|(m, _)| format!("m{m}")).collect();
            let records: Vec<[Value<'_>; 2]> = document
                .iter()
                .zip(&names)
                .map(|((_, v), name)| [tag(name), num(f64::from(*v))])
                .collect();
            let records: Vec<Record<'_>> = records.iter().map(|r| r.as_slice()).collect();
            index.index_document(doc_id, &records).unwrap();
            for (metric, value) in document {
                let next = ordinals.len() as u32 + 1;
                let ordinal = *ordinals.entry(*metric).or_insert(next);
                expected.insert((
                    doc_id,
                    key(&[Slot::Tag(ordinal), Slot::Numeric(f64::from(*value))]),
                ));
            }
        }
        prop_assert_eq!(entries(&index), expected.into_iter().collect::<Vec<_>>());
    }
}

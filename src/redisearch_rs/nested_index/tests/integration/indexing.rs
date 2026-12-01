/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use crate::util::{collect, elements, item, materials, priced, read, tag, tag_value};
use nested_index::query::{Branch, TerminalFilter};
use nested_index::{CollectError, Element, IndexError, NestedIndex, TerminalValue};
use nested_index::{Constraint, TagSet};
use std::collections::BTreeSet;
use std::ops::Bound::{Included, Unbounded};

#[test]
fn collection_releases_paths_and_records_of_retired_documents() {
    let mut index = priced(Some(1));
    for doc in [1, 2] {
        let delta = index
            .index_document(
                doc,
                &elements(&[
                    item("red", "S", 20.),
                    item("red", "S", 20.),
                    item("red", "S", 21.),
                ]),
            )
            .unwrap();
        // The repeated element is one record.
        assert_eq!(delta.records, 2);
        assert!(delta.size_delta > 0);
    }
    assert_eq!(index.num_paths(), 1);
    // Retiring a document changes nothing until a collection.
    collect(&mut index, |doc| doc != 1);
    assert_eq!(index.num_paths(), 1);
    assert_eq!(index.num_records(), 2);
    collect(&mut index, |_| false);
    assert_eq!(index.num_paths(), 0);
    assert_eq!(index.num_records(), 0);
    index
        .index_document(3, &elements(&[item("red", "M", 25.)]))
        .unwrap();
    assert_eq!(index.num_paths(), 1);
}

#[test]
fn a_condition_on_a_later_level_alone_is_rejected() {
    let mut index = priced(None);
    index
        .index_document(
            1,
            &elements(&[item("red", "S", 50.), item("blue", "M", 1.)]),
        )
        .unwrap();
    let branch = |color, size| Branch {
        routing: vec![color, size],
        terminal: TerminalFilter::Numeric {
            start: Included(40.),
            end: Unbounded,
        },
    };
    // Any color, size M: the key orders color first, so this would read the whole field.
    let err = index
        .plan_leaves(
            &[branch(
                Constraint::Any,
                Constraint::TagIn(TagSet::new([b"M".as_slice()])),
            )],
            5,
            &mut timeout::NoTimeoutChecker,
        )
        .unwrap_err();
    assert_eq!(err, CollectError::LaterLevelOnly { level: 1, free: 0 });
    // Whatever the data holds: a size nothing was indexed under is rejected too.
    let err = index
        .plan_leaves(
            &[branch(
                Constraint::Any,
                Constraint::TagIn(TagSet::new([b"XXL".as_slice()])),
            )],
            5,
            &mut timeout::NoTimeoutChecker,
        )
        .unwrap_err();
    assert_eq!(err, CollectError::LaterLevelOnly { level: 1, free: 0 });
    // A leading condition makes the later one a key range.
    let docs: BTreeSet<_> = read(
        &index,
        &[branch(
            Constraint::TagIn(TagSet::new([b"red".as_slice()])),
            Constraint::TagIn(TagSet::new([b"S".as_slice()])),
        )],
    )
    .into_keys()
    .collect();
    assert_eq!(docs, BTreeSet::from([1]));
}

#[test]
fn rejected_documents_leave_the_index_unchanged() {
    let red_m = [tag("red"), tag("M")];
    let red = [tag("red")];
    let nan = TerminalValue::Numeric(f64::NAN);
    let one = TerminalValue::Numeric(1.0);
    let cases: Vec<(&str, NestedIndex, Vec<Element<'_>>, IndexError)> = vec![
        (
            "a tag value for a numeric terminal",
            priced(None),
            vec![
                Element {
                    path: &red_m,
                    value: one,
                },
                Element {
                    path: &red_m,
                    value: tag_value("x"),
                },
            ],
            IndexError::ValueMismatch { element: 1 },
        ),
        (
            "a numeric value for a tag terminal",
            materials(),
            vec![
                Element {
                    path: &red,
                    value: tag_value("steel"),
                },
                Element {
                    path: &red,
                    value: one,
                },
            ],
            IndexError::ValueMismatch { element: 1 },
        ),
        (
            "a NaN alone",
            priced(None),
            vec![Element {
                path: &red_m,
                value: nan,
            }],
            IndexError::NotANumber { element: 0 },
        ),
        (
            "a NaN before a valid value",
            priced(None),
            vec![
                Element {
                    path: &red_m,
                    value: nan,
                },
                Element {
                    path: &red_m,
                    value: one,
                },
            ],
            IndexError::NotANumber { element: 0 },
        ),
        (
            "a NaN after a valid value",
            priced(None),
            vec![
                Element {
                    path: &red_m,
                    value: one,
                },
                Element {
                    path: &red_m,
                    value: nan,
                },
            ],
            IndexError::NotANumber { element: 1 },
        ),
    ];
    for (name, mut index, doc, expected) in cases {
        assert_eq!(
            index.index_document(1, &doc).err(),
            Some(expected),
            "{name}"
        );
        assert!(index.num_paths() == 0, "{name}");
        assert_eq!(index.num_records(), 0, "{name}");
    }
}

#[test]
fn a_rejected_documents_id_stays_free() {
    let mut index = priced(None);
    let rejected = [item("red", "M", f64::NAN)];
    assert!(index.index_document(1, &elements(&rejected)).is_err());
    assert!(
        index
            .index_document(1, &elements(&[item("red", "M", 20.0)]))
            .is_ok()
    );
}

#[test]
fn a_document_breaking_a_cardinality_limit_is_not_indexed_at_all() {
    // One size per color; the document brings two for red.
    let mut index = priced(Some(1));
    let doc = [item("red", "M", 20.0), item("red", "L", 30.0)];
    assert_eq!(
        index.index_document(1, &elements(&doc)).err(),
        Some(IndexError::CardinalityExceeded { level: 1, max: 1 })
    );
    assert!(index.num_paths() == 0);
}

#[test]
fn a_cardinality_limit_counts_values_from_earlier_documents() {
    let mut index = priced(Some(1));
    index
        .index_document(1, &elements(&[item("red", "M", 20.0)]))
        .unwrap();
    assert_eq!(
        index
            .index_document(2, &elements(&[item("red", "L", 30.0)]))
            .err(),
        Some(IndexError::CardinalityExceeded { level: 1, max: 1 })
    );
    assert_eq!(index.num_paths(), 1);
}

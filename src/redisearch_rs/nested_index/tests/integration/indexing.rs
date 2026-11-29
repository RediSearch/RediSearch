/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use crate::util::{elements, item, materials, priced, tag, tag_value};
use nested_index::query::{Branch, TerminalFilter};
use nested_index::{Constraint, TagSet};
use nested_index::{Element, IndexError, NestedIndex, TerminalValue};
use std::collections::BTreeSet;
use std::ops::Bound::{Included, Unbounded};
use timeout::NoTimeoutChecker;

#[test]
fn document_removal_releases_paths_and_reverses_deltas() {
    let mut index = priced(Some(1));
    let mut bytes = 0;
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
        assert_eq!(delta.records, 2);
        bytes += delta.size_delta;
    }
    assert_eq!(index.num_paths(), 1);
    let d1 = index.remove_document(1);
    assert_eq!(index.num_paths(), 1);
    let d2 = index.remove_document(2);
    assert_eq!(d1.size_delta + d2.size_delta, -bytes);
    assert_eq!(index.num_paths(), 0);
    assert_eq!(index.num_records(), 0);
    assert_eq!(index.remove_document(2).records, 0);
    index
        .index_document(3, &elements(&[item("red", "M", 25.)]))
        .unwrap();
}

#[test]
fn skipped_level_still_correlates_range_with_matching_tag() {
    let mut index = priced(None);
    index
        .index_document(
            1,
            &elements(&[item("red", "S", 50.), item("blue", "M", 1.)]),
        )
        .unwrap();
    index
        .index_document(2, &elements(&[item("red", "M", 50.)]))
        .unwrap();
    let branch = Branch {
        routing: vec![
            Constraint::Any,
            Constraint::TagIn(TagSet::new([b"M".as_slice()])),
        ],
        terminal: TerminalFilter::Numeric {
            start: Included(40.),
            end: Unbounded,
        },
    };
    let mut docs = BTreeSet::new();
    assert!(
        !index
            .collect_docs(&branch, &mut docs, 5, &mut NoTimeoutChecker)
            .unwrap()
    );
    assert_eq!(docs, BTreeSet::from([2]));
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

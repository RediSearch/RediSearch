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
use nested_index::{Collected, Constraint, TagSet};
use nested_index::{Element, IndexError, NestedIndex, TerminalValue};
use std::collections::BTreeSet;
use std::ops::Bound::{Excluded, Included, Unbounded};
use timeout::NoTimeoutChecker;

#[test]
fn garbage_collection_releases_paths_and_the_bytes_indexing_reported() {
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
        bytes += delta.size_delta as usize;
    }
    assert_eq!(index.num_paths(), 1);
    // Retired documents only count as gone to a scan.
    assert_eq!(index.num_records(), 4);

    let first = index.collect_garbage(&|doc: u64| doc != 1);
    assert_eq!((first.pairs, first.stale), (2, 0));
    assert_eq!(index.num_paths(), 1);
    assert_eq!(index.num_records(), 2);
    let second = index.collect_garbage(&|doc: u64| doc > 2);
    assert_eq!(second.pairs, 2, "document 1 was already collected");
    assert_eq!(first.bytes + second.bytes, bytes);
    assert_eq!(index.num_paths(), 0);
    assert_eq!(index.num_records(), 0);
    assert_eq!(
        index.collect_garbage(&|doc: u64| doc > 2),
        Collected::default()
    );
    index
        .index_document(3, &elements(&[item("red", "M", 25.)]))
        .unwrap();
}

#[test]
fn a_retired_path_counts_against_a_cardinality_limit_until_it_is_collected() {
    let mut index = priced(Some(1));
    index
        .index_document(1, &elements(&[item("red", "M", 20.0)]))
        .unwrap();
    let large = [item("red", "L", 30.0)];
    let blocked = elements(&large);
    // Document 1 is retired, but its path is still in the index.
    assert_eq!(
        index.index_document(2, &blocked).err(),
        Some(IndexError::CardinalityExceeded { level: 1, max: 1 })
    );
    index.collect_garbage(&|doc: u64| doc != 1);
    assert!(index.index_document(2, &blocked).is_ok());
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

/// Counts every deadline check, and times out after `limit` of them.
struct CountingChecker {
    checks: usize,
    limit: usize,
}

impl timeout::TimeoutChecker for CountingChecker {
    fn check_timeout(&mut self) -> timeout::TimeoutCheckResult {
        self.checks += 1;
        if self.checks > self.limit {
            timeout::TimeoutCheckResult::TimedOut
        } else {
            timeout::TimeoutCheckResult::Ok
        }
    }

    fn reset_counter(&mut self) {}
}

fn price_branch<'a>(color: Constraint<'a>, start: f64) -> Branch<'a> {
    Branch {
        routing: vec![color, Constraint::Any],
        terminal: TerminalFilter::Numeric {
            start: Included(start),
            end: Unbounded,
        },
    }
}

#[test]
fn the_deadline_is_checked_once_per_key_not_per_posting() {
    let mut index = priced(None);
    for doc in 1..=5000 {
        let color = if doc % 2 == 0 { "red" } else { "blue" };
        index
            .index_document(doc, &elements(&[item(color, "S", doc as f64)]))
            .unwrap();
    }
    let red = Constraint::TagIn(TagSet::new([b"red".as_slice()]));
    let mut checker = CountingChecker {
        checks: 0,
        limit: usize::MAX,
    };
    let (mut stream, truncated) = index
        .open(&[price_branch(red.clone(), 100.)], 10, &mut checker)
        .unwrap();
    assert!(!truncated);
    assert_eq!(checker.checks, 1, "one key, however many postings it has");
    let docs: Vec<_> = std::iter::from_fn(|| stream.next()).collect();
    assert_eq!(
        docs,
        (100..=5000).filter(|d| d % 2 == 0).collect::<Vec<_>>()
    );

    // An open color level visits both keys, and a deadline already past stops the walk.
    let mut checker = CountingChecker {
        checks: 0,
        limit: usize::MAX,
    };
    index
        .open(&[price_branch(Constraint::Any, 0.)], 10, &mut checker)
        .unwrap();
    assert_eq!(checker.checks, 2);
    let mut expired = CountingChecker {
        checks: 0,
        limit: 0,
    };
    assert_eq!(
        index
            .open(&[price_branch(Constraint::Any, 0.)], 10, &mut expired)
            .err(),
        Some(nested_index::CollectError::TimedOut)
    );
}

#[test]
fn several_branches_merge_into_one_stream_with_matching_values() {
    let mut index = priced(None);
    for doc in 1..=3000u64 {
        index
            .index_document(
                doc,
                &elements(&[
                    item("red", "S", (doc % 50) as f64),
                    item("blue", "M", 1000. + (doc % 7) as f64),
                ]),
            )
            .unwrap();
    }
    let red = Branch {
        routing: vec![
            Constraint::TagIn(TagSet::new([b"red".as_slice()])),
            Constraint::Any,
        ],
        terminal: TerminalFilter::Numeric {
            start: Included(10.),
            end: Excluded(20.),
        },
    };
    let blue = Branch {
        routing: vec![
            Constraint::TagIn(TagSet::new([b"blue".as_slice()])),
            Constraint::TagIn(TagSet::new([b"M".as_slice()])),
        ],
        terminal: TerminalFilter::Numeric {
            start: Included(1006.),
            end: Unbounded,
        },
    };
    let (mut stream, _) = index.open(&[red, blue], 10, &mut NoTimeoutChecker).unwrap();
    let mut seen = 0;
    while let Some(doc) = stream.next() {
        let red_hit = (10..20).contains(&(doc % 50));
        let blue_hit = doc % 7 == 6;
        assert!(red_hit || blue_hit, "{doc}");
        let value = stream.value().unwrap();
        assert!(
            (red_hit && value == (doc % 50) as f64) || (blue_hit && value == 1006.),
            "{doc} {value}"
        );
        seen += 1;
    }
    let expected = (1..=3000u64)
        .filter(|d| (10..20).contains(&(d % 50)) || d % 7 == 6)
        .count();
    assert_eq!(seen, expected);
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Planning a condition: the records its leaves and filters keep are the ones a brute-force
//! scan of the same records keeps.

use crate::util::{Numeric, Tag, tag};
use composite_index::{CompositeIndex, NumberRange, PlanError, Value};
use index_result::RSIndexResult;
use inverted_index::IndexReader as _;
use inverted_index::codec::tuple::Tuple;
use rqe_core::DocId;

const METRICS: [&str; 3] = ["headcount", "revenue", "cost"];
const PERIODS: [&str; 4] = ["2026-06", "2026-09", "fy2025", "fy2026"];

/// The record of document `d`: the metric and period it cycles through, and the number `d`
/// mod 50, signed on every third document.
fn record(d: u64) -> (&'static str, &'static str, f64) {
    let value = (d % 50) as f64;
    (
        METRICS[(d % 3) as usize],
        PERIODS[(d / 3 % 4) as usize],
        if d % 3 == 0 { -value } else { value },
    )
}

/// An index of documents `1..=n`, large enough to be split into several leaves.
fn index(n: u64) -> CompositeIndex {
    let mut index = CompositeIndex::new(&[Tag, Tag, Numeric], false).unwrap();
    for d in 1..=n {
        let (metric, period, value) = record(d);
        index
            .index_document(d, &[&[tag(metric), tag(period), Value::Numeric(value)]])
            .unwrap();
    }
    index
}

fn range(min: f64, min_inclusive: bool, max: f64, max_inclusive: bool) -> NumberRange {
    NumberRange {
        min,
        min_inclusive,
        max,
        max_inclusive,
    }
}

/// The documents the plan's leaves return once their filters are applied.
fn read(index: &CompositeIndex, tags: &[&str], range: NumberRange) -> Vec<DocId> {
    let tags: Vec<&[u8]> = tags.iter().map(|t| t.as_bytes()).collect();
    let mut docs = Vec::new();
    for (node, filter) in index.plan_range(&tags, range).unwrap() {
        let mut reader = index.tree().node(node).range().unwrap().key_reader();
        let mut result = RSIndexResult::build_numeric(0.0).build();
        while reader.next_record(&mut result).unwrap() {
            if filter
                .as_ref()
                .is_none_or(|f| f.contains(Tuple::key_of(&result)))
            {
                docs.push(result.doc_id);
            }
        }
    }
    docs.sort_unstable();
    docs
}

fn brute_force(n: u64, tags: &[&str], range: NumberRange) -> Vec<DocId> {
    (1..=n)
        .filter(|&d| {
            let (metric, period, v) = record(d);
            [metric, period] == tags
                && (v > range.min || (range.min_inclusive && v == range.min))
                && (v < range.max || (range.max_inclusive && v == range.max))
        })
        .collect()
}

#[test]
fn the_plan_keeps_what_a_scan_keeps() {
    const N: u64 = 6_000;
    let index = index(N);
    assert!(index.tree().num_leaves() > 1, "the tree must be split");
    let ranges = [
        range(f64::NEG_INFINITY, true, f64::INFINITY, true),
        range(10.0, true, 20.0, true),
        range(10.0, false, 20.0, true),
        range(10.0, true, 20.0, false),
        range(10.0, false, 20.0, false),
        range(-30.0, true, -1.0, true),
        range(0.0, true, 0.0, true),
        range(-0.0, true, -0.0, true),
        range(f64::NEG_INFINITY, false, 5.0, true),
        range(5.0, true, f64::INFINITY, false),
        range(49.0, true, f64::INFINITY, true),
    ];
    for metric in METRICS {
        for period in PERIODS {
            for r in ranges {
                assert_eq!(
                    read(&index, &[metric, period], r),
                    brute_force(N, &[metric, period], r),
                    "{metric} {period} {r:?}"
                );
            }
        }
    }
}

#[test]
fn a_range_no_number_is_in_is_empty() {
    let index = index(100);
    let plan = |r| index.plan_range(&[b"headcount", b"2026-06"], r).unwrap();
    assert!(plan(range(5.0, true, 4.0, true)).is_empty());
    assert!(plan(range(5.0, false, 5.0, true)).is_empty());
    assert!(plan(range(f64::INFINITY, false, f64::INFINITY, true)).is_empty());
    assert!(plan(range(f64::NEG_INFINITY, true, f64::NEG_INFINITY, false)).is_empty());
    assert!(plan(range(f64::NAN, true, 4.0, true)).is_empty());
}

#[test]
fn a_value_not_in_the_dictionary_is_an_empty_plan_not_an_error() {
    let index = index(100);
    let all = range(f64::NEG_INFINITY, true, f64::INFINITY, true);
    assert_eq!(
        index.plan_range(&[b"nope", b"2026-06"], all),
        Ok(Vec::new())
    );
    assert_eq!(
        index.plan_range(&[b"headcount", b"nope"], all),
        Ok(Vec::new())
    );
}

#[test]
fn the_count_of_values_must_match_the_tag_attributes() {
    let index = index(10);
    let all = range(f64::NEG_INFINITY, true, f64::INFINITY, true);
    let err = |tags: &[&[u8]]| index.plan_range(tags, all).unwrap_err();
    assert_eq!(
        err(&[b"headcount"]),
        PlanError::TagCount {
            expected: 2,
            got: 1
        }
    );
    assert_eq!(
        err(&[b"a", b"b", b"c"]),
        PlanError::TagCount {
            expected: 2,
            got: 3
        }
    );
    assert_eq!(
        err(&[]),
        PlanError::TagCount {
            expected: 2,
            got: 0
        }
    );
}

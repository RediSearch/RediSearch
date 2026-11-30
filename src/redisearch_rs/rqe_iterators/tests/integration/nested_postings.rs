/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::ops::Bound::{Included, Unbounded};

use ordered_tuple_index::{Kind, NumericRange, Stream, StreamBuilder, TupleIndex, Value};
use rqe_iterators::nested_postings::{NestedPostings, Projection};
use rqe_iterators::{
    Intersection, IteratorType, RQEIterator, SkipToOutcome, TypeErasedRQEIterator,
    id_list::IdListSorted,
};
use rqe_iterators_test_utils::{
    ContractChecker, ResumeOutcomeExt, assert_current_contract,
    assert_current_contract_via_skip_to, revalidate_via_resume,
};

/// Enough documents for several leaves under the `m` prefix. Document `d` has the values
/// `d % 100` and `100 + d % 100`.
const DOCS: u64 = 6000;

fn index() -> TupleIndex {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    for doc in 1..=DOCS {
        for value in [doc % 100, 100 + doc % 100] {
            idx.insert(doc, &[Value::Tag(b"m"), Value::Numeric(value as f64)])
                .unwrap();
        }
    }
    idx
}

fn stream(idx: &TupleIndex, lo: f64, hi: f64) -> Stream {
    let mut builder = StreamBuilder::new();
    for group in idx
        .groups(&[Value::Tag(b"m")], Unbounded, Unbounded)
        .unwrap()
    {
        group.add_to(
            &mut builder,
            NumericRange::new(Included(lo), Included(hi)).unwrap(),
        );
    }
    builder.build()
}

fn matching(lo: u64, hi: u64) -> Vec<u64> {
    (1..=DOCS)
        .filter(|d| {
            [d % 100, 100 + d % 100]
                .iter()
                .any(|v| (lo..=hi).contains(v))
        })
        .collect()
}

#[test]
fn upholds_the_current_contract() {
    let idx = index();
    let mut it = ContractChecker::new(NestedPostings::new(
        stream(&idx, 40., 160.),
        1.,
        Projection::None,
    ));
    assert_eq!(assert_current_contract(&mut it), matching(40, 160));
    assert_current_contract_via_skip_to(&mut it, DOCS + 1);
    assert_eq!(it.type_(), IteratorType::NestedPostings);
}

#[test]
fn skips_across_leaves_and_reports_found_or_not() {
    let idx = index();
    // Only values 10..=12 and 110..=112 match, in boundary leaves.
    let expected = matching(10, 12);
    let mut it = ContractChecker::new(NestedPostings::new(
        stream(&idx, 10., 12.),
        1.,
        Projection::None,
    ));
    let mut last = 0;
    for target in (7..DOCS).step_by(97) {
        if target <= last {
            continue;
        }
        let next = expected.iter().copied().find(|&d| d >= target);
        match (it.skip_to(target).unwrap(), next) {
            (Some(SkipToOutcome::Found(r)), Some(d)) => {
                assert_eq!((r.doc_id, d), (target, target));
            }
            (Some(SkipToOutcome::NotFound(r)), Some(d)) => {
                assert!(d > target);
                assert_eq!(r.doc_id, d);
            }
            (None, None) => break,
            (got, want) => panic!("{target}: {:?} vs {want:?}", got.is_some()),
        }
        last = it.last_doc_id();
    }
}

#[test]
fn projects_one_matching_value_per_document() {
    let idx = index();
    let mut it = NestedPostings::new(stream(&idx, 50., 149.), 1., Projection::Value);
    let mut count = 0;
    while let Some(result) = it.read().unwrap() {
        let doc = result.doc_id;
        let metrics = result.metrics_ref();
        let value = metrics.get(0).expect("one projected value").value;
        assert!((50.0..=149.0).contains(&value), "{doc} {value}");
        assert_eq!(
            value as u64 % 100,
            doc % 100,
            "the value is one of the document's"
        );
        count += 1;
    }
    assert_eq!(count, matching(50, 149).len());
}

#[test]
fn a_selective_sibling_drives_the_group_through_an_intersection() {
    let idx = index();
    let selective: Vec<u64> = (1..=DOCS).step_by(250).collect();
    let children: Vec<Box<dyn RQEIterator<'_>>> = vec![
        Box::new(NestedPostings::new(
            stream(&idx, 0., 5.),
            1.,
            Projection::None,
        )),
        Box::new(IdListSorted::new(selective.clone())),
    ];
    let mut it = ContractChecker::new(Intersection::new(children, 1., false));
    let mut got = Vec::new();
    while let Some(r) = it.read().unwrap() {
        got.push(r.doc_id);
    }
    let group = matching(0, 5);
    let expected: Vec<u64> = selective
        .into_iter()
        .filter(|d| group.contains(d))
        .collect();
    assert_eq!(got, expected);
}

#[test]
fn a_resumed_iterator_keeps_its_snapshot_after_the_index_changes() {
    let mock_ctx = rqe_iterators_test_utils::MockContext::new(0, 0);
    let mut idx = index();
    let mut it = NestedPostings::new(stream(&idx, 0., 199.), 1., Projection::Value);
    for doc in 1..=10 {
        assert_eq!(it.read().unwrap().map(|r| r.doc_id), Some(doc));
    }
    let it = Box::new(it);
    // As a cursor does between reads: suspend under the lock, release it, let collection drop
    // retired documents and writers add documents, then resume under a new lock.
    let suspended = <NestedPostings<'_> as rqe_iterators::RQEIteratorBoxed<'_>>::suspend(it);
    idx.collect_garbage(&|doc: u64| doc > DOCS || doc % 2 == 0);
    for doc in DOCS + 1..=2 * DOCS {
        idx.insert(doc, &[Value::Tag(b"m"), Value::Numeric(1.)])
            .unwrap();
    }
    drop(idx);
    let mut it = TypeErasedRQEIterator::new(suspended_resume(suspended, &mock_ctx));
    assert_eq!(it.last_doc_id(), 10);
    let mut next = 11;
    while let Some(r) = it.read().unwrap() {
        assert_eq!(r.doc_id, next);
        let value = r.metrics_ref().get(0).unwrap().value;
        assert_eq!(value as u64 % 100, next % 100);
        next += 1;
    }
    assert_eq!(
        next,
        DOCS + 1,
        "the snapshot excludes documents added later"
    );
    let it = revalidate_via_resume(it, &mock_ctx.spec_read())
        .expect("resume should not fail")
        .expect_ok();
    assert!(it.at_eof(), "exhaustion survives a resume");
}

fn suspended_resume<'a>(
    suspended: Box<rqe_iterators::nested_postings::SuspendedNestedPostings<'a>>,
    mock_ctx: &'a rqe_iterators_test_utils::MockContext,
) -> Box<NestedPostings<'a>> {
    use rqe_iterators::{RQESuspendedIterator, ResumeOutcome};
    match suspended.resume(&mock_ctx.spec_read()).unwrap() {
        ResumeOutcome::Ok(it) => it,
        _ => panic!("a snapshot resumes in place"),
    }
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The same resolved expression can read columns or per-document slots.
#![cfg(not(miri))] // Mock child arrays use the C allocator.

use std::cell::Cell;

use dense_numeric::DenseStore;
use inverted_index::NumericFilter;
use query::mock::MockQueryNode;
use query_eval::{
    QueryNodeRef,
    numeric_predicate::{BoundNumericPredicate, NumericValues},
};
use query_types::QueryNodeType;
use rqe_iterators_test_utils::GlobalGuard;

/// A row-oriented provider whose slot numbers differ from schema ordinals.
struct Slots {
    /// An absent row is a deleted document. An absent field is a missing value.
    documents: [Option<[Option<f64>; 2]>; 3],
    /// Count lookups independently of the number of comparisons.
    rows: Cell<usize>,
    /// Count values fetched by the short-circuit evaluator.
    reads: Cell<usize>,
}

impl NumericValues for Slots {
    type Column = u8;

    fn column(&self, field: usize) -> Option<u8> {
        match field {
            7 => Some(1),
            3 => Some(0),
            _ => None,
        }
    }

    fn row(&self, id: u64) -> Option<impl Fn(u8) -> f64 + '_> {
        self.rows.set(self.rows.get() + 1);
        let doc = self
            .documents
            .get(usize::try_from(id).ok()?.checked_sub(1)?)?
            .as_ref()?;
        Some(move |key: u8| {
            self.reads.set(self.reads.get() + 1);
            doc[usize::from(key)].unwrap_or(f64::NAN)
        })
    }
}

fn slots() -> Slots {
    Slots {
        documents: [Some([None, Some(4.)]), Some([Some(4.), Some(4.)]), None],
        rows: Cell::default(),
        reads: Cell::default(),
    }
}

/// Build a resolved range with a filter that outlives its mock node.
fn range(filter: &mut NumericFilter) -> MockQueryNode {
    let mut node = MockQueryNode::new(QueryNodeType::Numeric);
    node.set_numeric_filter(filter);
    node
}

#[test]
fn negation_distinguishes_missing_values_from_deleted_documents_in_both_layouts() {
    let _guard: GlobalGuard = Default::default();
    let slots = slots();
    let mut dense = DenseStore::default();
    for field in [3, 7] {
        dense.register(field, 8);
    }
    for id in 1..=3 {
        dense.insert(id);
        assert!(dense.write(7, id, 4.));
    }
    assert!(dense.write(3, 2, 4.));
    dense.erase(3);

    let mut value = NumericFilter {
        field_index: 3,
        min: 4.,
        max: 4.,
        ..Default::default()
    };
    let leaf = range(&mut value);
    let mut not = MockQueryNode::new(QueryNodeType::Not);
    not.set_children(&[leaf.as_ptr()]);
    // SAFETY: (1, 2) The mocks and filter are initialized and live through binding.
    let node = unsafe { QueryNodeRef::new(not.as_non_null()) };
    let rows = BoundNumericPredicate::from_node(&node, |i| slots.column(i)).unwrap();
    let columns = BoundNumericPredicate::from_node(&node, |i| dense.column(i)).unwrap();
    for (id, expected) in [(1, true), (2, false), (3, false)] {
        assert_eq!(rows.matches(&slots, id), expected);
        assert_eq!(columns.matches(&dense, id), expected);
    }
    assert_eq!(slots.rows.get(), 3);
    assert_eq!(slots.reads.get(), 2);
}

#[test]
fn pair_reuses_one_row_and_short_circuits_after_binding_every_field() {
    let _guard: GlobalGuard = Default::default();
    let slots = slots();
    let mut a = NumericFilter {
        field_index: 7,
        min: 4.,
        max: 4.,
        ..Default::default()
    };
    let mut b = NumericFilter {
        field_index: 3,
        ..a
    };
    let left = range(&mut a);
    let right = range(&mut b);
    let mut union = MockQueryNode::new(QueryNodeType::Union);
    union.set_children(&[left.as_ptr(), right.as_ptr()]);
    // SAFETY: (1, 2) The initialized union and both numeric children outlive all reads.
    let node = unsafe { QueryNodeRef::new(union.as_non_null()) };
    let incomplete = BoundNumericPredicate::from_node(&node, |i| (i == 7).then_some(1u8));
    assert!(incomplete.is_none());
    let filter = BoundNumericPredicate::from_node(&node, |i| slots.column(i)).unwrap();
    assert!(filter.matches(&slots, 1));
    assert_eq!(slots.rows.get(), 1);
    assert_eq!(slots.reads.get(), 1);
}

#[test]
fn pair_on_one_field_binds_and_reads_once_even_when_both_ranges_are_needed() {
    let _guard: GlobalGuard = Default::default();
    let slots = slots();
    let mut a = NumericFilter {
        field_index: 7,
        min: 5.,
        max: 6.,
        ..Default::default()
    };
    let mut b = NumericFilter {
        min: 3.,
        max: 4.,
        ..a
    };
    let left = range(&mut a);
    let right = range(&mut b);
    let mut union = MockQueryNode::new(QueryNodeType::Union);
    union.set_children(&[left.as_ptr(), right.as_ptr()]);
    // SAFETY: (1, 2) The initialized union and its child buffers remain live.
    let node = unsafe { QueryNodeRef::new(union.as_non_null()) };
    let binds = Cell::new(0);
    let filter = BoundNumericPredicate::from_node(&node, |i| {
        binds.set(binds.get() + 1);
        slots.column(i)
    })
    .unwrap();
    assert!(filter.matches(&slots, 2));
    assert_eq!(
        (binds.get(), slots.rows.get(), slots.reads.get()),
        (1, 1, 1)
    );
}

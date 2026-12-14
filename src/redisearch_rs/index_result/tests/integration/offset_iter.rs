/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use index_result::{OffsetIterator, RSIndexResult, RSOffsetSlice, RSQueryTerm, YieldedValues};

fn term<'result>(id: i32, deltas: &'result [u8]) -> RSIndexResult<'result> {
    RSIndexResult::build_term()
        .borrowed_record(
            Some(RSQueryTerm::new("token", id, 0)),
            RSOffsetSlice::from_slice(deltas),
        )
        .build()
}

pub(super) fn union<'result>(
    children: &[&'result RSIndexResult<'result>],
) -> RSIndexResult<'result> {
    let mut result = RSIndexResult::build_union(children.len()).build();
    for child in children {
        result.push_borrowed(child, YieldedValues::new());
    }
    result
}

fn positions<'result>(result: &'result RSIndexResult<'result>) -> impl Iterator<Item = u32> {
    OffsetIterator::new(result).map(|next| next.position)
}

#[test]
fn decodes_cumulative_positions() {
    let mut data = varint::VectorWriter::new(8);
    let expected = [10, 1000, 1000, 1020, 10000, 10020];
    for offset in expected {
        data.write(offset).unwrap();
    }
    let result = term(1, data.bytes());
    assert!(positions(&result).eq(expected));
}

#[test]
fn single_child_yields_its_offsets() {
    let child = term(1, &[9, 4]);
    assert!(positions(&union(&[&child])).eq([9, 13]));
}

#[test]
fn merges_nested_children_in_position_and_child_order() {
    let a = term(1, &[5, 0, 3]);
    let b = term(2, &[2, 3, 6]);
    let c = term(3, &[5]);
    let inner = union(&[&a, &b]);
    let mut result = RSIndexResult::build_intersect(2).build();
    result.push_borrowed(&inner, YieldedValues::new());
    result.push_borrowed(&c, YieldedValues::new());
    let matching = |result| {
        RSIndexResult::as_term(result)
            .unwrap()
            .query_term()
            .unwrap()
    };
    let (a, b, c) = (matching(&a), matching(&b), matching(&c));
    let expected = [(2, b), (5, a), (5, a), (5, b), (5, c), (8, a), (11, b)];
    assert!(
        OffsetIterator::new(&result)
            .map(|next| (next.position, std::ptr::from_ref(next.term.unwrap())))
            .eq(expected.map(|(position, term)| (position, std::ptr::from_ref(term))))
    );
}

#[test]
fn skips_results_without_offsets() {
    let children = [
        &RSIndexResult::build_virt().build(),
        &RSIndexResult::build_numeric(1.0).build(),
        &RSIndexResult::build_metric(2.0).build(),
        &RSIndexResult::build_sparse_score(3.0).build(),
        &union(&[]),
        &term(1, &[]),
    ];
    assert!(positions(&union(&children)).next().is_none());
}

#[test]
fn hybrid_children_supply_offsets_but_do_not_constrain_proximity() {
    let mut hybrid = RSIndexResult::build_hybrid_metric().build();
    hybrid.push_boxed(Box::new(term(1, &[10])));
    assert!(positions(&hybrid).eq([10]));

    let first = term(2, &[1]);
    let nested = union(&[&hybrid, &first]);
    let last = term(3, &[11]);
    let mut result = RSIndexResult::build_intersect(2).build();
    result.push_borrowed(&nested, YieldedValues::new());
    result.push_borrowed(&last, YieldedValues::new());
    assert!(!result.is_within_range(Some(0), true));
}

#[test]
fn ordered_proximity_accepts_a_shared_position_from_a_union() {
    let children = [&term(1, &[3]), &term(2, &[7])];
    let first = union(&children);
    let last = term(3, &[7]);
    let mut result = RSIndexResult::build_intersect(2).build();
    result.push_borrowed(&first, YieldedValues::new());
    result.push_borrowed(&last, YieldedValues::new());
    assert!(result.is_within_range(Some(0), true));
}

#[test]
fn truncated_delta_ends_iteration() {
    let result = term(1, &[12, 0x80]);
    let mut iter = positions(&result);
    assert_eq!(iter.next(), Some(12));
    assert_eq!(iter.next(), None);
    assert_eq!(iter.next(), None);
}

pub(super) fn property_config() -> proptest::test_runner::Config {
    let mut config = proptest::test_runner::Config::default();
    // Miri cannot persist failing inputs because isolation forbids file access.
    if cfg!(miri) {
        config.cases = 4;
        config.failure_persistence = None;
    }
    config
}

proptest::proptest! {
    #![proptest_config(property_config())]

    #[test]
    fn merges_all_positions_from_sorted_streams(
        inputs in proptest::collection::vec(proptest::collection::vec(0u32..65_536, 0..16), 0..8),
    ) {
        let mut expected: Vec<_> = inputs.iter().flatten().copied().collect();
        expected.sort_unstable();
        let encoded: Vec<_> = inputs.into_iter().map(|mut positions| {
            let mut bytes = varint::VectorWriter::new(positions.len());
            positions.sort_unstable();
            for position in positions {
                bytes.write(position).unwrap();
            }
            bytes
        }).collect();
        let leaves: Vec<_> = encoded.iter().map(|bytes| term(0, bytes.bytes())).collect();
        let result = union(&leaves.iter().collect::<Vec<_>>());
        let actual: Vec<_> = positions(&result).collect();
        proptest::prop_assert_eq!(actual, expected);
    }
}

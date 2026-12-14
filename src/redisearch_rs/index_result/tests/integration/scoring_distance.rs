/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use index_result::{RSIndexResult, RSOffsetSlice, YieldedValues};
use varint::VectorWriter;

use super::offset_iter::{property_config, union};

fn term(positions: &[u32]) -> RSIndexResult<'static> {
    let mut offsets = VectorWriter::new(positions.len());
    for &pos in positions {
        offsets.write(pos).unwrap();
    }
    RSIndexResult::build_term()
        .owned_record(None, RSOffsetSlice::from_slice(offsets.bytes()).to_owned())
        .build()
}

pub(super) fn intersection<'result>(
    children: &[&'result RSIndexResult<'result>],
) -> RSIndexResult<'result> {
    let mut result = RSIndexResult::build_intersect(children.len()).build();
    for child in children {
        result.push_borrowed(child, YieldedValues::new());
    }
    result
}

#[test]
fn unit_distance_for_leaf_or_single_child() {
    let leaf = term(&[9]);
    assert_eq!(leaf.min_offset_delta(), 1);
    assert_eq!(intersection(&[]).min_offset_delta(), 1);
    assert_eq!(intersection(&[&leaf]).min_offset_delta(), 1);
}

#[test]
fn zero_distance_falls_back_to_child_count() {
    let same_position = term(&[9]);
    let empty = term(&[]);
    let virtual_hit = RSIndexResult::build_virt().build();
    let no_offsets = intersection(&[&empty, &virtual_hit, &empty]);
    let same_offsets = intersection(&[&same_position, &same_position, &virtual_hit]);
    assert_eq!(no_offsets.min_offset_delta(), 2);
    assert_eq!(same_offsets.min_offset_delta(), 2);
}

#[test]
fn nonpositional_children_between_terms_are_skipped() {
    let mut hybrid = RSIndexResult::build_hybrid_metric().build();
    hybrid.push_boxed(Box::new(term(&[6])));
    let children = [
        &term(&[2]),
        &RSIndexResult::build_numeric(42.0).build(),
        &term(&[]),
        &RSIndexResult::build_metric(1.0).build(),
        &RSIndexResult::build_sparse_score(1.0).build(),
        &hybrid,
        &term(&[11]),
    ];
    assert_eq!(intersection(&children).min_offset_delta(), 9);
}

#[test]
fn scoring_masks_and_empty_aggregate_streams() {
    let (early, late) = (term(&[2]), term(&[11]));
    let num = RSIndexResult::build_numeric(1.0).build();
    let metric = RSIndexResult::build_metric(1.0).build();
    let virt = RSIndexResult::build_virt().build();
    let virtual_only = intersection(&[&virt]);
    let numeric_and_metric = intersection(&[&num, &metric]);
    let numeric_only = intersection(&[&num]);
    let empty = RSIndexResult::build_union(0).build();
    let skipped = intersection(&[&early, &virtual_only, &numeric_and_metric, &late]);
    let mixed = intersection(&[&early, &numeric_only, &late]);
    let exhausted = intersection(&[&empty, &numeric_only, &numeric_only]);
    assert_eq!(skipped.min_offset_delta(), 9);
    assert_eq!(mixed.min_offset_delta(), 12);
    assert_eq!(exhausted.min_offset_delta(), 2);
}

#[test]
fn hybrid_root_compares_eligible_children() {
    let mut hybrid = RSIndexResult::build_hybrid_metric().build();
    hybrid.push_boxed(Box::new(term(&[2])));
    hybrid.push_boxed(Box::new(term(&[11])));
    assert_eq!(hybrid.min_offset_delta(), 9);
}

#[test]
fn nearest_position_can_come_from_either_stream() {
    let (early, late, middle) = (term(&[1]), term(&[15]), term(&[10]));
    let union = union(&[&early, &late]);
    assert_eq!(intersection(&[&union, &middle]).min_offset_delta(), 5);
    assert_eq!(intersection(&[&middle, &union]).min_offset_delta(), 5);
}

#[test]
fn distance_stops_at_the_first_adjacent_match() {
    let (left, right) = (term(&[1, 4]), term(&[2, 4]));
    let empty = term(&[]);
    assert_eq!(intersection(&[&left, &right, &empty]).min_offset_delta(), 1);
}

#[test]
fn large_gaps_do_not_overflow_scoring_distance() {
    let (early, late) = (term(&[1]), term(&[50_001]));
    assert_eq!(intersection(&[&early, &late]).min_offset_delta(), 50_000);
    let saturated =
        intersection(&[&early, &term(&[i32::MAX as u32 + 1]), &early]).min_offset_delta();
    assert_eq!(saturated, i32::MAX);
}

#[test]
fn maximum_position_is_not_end_of_stream() {
    let children = [&term(&[9, u32::MAX - 1]), &term(&[u32::MAX])];
    assert_eq!(intersection(&children).min_offset_delta(), 1);
}

proptest::proptest! {
    #![proptest_config(property_config())]

    #[test]
    fn consecutive_child_gaps_combine_quadratically(
        positions in proptest::collection::vec(proptest::collection::btree_set(0..32u32, 1..5), 2..7),
    ) {
        // Adjacent streams stay at least two positions apart so every pair has an exact minimum.
        let streams: Vec<Vec<_>> = positions.into_iter().enumerate()
            .map(|(i, stream)| stream.into_iter().map(|p| p * 4 + (i % 2) as u32 * 2).collect())
            .collect();
        let squared: u32 = streams.windows(2).map(|pair| {
            pair[0].iter().flat_map(|l| pair[1].iter().map(move |r| l.abs_diff(*r)))
                .min().unwrap().pow(2)
        }).sum();
        let terms: Vec<_> = streams.iter().map(|positions| term(positions)).collect();
        let result = intersection(&terms.iter().collect::<Vec<_>>());
        proptest::prop_assert_eq!(result.min_offset_delta(), f64::from(squared).sqrt() as i32);
    }
}

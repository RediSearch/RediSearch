/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use index_result::{RSIndexResult, RSOffsetSlice, RSQueryTerm};
use proptest::prelude::*;

use super::offset_iter::{property_config, union};
use super::scoring_distance::intersection;

fn leaf(term: Option<Box<RSQueryTerm>>) -> RSIndexResult<'static> {
    RSIndexResult::build_term()
        .borrowed_record(term, RSOffsetSlice::from_slice(&[]))
        .build()
}

fn collect<'result>(result: &'result RSIndexResult<'_>, capacity: usize) -> Vec<&'result [u8]> {
    result
        .matched_terms()
        .take(capacity)
        .map(|term| term.as_bytes().unwrap())
        .collect()
}

#[test]
fn only_terms_with_strings_are_collected_in_tree_order() {
    let first = leaf(Some(RSQueryTerm::new("first", 0, 0)));
    let second = leaf(Some(RSQueryTerm::new("second", 1, 0)));
    let missing = leaf(None);
    let stringless = leaf(Some(RSQueryTerm::new_null_str(2, 0)));
    let numeric = RSIndexResult::build_numeric(1.0).build();
    let nested = union(&[&first, &missing, &second]);
    let result = intersection(&[&stringless, &nested, &numeric, &first]);
    let expected = [b"first".as_slice(), b"second", b"first"];
    assert_eq!(collect(&result, 4), expected);
    assert!(collect(&result, 0).is_empty());
}

#[test]
fn hybrid_metrics_do_not_contribute_matched_terms() {
    let mut result = RSIndexResult::build_hybrid_metric().build();
    result.push_boxed(Box::new(leaf(Some(RSQueryTerm::new("term", 0, 0)))));
    assert!(collect(&result, 1).is_empty());
}

proptest! {
    #![proptest_config(property_config())]

    #[test]
    fn limit_keeps_the_matching_prefix(
        levels in proptest::collection::vec((any::<bool>(), 0..3usize), 2..10),
    ) {
        let strings = ["alpha", "beta"];
        let mut result = leaf(None);
        let mut expected = Vec::new();
        for (union, i) in levels {
            let builder = if union { RSIndexResult::build_union(0) } else { RSIndexResult::build_intersect(0) };
            let mut parent = builder.build().to_owned();
            let term = strings.get(i).map(|s| RSQueryTerm::new(s, 0, 0));
            expected.extend(strings.get(i).map(|s| s.as_bytes()));
            parent.push_boxed(Box::new(result));
            parent.push_boxed(Box::new(leaf(term)));
            result = parent;
        }
        for cap in 0..=expected.len() + 1 {
            prop_assert_eq!(collect(&result, cap), &expected[..cap.min(expected.len())]);
        }
    }
}

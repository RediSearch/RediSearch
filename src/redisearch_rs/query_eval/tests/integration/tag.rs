/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! QN_TAG → tag field matching.
//!
//! Each child -- a token, a prefix or wildcard pattern, or a phrase -- is
//! resolved against the tag index for the field it names, honouring case
//! sensitivity, the suffix trie, an expansion cap and the query deadline. The
//! per-child readers are then unioned, with weight and quick-exit threaded
//! through -- zeroed for a hybrid subquery.
//!
//! [`TagOptions`] holds every knob the tests vary; each field says what it
//! controls and why it is worth covering.
//!
//! Disabled under Miri: [`TestContext`] calls into the C library, which Miri
//! cannot execute.
#![cfg(not(miri))]

use std::collections::{BTreeMap, BTreeSet};

use field::FieldMaskOrIndex;
use query_term::YieldTarget;
use rqe_iterators_test_utils::{ResumeOutcomeExt, revalidate_via_resume};

include!("tag_fixture.rs");

// ---------------------------------------------------------------------------
// Index, children and union shape
// ---------------------------------------------------------------------------

/// `apple`, `apricot`, `banana`, `red apple` is the indexed order, so a bound
/// of `banana` sits between `apricot` and `banana` itself.
#[test]
fn eval_tag_lex_range_excludes_an_excluded_bound() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::LexRange {
            begin: Some((TAG_APRICOT, false)),
            end: None,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("banana and red apple are above apricot");
    // `banana` is docs 3 and 4, `red apple` doc 5.
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4, 5]);
}

#[test]
fn eval_tag_lex_range_includes_an_included_bound() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::LexRange {
            begin: Some((TAG_APRICOT, true)),
            end: None,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apricot and above are in range");
    assert_eq!(drain_doc_ids(&mut it), vec![2, 3, 4, 5]);
}

#[test]
fn eval_tag_lex_range_bounds_the_upper_side() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::LexRange {
            begin: None,
            end: Some((TAG_APRICOT, false)),
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple is below apricot");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
}

/// Both sides bounded is what two intersected clauses reduce to per child.
#[test]
fn eval_tag_lex_range_bounds_both_sides() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::LexRange {
            begin: Some((TAG_APPLE, false)),
            end: Some((TAG_BANANA, true)),
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apricot and banana are in range");
    assert_eq!(drain_doc_ids(&mut it), vec![2, 3, 4]);
}

/// An unbounded range covers every value, the empty one included.
#[test]
fn eval_tag_lex_range_unbounded_covers_every_value() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::LexRange {
            begin: None,
            end: None,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("every value is in range");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3, 4, 5]);
}

/// A bound is compared against the values as they were indexed, so on a
/// case-insensitive field it is folded the same way they were.
#[test]
fn eval_tag_lex_range_folds_the_bound_when_the_field_does() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::LexRange {
            begin: Some((b"APRICOT", true)),
            end: None,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("APRICOT folds to apricot");
    assert_eq!(drain_doc_ids(&mut it), vec![2, 3, 4, 5]);
}

/// With `CASESENSITIVE` the bound keeps its case, and ASCII uppercase sorts
/// below every lowercase value, so an upper bound of `APRICOT` excludes them
/// all. The range still builds a union, an empty one, as a prefix that matches
/// nothing does.
#[test]
fn eval_tag_lex_range_keeps_the_bound_case_when_the_field_does() {
    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::LexRange {
            begin: None,
            end: Some((b"APRICOT", true)),
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("an empty range is still a union");
    assert_eq!(
        drain_doc_ids(&mut it),
        Vec::<DocId>::new(),
        "an uppercase bound sorts below every indexed value"
    );
}

/// An escaped separator is part of the bound, as it is part of a tag token.
#[test]
fn eval_tag_lex_range_unescapes_the_bound() {
    let mut fixture = TagFixture::new(TagOptions {
        values: values(&[(b"red apple", &[1]), (b"zebra", &[2])]),
        children: vec![Child::LexRange {
            begin: Some((b"red\\ apple", true)),
            end: None,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the bound unescapes to `red apple`, which is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
}

/// The cap bounds how many readers one range opens, and the truncation is
/// reported rather than silently dropping values.
#[test]
fn eval_tag_lex_range_stops_at_the_expansion_cap() {
    let mut fixture = TagFixture::new(TagOptions {
        max_prefix_expansions: Some(2),
        children: vec![Child::LexRange {
            begin: None,
            end: None,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the first two values are admitted");
    // `apple` (docs 1, 2) and `apricot` (docs 2, 3) are the two lowest values.
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3]);
    drop(it);
    assert!(
        fixture.reached_max_prefix_expansions(),
        "a capped range must say so"
    );
}

#[test]
fn eval_tag_without_a_tag_index_yields_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::NoIndex,
        children: vec![Child::Token(TAG_APPLE)],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_without_a_tag_index_still_normalizes_its_values() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::NoIndex,
        children: vec![
            Child::Token(b"Apple\\!"),
            Child::Phrase(&[b"Red", b"Ap\\-ple"]),
            Child::Prefix {
                pattern: b"Ap\\-p",
                prefix: true,
                suffix: false,
            },
            Child::WildcardQuery(b"A\\-p\\\\*"),
        ],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
    assert_eq!(
        fixture.child_values(),
        [
            b"apple!".to_vec(),
            b"red ap-ple".to_vec(),
            b"ap-p".to_vec(),
            b"a-p*".to_vec(),
        ]
    );
}

#[test]
fn eval_tag_without_a_tag_index_keeps_case_on_a_case_sensitive_field() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::NoIndex,
        case_sensitive: true,
        children: vec![Child::Token(b"Apple\\!")],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
    assert_eq!(fixture.child_values(), [b"Apple!".to_vec()]);
}

#[test]
fn eval_tag_removes_one_level_of_escapes() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(b"a\\\\\\\\b")],
        ..TagOptions::default()
    });
    drop(fixture.eval());
    assert_eq!(fixture.child_values(), [b"a\\\\b".to_vec()]);
}

#[test]
fn eval_tag_with_one_child_returns_its_reader_unwrapped() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE)],
        weight: NODE_WEIGHT,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple is indexed");
    let matches = drain(&mut it);
    drop(it);

    assert_eq!(
        matches,
        vec![
            Match {
                doc_id: 1,
                weight: NODE_WEIGHT,
                records: vec![],
            },
            Match {
                doc_id: 2,
                weight: NODE_WEIGHT,
                records: vec![],
            },
        ],
        "a leaf reader, not a one-record aggregate"
    );
}

#[test]
fn eval_tag_with_one_absent_child_yields_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(b"durian")],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_unions_its_children() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_BANANA)],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3, 4]);
}

#[test]
fn eval_tag_union_drops_a_child_value_that_is_not_indexed() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(b"durian")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple is indexed");
    let matches = drain(&mut it);
    drop(it);
    assert!(
        matches.iter().all(|m| m.records.is_empty()),
        "the union must reduce to the bare surviving reader"
    );
    assert_eq!(
        matches.into_iter().map(|m| m.doc_id).collect::<Vec<_>>(),
        vec![1, 2]
    );
}

#[test]
fn eval_tag_union_of_absent_values_is_empty() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(b"durian"), Child::Token(b"elderberry")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the union reduces to Empty, not to None");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_union_composes_an_expansion_with_a_sibling_token() {
    // The prefix expansion is a nested union (matching `apple` and
    // `apricot`) sitting as one child of the outer tag union alongside the
    // plain `banana` token -- a shape no other test builds. Doc 3 is where
    // that nesting is observable: it's the only document both outer-union
    // children reach (`apricot`, inside the expansion, and `banana`
    // directly), so its record count depends on the expansion sub-union
    // being composed into the outer union rather than flattened, dropped,
    // or double-counted.
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![
            Child::Prefix {
                pattern: b"ap",
                prefix: true,
                suffix: false,
            },
            Child::Token(TAG_BANANA),
        ],
        weight: NODE_WEIGHT,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple, apricot and banana all match");
    let matches = drain(&mut it);
    drop(it);
    assert_eq!(
        matches.iter().map(|m| m.doc_id).collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    for m in &matches {
        assert_eq!(
            m.weight, NODE_WEIGHT,
            "doc {}: the outer union's weight",
            m.doc_id
        );
    }
    let record_counts: Vec<usize> = matches.iter().map(|m| m.records.len()).collect();
    assert_eq!(
        record_counts,
        vec![1, 1, 2, 1],
        "only doc 3 (apricot, inside the expansion, and banana directly) is \
         reached by both outer-union children"
    );
    let doc3 = matches.iter().find(|m| m.doc_id == 3).unwrap();
    assert_eq!(
        doc3.records,
        vec![NODE_WEIGHT, NODE_WEIGHT],
        "the expansion sub-union reports its own (node) weight as one of the \
         outer union's records here, same as the plain banana reader"
    );
}

// ---------------------------------------------------------------------------
// `quickExit` and weight
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_full_union_reports_every_matching_child() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        weight: 1.0,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(doc2.records.len(), 2, "quickExit must be off");
}

#[test]
fn eval_tag_zero_weight_takes_quick_exit() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        weight: 0.0,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(doc2.records.len(), 1, "a zero weight must select quickExit");
}

#[test]
fn eval_tag_in_a_not_subtree_takes_quick_exit() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        weight: NODE_WEIGHT,
        in_not_sub_tree: true,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(
        doc2.records.len(),
        1,
        "inNotSubTree must select quickExit too"
    );
}

#[test]
fn eval_tag_union_carries_the_node_weight() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        weight: NODE_WEIGHT,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(doc2.weight, NODE_WEIGHT, "the union's own weight");
    assert_eq!(
        doc2.records,
        vec![NODE_WEIGHT, NODE_WEIGHT],
        "each child reader's weight"
    );
}

#[test]
fn eval_tag_hybrid_search_subquery_opens_its_readers_with_zero_weight() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        weight: NODE_WEIGHT,
        hybrid: Some(Hybrid::SearchSubquery),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(
        doc2.records,
        vec![0.0, 0.0],
        "the zeroing is readable nowhere else"
    );
    assert_eq!(
        doc2.weight, NODE_WEIGHT,
        "NewUnionIterator keeps opts.weight"
    );
    assert_eq!(doc2.records.len(), 2, "quickExit must read opts.weight too");
}

#[test]
fn eval_tag_hybrid_vector_aggregate_subquery_opens_its_readers_with_zero_weight() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        weight: NODE_WEIGHT,
        hybrid: Some(Hybrid::VectorAggregateSubquery),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(doc2.records, vec![0.0, 0.0]);
    assert_eq!(doc2.weight, NODE_WEIGHT);
    assert_eq!(doc2.records.len(), 2);
}

#[test]
fn eval_tag_hybrid_single_child_reader_carries_zero_weight() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE)],
        weight: NODE_WEIGHT,
        hybrid: Some(Hybrid::SearchSubquery),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple is indexed");
    let matches = drain(&mut it);
    drop(it);
    assert!(
        matches
            .iter()
            .all(|m| m.weight == 0.0 && m.records.is_empty())
    );
}

#[test]
fn eval_tag_hybrid_prefix_expansion_zeroes_the_sub_union_not_its_readers() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        weight: NODE_WEIGHT,
        hybrid: Some(Hybrid::SearchSubquery),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot match");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(
        doc2.weight, 0.0,
        "a hybrid subquery zeroes the weight of the prefix expansion, \
         which becomes the expansion sub-union's own weight"
    );
    assert_eq!(
        doc2.records,
        vec![1.0],
        "each per-term reader inside the expansion is opened with a hard-coded \
         weight of 1, never `weight`/`effective_weight`, so hybrid zeroing never \
         reaches it"
    );
}

// ---------------------------------------------------------------------------
// Child node types
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_prefix_child_expands_to_every_matching_value() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        weight: NODE_WEIGHT,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot match");
    let matches = drain(&mut it);
    drop(it);
    assert_eq!(
        matches.iter().map(|m| m.doc_id).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(doc2.weight, NODE_WEIGHT, "the expansion sub-union's weight");
    assert_eq!(
        doc2.records,
        vec![1.0],
        "per-expansion readers carry unit weight"
    );
}

#[test]
fn eval_tag_prefix_child_expansions_quick_exit() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot match");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(
        doc2.records.len(),
        1,
        "the expansion union is built with quickExit hard-coded true"
    );
}

#[test]
fn eval_tag_prefix_expansion_reader_revalidates_against_the_matched_value() {
    // The prefix expansion must open the reader on the concrete
    // trie-matched value (`apple`), not the query pattern (`ap`): `apple` is
    // the only value in `idx->values`, so a reader bound to the pattern
    // instead would fail to find itself and abort on the very first
    // resume -- no GC-style perturbation needed; draining and rewinding
    // alone (as the other expansion tests do) would never catch it.
    let mut fixture = TagFixture::new(TagOptions {
        values: values(&[(TAG_APPLE, &[1, 2])]),
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let spec = fixture._context.spec_read();
    // `TagFixture::eval` inlined by hand: it takes `&mut self` wholesale,
    // which would conflict with `spec`'s borrow of `fixture._context` above,
    // even though the two never touch the same field.
    // SAFETY: `fixture.node` is a valid, live `RSQueryNode`, exclusively borrowed
    // for the call. Its only child comes from `build_child`, which satisfies
    // invariants (3)-(5).
    let node_ref = unsafe { QueryNodeMut::new(fixture.node.as_non_null()) };
    let evaluated =
        eval_node(&mut fixture.ctx, node_ref, Config::default()).expect("apple matches");
    // An `Ok` outcome means the reader still found itself under the concrete
    // matched value.
    let it = revalidate_via_resume(evaluated.into_boxed(), &spec)
        .expect("resume must not error")
        .expect_ok();
    assert_eq!(drain_doc_ids(&mut ContractChecker::new(it)), vec![1, 2]);
}

#[test]
fn eval_tag_prefix_child_in_suffix_mode_matches_the_value_ending() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"na",
            prefix: false,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("banana ends in na");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_prefix_child_in_contains_mode_matches_anywhere() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"an",
            prefix: true,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("banana contains an");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_prefix_child_shorter_than_the_minimum_yields_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"a",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_prefix_child_honours_a_raised_minimum() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        min_term_prefix: Some(3),
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_prefix_child_checks_the_minimum_after_escape_removal() {
    // `normalize_tag`'s escape removal runs before the length is
    // compared against `minTermPrefix`, so the two-byte raw pattern `\*`
    // normalizes to the one-byte literal `*` first. A port that compared the
    // raw (pre-escape) length instead would wrongly let this expand.
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"\\*",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_prefix_child_skips_a_value_with_no_documents() {
    let mut values = fruit();
    values.push((TAG_NO_DOCS.to_vec(), vec![]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot still match");
    let matches = drain(&mut it);
    drop(it);
    assert_eq!(
        matches.iter().map(|m| m.doc_id).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(
        matches
            .iter()
            .find(|m| m.doc_id == 2)
            .unwrap()
            .records
            .len(),
        1,
        "the NULL reader for apogee must be skipped, not admitted"
    );
}

#[test]
fn eval_tag_wildcard_child_matches_by_pattern() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::WildcardQuery(b"ba*na")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("banana matches");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_wildcard_child_below_the_minimum_yields_nothing() {
    // Held to the same minimum as the prefix child `{a*}`. The count runs after
    // escape removal, so `a\*` is the one-literal `a*`.
    for pattern in [&b"a*"[..], b"*a*", b"?*a", br"a\*"] {
        let mut fixture = TagFixture::new(TagOptions {
            children: vec![Child::WildcardQuery(pattern)],
            ..TagOptions::default()
        });
        fixture.eval_yielding_nothing();
    }
}

#[test]
fn eval_tag_wildcard_child_honours_a_raised_minimum() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::WildcardQuery(b"ap*")],
        min_term_prefix: Some(3),
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();

    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::WildcardQuery(b"apr*")],
        min_term_prefix: Some(3),
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("three literal bytes reach a minimum of three");
    assert_eq!(drain_doc_ids(&mut it), vec![2, 3]);
}

#[test]
fn eval_tag_wildcard_child_without_a_literal_or_a_star_ignores_the_minimum() {
    let cases: [(&[u8], Vec<DocId>); 3] = [
        (b"*", vec![1, 2, 3, 4, 5]),
        (b"?*", vec![1, 2, 3, 4, 5]),
        (b"appl?", vec![1, 2]),
    ];
    for (pattern, expected) in cases {
        let mut fixture = TagFixture::new(TagOptions {
            children: vec![Child::WildcardQuery(pattern)],
            min_term_prefix: Some(10),
            ..TagOptions::default()
        });
        let mut it = fixture
            .eval()
            .expect("the minimum does not apply to this pattern");
        assert_eq!(
            drain_doc_ids(&mut it),
            expected,
            "{}",
            String::from_utf8_lossy(pattern)
        );
    }
}

#[test]
fn eval_tag_wildcard_child_skips_a_value_with_no_documents() {
    let mut values = fruit();
    values.push((TAG_NO_DOCS.to_vec(), vec![]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"ap*")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot still match");
    let matches = drain(&mut it);
    drop(it);
    assert_eq!(
        matches.iter().map(|m| m.doc_id).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(
        matches
            .iter()
            .find(|m| m.doc_id == 2)
            .unwrap()
            .records
            .len(),
        1,
        "the NULL reader for apogee must be skipped, not admitted -- and the \
         expansion union built with quickExit hard-coded true"
    );
}

#[test]
fn eval_tag_token_child_matches_the_empty_value() {
    // `@tag:{""}` -- an exact, zero-length token, not the wildcard `*`
    // pattern the test below covers -- must reach the same `TagIndex_OpenReader`
    // call with `n->tn.len == 0` and find the empty value's own reader.
    let mut values = fruit();
    values.push((TAG_EMPTY.to_vec(), vec![11]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Token(b"")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the empty value is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![11]);
}

#[test]
fn eval_tag_wildcard_child_with_an_empty_pattern_matches_the_empty_value() {
    let mut values = fruit();
    values.push((TAG_EMPTY.to_vec(), vec![11]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the empty value is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![11]);
}

#[test]
fn eval_tag_wildcard_child_with_an_empty_pattern_and_no_empty_value_is_empty() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::WildcardQuery(b"")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the short-circuit reader is NULL, yielding an empty union");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_phrase_child_joins_its_tokens_with_a_space() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Phrase(&[b"red", b"apple"])],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("\"red apple\" is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![5]);
}

#[test]
fn eval_tag_phrase_child_keeps_a_token_past_a_nul() {
    let values = values(&[(TAG_NUL_PHRASE_JOINED, &[9]), (TAG_NUL_PHRASE_WHOLE, &[10])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        case_sensitive: true,
        children: vec![Child::Phrase(&[TAG_NUL, b"x"])],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the whole join is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![10]);
}

#[test]
fn eval_tag_phrase_child_treats_an_empty_token_as_a_zero_length_word() {
    let values = values(&[(b"foo ", &[1]), (b"foo", &[2])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Phrase(&[b"foo", b""])],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("\"foo \" is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![1]);
}

// ---------------------------------------------------------------------------
// Escapes, case and binary values
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_token_child_drops_an_escaping_backslash() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(b"red\\ apple")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the unescaped token matches");
    assert_eq!(drain_doc_ids(&mut it), vec![5]);
}

#[test]
fn eval_tag_case_sensitive_field_still_drops_an_escaping_backslash() {
    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::Token(b"red\\ apple")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the escape loop runs ahead of the case-sensitivity check");
    assert_eq!(drain_doc_ids(&mut it), vec![5]);
}

#[test]
fn eval_tag_prefix_child_drops_an_escaping_backslash() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"red\\ ap",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the scan is anchored on \"red ap\"");
    assert_eq!(drain_doc_ids(&mut it), vec![5]);
}

#[test]
fn eval_tag_wildcard_child_escape_is_eaten_before_remove_escape() {
    let values = values(&[(TAG_STAR, &[12]), (TAG_BAT, &[13])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"b\\*t")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the pattern matches as the wildcard b*t");
    assert_eq!(drain_doc_ids(&mut it), vec![12, 13]);
}

#[test]
fn eval_tag_wildcard_child_double_escape_is_the_same_wildcard() {
    let values = values(&[(TAG_STAR, &[12]), (TAG_BAT, &[13])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"b\\\\*t")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the doubly-escaped pattern is byte-identical");
    assert_eq!(drain_doc_ids(&mut it), vec![12, 13]);
}

#[test]
fn eval_tag_wildcard_child_of_a_lone_backslash_matches_the_empty_value() {
    let mut values = fruit();
    values.push((TAG_EMPTY.to_vec(), vec![11]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"\\")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the backslash is consumed, leaving the empty pattern");
    assert_eq!(drain_doc_ids(&mut it), vec![11]);
}

#[test]
fn eval_tag_wildcard_child_does_not_match_empty_tag_for_a_leading_nul() {
    let mut fixture = TagFixture::new(TagOptions {
        values: values(&[(TAG_EMPTY, &[11])]),
        case_sensitive: true,
        children: vec![Child::WildcardQuery(b"\0ab*")],
        ..TagOptions::default()
    });

    let mut it = fixture.eval().expect("the binary pattern yields a union");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_lowercases_the_query_on_a_case_insensitive_field() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(b"APPLE")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the lowered token matches");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
}

// `normalize_tag` is called once per branch, not once ahead of the dispatch:
// the prefix and wildcard expansions each call it on their own pattern, and
// the phrase case calls it on each child before the join.
// [`eval_tag_lowercases_the_query_on_a_case_insensitive_field`] above only
// exercises the `Token` branch's call -- every other pattern used
// so far is already lowercase, so a port that dropped lowering from one of
// the other three would still pass unnoticed. The three tests below give
// each branch a query that only matches if its own lowering runs, plus a
// case-sensitive control confirming the same query is rejected otherwise.

#[test]
fn eval_tag_prefix_child_lowercases_the_pattern_on_a_case_insensitive_field() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"AP",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the lowered pattern matches apple and apricot");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3]);
}

#[test]
fn eval_tag_prefix_child_case_sensitive_field_keeps_the_pattern_case() {
    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::Prefix {
            pattern: b"AP",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    // Unlike a token or phrase lookup, the brute-force scan always wraps its
    // matches in a union, so zero matches is `Some(empty)`, not `None`.
    let mut it = fixture
        .eval()
        .expect("the unlowered pattern still builds an (empty) union");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_wildcard_child_lowercases_the_pattern_on_a_case_insensitive_field() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::WildcardQuery(b"BA*NA")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the lowered pattern matches banana");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_wildcard_child_case_sensitive_field_keeps_the_pattern_case() {
    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::WildcardQuery(b"BA*NA")],
        ..TagOptions::default()
    });
    // Same reasoning as the prefix control above: the wildcard expansion
    // always wraps its matches in a union, so zero matches is `Some(empty)`.
    let mut it = fixture
        .eval()
        .expect("the unlowered pattern still builds an (empty) union");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_phrase_child_lowercases_its_tokens_on_a_case_insensitive_field() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Phrase(&[b"RED", b"APPLE"])],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("each token is lowered before the join, matching \"red apple\"");
    assert_eq!(drain_doc_ids(&mut it), vec![5]);
}

#[test]
fn eval_tag_phrase_child_case_sensitive_field_keeps_its_tokens_case() {
    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::Phrase(&[b"RED", b"APPLE"])],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_multibyte_query_lowered_in_place() {
    let mut values = fruit();
    values.push((TAG_CAFE.to_vec(), vec![15]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Token("CAFÉ".as_bytes())],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the re-encoded bytes are written back into the token's buffer");
    assert_eq!(drain_doc_ids(&mut it), vec![15]);
}

#[test]
fn eval_tag_multibyte_query_lowered_into_a_longer_buffer() {
    let mut values = fruit();
    values.push((TAG_DOTTED.to_vec(), vec![16]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Token("İSTANBUL".as_bytes())],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the lookup must use the replacement buffer normalize_tag installs");
    assert_eq!(drain_doc_ids(&mut it), vec![16]);
}

#[test]
fn eval_tag_case_sensitive_field_keeps_the_query_case() {
    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::Token(b"APPLE")],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();

    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::Token(TAG_APPLE)],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the matching case matches");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
}

#[test]
fn eval_tag_case_sensitive_field_matches_a_binary_value() {
    let values = values(&[(TAG_BINARY, &[6])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        case_sensitive: true,
        children: vec![Child::Token(TAG_BINARY)],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("no lowering step runs, so 0xff reaches the lookup verbatim");
    assert_eq!(drain_doc_ids(&mut it), vec![6]);
}

#[test]
fn eval_tag_case_insensitive_field_matches_a_binary_value() {
    let mut values = fruit();
    values.push((TAG_BINARY_ASCII.to_vec(), vec![17]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Token(b"CAF\x01")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the control byte is not a letter, so lowering leaves it untouched");
    assert_eq!(drain_doc_ids(&mut it), vec![17]);
}

#[test]
fn eval_tag_case_insensitive_field_keeps_a_dangling_utf8_lead_byte() {
    // 0xff declares a 4-byte sequence the token ends before completing, so
    // lowering cannot decode it without reading past the allocation. It is
    // copied through verbatim instead, while the bytes before it are still
    // lowered.
    let values = values(&[(TAG_BINARY, &[6])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Token(b"CAF\xff")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the lowered prefix plus the untouched 0xff is the indexed value");
    assert_eq!(drain_doc_ids(&mut it), vec![6]);
}

#[test]
fn eval_tag_lookup_stops_at_a_nul_on_a_case_insensitive_field() {
    let values = values(&[(TAG_NUL, &[7]), (TAG_NUL_HEAD, &[8])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Token(TAG_NUL)],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the length was cut at the NUL, matching the head value");
    assert_eq!(drain_doc_ids(&mut it), vec![8]);
}

#[test]
fn eval_tag_case_sensitive_field_matches_past_a_nul() {
    let values = values(&[(TAG_NUL, &[7]), (TAG_NUL_HEAD, &[8])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        case_sensitive: true,
        children: vec![Child::Token(TAG_NUL)],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the full length survives");
    assert_eq!(drain_doc_ids(&mut it), vec![7]);
}

// ---------------------------------------------------------------------------
// Suffix trie
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_prefix_child_ignores_the_suffix_trie_when_prefix_anchored() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("!pfx.suffix short-circuits the withSuffixTrie test");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3]);
}

#[test]
fn eval_tag_prefix_child_in_suffix_mode_uses_the_suffix_trie() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"na",
            prefix: false,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the suffix trie agrees with the brute-force scan");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_prefix_child_in_contains_mode_uses_the_suffix_trie() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"an",
            prefix: true,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("prefix=true walks every suffix starting with an");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_suffix_trie_miss_yields_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"zz",
            prefix: false,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_suffix_trie_contains_miss_yields_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"zz",
            prefix: true,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_prefix_child_via_suffix_trie_skips_a_value_with_no_documents() {
    let mut values = fruit();
    values.push((TAG_NO_DOCS.to_vec(), vec![]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"ee",
            prefix: false,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("apogee is in the suffix trie, but its reader is NULL");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_wildcard_child_uses_the_suffix_trie() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"ba*na")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("TagIndex_HasSuffix is enough");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_wildcard_child_with_no_usable_token_falls_back_to_brute_force() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"*")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("BAD_POINTER falls back to the brute-force scan");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3, 4, 5]);
}

#[test]
fn eval_tag_wildcard_child_via_suffix_trie_skips_a_value_with_no_documents() {
    let mut values = fruit();
    values.push((TAG_NO_DOCS.to_vec(), vec![]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"*ogee")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("apogee's reader is NULL, so an empty union comes back");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_wildcard_child_suffix_trie_miss_yields_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"zz*qq")],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

// ---------------------------------------------------------------------------
// Expansion cap
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_prefix_expansion_stops_at_the_cap() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("one reader is opened");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
    drop(it);
    assert!(fixture.reached_max_prefix_expansions());
}

#[test]
fn eval_tag_prefix_expansion_at_the_cap_warns_only_if_more_remained() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(2),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both matches are opened");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3]);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "no value may remain once the scan is exactly exhausted at the cap"
    );
}

#[test]
fn eval_tag_prefix_expansion_skips_a_readerless_term_without_spending_the_cap() {
    // `apogee` sorts before `apple` and carries no documents; the
    // brute-force scan skips a value that opens no reader without counting it
    // against the cap, so the cap slot goes to `apple` instead -- and since
    // nothing else matches, the scan exhausts rather than stopping
    // at the cap, so no warning fires either.
    let values = values(&[(TAG_APPLE, &[1, 2]), (TAG_NO_DOCS, &[])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "the readerless apogee term must not spend the cap slot apple needs"
    );
}

#[test]
fn eval_tag_prefix_expansion_cap_grows_the_iterator_array() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(20, 100),
        children: vec![Child::Prefix {
            pattern: b"az",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(20),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("all 20 generated values match");
    let ids = drain_doc_ids(&mut it);
    drop(it);
    assert_eq!(ids.len(), 20);
    assert!(!fixture.reached_max_prefix_expansions());
}

#[test]
fn eval_tag_suffix_trie_expansion_stops_at_the_cap() {
    // The cap in the prefix expansion's suffix-trie branch counts
    // admitted *terms*, not matched doc ids, so doc count and term count
    // must not be conflated. `GetList_SuffixTrieMap` does not pin which of
    // the shared "na" node's two terms (`TAG_BANANA`, `TAG_SULTANA`) the cap
    // admits, so both get exactly one doc here, keeping `ids.len() == 1`
    // true however the pick falls -- while `TAG_BANANA`'s standalone "nana"
    // node is still left over to make the warning fire.
    let values = values(&[(TAG_BANANA, &[3]), (TAG_SULTANA, &[14])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"na",
            prefix: true,
            suffix: true,
        }],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("one of the two na values matches");
    let ids = drain_doc_ids(&mut it);
    drop(it);
    assert_eq!(ids.len(), 1, "the cap fires from the inner loop");
    assert!(fixture.reached_max_prefix_expansions());
}

#[test]
fn eval_tag_suffix_trie_expansion_at_the_cap_exits_silently() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"na",
            prefix: true,
            suffix: true,
        }],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("banana matches on an");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "the inner list is exhausted before the cap can be re-tested"
    );
}

#[test]
fn eval_tag_wildcard_expansion_stops_at_the_cap() {
    // The brute-force loop iterates the values trie in sorted order and caps
    // the number of admitted *terms*, not matched doc ids. `b"aa"` sorts
    // before [`TAG_BANANA`], so it's the one term the cap admits; the
    // default fruit set would instead admit `TAG_APPLE`, which carries two
    // docs and would make `ids.len()` 2, not 1.
    let mut fixture = TagFixture::new(TagOptions {
        values: values(&[(b"aa", &[7]), (TAG_BANANA, &[3, 4])]),
        children: vec![Child::WildcardQuery(b"*a*")],
        max_prefix_expansions: Some(1),
        min_term_prefix: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("at least one value matches");
    let ids = drain_doc_ids(&mut it);
    drop(it);
    assert_eq!(ids, vec![7], "the cap admits only the first trie match");
    assert!(fixture.reached_max_prefix_expansions());
}

#[test]
fn eval_tag_wildcard_expansion_at_the_cap_warns_only_if_more_remained() {
    // `ap*` matches exactly `TAG_APPLE` and `TAG_APRICOT` -- unlike the
    // truncating case above, the values scan runs dry *before* the cap is
    // re-tested, so no warning fires even though the scan ended exactly at
    // the cap.
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::WildcardQuery(b"ap*")],
        max_prefix_expansions: Some(2),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both matches are opened");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3]);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "no value may remain once the scan is exactly exhausted at the cap"
    );
}

#[test]
fn eval_tag_wildcard_expansion_skips_a_readerless_term_without_spending_the_cap() {
    // Same reasoning as the prefix version above: `apogee` sorts before
    // `apple`, has no documents, and is skipped by `if (!ret) continue;`
    // without spending the cap slot `apple` needs.
    let values = values(&[(TAG_APPLE, &[1, 2]), (TAG_NO_DOCS, &[])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"ap*")],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "the readerless apogee term must not spend the cap slot apple needs"
    );
}

#[test]
fn eval_tag_wildcard_suffix_trie_expansion_stops_at_the_cap() {
    // Both `TAG_SULTANA` and `TAG_BANANA` share the "ana" suffix-trie node
    // matched by `*an*`; `_getWildcardArray`'s own (off-by-one) cap check
    // lets both through into its result array, but the node's own
    // expansion cap then admits only the array's
    // first term as a reader. Which term comes first is an insertion-order
    // detail `_getWildcardArray` doesn't pin, so both get exactly one doc:
    // whichever the cap admits, `ids.len()` stays 1, pinning "one term
    // admitted" rather than an incidental doc count from one specific pick.
    let mut fixture = TagFixture::new(TagOptions {
        values: values(&[(TAG_SULTANA, &[14]), (TAG_BANANA, &[3])]),
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"*an*")],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("at least one value matches");
    let ids = drain_doc_ids(&mut it);
    drop(it);
    assert_eq!(ids.len(), 1);
    assert!(fixture.reached_max_prefix_expansions());
}

#[test]
fn eval_tag_wildcard_suffix_trie_expansion_at_the_cap_warns_only_if_more_remained() {
    // `*banana*` has exactly one suffix-trie match -- unlike `*apple*`,
    // which would also match [`TAG_PHRASE`] via the shared "apple" suffix
    // node -- so `_getWildcardArray`'s own (off-by-one) cap check never
    // comes into play. Consuming the array stops once it is exhausted, and
    // the cap is only re-tested before admitting another term, so the scan
    // ending exactly at the cap sets no warning here either, mirroring the
    // brute-force controls above.
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"*banana*")],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("banana matches");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "the array is exhausted before the cap can be re-tested"
    );
}

#[test]
fn eval_tag_expansion_under_the_cap_sets_no_warning() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot match");
    drain(&mut it);
    drop(it);
    assert!(!fixture.reached_max_prefix_expansions());
}

// ---------------------------------------------------------------------------
// Timeouts
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_prefix_expansion_stops_at_the_deadline() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::Prefix {
            pattern: b"az",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::Expired,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the scan starts before it times out");
    let ids = drain_doc_ids(&mut it);
    assert!(!ids.is_empty());
    assert!((ids.len() as u32) < TIMEOUT_VALUES);
}

#[test]
fn eval_tag_prefix_expansion_that_times_out_reports_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::Prefix {
            pattern: b"az",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::Expired,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the scan starts before it times out");
    drain(&mut it);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "a truncated expansion sets no warning"
    );
    assert!(fixture.ctx.status().is_ok());
}

#[test]
fn eval_tag_prefix_expansion_ignores_the_deadline_when_checks_are_skipped() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::Prefix {
            pattern: b"az",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::ExpiredButSkipped,
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("skipTimeoutChecks disables the deadline");
    assert_eq!(drain_doc_ids(&mut it).len(), TIMEOUT_VALUES as usize);
}

#[test]
fn eval_tag_wildcard_expansion_stops_at_the_deadline() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::WildcardQuery(b"az*")],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::Expired,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the scan starts before it times out");
    let ids = drain_doc_ids(&mut it);
    assert!(!ids.is_empty());
    assert!((ids.len() as u32) < TIMEOUT_VALUES);
}

#[test]
fn eval_tag_suffix_trie_expansion_stops_at_the_deadline() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"az",
            prefix: true,
            suffix: true,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::Expired,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the walk starts before it times out");
    let ids = drain_doc_ids(&mut it);
    assert!(!ids.is_empty());
    assert!((ids.len() as u32) < TIMEOUT_VALUES);
}

#[test]
fn eval_tag_wildcard_suffix_trie_expansion_stops_at_the_deadline() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"az*")],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::Expired,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the scan starts before it times out");
    let ids = drain_doc_ids(&mut it);
    assert!(!ids.is_empty());
    assert!((ids.len() as u32) < TIMEOUT_VALUES);
}

#[test]
fn eval_tag_exact_suffix_bucket_stops_opening_readers_when_requested() {
    const TAGS: u32 = 220;
    let make_fixture = |timeout| {
        let mut values = generated(TAGS, 100);
        for (tag, _) in &mut values {
            tag.extend_from_slice(b"end");
        }
        TagFixture::new(TagOptions {
            values,
            field: TagField::IndexedWithSuffixTrie,
            children: vec![Child::Prefix {
                pattern: b"end",
                prefix: false,
                suffix: true,
            }],
            max_prefix_expansions: Some(TAGS + 1),
            timeout,
            ..TagOptions::default()
        })
    };

    let mut active = make_fixture(Timeout::NoTimeout);
    let baseline = drain_doc_ids(&mut active.eval().unwrap());
    assert_eq!(baseline.len(), TAGS as usize);

    let mut cancelled = make_fixture(Timeout::BlockedClientCancelled);
    let mut memory_stopped = make_fixture(Timeout::NoTimeout);
    memory_stopped.request_memory_stop();
    for fixture in [&mut cancelled, &mut memory_stopped] {
        let ids = drain_doc_ids(&mut fixture.eval().unwrap());
        assert!(!ids.is_empty());
        assert!(ids.len() < baseline.len());
    }
}

#[test]
fn eval_tag_lex_range_walk_stops_at_the_deadline() {
    // The cap counts readers opened, not values visited, so it cannot bound a
    // walk on its own: a value whose reader does not open leaves the count
    // where it was. The deadline is what ends such a walk.
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::LexRange {
            begin: None,
            end: None,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::Expired,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the walk starts before it times out");
    let ids = drain_doc_ids(&mut it);
    assert!(!ids.is_empty());
    assert!((ids.len() as u32) < TIMEOUT_VALUES);
}

#[test]
fn eval_tag_lex_range_walk_ignores_the_deadline_when_checks_are_skipped() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::LexRange {
            begin: None,
            end: None,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::ExpiredButSkipped,
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("skipTimeoutChecks disables the deadline");
    assert_eq!(drain_doc_ids(&mut it).len(), TIMEOUT_VALUES as usize);
}

#[test]
fn eval_tag_lex_range_walk_stops_when_the_blocked_client_is_cancelled() {
    // A background query under `ON_TIMEOUT FAIL` or `RETURN_STRICT` runs a
    // blocked-client cycle, which publishes a marker instead of a deadline. The
    // trie iterator has no deadline to enforce in that case, so the walk has to
    // observe the marker itself or it keeps opening readers -- and keeps the
    // spec read lock -- after the client is gone.
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::LexRange {
            begin: None,
            end: None,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::BlockedClientCancelled,
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the walk starts before it observes the marker");
    let ids = drain_doc_ids(&mut it);
    assert!(!ids.is_empty());
    assert!(
        (ids.len() as u32) < TIMEOUT_VALUES,
        "the walk opened {} of {TIMEOUT_VALUES} readers",
        ids.len()
    );
}

#[test]
fn eval_tag_wildcard_scan_stops_before_a_late_match_when_cancelled() {
    let mut values = generated(TIMEOUT_VALUES, 100);
    values.push((b"zz-late".to_vec(), vec![1]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"*late")],
        timeout: Timeout::BlockedClientCancelled,
        ..TagOptions::default()
    });

    let mut it = fixture.eval().expect("wildcard expansion yields a union");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_does_not_evaluate_short_alternatives_when_cancelled() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![
            Child::Prefix {
                pattern: b"ap",
                prefix: true,
                suffix: false,
            },
            Child::Prefix {
                pattern: b"ba",
                prefix: true,
                suffix: false,
            },
        ],
        timeout: Timeout::BlockedClientCancelled,
        ..TagOptions::default()
    });

    let mut it = fixture.eval().expect("a TAG expression yields a union");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_wildcard_scan_stops_before_a_late_match_on_memory_stop() {
    let make_fixture = || {
        let mut values = generated(TIMEOUT_VALUES, 100);
        values.push((b"zz-late".to_vec(), vec![1]));
        TagFixture::new(TagOptions {
            values,
            children: vec![Child::WildcardQuery(b"*late")],
            ..TagOptions::default()
        })
    };

    let mut active = make_fixture();
    assert_eq!(drain_doc_ids(&mut active.eval().unwrap()), vec![1]);

    let mut stopped = make_fixture();
    stopped.request_memory_stop();
    assert!(drain_doc_ids(&mut stopped.eval().unwrap()).is_empty());
}

#[test]
fn eval_tag_lex_range_walk_stops_on_memory_stop() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::LexRange {
            begin: None,
            end: None,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        ..TagOptions::default()
    });

    fixture.request_memory_stop();
    let ids = drain_doc_ids(&mut fixture.eval().unwrap());
    assert!(ids.len() < TIMEOUT_VALUES as usize);
}

#[test]
fn eval_tag_skips_exact_alternatives_on_memory_stop() {
    let make_fixture = || {
        TagFixture::new(TagOptions {
            children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_BANANA)],
            ..TagOptions::default()
        })
    };

    let mut active = make_fixture();
    assert_eq!(drain_doc_ids(&mut active.eval().unwrap()), vec![1, 2, 3, 4]);

    let mut stopped = make_fixture();
    stopped.request_memory_stop();
    assert!(drain_doc_ids(&mut stopped.eval().unwrap()).is_empty());
}

#[test]
fn eval_tag_expansion_without_a_deadline_is_complete() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::Prefix {
            pattern: b"az",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::NoTimeout,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("every generated value matches");
    assert_eq!(drain_doc_ids(&mut it).len(), TIMEOUT_VALUES as usize);
}

// ---------------------------------------------------------------------------
// Field expiration
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_reader_filters_an_expired_field() {
    // Both docs carry a real (non-default) field index -- the fixture's field
    // is never index 0, see `TagFixture::field_index` -- and a posting
    // written with `hasFieldExpiration` set, so a port that omits `fs->index`
    // when opening the reader, or checks the wrong field's expiration state,
    // would see no expired field here at all -- only doc 1 is actually
    // marked expired, and only it must be filtered.
    let values = values(&[(TAG_APPLE, &[1, 2])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        field_expiration_docs: &[1, 2],
        children: vec![Child::Token(TAG_APPLE)],
        ..TagOptions::default()
    });
    let field_index = fixture.field_index();
    fixture
        ._context
        .mark_index_expired(vec![1], FieldMaskOrIndex::Index(field_index));
    let mut it = fixture.eval().expect("apple is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![2]);
}

// ---------------------------------------------------------------------------
// Index loading (`$yield_value_as`)
// ---------------------------------------------------------------------------

/// The tag and yield target of the query term of every term record under `result`.
fn marks(result: &RSIndexResult<'_>) -> Vec<(Vec<u8>, Option<YieldTarget>)> {
    if let Some(record) = result.as_term() {
        let term = record
            .query_term()
            .expect("a tag hit carries its reader's term");
        let tag = term.as_bytes().expect("a tag has a string").to_vec();
        return vec![(tag, term.yield_target())];
    }
    let Some(aggregate) = result.as_aggregate() else {
        return Vec::new();
    };
    (0..aggregate.len())
        .flat_map(|i| marks(aggregate.get(i).expect("in bounds")))
        .collect()
}

/// A hit's doc id, the tags and yield targets of its term records, and the tag
/// the pipeline would load for the query's one yield request.
type Load = (DocId, Vec<(Vec<u8>, Option<YieldTarget>)>, Option<Vec<u8>>);

/// The [`Load`] of every hit of `it`.
fn drain_loads(it: &mut ContractChecker<EvalResult<'_>>) -> Vec<Load> {
    assert_current_contract(it);
    it.rewind();
    let mut hits = Vec::new();
    while let Some(result) = it.read().expect("read must not fail while draining") {
        let mut terms = [None];
        result.collect_loaded_terms(&mut terms);
        let tag = terms[0].map(|term| term.as_bytes().expect("a tag has a string").to_vec());
        hits.push((result.doc_id, marks(result), tag));
    }
    hits
}

/// The fixture's query reserved exactly one yield request, at index 0, and
/// left it unbound (a tag value is read off the hit tree, not off an
/// iterator), counting `num_tag_readers` readers on it.
fn assert_one_unbound_request(fixture: &TagFixture, num_tag_readers: u32) {
    let requests = fixture.ctx.yield_requests();
    assert_eq!(requests.len(), 1, "the clause reserves one request");
    assert!(requests[0].key_handle.is_null(), "no iterator binds a key");
    assert_eq!(requests[0].num_tag_readers, num_tag_readers);
}

/// The yield target of the clause's reader `tag_term_value_idx`, under the query's first
/// (and only) yield request.
const fn target(tag_term_value_idx: u32) -> Option<YieldTarget> {
    Some(YieldTarget {
        yield_request_idx: 0,
        tag_term_value_idx,
    })
}

/// The yield target each tag's records carry across `hits`, checking a tag
/// always carries the same one.
fn targets_by_tag(hits: &[Load]) -> BTreeMap<Vec<u8>, Option<YieldTarget>> {
    let mut targets = BTreeMap::new();
    for (doc, marks, _) in hits {
        for (tag, mark) in marks {
            let seen = *targets.entry(tag.clone()).or_insert(*mark);
            assert_eq!(seen, *mark, "doc {doc}: {tag:?} carries one target");
        }
    }
    targets
}

#[test]
fn eval_tag_with_alias_marks_each_reader_with_its_own_value() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_BANANA)],
        alias: Some(c"v"),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and banana have documents");
    let hits = drain_loads(&mut it);
    drop(it);

    assert_one_unbound_request(&fixture, 2);
    let apple = (TAG_APPLE.to_vec(), target(0));
    let banana = (TAG_BANANA.to_vec(), target(1));
    assert_eq!(
        hits,
        vec![
            (1, vec![apple.clone()], Some(TAG_APPLE.to_vec())),
            (2, vec![apple], Some(TAG_APPLE.to_vec())),
            (3, vec![banana.clone()], Some(TAG_BANANA.to_vec())),
            (4, vec![banana], Some(TAG_BANANA.to_vec())),
        ]
    );
}

/// A reader whose tag has no postings still takes an index, so the indices of a
/// clause's readers count every reader it tried to open.
#[test]
fn eval_tag_with_alias_counts_a_reader_without_postings() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(b"absent"), Child::Token(TAG_APPLE)],
        alias: Some(c"v"),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple has documents");
    let hits = drain_loads(&mut it);
    drop(it);

    assert_one_unbound_request(&fixture, 2);
    let apple = (TAG_APPLE.to_vec(), target(1));
    assert_eq!(
        hits,
        vec![
            (1, vec![apple.clone()], Some(TAG_APPLE.to_vec())),
            (2, vec![apple], Some(TAG_APPLE.to_vec())),
        ]
    );
}

#[test]
fn eval_tag_prefix_with_alias_gives_every_expansion_its_own_value() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        alias: Some(c"v"),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot match `ap*`");
    let hits = drain_loads(&mut it);
    drop(it);

    assert_one_unbound_request(&fixture, 2);
    let docs: Vec<_> = hits.iter().map(|(doc, ..)| *doc).collect();
    assert_eq!(docs, vec![1, 2, 3]);
    let targets = targets_by_tag(&hits);
    let values: BTreeSet<_> = targets
        .values()
        .map(|mark| mark.expect("every expansion is marked").tag_term_value_idx)
        .collect();
    assert_eq!(
        targets.keys().map(Vec::as_slice).collect::<Vec<_>>(),
        vec![TAG_APPLE, TAG_APRICOT]
    );
    assert_eq!(values, BTreeSet::from([0, 1]), "{targets:?}");
    assert!(
        targets
            .values()
            .all(|mark| mark.is_some_and(|t| t.yield_request_idx == 0))
    );

    let tags: Vec<_> = hits.into_iter().map(|(_, _, tag)| tag).collect();
    assert_eq!(tags[0].as_deref(), Some(TAG_APPLE));
    // Doc 2 holds both values; which record the walk meets first is the union's.
    assert!(matches!(tags[1].as_deref(), Some(TAG_APPLE | TAG_APRICOT)));
    assert_eq!(tags[2].as_deref(), Some(TAG_APRICOT));
}

#[test]
fn eval_tag_without_alias_leaves_its_terms_unmarked() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_BANANA)],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and banana have documents");
    let hits = drain_loads(&mut it);
    drop(it);

    assert!(fixture.ctx.yield_requests().is_empty());
    assert_eq!(
        hits.iter().map(|(doc, ..)| *doc).collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    for (doc, marks, tag) in &hits {
        assert!(
            marks.iter().all(|(_, mark)| mark.is_none()),
            "doc {doc}: {marks:?}"
        );
        assert_eq!(tag, &None, "doc {doc}");
    }
}

#[test]
fn eval_tag_with_alias_under_a_negation_is_rejected() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE)],
        alias: Some(c"v"),
        in_not_sub_tree: true,
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
    assert_eq!(
        fixture.ctx.status().code(),
        query_error::QueryErrorCode::BadAttr
    );
    assert!(fixture.ctx.yield_requests().is_empty());
}

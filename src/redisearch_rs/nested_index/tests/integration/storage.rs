/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The index against a brute-force evaluation over the elements it was given, across tree
//! splits, shared leaves and garbage collection.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{self, Excluded, Included, Unbounded};

use nested_index::query::{Branch, TerminalFilter};
use nested_index::{Constraint, Element, NestedIndex, TagSet, TerminalValue};
use proptest::prelude::*;
use rqe_core::DocId;

use crate::util::{collect, materials, priced, read, tag_value};

const COLORS: [&str; 6] = ["red", "rose", "ruby", "blue", "teal", "gold"];
const SIZES: [&str; 3] = ["S", "M", "L"];

/// Document `doc`'s elements: a few colors and sizes, prices spread so leaves split.
fn rows(doc: DocId, n: usize) -> Vec<(&'static str, &'static str, f64)> {
    (0..n)
        .map(|i| {
            let k = doc as usize * 7 + i * 3;
            (
                COLORS[k % COLORS.len()],
                SIZES[(k / 2) % SIZES.len()],
                ((k * 37) % 500) as f64,
            )
        })
        .collect()
}

fn index_rows(index: &mut NestedIndex, doc: DocId, rows: &[(&str, &str, f64)]) {
    let paths: Vec<[&[u8]; 2]> = rows
        .iter()
        .map(|r| [r.0.as_bytes(), r.1.as_bytes()])
        .collect();
    let elements: Vec<Element<'_>> = rows
        .iter()
        .zip(&paths)
        .map(|(r, path)| Element {
            path,
            value: TerminalValue::Numeric(r.2),
        })
        .collect();
    index.index_document(doc, &elements).unwrap();
}

fn satisfies(c: &Constraint<'_>, v: &str) -> bool {
    match c {
        Constraint::Any => true,
        Constraint::TagIn(set) => set.contains(v.as_bytes()),
        Constraint::TagNotIn(set) => !set.contains(v.as_bytes()),
        Constraint::TagPrefix(p) => v.as_bytes().starts_with(p),
    }
}

fn in_range(v: f64, start: Bound<f64>, end: Bound<f64>) -> bool {
    (match start {
        Included(s) => v >= s,
        Excluded(s) => v > s,
        Unbounded => true,
    }) && (match end {
        Included(e) => v <= e,
        Excluded(e) => v < e,
        Unbounded => true,
    })
}

/// The documents with an element some branch accepts.
fn brute(
    docs: &BTreeMap<DocId, Vec<(&'static str, &'static str, f64)>>,
    branches: &[Branch<'_>],
) -> BTreeSet<DocId> {
    docs.iter()
        .filter(|(_, rows)| {
            rows.iter().any(|r| {
                branches.iter().any(|b| {
                    let TerminalFilter::Numeric { start, end } = b.terminal else {
                        unreachable!()
                    };
                    satisfies(&b.routing[0], r.0)
                        && satisfies(&b.routing[1], r.1)
                        && in_range(r.2, start, end)
                })
            })
        })
        .map(|(&d, _)| d)
        .collect()
}

fn set(values: &[&'static str]) -> TagSet<'static> {
    TagSet::new(values.iter().map(|v| v.as_bytes()))
}

fn branches() -> Vec<Vec<Branch<'static>>> {
    let b = |c0, c1, start, end| Branch {
        routing: vec![c0, c1],
        terminal: TerminalFilter::Numeric { start, end },
    };
    vec![
        vec![b(Constraint::Any, Constraint::Any, Unbounded, Unbounded)],
        // A value range alone: no level fixed, every record checked.
        vec![b(
            Constraint::Any,
            Constraint::Any,
            Included(250.),
            Included(250.),
        )],
        vec![b(
            Constraint::TagIn(set(&["red"])),
            Constraint::Any,
            Included(100.),
            Excluded(300.),
        )],
        vec![b(
            Constraint::TagPrefix(b"r"),
            Constraint::TagIn(set(&["M"])),
            Excluded(50.),
            Unbounded,
        )],
        vec![b(
            Constraint::TagNotIn(set(&["red", "blue"])),
            Constraint::Any,
            Unbounded,
            Included(10.),
        )],
        vec![b(
            Constraint::TagIn(set(&["teal", "gold"])),
            Constraint::TagNotIn(set(&["S"])),
            Included(250.),
            Included(250.),
        )],
        // Two branches reaching the same leaves are read once.
        vec![
            b(
                Constraint::TagIn(set(&["teal", "gold"])),
                Constraint::Any,
                Unbounded,
                Excluded(200.),
            ),
            b(
                Constraint::TagIn(set(&["ruby", "red"])),
                Constraint::TagIn(set(&["L"])),
                Included(150.),
                Unbounded,
            ),
        ],
    ]
}

fn check(index: &NestedIndex, docs: &BTreeMap<DocId, Vec<(&'static str, &'static str, f64)>>) {
    for group in branches() {
        let got: BTreeSet<_> = read(index, &group).into_keys().collect();
        assert_eq!(got, brute(docs, &group), "{group:?}");
    }
    // The dictionary holds exactly the paths of the documents left.
    let paths: BTreeSet<_> = docs.values().flatten().map(|r| (r.0, r.1)).collect();
    assert_eq!(index.num_paths(), paths.len());
    let records: usize = docs
        .values()
        .map(|rows| {
            rows.iter()
                .map(|r| (r.0, r.1, r.2.to_bits()))
                .collect::<BTreeSet<_>>()
                .len()
        })
        .sum();
    assert_eq!(index.num_records(), records);
}

#[test]
fn many_documents_split_the_tree_and_agree_with_brute_force_through_collections() {
    let mut index = priced(None);
    let mut docs = BTreeMap::new();
    for doc in 1..=1500 {
        let r = rows(doc, 1 + doc as usize % 5);
        index_rows(&mut index, doc, &r);
        docs.insert(doc, r);
    }
    assert!(
        index.tree().num_leaves() >= 8,
        "the paths share and split leaves: {} leaves",
        index.tree().num_leaves()
    );
    check(&index, &docs);

    for round in 0..3u64 {
        docs.retain(|&d, _| d % (3 + round) != 1);
        collect(&mut index, |d| docs.contains_key(&d));
        check(&index, &docs);
    }
    docs.clear();
    collect(&mut index, |_| false);
    check(&index, &docs);
    assert_eq!(index.num_paths(), 0);
}

#[test]
fn every_path_with_one_value_is_one_key_whose_leaf_splits_by_size() {
    let mut index = priced(None);
    for doc in 1..=25_000 {
        index_rows(&mut index, doc, &[("red", "M", 7.0)]);
    }
    // One key, so cardinality never splits; the leaf simply grows.
    assert_eq!(index.tree().num_leaves(), 1);
    let all = read(&index, &branches()[0]);
    assert_eq!(all.len(), 25_000);
    assert!(all.values().all(|&v| v == 7.0));
}

#[test]
fn a_gc_whose_last_block_grew_since_the_scan_counts_what_it_rescanned() {
    let mut index = priced(None);
    // One key, so the root stays a leaf.
    for doc in 1..=50 {
        index_rows(&mut index, doc, &[("red", "M", 1.0)]);
    }
    let node = index.tree().root_index();
    let live = |d: DocId| d % 2 == 0;
    let snapshot = index.snapshot_node(node, &live).unwrap();
    let delta = snapshot.scan(live).unwrap().unwrap();
    // The last block grows after the scan, with a document that is gone too.
    for doc in 51..=53 {
        index_rows(&mut index, doc, &[("red", "S", 1.0)]);
    }
    let live_now = |d: DocId| d % 2 == 0;
    let result = index.apply_node(delta, Some(&live_now)).unwrap();
    assert!(result.index_gc_info.rescanned_last_block);
    // The `red/S` path lost 51 and 53 in the rescan and keeps 52; `red/M` its even half.
    assert_eq!(index.num_paths(), 2);
    let docs: BTreeSet<_> = read(&index, &branches()[0]).into_keys().collect();
    assert_eq!(docs, (2..=52).step_by(2).collect());
    assert_eq!(index.num_records(), 26);
}

#[test]
fn a_tag_terminal_interns_its_value_and_resolves_prefixes() {
    let mut index = materials();
    let rows = [
        ("red", "steel"),
        ("red", "stone"),
        ("red", "wood"),
        ("blue", "straw"),
    ];
    for (doc, (color, material)) in rows.iter().enumerate() {
        let path = [color.as_bytes()];
        index
            .index_document(
                doc as DocId + 1,
                &[Element {
                    path: &path,
                    value: tag_value(material),
                }],
            )
            .unwrap();
    }
    // Terminals count routing paths, not (path, value) pairs.
    assert_eq!(index.num_paths(), 2);
    let group = |c0, c1| {
        vec![Branch {
            routing: vec![c0],
            terminal: TerminalFilter::Tag(c1),
        }]
    };
    let ids = |g: &[Branch<'_>]| read(&index, g).into_keys().collect::<Vec<_>>();
    let both = || Constraint::TagIn(set(&["red", "blue"]));
    assert_eq!(
        ids(&group(both(), Constraint::TagPrefix(b"st"))),
        vec![1, 2, 4]
    );
    // A terminal condition under an open routing level is rejected.
    assert!(
        index
            .plan_leaves(
                &group(Constraint::Any, Constraint::TagPrefix(b"st")),
                usize::MAX,
                &mut timeout::NoTimeoutChecker,
            )
            .is_err()
    );
    assert_eq!(
        ids(&group(
            Constraint::TagIn(set(&["red"])),
            Constraint::TagNotIn(set(&["wood"]))
        )),
        vec![1, 2]
    );
    // A prefix is cut at the expansion limit.
    let plan = index
        .plan_leaves(
            &group(both(), Constraint::TagPrefix(b"st")),
            2,
            &mut timeout::NoTimeoutChecker,
        )
        .unwrap();
    assert!(plan.truncated);
}

#[test]
fn fixing_the_leading_level_reads_one_key_range_without_checks() {
    let mut index = priced(None);
    for doc in 1..=3000 {
        index_rows(&mut index, doc, &rows(doc, 3));
    }
    let leaves = index.tree().num_leaves();
    assert!(leaves > 4, "{leaves} leaves");
    let group = |c0, c1| {
        vec![Branch {
            routing: vec![c0, c1],
            terminal: TerminalFilter::Numeric {
                start: Unbounded,
                end: Unbounded,
            },
        }]
    };
    // One color, any size, any price: one prefix range, every leaf inside it unchecked.
    let plan = index
        .plan_leaves(
            &group(Constraint::TagIn(set(&["red"])), Constraint::Any),
            usize::MAX,
            &mut timeout::NoTimeoutChecker,
        )
        .unwrap();
    assert!(plan.leaves.len() < leaves);
    let unchecked = plan.leaves.iter().filter(|(_, f)| f.is_none()).count();
    // Only the leaves at the range's two ends can hold other colors.
    assert!(
        plan.leaves.len() - unchecked <= 2,
        "{} of {}",
        unchecked,
        plan.leaves.len()
    );

    // Any color, one size: a later level only, rejected rather than read in full.
    assert!(
        index
            .plan_leaves(
                &group(Constraint::Any, Constraint::TagIn(set(&["M"]))),
                usize::MAX,
                &mut timeout::NoTimeoutChecker,
            )
            .is_err()
    );

    // More combinations than the range budget is an error too, not a scan.
    let many: Vec<String> = (0..70).map(|i| format!("v{i}")).collect();
    let many_refs: Vec<&str> = many.iter().map(String::as_str).collect();
    let mut wide = priced(None);
    for (i, v) in many_refs.iter().enumerate() {
        index_rows(&mut wide, i as DocId + 1, &[(v, v, 1.0)]);
    }
    let all = || Constraint::TagIn(TagSet::new(many_refs.iter().map(|v| v.as_bytes())));
    assert_eq!(
        wide.plan_leaves(
            &group(all(), all()),
            usize::MAX,
            &mut timeout::NoTimeoutChecker
        )
        .unwrap_err(),
        nested_index::CollectError::TooManyRanges {
            max: nested_index::MAX_RANGES_PER_BRANCH
        }
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    #[test]
    fn random_documents_and_deletions_agree_with_brute_force(
        docs in prop::collection::vec(
            prop::collection::vec((0..COLORS.len(), 0..SIZES.len(), -5i32..40), 1..6),
            1..250,
        ),
        dead in prop::collection::vec(any::<bool>(), 250),
    ) {
        let mut index = priced(None);
        let mut kept = BTreeMap::new();
        for (i, rows) in docs.iter().enumerate() {
            let rows: Vec<_> = rows
                .iter()
                .map(|&(c, s, v)| (COLORS[c], SIZES[s], f64::from(v)))
                .collect();
            let doc = i as DocId + 1;
            index_rows(&mut index, doc, &rows);
            kept.insert(doc, rows);
        }
        check(&index, &kept);
        kept.retain(|&d, _| !dead[d as usize - 1]);
        collect(&mut index, |d| kept.contains_key(&d));
        check(&index, &kept);
    }
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::run::{CHUNK, INLINE_MAX, LEAF_MAX, LEAF_MERGE_BELOW};
use Value::{Numeric as N, Tag as T};

/// A small deterministic generator, so failures reproduce without a seed.
struct Rng(u64);

impl Rng {
    const fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    const fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn run<'a>(idx: &'a TupleIndex, prefix: &[Value<'_>]) -> &'a Run {
    let key = idx.prefix(prefix).unwrap();
    match &idx.prefixes[key.as_slice()].tails {
        Tails::Numeric(run) => run,
        Tails::Tags(_) => panic!("a numeric prefix"),
    }
}

fn stream(idx: &TupleIndex, prefix: &[Value<'_>], range: NumericRange) -> Stream {
    let mut builder = StreamBuilder::new();
    for group in idx.groups(prefix, Unbounded, Unbounded).unwrap() {
        group.add_to(&mut builder, range);
    }
    builder.build()
}

/// Retire `docs`: scan for their pairs, which are all that `live` reports gone, and remove them.
fn retire(idx: &mut TupleIndex, docs: impl IntoIterator<Item = u64>) -> Collected {
    let dead: BTreeSet<u64> = docs.into_iter().collect();
    idx.collect_garbage(&|doc| !dead.contains(&doc))
}

fn drain(mut stream: Stream) -> Vec<(u64, f64)> {
    std::iter::from_fn(|| stream.next().map(|doc| (doc, stream.value().unwrap()))).collect()
}

fn range(lo: Bound<f64>, hi: Bound<f64>) -> NumericRange {
    NumericRange::new(lo, hi).unwrap()
}

fn within(value: f64, lo: Bound<f64>, hi: Bound<f64>) -> bool {
    (match lo {
        Unbounded => true,
        Included(x) => value >= x,
        Excluded(x) => value > x,
    }) && (match hi {
        Unbounded => true,
        Included(x) => value <= x,
        Excluded(x) => value < x,
    })
}

#[test]
fn metric_period_range_matches_one_observation() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Tag, Kind::Numeric]).unwrap();
    for (doc, metric, period, value) in [
        (9, "rev", "FY0", 101.),
        (2, "rev", "FY0", 120.),
        (2, "rev", "FY0", 121.),
        (3, "rev", "FY0", 100.),
        (3, "rev", "FY1", 200.),
        (3, "assets", "FY0", 300.),
    ] {
        idx.insert(doc, &[T(metric.as_bytes()), T(period.as_bytes()), N(value)])
            .unwrap();
    }
    assert_eq!(
        idx.matching_docs(&[T(b"rev"), T(b"FY0")], Excluded(N(100.)), Unbounded)
            .unwrap(),
        [2, 9]
    );
}

#[test]
fn numeric_first_ranges_agree_with_brute_force_for_all_bound_pairs() {
    let mut idx = TupleIndex::new(vec![Kind::Numeric, Kind::Tag]).unwrap();
    let numbers = [
        f64::NEG_INFINITY,
        -2.,
        -0.,
        0.,
        f64::from_bits(1),
        2.,
        f64::INFINITY,
    ];
    for (doc, &n) in numbers.iter().enumerate() {
        idx.insert(doc as u64, &[N(n), T(b"suffix")]).unwrap();
    }
    let bounds: Vec<_> = std::iter::once(Unbounded)
        .chain(numbers.into_iter().flat_map(|v| [Included(v), Excluded(v)]))
        .collect();
    for &lo in &bounds {
        for &hi in &bounds {
            let expected: Vec<u64> = numbers
                .iter()
                .enumerate()
                .filter(|&(_, n)| within(*n, lo, hi))
                .map(|(i, _)| i as u64)
                .collect();
            assert_eq!(
                idx.matching_docs(&[], lo.map(N), hi.map(N)).unwrap(),
                expected
            );
        }
    }
}

#[test]
fn binary_tags_and_full_prefix_are_unambiguous() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Tag]).unwrap();
    for (i, tag) in [b"".as_slice(), b"a", b"a\0", b"a\0\xff", b"a\xff", b"b"]
        .iter()
        .enumerate()
    {
        idx.insert(i as u64, &[T(tag), T(b"x")]).unwrap();
    }
    assert_eq!(
        idx.matching_docs(&[], Excluded(T(b"a")), Included(T(b"a\xff")))
            .unwrap(),
        [2, 3, 4]
    );
    assert_eq!(
        idx.matching_docs(&[T(b"a\0"), T(b"x")], Unbounded, Unbounded)
            .unwrap(),
        [2]
    );
    assert_eq!(
        idx.matching_docs(&[T(b"a")], Included(T(b"x")), Included(T(b"x")))
            .unwrap(),
        [1]
    );
}

#[test]
fn grouped_postings_accept_out_of_order_and_wide_ids_and_release_prefixes() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    let doc_ids = [4, 2, u64::MAX, u64::from(u32::MAX) + 1, 1];
    let row = [T(b"shared"), N(-32.)];
    for id in doc_ids {
        assert!(idx.insert(id, &row).unwrap().is_some());
        assert_eq!(idx.insert(id, &row).unwrap(), None);
    }
    assert_eq!(idx.num_prefixes(), 1);
    assert_eq!(
        idx.matching_docs(&[], Unbounded, Unbounded).unwrap(),
        [1, 2, 4, u64::from(u32::MAX) + 1, u64::MAX]
    );
    for id in doc_ids {
        let collected = retire(&mut idx, [id]);
        assert_eq!(
            collected,
            Collected {
                pairs: 1,
                bytes: idx.prefix(&[T(b"shared")]).unwrap().len() + 8,
                stale: 0
            }
        );
    }
    assert!(idx.is_empty());
    assert_eq!(idx.num_prefixes(), 0);
    idx.insert(4, &row).unwrap();
    assert_eq!(idx.matching_docs(&row, Unbounded, Unbounded).unwrap(), [4]);
}

#[test]
fn collecting_a_document_removes_every_one_of_its_values() {
    let mut idx = TupleIndex::new(vec![Kind::Numeric]).unwrap();
    let doc = 8;
    for n in 0..200 {
        idx.insert(doc, &[N(f64::from(n))]).unwrap();
    }
    idx.insert(9, &[N(1.)]).unwrap();
    assert_eq!(idx.len(), 201);

    let collected = retire(&mut idx, [doc]);
    assert_eq!(collected.pairs, 200);
    assert_eq!(collected.bytes, 200 * 8);
    assert_eq!(idx.len(), 1);
    assert_eq!(idx.matching_docs(&[], Unbounded, Unbounded).unwrap(), [9]);

    assert_eq!(
        retire(&mut idx, [doc]),
        Collected::default(),
        "a second pass finds nothing"
    );
}

#[test]
fn distinct_tuples_with_shared_prefixes_keep_logical_key_order_and_interval_edges() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Tag, Kind::Numeric]).unwrap();
    let metrics: [&[u8]; 4] = [b"zz", b"a\0", b"a", b""];
    let periods: [&[u8]; 3] = [b"q3", b"q", b"q\xff"];
    let mut oracle = Vec::new();
    for id in (0..240).rev() {
        for (i, metric) in metrics.iter().enumerate() {
            let period = periods[((id as usize) + i) % 3];
            let value = (id as f64 - 120.) * 1.23456789;
            idx.insert(id, &[T(metric), T(period), N(value)]).unwrap();
            oracle.push((id, *metric, period));
        }
    }
    assert_eq!(idx.num_prefixes(), metrics.len() * periods.len());
    let selected = |idx: &TupleIndex| {
        let groups: Vec<_> = idx
            .groups(&[T(b"a")], Excluded(T(b"q")), Included(T(b"q\xff")))
            .unwrap()
            .map(|g| g.key().prefix.to_vec())
            .collect();
        let docs = idx
            .matching_docs(&[T(b"a")], Excluded(T(b"q")), Included(T(b"q\xff")))
            .unwrap();
        (groups, docs)
    };
    let expected_groups: Vec<Vec<u8>> = [b"q3".as_slice(), b"q\xff"]
        .map(|p| idx.prefix(&[T(b"a"), T(p)]).unwrap())
        .to_vec();
    let expected = |after_removal: bool| {
        let docs: BTreeSet<u64> = oracle
            .iter()
            .filter(|(id, m, p)| {
                *m == b"a"
                    && *p > b"q".as_slice()
                    && *p <= b"q\xff".as_slice()
                    && (!after_removal || id % 2 == 0)
            })
            .map(|(id, _, _)| *id)
            .collect();
        (
            expected_groups.clone(),
            docs.into_iter().collect::<Vec<_>>(),
        )
    };
    assert_eq!(selected(&idx), expected(false));
    retire(&mut idx, (1..240).step_by(2));
    assert_eq!(selected(&idx), expected(true));
    assert_eq!(idx.len(), 480);
}

#[test]
fn malformed_rows_do_not_mutate_the_index() {
    let mut idx = TupleIndex::new(vec![Kind::Numeric]).unwrap();
    assert_eq!(idx.insert(1, &[]), Err(Error::InvalidArity));
    assert_eq!(idx.insert(1, &[T(b"v")]), Err(Error::WrongType));
    assert_eq!(idx.insert(1, &[N(f64::NAN)]), Err(Error::NaN));
    assert!(
        idx.matching_docs(&[], Unbounded, Unbounded)
            .unwrap()
            .is_empty()
    );
    assert!(idx.prefixes.is_empty());
    assert!(
        idx.groups(&[], Included(N(f64::NAN)), Unbounded).is_err(),
        "a NaN bound is rejected"
    );
}

#[test]
fn a_run_stays_inline_until_it_outgrows_the_limit() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    for doc in 0..INLINE_MAX as u64 {
        idx.insert(doc, &[T(b"p"), N(doc as f64)]).unwrap();
    }
    assert_eq!(run(&idx, &[T(b"p")]).leaf_sizes(), None);
    idx.insert(99, &[T(b"p"), N(0.5)]).unwrap();
    assert_eq!(
        run(&idx, &[T(b"p")]).leaf_sizes(),
        Some(vec![INLINE_MAX + 1])
    );
    let mut expected: Vec<u64> = (0..INLINE_MAX as u64).collect();
    expected.push(99);
    assert_eq!(
        idx.matching_docs(&[T(b"p")], Unbounded, Unbounded).unwrap(),
        expected
    );
}

#[test]
fn a_leaf_splits_at_its_median_value() {
    let mut idx = TupleIndex::new(vec![Kind::Numeric]).unwrap();
    let n = LEAF_MAX as u64;
    for doc in 0..=n {
        // Values descend as IDs ascend, so each half by value is spread over all IDs.
        idx.insert(doc, &[N((n - doc) as f64)]).unwrap();
    }
    let sizes = run(&idx, &[]).leaf_sizes().unwrap();
    assert_eq!(sizes.len(), 2, "{sizes:?}");
    assert_eq!(sizes.iter().sum::<usize>(), LEAF_MAX + 1);
    assert!(sizes.iter().all(|&s| s >= LEAF_MAX / 2), "{sizes:?}");

    // One boundary between the leaves; every bound pair around it reads exactly.
    let split = sizes[0] as f64;
    for lo in [split - 1., split - 0.5, split, split + 0.5] {
        for hi in [split - 1., split, split + 1.] {
            for (lo, hi) in [
                (Included(lo), Included(hi)),
                (Excluded(lo), Included(hi)),
                (Included(lo), Excluded(hi)),
                (Excluded(lo), Excluded(hi)),
            ] {
                let mut expected: Vec<u64> = (0..=n)
                    .filter(|doc| within((n - doc) as f64, lo, hi))
                    .collect();
                expected.sort_unstable();
                let got: Vec<u64> = drain(stream(&idx, &[], range(lo, hi)))
                    .into_iter()
                    .map(|(doc, value)| {
                        assert_eq!(value, (n - doc) as f64);
                        doc
                    })
                    .collect();
                assert_eq!(got, expected, "{lo:?} {hi:?}");
            }
        }
    }
}

#[test]
fn a_single_value_leaf_splits_by_position() {
    let mut idx = TupleIndex::new(vec![Kind::Numeric]).unwrap();
    let n = 3 * LEAF_MAX as u64;
    for doc in 0..n {
        idx.insert(doc, &[N(7.)]).unwrap();
    }
    let sizes = run(&idx, &[]).leaf_sizes().unwrap();
    assert!(sizes.len() >= 3, "{sizes:?}");
    // Every leaf may hold the value; duplicates are still found and refused.
    for doc in [0, n / 2, n - 1] {
        assert_eq!(idx.insert(doc, &[N(7.)]).unwrap(), None);
    }
    assert_eq!(idx.len(), n as usize);
    let s = stream(&idx, &[], range(Included(7.), Included(7.)));
    assert_eq!(s.estimate(), n as usize);
    assert_eq!(drain(s).len(), n as usize);
}

#[test]
fn skip_to_lands_on_the_first_match_across_leaves_and_chunks() {
    let mut idx = TupleIndex::new(vec![Kind::Numeric]).unwrap();
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mut model = BTreeMap::<u64, Vec<f64>>::new();
    for doc in (0..20_000u64).filter(|d| d % 3 != 0) {
        // Some documents have several values.
        for _ in 0..=rng.below(3) {
            let value = rng.below(1000) as f64;
            if idx.insert(doc, &[N(value)]).unwrap().is_some() {
                model.entry(doc).or_default().push(value);
            }
        }
    }
    assert!(run(&idx, &[]).leaf_sizes().unwrap().len() > 4);
    for (lo, hi) in [
        (Unbounded, Unbounded),
        (Included(100.), Excluded(900.)),
        (Excluded(500.), Included(510.)),
        (Included(999.), Unbounded),
    ] {
        let matching: Vec<(u64, &Vec<f64>)> = model
            .iter()
            .filter(|(_, vs)| vs.iter().any(|v| within(*v, lo, hi)))
            .map(|(d, vs)| (*d, vs))
            .collect();
        let mut s = stream(&idx, &[], range(lo, hi));
        if matches!((lo, hi), (Unbounded, Unbounded)) {
            assert!(s.estimate() >= matching.len());
        }
        let mut target = 0;
        let mut seen = 0;
        loop {
            target += 1 + rng.below(40);
            let got = s.skip_to(target);
            let expected = matching.iter().find(|(d, _)| *d >= target);
            assert_eq!(got, expected.map(|(d, _)| *d), "{lo:?} {hi:?} {target}");
            let Some((doc, values)) = expected else {
                break;
            };
            let value = s.value().unwrap();
            assert!(values.contains(&value) && within(value, lo, hi));
            seen += 1;
            target = *doc;
            // Interleave reads, which continue after the skipped-to document.
            if rng.below(2) == 0 {
                let next = matching.iter().find(|(d, _)| *d > *doc).map(|(d, _)| *d);
                assert_eq!(s.next(), next);
                if let Some(next) = next {
                    target = next;
                }
            }
        }
        assert!(seen > 0);
        assert!(s.is_empty());
        assert_eq!(s.next(), None);
        s.rewind();
        assert_eq!(
            std::iter::from_fn(|| s.next()).count(),
            matching.len(),
            "a rewound stream reads everything again"
        );
    }
}

#[test]
fn a_document_with_several_matching_values_yields_one_of_them_once() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    // Enough documents for several leaves, each with values spread across them.
    for doc in 0..3 * LEAF_MAX as u64 {
        for value in [doc % 100, 100 + doc % 100, 200 + doc % 100] {
            idx.insert(doc, &[T(b"m"), N(value as f64)]).unwrap();
        }
    }
    let leaves = run(&idx, &[T(b"m")]).leaf_sizes().unwrap();
    assert!(leaves.len() >= 3, "{leaves:?}");
    for (lo, hi) in [(50., 250.), (150., 160.), (0., 300.)] {
        let got = drain(stream(&idx, &[T(b"m")], range(Included(lo), Included(hi))));
        let docs: Vec<u64> = got.iter().map(|(d, _)| *d).collect();
        let expected: Vec<u64> = (0..3 * LEAF_MAX as u64)
            .filter(|doc| {
                [doc % 100, 100 + doc % 100, 200 + doc % 100]
                    .iter()
                    .any(|&v| within(v as f64, Included(lo), Included(hi)))
            })
            .collect();
        assert_eq!(docs, expected, "{lo} {hi}");
        for (doc, value) in got {
            assert!((lo..=hi).contains(&value), "{doc} {value}");
            assert_eq!(
                value as u64 % 100,
                doc % 100,
                "the value is one of the document's"
            );
        }
    }
}

#[test]
fn a_stream_keeps_its_snapshot_while_the_index_changes() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    let n = 2 * LEAF_MAX as u64;
    for doc in 1..=n {
        idx.insert(doc, &[T(b"m"), N((doc % 500) as f64)]).unwrap();
    }
    let mut s = stream(&idx, &[T(b"m")], NumericRange::ALL);
    assert_eq!(s.next(), Some(1));
    // As a writer would between two cursor reads: retire some read and some unread documents,
    // and add new ones, splitting and copying the leaves the stream holds.
    retire(&mut idx, (1..=n).step_by(2));
    for doc in n + 1..=2 * n {
        idx.insert(doc, &[T(b"m"), N((doc % 500) as f64)]).unwrap();
    }
    for doc in 2..=n {
        assert_eq!(s.next(), Some(doc));
        assert_eq!(s.value(), Some((doc % 500) as f64));
    }
    assert_eq!(
        s.next(),
        None,
        "documents added after the snapshot are not read"
    );
    let now: Vec<u64> = (2..=n).step_by(2).chain(n + 1..=2 * n).collect();
    assert_eq!(
        idx.matching_docs(&[T(b"m")], Unbounded, Unbounded).unwrap(),
        now
    );
}

#[test]
fn retirement_removes_postings_from_any_chunk_and_leaf() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    let mut rng = Rng(42);
    let mut model = BTreeMap::<u64, BTreeSet<u64>>::new();
    // Out-of-order IDs exercise the insertion path into earlier chunks.
    let mut docs: Vec<u64> = (1..6000).collect();
    for i in (1..docs.len()).rev() {
        docs.swap(i, rng.below(i as u64 + 1) as usize);
    }
    for &doc in &docs {
        for _ in 0..=rng.below(2) {
            let value = rng.below(3000);
            if idx
                .insert(doc, &[T(b"m"), N(value as f64)])
                .unwrap()
                .is_some()
            {
                model.entry(doc).or_default().insert(value);
            }
        }
    }
    let check = |idx: &TupleIndex, model: &BTreeMap<u64, BTreeSet<u64>>| {
        let mut entries = run(idx, &[T(b"m")]).entries(true);
        entries.sort_unstable();
        let expected: Vec<(u64, u64)> = model
            .iter()
            .flat_map(|(d, vs)| vs.iter().map(|v| (*d, encode(*v as f64).unwrap())))
            .collect();
        assert_eq!(entries, expected);
        for (lo, hi) in [(0., 3000.), (1000., 1500.), (2999., 2999.)] {
            let expected: Vec<u64> = model
                .iter()
                .filter(|(_, vs)| vs.iter().any(|&v| (lo..=hi).contains(&(v as f64))))
                .map(|(d, _)| *d)
                .collect();
            let got: Vec<u64> = drain(stream(idx, &[T(b"m")], range(Included(lo), Included(hi))))
                .into_iter()
                .map(|(d, _)| d)
                .collect();
            assert_eq!(got, expected, "{lo} {hi}");
        }
    };
    check(&idx, &model);
    let retired: Vec<u64> = docs.iter().copied().step_by(3).collect();
    let expected: usize = retired
        .iter()
        .map(|doc| model.remove(doc).map_or(0, |vs| vs.len()))
        .sum();
    assert_eq!(retire(&mut idx, retired).pairs, expected);
    check(&idx, &model);
    retire(&mut idx, docs.iter().copied());
    assert!(idx.is_empty());
    assert_eq!(idx.num_prefixes(), 0);
}

#[test]
fn tag_final_components_keep_one_doc_run_per_tag() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Tag]).unwrap();
    for doc in 0..(LEAF_MAX as u64 + 10) {
        idx.insert(
            doc,
            &[T(b"red"), T(if doc % 2 == 0 { b"steel" } else { b"wood" })],
        )
        .unwrap();
        assert_eq!(
            idx.insert(doc, &[T(b"red"), T(b"steel")])
                .unwrap()
                .is_some(),
            doc % 2 == 1
        );
    }
    assert_eq!(
        idx.num_prefixes(),
        1,
        "a prefix is the routing path, not the full tuple"
    );
    let groups: Vec<Vec<u8>> = idx
        .groups(&[T(b"red")], Unbounded, Unbounded)
        .unwrap()
        .map(|g| g.key().suffix.to_vec())
        .collect();
    assert_eq!(groups.len(), 2);
    assert_eq!(
        idx.matching_docs(&[T(b"red"), T(b"steel")], Unbounded, Unbounded)
            .unwrap()
            .len(),
        LEAF_MAX + 10
    );
    let before = idx.len();
    let collected = retire(&mut idx, 0..(LEAF_MAX as u64 + 10));
    assert_eq!(collected.pairs, before);
    assert!(idx.is_empty());
    assert_eq!(idx.num_prefixes(), 0);
}

#[test]
fn chunk_sized_leaves_are_decoded_into_one_shared_cursor() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    for p in 0..50u8 {
        for doc in 0..(CHUNK as u64) {
            idx.insert(doc * 50 + u64::from(p), &[T(&[b'a' + p % 26, p]), N(1.)])
                .unwrap();
        }
    }
    let mut builder = StreamBuilder::new();
    for group in idx.groups(&[], Unbounded, Unbounded).unwrap() {
        group.add_to(&mut builder, NumericRange::ALL);
    }
    let s = builder.build();
    assert_eq!(s.num_cursors(), 1);
    assert_eq!(drain(s).len(), 50 * CHUNK);
}

#[test]
fn a_model_of_random_writes_agrees_with_every_read() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    let mut rng = Rng(7);
    let mut model = BTreeMap::<u64, BTreeSet<(u8, u64)>>::new();
    // Document IDs are never reused, so a retired one is not written again.
    let mut retired = BTreeSet::new();
    for round in 0..40 {
        let mut dead = BTreeSet::new();
        for _ in 0..500 {
            let doc = rng.below(4000);
            if retired.contains(&doc) {
                continue;
            }
            if model.contains_key(&doc) && rng.below(3) == 0 {
                dead.insert(doc);
                retired.insert(doc);
                model.remove(&doc);
                continue;
            }
            let prefix = rng.below(3) as u8;
            // Narrow value ranges force identical values and leaves split by position.
            let value = rng.below(if round % 2 == 0 { 5 } else { 5000 });
            let fresh = idx
                .insert(doc, &[T(&[prefix]), N(value as f64)])
                .unwrap()
                .is_some();
            assert_eq!(fresh, model.entry(doc).or_default().insert((prefix, value)));
        }
        retire(&mut idx, dead);
        let pairs: usize = model.values().map(BTreeSet::len).sum();
        assert_eq!(idx.len(), pairs);
        let lo = rng.below(5000) as f64;
        let hi = lo + rng.below(2000) as f64;
        for prefix in 0..3u8 {
            let expected: Vec<u64> = model
                .iter()
                .filter(|(_, vs)| {
                    vs.iter()
                        .any(|&(p, v)| p == prefix && (lo..hi).contains(&(v as f64)))
                })
                .map(|(d, _)| *d)
                .collect();
            let got = idx
                .matching_docs(&[T(&[prefix])], Included(N(lo)), Excluded(N(hi)))
                .unwrap();
            assert_eq!(got, expected, "round {round} prefix {prefix}");
        }
    }
}

#[test]
fn a_shrunken_run_returns_inline() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    for doc in 0..=INLINE_MAX as u64 {
        idx.insert(doc, &[T(b"p"), N(doc as f64)]).unwrap();
    }
    assert!(run(&idx, &[T(b"p")]).leaf_sizes().is_some());
    let removed = INLINE_MAX as u64 / 2 + 1;
    retire(&mut idx, 0..removed);
    assert_eq!(
        run(&idx, &[T(b"p")]).leaf_sizes(),
        None,
        "a single small leaf turns back into an inline run"
    );
    assert_eq!(
        idx.matching_docs(&[T(b"p")], Unbounded, Unbounded).unwrap(),
        (removed..=INLINE_MAX as u64).collect::<Vec<_>>()
    );
}

#[test]
fn small_leaves_merge_after_retirement() {
    let mut idx = TupleIndex::new(vec![Kind::Numeric]).unwrap();
    let n = LEAF_MAX as u64;
    for doc in 0..=n {
        idx.insert(doc, &[N((n - doc) as f64)]).unwrap();
    }
    assert_eq!(run(&idx, &[]).leaf_sizes().unwrap().len(), 2);
    // Removing most of both leaves merges what is left into one.
    let keep = LEAF_MERGE_BELOW as u64 / 2;
    retire(&mut idx, keep..n - keep);
    assert_eq!(
        run(&idx, &[]).leaf_sizes().unwrap(),
        [2 * keep as usize + 1],
        "the two small leaves merge"
    );
    let remaining: Vec<u64> = (0..keep).chain(n - keep..=n).collect();
    assert_eq!(
        idx.matching_docs(&[], Unbounded, Unbounded).unwrap(),
        remaining
    );
    let values: Vec<f64> = drain(stream(&idx, &[], NumericRange::ALL))
        .into_iter()
        .map(|(_, v)| v)
        .collect();
    assert_eq!(values.len(), remaining.len());
}

/// The deltas of every posting list `live` finds a gone document in, in key order.
fn scan_all(idx: &TupleIndex, live: &impl Liveness) -> Vec<RunDelta> {
    let mut snapshots = Vec::new();
    assert!(!idx.snapshot_after(&mut GcCursor::default(), live, || false, &mut snapshots));
    snapshots.into_iter().filter_map(|s| s.scan(live)).collect()
}

fn dead_entries(delta: &RunDelta) -> Vec<Entry> {
    match &delta.dead {
        Dead::Inline(entries) => entries.clone(),
        Dead::Leaves(leaves) => {
            let mut all: Vec<Entry> = leaves.iter().flat_map(|l| l.entries.clone()).collect();
            all.sort_unstable();
            all
        }
    }
}

#[test]
fn a_scan_finds_the_dead_entries_of_inline_runs_chunks_and_leaves() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    // `small` stays inline, `chunked` is one leaf of several chunks, `wide` has several leaves.
    for doc in 0..5 {
        idx.insert(doc, &[T(b"small"), N(doc as f64)]).unwrap();
    }
    for doc in 0..(3 * CHUNK as u64 + 7) {
        idx.insert(doc, &[T(b"chunked"), N((doc % 11) as f64)])
            .unwrap();
    }
    let wide = 2 * LEAF_MAX as u64 + 5;
    for doc in 0..wide {
        idx.insert(doc, &[T(b"wide"), N((wide - doc) as f64)])
            .unwrap();
    }
    assert_eq!(run(&idx, &[T(b"small")]).leaf_sizes(), None);
    assert_eq!(run(&idx, &[T(b"chunked")]).leaf_sizes().unwrap().len(), 1);
    assert!(run(&idx, &[T(b"wide")]).leaf_sizes().unwrap().len() > 1);

    let live = |doc: u64| doc % 7 != 3;
    let deltas = scan_all(&idx, &live);
    assert_eq!(deltas.len(), 3);
    for (delta, name, count) in [
        (&deltas[0], "chunked", 3 * CHUNK as u64 + 7),
        (&deltas[1], "small", 5),
        (&deltas[2], "wide", wide),
    ] {
        assert_eq!(delta.prefix, idx.prefix(&[T(name.as_bytes())]).unwrap());
        assert!(delta.tag.is_empty());
        let expected: Vec<u64> = (0..count).filter(|d| d % 7 == 3).collect();
        let found: Vec<u64> = dead_entries(delta).iter().map(|e| e.0).collect();
        assert_eq!(found, expected, "{name}");
        assert_eq!(delta.num_dead(), expected.len());
        assert_eq!(
            delta.doc_span(),
            Some((expected[0], *expected.last().unwrap()))
        );
    }
    assert!(matches!(deltas[1].dead, Dead::Inline(_)));
    let Dead::Leaves(leaves) = &deltas[2].dead else {
        panic!("a leaf run");
    };
    assert!(leaves.len() > 1, "dead entries sit in every leaf");
    assert!(leaves.windows(2).all(|w| w[0].index < w[1].index));

    // What the scan found is exactly what applying removes.
    let mut total = Collected::default();
    for delta in &deltas {
        total.add(idx.apply(delta));
    }
    assert_eq!(total.pairs, deltas.iter().map(RunDelta::num_dead).sum());
    assert_eq!(total.stale, 0);
    assert_eq!(idx.len(), 5 + 3 * CHUNK + 7 + wide as usize - total.pairs);
    assert!(scan_all(&idx, &live).is_empty(), "nothing is left to find");
}

#[test]
fn a_document_straddling_chunks_is_collected_from_all_of_them() {
    let mut idx = TupleIndex::new(vec![Kind::Numeric]).unwrap();
    for doc in 1..4 {
        idx.insert(doc, &[N(doc as f64)]).unwrap();
    }
    // Enough values for document 5 to span several chunks of the one leaf.
    for value in 0..3 * CHUNK as u64 {
        idx.insert(5, &[N(100. + value as f64)]).unwrap();
    }
    for doc in 6..9 {
        idx.insert(doc, &[N(doc as f64)]).unwrap();
    }
    for doc in [1, 5, 7] {
        idx.insert(doc, &[N(1000. + doc as f64)]).unwrap();
    }
    assert_eq!(run(&idx, &[]).leaf_sizes().unwrap().len(), 1);

    let collected = retire(&mut idx, [5]);
    assert_eq!(collected.pairs, 3 * CHUNK + 1);
    assert_eq!(
        idx.matching_docs(&[], Unbounded, Unbounded).unwrap(),
        [1, 2, 3, 6, 7, 8]
    );
    let entries = run(&idx, &[]).entries(true);
    assert_eq!(entries.len(), idx.len());
    assert!(entries.iter().all(|e| e.0 != 5));
    assert!(entries.is_sorted_by_key(|e| e.0), "document order is kept");
}

#[test]
fn a_delta_for_a_leaf_that_changed_since_its_scan_is_skipped() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    let n = LEAF_MAX as u64 + 500;
    for doc in 0..n {
        idx.insert(doc, &[T(b"m"), N((doc % 300) as f64)]).unwrap();
    }
    let before = idx.matching_docs(&[T(b"m")], Unbounded, Unbounded).unwrap();
    let live = |doc: u64| !doc.is_multiple_of(5);
    let deltas = scan_all(&idx, &live);
    assert_eq!(deltas.len(), 1);

    // Another cycle removes other documents first, which rewrites the leaves.
    let other = retire(&mut idx, (0..n).filter(|d| d % 5 == 1));
    assert!(other.pairs > 0);

    let applied = idx.apply(&deltas[0]);
    assert_eq!(
        applied.pairs, 0,
        "the leaves are not the ones that were scanned"
    );
    assert!(applied.stale > 0);
    let after = idx.matching_docs(&[T(b"m")], Unbounded, Unbounded).unwrap();
    assert!(after.iter().any(|d| d % 5 == 0), "nothing was removed");
    assert_eq!(after.len(), before.len() - other.pairs);

    // The next scan sees the new generations and collects.
    let again = idx.collect_garbage(&live);
    assert_eq!(again.pairs, (0..n).filter(|d| d % 5 == 0).count());
    assert_eq!(again.stale, 0);
}

#[test]
fn appending_does_not_invalidate_a_scanned_leaf() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    let n = LEAF_MAX as u64 / 2;
    for doc in 0..n {
        idx.insert(doc, &[T(b"m"), N((doc % 300) as f64)]).unwrap();
    }
    let live = |doc: u64| !doc.is_multiple_of(4);
    let deltas = scan_all(&idx, &live);
    for doc in n..n + 100 {
        idx.insert(doc, &[T(b"m"), N(5.)]).unwrap();
    }
    let applied = idx.apply(&deltas[0]);
    assert_eq!(applied.stale, 0);
    assert_eq!(applied.pairs, (0..n).filter(|d| d % 4 == 0).count());
    assert_eq!(idx.len(), (n as usize - applied.pairs) + 100);
}

#[test]
fn a_stale_inline_delta_is_skipped_after_the_run_grew_into_leaves() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    for doc in 0..INLINE_MAX as u64 {
        idx.insert(doc, &[T(b"p"), N(doc as f64)]).unwrap();
    }
    let live = |doc: u64| doc != 2;
    let deltas = scan_all(&idx, &live);
    assert!(matches!(deltas[0].dead, Dead::Inline(_)));
    idx.insert(99, &[T(b"p"), N(99.)]).unwrap();
    assert!(run(&idx, &[T(b"p")]).leaf_sizes().is_some());
    let applied = idx.apply(&deltas[0]);
    assert_eq!((applied.pairs, applied.stale), (0, 1));
    assert_eq!(idx.collect_garbage(&live).pairs, 1);
}

#[test]
fn a_scan_resumes_after_the_last_prefix_it_visited() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    for p in 0..20u8 {
        for doc in 0..3 {
            idx.insert(doc, &[T(&[b'a' + p]), N(1.)]).unwrap();
        }
    }
    let live = |_: u64| false;
    let mut cursor = GcCursor::default();
    let mut seen = Vec::new();
    let mut rounds = 0;
    loop {
        let mut found = Vec::new();
        let mut visited = 0;
        let more = idx.snapshot_after(
            &mut cursor,
            &live,
            || {
                visited += 1;
                visited == 3
            },
            &mut found,
        );
        assert!(found.len() <= 3);
        seen.extend(
            found
                .into_iter()
                .filter_map(|s| s.scan(&live))
                .map(|d| d.prefix),
        );
        rounds += 1;
        if !more {
            break;
        }
    }
    assert_eq!(rounds, 7);
    let expected: Vec<Vec<u8>> = (0..20u8)
        .map(|p| idx.prefix(&[T(&[b'a' + p])]).unwrap())
        .collect();
    assert_eq!(seen, expected, "every prefix once, in key order");
}

/// A [`Liveness`] that counts the documents it was asked about.
struct Counting(std::cell::Cell<usize>);

impl Liveness for Counting {
    fn exists(&self, _: u64) -> bool {
        self.0.set(self.0.get() + 1);
        true
    }

    fn any_gone(&self, _: u64, _: u64) -> bool {
        false
    }
}

#[test]
fn a_range_with_no_gone_document_is_not_decoded() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    for doc in 0..2 * LEAF_MAX as u64 {
        idx.insert(doc, &[T(b"wide"), N((doc % 1000) as f64)])
            .unwrap();
    }
    let live = Counting(std::cell::Cell::new(0));
    assert!(scan_all(&idx, &live).is_empty());
    assert_eq!(live.0.get(), 0, "no chunk was read");
}

#[test]
fn emptied_tags_and_prefixes_are_dropped() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Tag]).unwrap();
    // One tag run stays inline, the other becomes leaves.
    for doc in 0..3 {
        idx.insert(doc, &[T(b"red"), T(b"steel")]).unwrap();
    }
    for doc in 0..(LEAF_MAX as u64 + 10) {
        idx.insert(doc, &[T(b"red"), T(b"wood")]).unwrap();
    }
    idx.insert(5000, &[T(b"blue"), T(b"steel")]).unwrap();
    let groups = |idx: &TupleIndex, prefix: &[Value<'_>]| {
        idx.groups(prefix, Unbounded, Unbounded).unwrap().count()
    };
    assert_eq!(groups(&idx, &[T(b"red")]), 2);

    // Document 0..3 hold both tags; retiring the run of "steel" drops only that tag.
    let collected = retire(&mut idx, 0..3);
    assert_eq!(collected.pairs, 6);
    assert_eq!(groups(&idx, &[T(b"red")]), 1);
    assert_eq!(idx.num_prefixes(), 2);

    // The rest empties the prefix of "red".
    retire(&mut idx, 3..LEAF_MAX as u64 + 10);
    assert_eq!(groups(&idx, &[T(b"red")]), 0);
    assert_eq!(idx.num_prefixes(), 1);
    assert_eq!(idx.len(), 1);

    retire(&mut idx, [5000]);
    assert!(idx.is_empty());
    assert_eq!(idx.num_prefixes(), 0);
}

#[test]
fn tag_runs_of_leaves_are_collected() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Tag]).unwrap();
    let n = 2 * LEAF_MAX as u64;
    for doc in 0..n {
        idx.insert(doc, &[T(b"red"), T(b"steel")]).unwrap();
    }
    let collected = retire(&mut idx, (0..n).filter(|d| d % 3 != 0));
    let kept: Vec<u64> = (0..n).filter(|d| d % 3 == 0).collect();
    assert_eq!(collected.pairs, n as usize - kept.len());
    assert_eq!(
        collected.bytes,
        collected.pairs * (idx.prefix(&[T(b"red")]).unwrap().len() + b"steel\0\0".len())
    );
    assert_eq!(
        idx.matching_docs(&[T(b"red"), T(b"steel")], Unbounded, Unbounded)
            .unwrap(),
        kept
    );
}

#[test]
fn a_suspended_stream_reads_the_leaves_it_held_after_they_are_collected() {
    let mut idx = TupleIndex::new(vec![Kind::Tag, Kind::Numeric]).unwrap();
    let n = 3 * LEAF_MAX as u64;
    for doc in 1..=n {
        idx.insert(doc, &[T(b"m"), N((doc % 700) as f64)]).unwrap();
    }
    let mut s = stream(&idx, &[T(b"m")], NumericRange::ALL);
    assert_eq!(s.next(), Some(1));
    // Collect most of what the stream has yet to read, merging and demoting leaves it holds.
    retire(&mut idx, (2..=n).filter(|d| d % 50 != 0));
    for doc in (2..=n).filter(|d| d % 50 != 0).take(5) {
        assert_eq!(s.next(), Some(doc), "the snapshot still has it");
        assert_eq!(s.value(), Some((doc % 700) as f64));
    }
    let now: Vec<u64> = std::iter::once(1)
        .chain((2..=n).filter(|d| d % 50 == 0))
        .collect();
    assert_eq!(
        idx.matching_docs(&[T(b"m")], Unbounded, Unbounded).unwrap(),
        now
    );
}

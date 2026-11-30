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
        let mut removed = 0;
        idx.remove_document(id, |key| {
            assert_eq!(read_numeric(key.suffix), Some(-32.));
            assert_eq!(read_tag(key.prefix).unwrap().0.as_ref(), b"shared");
            removed += 1;
        });
        assert_eq!(removed, 1);
    }
    assert!(idx.is_empty());
    assert_eq!(idx.num_prefixes(), 0);
    assert!(idx.prefix_by_id.is_empty());
    assert!(idx.by_document.is_empty());
    idx.insert(4, &row).unwrap();
    assert_eq!(idx.matching_docs(&row, Unbounded, Unbounded).unwrap(), [4]);
}

#[test]
fn completing_a_bulk_load_releases_substantial_reverse_capacity() {
    let mut idx = TupleIndex::new(vec![Kind::Numeric]).unwrap();
    let doc = 8;
    for n in 0..200 {
        idx.insert(doc, &[N(f64::from(n))]).unwrap();
    }
    let reverse = idx.by_document.get_mut(&doc).unwrap();
    reverse.reserve(1024);
    let before = reverse.capacity();
    idx.finish_initial_document(doc);
    assert!(idx.by_document[&doc].capacity() < before);
    assert_eq!(idx.len(), 200);
    assert!(idx.contains_document(doc));

    // A later append and eventual removal use exactly the same encoded references.
    idx.insert(doc, &[N(500.)]).unwrap();
    let mut removed = 0;
    idx.remove_document(doc, |_| removed += 1);
    assert_eq!(removed, 201);
    assert!(!idx.contains_document(doc));
    assert_eq!(idx.num_prefixes(), 0);

    idx.insert(doc, &[N(1.)]).unwrap();
    let tiny_capacity = idx.by_document[&doc].capacity();
    idx.finish_initial_document(doc);
    assert_eq!(idx.by_document[&doc].capacity(), tiny_capacity);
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
    for id in (1..240).step_by(2) {
        idx.remove_document(id, |_| {});
    }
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
    for doc in (1..=n).step_by(2) {
        idx.remove_document(doc, |_| {});
    }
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
    for &doc in docs.iter().step_by(3) {
        let mut removed = 0;
        idx.remove_document(doc, |key| {
            assert_eq!(key.suffix.len(), 8);
            removed += 1;
        });
        assert_eq!(removed, model.remove(&doc).map_or(0, |vs| vs.len()));
    }
    check(&idx, &model);
    for &doc in &docs {
        idx.remove_document(doc, |_| {});
    }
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
    for doc in 0..(LEAF_MAX as u64 + 10) {
        idx.remove_document(doc, |key| assert!(!key.suffix.is_empty()));
    }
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
    for round in 0..40 {
        for _ in 0..500 {
            let doc = rng.below(4000);
            if model.contains_key(&doc) && rng.below(3) == 0 {
                idx.remove_document(doc, |_| {});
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
    for doc in 0..removed {
        idx.remove_document(doc, |_| {});
    }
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
    for doc in keep..n - keep {
        idx.remove_document(doc, |_| {});
    }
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

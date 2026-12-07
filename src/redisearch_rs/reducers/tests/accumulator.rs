/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `STDDEV`, `FIRST_VALUE`, `COUNT_DISTINCT`,
//! `COUNT_DISTINCTISH`, `HLL`, `HLL_SUM`, `RANDOM_SAMPLE` and `TOLIST`, driven
//! through [`AccumulatorReducer`] the way the grouper drives them.

extern crate redisearch_rs;

redis_mock::mock_or_stub_missing_redis_c_symbols!();

use reducers::accumulator::{Accumulator, AccumulatorReducer};
use reducers::count::Count;
use reducers::count_distinct::CountDistinct;
use reducers::count_distinctish::{CountDistinctish, HllSum, Output};
use reducers::first_value::{Direction, FirstValue, SortBy};
use reducers::min_max::{Extreme, MinMax};
use reducers::random_sample::RandomSample;
use reducers::std_dev::StdDev;
use reducers::sum::{Sum, SumMode};
use reducers::to_list::ToList;
use rlookup::{RLookupKey, RLookupKeyFlags, RLookupRow};
use value::{SharedValue, Value};

fn key() -> RLookupKey<'static> {
    RLookupKey::new(c"price", RLookupKeyFlags::empty())
}

/// Reduces one group made of one row per entry of `rows`, each row holding a
/// value per key; `None` leaves the row without that key.
fn reduce_rows<A: Accumulator, const N: usize>(
    accumulator: A,
    keys: [&RLookupKey; N],
    rows: &[[Option<SharedValue>; N]],
) -> SharedValue {
    let reducer = AccumulatorReducer::new(accumulator);
    let state = reducer.new_state();
    for values in rows {
        let mut row = RLookupRow::new();
        for (key, value) in keys.iter().zip(values) {
            if let Some(value) = value {
                row.write_key(key, value.clone());
            }
        }
        reducer.add(state, &row);
    }
    let result = reducer.finalize(state);
    reducer.drop_state(state);
    result
}

/// Reduces one group made of one row per entry of `values`; `None` leaves the
/// row without the property.
fn reduce<A: Accumulator>(accumulator: A, key: &RLookupKey, values: &[Option<SharedValue>]) -> f64 {
    let rows: Vec<_> = values.iter().map(|value| [value.clone()]).collect();
    number(&reduce_rows(accumulator, [key], &rows))
}

fn number(value: &SharedValue) -> f64 {
    match **value {
        Value::Number(result) => result,
        ref other => panic!("expected a number, got {other:?}"),
    }
}

fn num(n: f64) -> Option<SharedValue> {
    Some(SharedValue::new_num(n))
}

fn string(s: &str) -> Option<SharedValue> {
    Some(SharedValue::new_string(s.as_bytes().to_vec()))
}

#[test]
fn count_counts_every_row() {
    let key = key();
    assert_eq!(reduce(Count, &key, &[]), 0.0);
    assert_eq!(reduce(Count, &key, &[num(1.0), None, string("x")]), 3.0);
}

/// Rows whose property is missing or not numeric are skipped; numeric strings count.
#[test]
fn sum_and_avg_skip_non_numeric_rows() {
    let key = key();
    let rows = [num(1.5), None, string("2.5"), string("abc"), num(-1.0)];

    assert_eq!(reduce(Sum::new(&key, SumMode::Sum), &key, &rows), 3.0);
    assert_eq!(reduce(Sum::new(&key, SumMode::Average), &key, &rows), 1.0);
}

#[test]
fn sum_and_avg_of_no_numbers_are_nan() {
    let key = key();
    for mode in [SumMode::Sum, SumMode::Average] {
        assert!(reduce(Sum::new(&key, mode), &key, &[]).is_nan());
        assert!(reduce(Sum::new(&key, mode), &key, &[None, string("abc")]).is_nan());
    }
}

#[test]
fn min_and_max() {
    let key = key();
    let rows = [num(3.0), string("-2"), None, num(7.5), string("abc")];

    assert_eq!(reduce(MinMax::new(&key, Extreme::Min), &key, &rows), -2.0);
    assert_eq!(reduce(MinMax::new(&key, Extreme::Max), &key, &rows), 7.5);
}

#[test]
fn min_and_max_of_no_numbers_are_infinite() {
    let key = key();
    assert_eq!(
        reduce(MinMax::new(&key, Extreme::Min), &key, &[None]),
        f64::INFINITY
    );
    assert_eq!(
        reduce(MinMax::new(&key, Extreme::Max), &key, &[None]),
        f64::NEG_INFINITY
    );
}

/// A NaN replaces the current extreme and is itself replaced by the next number.
#[test]
fn min_and_max_let_nan_through() {
    let key = key();
    for extreme in [Extreme::Min, Extreme::Max] {
        let nan_last = reduce(MinMax::new(&key, extreme), &key, &[num(1.0), num(f64::NAN)]);
        assert!(nan_last.is_nan(), "{extreme:?}");

        let number_after_nan = [num(1.0), num(f64::NAN), num(2.0)];
        let result = reduce(MinMax::new(&key, extreme), &key, &number_after_nan);
        assert_eq!(result, 2.0, "{extreme:?}");
    }
}

#[test]
fn std_dev_is_the_sample_standard_deviation() {
    let key = key();
    let rows = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0].map(num);
    let expected = (32.0_f64 / 7.0).sqrt();
    assert!((reduce(StdDev::new(&key), &key, &rows) - expected).abs() < 1e-12);
}

/// An array contributes each of its numeric elements; other values are skipped.
#[test]
fn std_dev_flattens_arrays_and_skips_non_numeric_values() {
    let key = key();
    let array = SharedValue::new_array([
        SharedValue::new_num(2.0),
        SharedValue::new_string(b"abc".to_vec()),
        SharedValue::new_string(b"4".to_vec()),
    ]);
    let rows = [Some(array), None, string("abc"), num(6.0)];
    assert_eq!(reduce(StdDev::new(&key), &key, &rows), 2.0);
}

/// Only a direct array is flattened: one behind a reference has no number.
#[test]
fn std_dev_does_not_flatten_an_array_behind_a_reference() {
    let key = key();
    let array = SharedValue::new_array([SharedValue::new_num(100.0)]);
    let rows = [
        Some(SharedValue::new(Value::Ref(array))),
        num(1.0),
        num(3.0),
    ];
    assert_eq!(reduce(StdDev::new(&key), &key, &rows), 2.0_f64.sqrt());
}

#[test]
fn std_dev_of_fewer_than_two_numbers_is_zero() {
    let key = key();
    assert_eq!(reduce(StdDev::new(&key), &key, &[]), 0.0);
    assert_eq!(reduce(StdDev::new(&key), &key, &[num(5.0), None]), 0.0);
}

fn std_dev(values: &[f64]) -> f64 {
    let key = key();
    let rows = values.iter().copied().map(num).collect::<Vec<_>>();
    reduce(StdDev::new(&key), &key, &rows)
}

#[test]
fn std_dev_of_constant_groups_is_zero() {
    assert_eq!(std_dev(&[0.0, 0.0, 0.0]), 0.0);
    assert_eq!(std_dev(&[7.5, 7.5, 7.5, 7.5]), 0.0);
}

#[test]
fn std_dev_handles_negative_and_mixed_signs() {
    assert_eq!(std_dev(&[-3.0, -1.0, 1.0]), 2.0);
    assert_eq!(std_dev(&[-1.0, -3.0, -5.0]), 2.0);
}

#[test]
fn std_dev_propagates_nan_once_there_are_two_values() {
    assert_eq!(std_dev(&[f64::NAN]), 0.0);
    assert!(std_dev(&[f64::NAN, 1.0]).is_nan());
    assert!(std_dev(&[1.0, f64::NAN]).is_nan());
    assert!(std_dev(&[1.0, f64::NAN, 3.0]).is_nan());
    assert!(std_dev(&[f64::NAN, f64::NAN]).is_nan());
}

/// An infinity makes the running mean or the squared deviation non-finite, so any
/// group of two or more values containing one reduces to NaN.
#[test]
fn std_dev_with_infinities() {
    assert_eq!(std_dev(&[f64::INFINITY]), 0.0);
    assert_eq!(std_dev(&[f64::NEG_INFINITY]), 0.0);
    assert!(std_dev(&[f64::INFINITY, f64::INFINITY]).is_nan());
    assert!(std_dev(&[f64::NEG_INFINITY, f64::NEG_INFINITY]).is_nan());
    assert!(std_dev(&[f64::INFINITY, 1.0]).is_nan());
    assert!(std_dev(&[1.0, f64::INFINITY]).is_nan());
    assert!(std_dev(&[f64::INFINITY, f64::NEG_INFINITY]).is_nan());
}

/// A numeric string beyond the `f64` range converts to an infinity, which takes
/// part in the calculation rather than being skipped.
#[test]
fn std_dev_counts_numeric_strings_that_overflow_to_infinity() {
    let key = key();
    for overflowing in ["1e309", "-1e309"] {
        let rows = [string(overflowing), num(1.0)];
        assert!(reduce(StdDev::new(&key), &key, &rows).is_nan());
    }
}

#[test]
fn std_dev_with_intermediate_overflow() {
    // The sum of squares overflows to +inf.
    assert_eq!(std_dev(&[0.0, 1e308]), f64::INFINITY);
    // The difference overflows to +inf, so the mean becomes +inf and the sum of
    // squares inf * -inf.
    assert!(std_dev(&[-1e308, 1e308]).is_nan());
}

/// Welford's update stays accurate when the mean dwarfs the spread.
#[test]
fn std_dev_of_large_closely_spaced_values() {
    let base = 1e9;
    let result = std_dev(&[base + 4.0, base + 7.0, base + 13.0, base + 16.0]);
    assert!((result - 30.0_f64.sqrt()).abs() < 1e-6);
}

/// Without a sort key, the first row's value is kept, even a missing one (as null).
#[test]
fn first_value_keeps_the_first_row() {
    let key = key();
    let first = |rows: &[Option<SharedValue>]| {
        let rows: Vec<_> = rows.iter().map(|value| [value.clone()]).collect();
        reduce_rows(FirstValue::new(&key, None), [&key], &rows)
    };
    assert_eq!(number(&first(&[num(3.0), num(1.0)])), 3.0);
    assert!(matches!(*first(&[None, num(1.0)]), Value::Null));
    assert!(matches!(*first(&[]), Value::Null));
}

/// Runs `FIRST_VALUE` of the first element of each row, sorted by the second.
fn first_value_by(ascending: bool, rows: &[[Option<SharedValue>; 2]]) -> SharedValue {
    let key = key();
    let mut sort_key = RLookupKey::new(c"rank", RLookupKeyFlags::empty());
    // Its own row slot, apart from `key`'s.
    sort_key.dstidx = 1;
    let direction = if ascending {
        Direction::Ascending
    } else {
        Direction::Descending
    };
    let sort_by = SortBy {
        sort_key: &sort_key,
        direction,
    };
    reduce_rows(
        FirstValue::new(&key, Some(sort_by)),
        [&key, &sort_key],
        rows,
    )
}

#[test]
fn first_value_by_keeps_the_row_whose_sort_value_comes_first() {
    let rows = [
        [string("a"), num(3.0)],
        [string("b"), num(1.0)],
        [string("c"), num(2.0)],
    ];
    assert_eq!(first_value_by(true, &rows).as_str_bytes(), Some(&b"b"[..]));
    assert_eq!(first_value_by(false, &rows).as_str_bytes(), Some(&b"a"[..]));
}

/// A missing sort value, or one referring to null, is null.
#[test]
fn first_value_by_never_prefers_a_null_sort_value() {
    let null_ref = Some(SharedValue::new(Value::Ref(SharedValue::new(Value::Null))));
    for null in [None, null_ref] {
        let rows = [[string("a"), num(1.0)], [string("b"), null.clone()]];
        for ascending in [true, false] {
            let result = first_value_by(ascending, &rows);
            assert_eq!(
                result.as_str_bytes(),
                Some(&b"a"[..]),
                "{ascending} {null:?}"
            );
        }
    }
}

/// Equal sort values keep the earliest row, in both directions.
#[test]
fn first_value_by_keeps_the_earliest_row_on_a_tie() {
    let rows = [
        [string("a"), num(2.0)],
        [string("b"), num(2.0)],
        [string("c"), num(2.0)],
    ];
    for ascending in [true, false] {
        let result = first_value_by(ascending, &rows);
        assert_eq!(result.as_str_bytes(), Some(&b"a"[..]), "{ascending}");
    }
}

/// A NaN sort value compares equal to everything, so it never wins and nothing
/// beats it.
#[test]
fn first_value_by_never_prefers_a_nan_sort_value() {
    for ascending in [true, false] {
        let nan_later = [[string("a"), num(1.0)], [string("b"), num(f64::NAN)]];
        let result = first_value_by(ascending, &nan_later);
        assert_eq!(result.as_str_bytes(), Some(&b"a"[..]), "{ascending}");

        let nan_first = [[string("a"), num(f64::NAN)], [string("b"), num(1.0)]];
        let result = first_value_by(ascending, &nan_first);
        assert_eq!(result.as_str_bytes(), Some(&b"a"[..]), "{ascending}");
    }
}

#[test]
fn first_value_by_orders_string_sort_values_bytewise() {
    let rows = [
        [string("a"), string("pear")],
        [string("b"), string("apple")],
        [string("c"), string("zebra")],
    ];
    assert_eq!(first_value_by(true, &rows).as_str_bytes(), Some(&b"b"[..]));
    assert_eq!(first_value_by(false, &rows).as_str_bytes(), Some(&b"c"[..]));
}

/// Missing properties and the static null are not counted.
#[test]
fn count_distinct_counts_distinct_values() {
    let key = key();
    let rows = [
        num(1.0),
        num(1.0),
        num(2.0),
        string("a"),
        string("a"),
        None,
        Some(SharedValue::null_static()),
    ];
    assert_eq!(reduce(CountDistinct::new(&key), &key, &rows), 3.0);
    assert_eq!(reduce(CountDistinct::new(&key), &key, &[]), 0.0);
}

/// Only the static null is skipped; any other null value is counted.
#[test]
fn count_distinct_counts_a_non_static_null() {
    let key = key();
    let rows = [Some(SharedValue::new(Value::Null))];
    assert_eq!(reduce(CountDistinct::new(&key), &key, &rows), 1.0);
}

/// Missing properties and the static null are not counted; small groups are counted
/// exactly.
#[test]
fn count_distinctish_counts_distinct_values() {
    let key = key();
    let rows = [
        num(1.0),
        num(1.0),
        num(2.0),
        string("a"),
        string("a"),
        None,
        Some(SharedValue::null_static()),
    ];
    let distinctish = || CountDistinctish::new(&key, Output::Count);
    assert_eq!(reduce(distinctish(), &key, &rows), 3.0);
    assert_eq!(reduce(distinctish(), &key, &[]), 0.0);
}

fn nums(range: std::ops::Range<u32>) -> Vec<[Option<SharedValue>; 1]> {
    range.map(|n| [num(f64::from(n))]).collect()
}

/// The `HLL` output of a group with the values `range`.
fn hll(range: std::ops::Range<u32>) -> Option<SharedValue> {
    let key = key();
    let accumulator = CountDistinctish::new(&key, Output::Registers);
    Some(reduce_rows(accumulator, [&key], &nums(range)))
}

/// A packed `flags: u32` (zero) and `bits: u8` header, then `1 << bits` registers.
/// Shards and coordinators of different versions exchange this format.
#[test]
fn hll_serializes_a_header_then_the_registers() {
    let empty = hll(0..0).unwrap();
    let mut expected = vec![0, 0, 0, 0, 8];
    expected.resize(5 + 256, 0);
    assert_eq!(empty.as_str_bytes(), Some(&expected[..]));

    let full = hll(0..50).unwrap();
    let bytes = full.as_str_bytes().unwrap();
    assert_eq!(bytes[..5], [0, 0, 0, 0, 8]);
    assert_eq!(bytes.len(), 5 + 256);
}

/// Merging per-shard registers estimates exactly what one HyperLogLog over all
/// the shards' values would.
#[test]
fn hll_sum_of_shards_matches_count_distinctish_of_their_union() {
    let key = key();
    let shards = [hll(0..60), hll(30..90), hll(0..0)];
    let merged = reduce(HllSum::new(&key), &key, &shards);

    let union = reduce_rows(
        CountDistinctish::new(&key, Output::Count),
        [&key],
        &nums(0..90),
    );
    assert_eq!(merged, number(&union));
    assert!((merged - 90.0).abs() < 90.0 * 0.2, "{merged}");
}

/// Values that are not well-formed 8-bit registers are skipped.
#[test]
fn hll_sum_skips_malformed_values() {
    let key = key();
    let hll_sum = |rows: &[Option<SharedValue>]| reduce(HllSum::new(&key), &key, rows);
    let valid = hll(0..20);
    let expected = hll_sum(std::slice::from_ref(&valid));

    // Disjoint from `valid`, so merging anything made from it would change the estimate.
    let other = hll(20..60);
    assert_ne!(hll_sum(&[valid.clone(), other.clone()]), expected);

    let bytes = other.as_ref().unwrap().as_str_bytes().unwrap().to_vec();
    let with = |edit: &dyn Fn(&mut Vec<u8>)| {
        let mut bytes = bytes.clone();
        edit(&mut bytes);
        Some(SharedValue::new_string(bytes))
    };
    let malformed = [
        None,
        num(1.0),
        Some(SharedValue::new(Value::Ref(other.clone().unwrap()))),
        with(&|b| b.truncate(4)),
        with(&|b| b.truncate(5 + 128)),
        with(&|b| b.push(0)),
        // Seven bits, with as many registers.
        with(&|b| {
            b[4] = 7;
            b.truncate(5 + 128)
        }),
        // A rank above the 24 bits left after the register index, plus one.
        with(&|b| b[5] = 26),
    ];
    for value in &malformed {
        let rows = [valid.clone(), value.clone()];
        assert_eq!(hll_sum(&rows), expected, "{value:?}");
    }
    assert_eq!(hll_sum(&malformed), 0.0);
}

/// The largest rank a 32-bit hash can produce is merged, not mistaken for a malformed one.
#[test]
fn hll_sum_accepts_the_largest_rank() {
    let key = key();
    let with_first_register = |rank| {
        let mut bytes = hll(0..0).unwrap().as_str_bytes().unwrap().to_vec();
        bytes[5] = rank;
        Some(SharedValue::new_string(bytes))
    };
    assert_eq!(
        reduce(HllSum::new(&key), &key, &[with_first_register(25)]),
        1.0
    );
    assert_eq!(
        reduce(HllSum::new(&key), &key, &[with_first_register(26)]),
        0.0
    );
}

/// The numbers in the sample of `RANDOM_SAMPLE` of `size` values over a group of
/// one row per entry of `values`.
fn sample(size: usize, values: &[Option<SharedValue>]) -> Vec<f64> {
    let key = key();
    let rows: Vec<_> = values.iter().map(|value| [value.clone()]).collect();
    let result = reduce_rows(RandomSample::new(&key, size), [&key], &rows);
    match &*result {
        Value::Array(items) => items.iter().map(number).collect(),
        other => panic!("expected an array, got {other:?}"),
    }
}

/// A group that fits in the sample is returned whole, in row order.
#[test]
fn random_sample_keeps_every_value_of_a_group_that_fits() {
    let values = [num(3.0), num(1.0), num(2.0)];
    assert_eq!(sample(3, &values), [3.0, 1.0, 2.0]);
    assert_eq!(sample(10, &values), [3.0, 1.0, 2.0]);
    assert_eq!(sample(10, &[]), [] as [f64; 0]);
}

/// Rows where the property is missing are not sampled.
#[test]
fn random_sample_skips_missing_values() {
    assert_eq!(sample(5, &[None, num(1.0), None, num(2.0)]), [1.0, 2.0]);
}

/// Once the sample is full, each value replaces the slot `rand() % (seen + 1)` if
/// that is within the sample, where `seen` counts only rows with the property. The
/// reducer is checked against that rule fed the same `rand` sequence.
///
/// Every test that draws from `rand` is here: it is one process-wide generator, so
/// a test drawing from it concurrently would shift the sequence under this one.
#[test]
#[cfg_attr(miri, ignore = "calls libc::rand, which miri cannot run")]
fn random_sample_of_a_larger_group_replaces_values_as_the_reservoir_draws() {
    const SEED: u32 = 7;
    const SIZE: usize = 3;
    // Every fifth row lacks the property.
    let values: Vec<_> = (0..40)
        .map(|n| (n % 5 != 4).then(|| SharedValue::new_num(f64::from(n))))
        .collect();

    // SAFETY: `srand` has no preconditions.
    unsafe { libc::srand(SEED) };
    let sampled = sample(SIZE, &values);

    // SAFETY: as above.
    unsafe { libc::srand(SEED) };
    let mut expected = Vec::new();
    for (seen, n) in values.iter().flatten().map(number).enumerate() {
        if expected.len() < SIZE {
            expected.push(n);
            continue;
        }
        // SAFETY: `rand` has no preconditions.
        let slot = unsafe { libc::rand() } as usize % (seen + 1);
        if let Some(sample) = expected.get_mut(slot) {
            *sample = n;
        }
    }
    assert_eq!(sampled, expected);
    assert_ne!(
        expected,
        [0.0, 1.0, 2.0],
        "the seed must exercise a replacement"
    );

    // A sample of size 0 still draws for every row, and stays empty.
    assert_eq!(sample(0, &values), [] as [f64; 0]);
}

/// The `TOLIST` of one group with a row per entry of `values`, each element
/// rendered as text.
fn to_list(values: &[Option<SharedValue>]) -> Vec<String> {
    let key = key();
    let rows: Vec<_> = values.iter().map(|value| [value.clone()]).collect();
    match &*reduce_rows(ToList::new(&key), [&key], &rows) {
        Value::Array(elements) => elements.iter().map(|e| render(e)).collect(),
        other => panic!("expected an array, got {other:?}"),
    }
}

fn render(value: &Value) -> String {
    match value {
        Value::Number(n) => n.to_string(),
        Value::String(s) => String::from_utf8_lossy(s.as_bytes()).into_owned(),
        Value::Null => "null".to_owned(),
        Value::Array(elements) => {
            let elements: Vec<_> = elements.iter().map(|e| render(e)).collect();
            format!("[{}]", elements.join(","))
        }
        Value::Ref(inner) => render(inner),
        other => panic!("unexpected {other:?}"),
    }
}

fn array(
    elements: impl IntoIterator<Item = SharedValue, IntoIter: ExactSizeIterator>,
) -> Option<SharedValue> {
    Some(SharedValue::new_array(elements))
}

/// Missing properties contribute nothing and repeated values appear once.
#[test]
#[cfg_attr(miri, ignore = "uses the native C dictionary")]
fn to_list_keeps_distinct_values() {
    let rows = [
        num(2.0),
        string("a"),
        num(2.0),
        None,
        string("b"),
        string("a"),
        num(1.0),
    ];
    let mut result = to_list(&rows);
    result.sort_unstable();
    assert_eq!(result, ["1", "2", "a", "b"]);
    assert!(to_list(&[]).is_empty());
}

/// An array contributes its elements, one level deep, and they dedupe against
/// the other values.
#[test]
#[cfg_attr(miri, ignore = "uses the native C dictionary")]
fn to_list_adds_each_element_of_an_array() {
    let nested = |n| SharedValue::new_array([SharedValue::new_num(n)]);
    let rows = [
        array([nested(1.0), nested(2.0)]),
        array([nested(2.0), nested(3.0)]),
    ];
    let mut result = to_list(&rows);
    result.sort_unstable();
    assert_eq!(result, ["[1]", "[2]", "[3]"]);
}

/// The original reducer returns the keys retained by the C dictionary in traversal order.
/// Arrays with the same first element exercise keys whose equality and hash disagree.
#[test]
#[cfg_attr(miri, ignore = "uses the native C dictionary")]
fn to_list_matches_c_dictionary_membership_and_order() {
    use dict::{OwnedDict, value_set::ValueSetType};

    let keys: Vec<_> = (0..128)
        .map(|n| {
            SharedValue::new_array([
                SharedValue::new_num(1.0),
                SharedValue::new_num(f64::from(n)),
            ])
        })
        .collect();
    let reference = OwnedDict::<ValueSetType>::create();
    for key in &keys {
        // SAFETY: The C descriptor retains the borrowed key on insertion and ignores the payload.
        unsafe {
            ffi::RS_dictAdd(
                reference.as_mut_ptr(),
                key.as_ptr().cast_mut().cast(),
                std::ptr::null_mut(),
            )
        };
    }

    let field = key();
    let result = reduce_rows(ToList::new(&field), [&field], &[[array(keys)]]);
    let Value::Array(actual) = &*result else {
        panic!("expected an array")
    };
    let mut expected = Vec::new();
    // SAFETY: reference remains live and unmodified for the traversal.
    let iter = unsafe { ffi::RS_dictGetSafeIterator(reference.as_mut_ptr()) };
    loop {
        // SAFETY: iter has not been released.
        let entry = unsafe { ffi::RS_dictNext(iter) };
        if entry.is_null() {
            break;
        }
        // SAFETY: This entry is live and holds a retained value key.
        expected.push(unsafe { (*entry).key }.cast_const().cast::<Value>());
    }
    // SAFETY: The iterator was allocated above and is released once.
    unsafe { ffi::RS_dictReleaseIterator(iter) };
    assert!(actual.iter().map(SharedValue::as_ptr).eq(expected));
}

/// An array behind a reference is one value, not flattened.
#[test]
#[cfg_attr(miri, ignore = "uses the native C dictionary")]
fn to_list_does_not_flatten_an_array_behind_a_reference() {
    let inner = SharedValue::new_array([SharedValue::new_num(1.0), SharedValue::new_num(2.0)]);
    let rows = [Some(SharedValue::new(Value::Ref(inner)))];
    assert_eq!(to_list(&rows), ["[1,2]"]);
}

/// A null is a value like any other, and all nulls are one value.
#[test]
#[cfg_attr(miri, ignore = "uses the native C dictionary")]
fn to_list_keeps_one_null() {
    let rows = [
        Some(SharedValue::null_static()),
        Some(SharedValue::new(Value::Null)),
        None,
    ];
    assert_eq!(to_list(&rows), ["null"]);
}

/// NaN equals itself here, so repeated NaNs are kept once.
#[test]
#[cfg_attr(miri, ignore = "uses the native C dictionary")]
fn to_list_keeps_one_nan() {
    assert_eq!(to_list(&[num(f64::NAN), num(f64::NAN)]), ["NaN"]);
}

/// Runs `accumulator` over two groups the way the grouper does: a state per
/// group, rows interleaved between them, then finalize and drop. Returns each
/// group's result.
fn reduce_interleaved<A: Accumulator>(
    accumulator: A,
    key: &RLookupKey,
    rows: [(usize, f64); 4],
) -> [f64; 2] {
    let reducer = AccumulatorReducer::new(accumulator);
    let groups = [reducer.new_state(), reducer.new_state()];
    for (group, num) in rows {
        let mut row = RLookupRow::new();
        row.write_key(key, SharedValue::new_num(num));
        reducer.add(groups[group], &row);
    }
    groups.map(|group| {
        let value = reducer.finalize(group);
        reducer.drop_state(group);
        number(&value)
    })
}

#[test]
fn interleaved_groups_are_kept_apart() {
    let key = key();
    let rows = [(0, 1.0), (1, 10.0), (0, 3.0), (1, 20.0)];

    assert_eq!(reduce_interleaved(Count, &key, rows), [2.0, 2.0]);
    let sum = Sum::new(&key, SumMode::Sum);
    assert_eq!(reduce_interleaved(sum, &key, rows), [4.0, 30.0]);
    let avg = Sum::new(&key, SumMode::Average);
    assert_eq!(reduce_interleaved(avg, &key, rows), [2.0, 15.0]);
    let max = MinMax::new(&key, Extreme::Max);
    assert_eq!(reduce_interleaved(max, &key, rows), [3.0, 20.0]);
    let std_dev = StdDev::new(&key);
    let expected = [2.0_f64.sqrt(), 50.0_f64.sqrt()];
    assert_eq!(reduce_interleaved(std_dev, &key, rows), expected);
    let sort_by = SortBy {
        sort_key: &key,
        direction: Direction::Descending,
    };
    let first = FirstValue::new(&key, Some(sort_by));
    assert_eq!(reduce_interleaved(first, &key, rows), [3.0, 20.0]);
    let distinct = CountDistinct::new(&key);
    assert_eq!(reduce_interleaved(distinct, &key, rows), [2.0, 2.0]);
}

/// Only the reducers whose group states own something free them per group.
#[test]
fn vtable_frees_group_states_only_when_they_own_something() {
    use redisearch_rs::reducers::accumulator::{
        CountDistinctReducer_Create, CountDistinctishReducer_Create, FirstValueReducer_Create,
        HllSumReducer_Create, RandomSampleReducer_Create, StdDevReducer_Create, SumReducer_Create,
        ToListReducer_Create,
    };

    /// Whether `reducer` registers `FreeInstance`; frees it.
    fn frees_states(reducer: *mut ffi::Reducer) -> bool {
        // SAFETY: `reducer` is live; the reference ends with this statement.
        let vtable = unsafe { &*reducer };
        let (free_instance, free) = (vtable.FreeInstance, vtable.Free.unwrap());
        // SAFETY: `reducer` is live and not used afterwards.
        unsafe { free(reducer) };
        free_instance.is_some()
    }

    let key = key();
    let key_ptr = std::ptr::from_ref(&key).cast::<ffi::RLookupKey>();
    // SAFETY: each reducer reads `key`, which outlives it and is not mutated.
    let sum = unsafe { SumReducer_Create(key_ptr, false) };
    assert!(!frees_states(sum));
    // SAFETY: as above.
    let std_dev = unsafe { StdDevReducer_Create(key_ptr) };
    assert!(!frees_states(std_dev));
    // SAFETY: as above.
    let first = unsafe { FirstValueReducer_Create(key_ptr, std::ptr::null(), true) };
    assert!(frees_states(first));
    // SAFETY: as above.
    let distinct = unsafe { CountDistinctReducer_Create(key_ptr) };
    assert!(frees_states(distinct));
    // SAFETY: as above.
    let distinctish = unsafe { CountDistinctishReducer_Create(key_ptr, false) };
    assert!(!frees_states(distinctish));
    // SAFETY: as above.
    let hll_sum = unsafe { HllSumReducer_Create(key_ptr) };
    assert!(frees_states(hll_sum));
    // SAFETY: as above.
    let random_sample = unsafe { RandomSampleReducer_Create(key_ptr, 10) };
    assert!(frees_states(random_sample));
    // SAFETY: as above.
    let to_list = unsafe { ToListReducer_Create(key_ptr) };
    assert!(frees_states(to_list));
}

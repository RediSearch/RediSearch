/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use inverted_index::{WINDOW_SIZE, WINDOW_WORDS};
use proptest::prelude::*;
use rqe_iterators::{
    score_bound::{Bm25Filter, MinCompetitiveScore},
    text_batch::{MAX_TERMS, TextTerm},
};

const K1: f32 = 1.2;
const SATURATION: f32 = K1 + 1.0;
const WORD_BITS: usize = u64::BITS as usize;

/// Repeat a membership pattern in each word, with frequencies near saturation.
const fn term(idf: f64, bits: u64) -> TextTerm {
    TextTerm {
        bm25_idf: idf,
        mask: [bits; WINDOW_WORDS],
        freq: [u32::MAX; WINDOW_SIZE],
        last: None,
    }
}

/// Bind the filter in the original slot order.
fn bind(terms: &[TextTerm]) -> Bm25Filter {
    Bm25Filter::new(terms.iter().map(|term| term.bm25_idf), SATURATION).unwrap()
}

#[test]
fn unsupported_inputs_decline_before_scoring() {
    for idf in [
        f64::NAN,
        f64::NEG_INFINITY,
        -1.0,
        0.0,
        f64::MIN_POSITIVE.next_down(),
        256.0_f64.next_up(),
        f64::MAX,
        f64::INFINITY,
    ] {
        for idfs in [[1.0, idf], [idf, 1.0]] {
            assert!(
                Bm25Filter::new(idfs.into_iter(), SATURATION).is_none(),
                "{idfs:?}"
            );
        }
    }
    for factor in [
        f32::NAN,
        f32::NEG_INFINITY,
        -1.0,
        0.0,
        1.0,
        f32::MAX,
        f32::INFINITY,
    ] {
        assert!(
            Bm25Filter::new([1.0, 2.0].into_iter(), factor).is_none(),
            "{factor}"
        );
    }
    assert!(Bm25Filter::new([].into_iter(), SATURATION).is_none());
    assert!(Bm25Filter::new([1.0].into_iter(), SATURATION).is_none());
    let too_many = std::iter::repeat_n(1.0, MAX_TERMS + 1).chain(std::iter::once_with(|| {
        panic!("read past the first excess slot")
    }));
    assert!(Bm25Filter::new(too_many, SATURATION).is_none());
}

#[test]
fn unusable_floor_or_changed_binding_disables_a_previous_rejection() {
    let mut terms = [term(f64::MIN_POSITIVE, 1), term(256.0, 2)];
    let mut filter = bind(&terms);
    let floor = MinCompetitiveScore::new(f64::MAX);
    assert_eq!(filter.competitive(&terms, floor), [0; WINDOW_WORDS]);

    let all = [u64::MAX; WINDOW_WORDS];
    for value in [0.0, f64::NAN, f64::MIN_POSITIVE.next_down(), f64::INFINITY] {
        assert_eq!(
            filter.competitive(&terms, MinCompetitiveScore::new(value)),
            all,
            "{value}"
        );
    }
    assert_eq!(filter.competitive(&terms[..1], floor), all);
    terms.swap(0, 1);
    assert_eq!(filter.competitive(&terms, floor), all);
}

#[test]
fn all_subset_sums_keep_ties_and_drop_at_the_next_double() {
    // In every word, bit i has combined IDF i. The slots are deliberately unsorted.
    let terms = [term(1.0, 0xaa), term(4.0, 0xf0), term(2.0, 0xcc)];
    let mut filter = bind(&terms);
    for idf in (1..=7).chain((1..=7).rev()) {
        let cutoff = f64::from(idf) * f64::from(SATURATION.next_up());
        let at_cutoff = (u64::MAX << idf) & 0xff;
        let above = (at_cutoff << 1) & 0xff;
        for (floor, expected) in [(cutoff, at_cutoff), (cutoff.next_up(), above)] {
            assert_eq!(
                filter.competitive(&terms, MinCompetitiveScore::new(floor)),
                [expected; WINDOW_WORDS],
                "IDF {idf}, floor {floor}"
            );
        }
    }
}

#[test]
fn repeated_terms_contribute_twice_and_reused_decisions_read_fresh_masks() {
    let mut terms = [term(1.0, u64::MAX), term(1.0, u64::MAX)];
    let mut filter = bind(&terms);
    let single = f64::from(SATURATION.next_up());
    assert_eq!(
        filter.competitive(&terms, MinCompetitiveScore::new(single.next_up())),
        [u64::MAX; WINDOW_WORDS]
    );
    terms[0].mask[0] = 0;
    terms[1].mask[WINDOW_WORDS - 1] = 0b101;
    let mut expected = [u64::MAX; WINDOW_WORDS];
    expected[0] = 0;
    expected[WINDOW_WORDS - 1] = 0b101;
    assert_eq!(
        filter.competitive(&terms, MinCompetitiveScore::new(2.0 * single)),
        expected
    );
}

#[test]
fn exhausted_branch_budget_keeps_only_the_unresolved_match() {
    // Each tiny bound rounds away when added to the first. Their sum can lift it to the floor.
    // Equal branches collapse, exhausting the expansion budget before the node budget.
    let mut terms: Vec<_> = (0..MAX_TERMS).map(|_| term(1e-16, 0b11)).collect();
    terms[0] = term(1.0, 0b01);
    let floor = MinCompetitiveScore::new(f64::from(SATURATION.next_up()).next_up());
    assert_eq!(
        bind(&terms).competitive(&terms, floor),
        [0b01; WINDOW_WORDS]
    );
}

/// A half-full subset threshold needs more decisions than the bounded program
/// can represent exactly. Enumerate all memberships in consecutive windows.
#[test]
#[cfg_attr(miri, ignore = "Exhaustive enumeration of a million subsets")]
fn exhausted_budget_can_only_add_candidates() {
    let mut terms: Vec<_> = (0..MAX_TERMS).map(|_| term(1.0, 0)).collect();
    let mut filter = bind(&terms);
    let needed = MAX_TERMS / 2;
    let floor = MinCompetitiveScore::new((needed as f64 - 0.5) * f64::from(SATURATION));
    let mut extra = 0;
    let mut rejected = 0;
    for base in (0..1usize << MAX_TERMS).step_by(WINDOW_SIZE) {
        for (slot, term) in terms.iter_mut().enumerate() {
            term.mask.fill(0);
            for offset in 0..WINDOW_SIZE {
                if (base + offset) & (1 << slot) != 0 {
                    term.mask[offset / WORD_BITS] |= 1 << (offset % WORD_BITS);
                }
            }
        }
        let mask = filter.competitive(&terms, floor);
        for offset in 0..WINDOW_SIZE {
            let subset = base + offset;
            let kept = mask[offset / WORD_BITS] & (1 << (offset % WORD_BITS)) != 0;
            if subset.count_ones() as usize >= needed {
                assert!(kept, "lost competitive subset {subset:b}");
            } else if kept {
                extra += 1;
            } else if subset != 0 {
                rejected += 1;
            }
        }
    }
    assert!(extra > 0, "the budget forced an approximate decision");
    assert!(rejected > 0, "settled branches still eliminate matches");
}

/// Exhaustive unit-weight `BM25Std_TermScore` in the supplied contributor order.
fn score(terms: &[TextTerm], order: &[usize], bit: usize, length: i32, average: f64) -> f64 {
    const B: f32 = 0.75;
    let norm = f64::from(K1) * (f64::from(1.0 - B) + f64::from(B * length as f32) / average);
    let mut total = 0.0;
    for &slot in order {
        let term = &terms[slot];
        if term.mask[0] & (1 << bit) != 0 && term.freq[bit] != 0 {
            let f = f64::from(term.freq[bit]);
            total += term.bm25_idf * f * f64::from(SATURATION) / (f + norm);
        }
    }
    total
}

proptest! {
    #[test]
    #[cfg_attr(miri, ignore = "Hundreds of generated text windows")]
    fn every_rejected_score_is_strictly_below_the_current_floor(
        leaves in prop::collection::vec((
            prop_oneof![0.001..=40.0f64, Just(f64::MIN_POSITIVE), Just(256.0), Just(1e-15)],
            any::<u64>(),
            prop_oneof![any::<u32>(), Just(0), Just(1), Just(u32::MAX)],
            any::<u8>(),
        ), 2..=MAX_TERMS),
        length in prop_oneof![0..=i32::MAX, Just(0), Just(i32::MAX)],
        average in prop_oneof![0.01..=1e6f64, Just(f64::MIN_POSITIVE), Just(f64::MAX)],
        pivot in 0..WORD_BITS,
    ) {
        let terms: Vec<_> = leaves.iter().map(|&(idf, bits, freq, _)| {
            let mut leaf = term(idf, bits);
            leaf.freq.fill(freq);
            leaf
        }).collect();
        let mut order: Vec<_> = (0..terms.len()).collect();
        order.sort_unstable_by_key(|&slot| leaves[slot].3);
        let scores: [f64; WORD_BITS] =
            std::array::from_fn(|bit| score(&terms, &order, bit, length, average));
        let mut filter = bind(&terms);
        let tie = scores[pivot];
        for floor in [tie.next_up(), tie, tie.next_down()] {
            let mask = filter.competitive(&terms, MinCompetitiveScore::new(floor));
            for (bit, &score) in scores.iter().enumerate() {
                if mask[0] & (1 << bit) == 0 {
                    prop_assert!(score < floor, "bit {bit}, score {score}, floor {floor}");
                }
            }
        }
    }
}

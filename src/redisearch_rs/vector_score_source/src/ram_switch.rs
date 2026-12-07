/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Experimental starting policy and cost-based switch for RAM HNSW.

#[path = "ram_switch/calibration.rs"]
mod calibration;

use std::{num::NonZeroUsize, time::Instant};

const PROBE_MIN_BRUTE_FORCE_MS: f64 = 8.0;
const SHORT_CONTINUATION_MS: f64 = 32.0;
const RESTART_COST_MULTIPLIER: f64 = 1.5;
const RESTART_MARGIN_MS: f64 = 8.0;

#[derive(Clone, Copy)]
pub(crate) enum Refinement {
    Off,
    Probe,
    SwitchGuard,
    Both,
}

impl Refinement {
    pub(crate) fn from_config(value: i32) -> Self {
        match value {
            1 => Self::Probe,
            2 => Self::SwitchGuard,
            3 => Self::Both,
            _ => Self::Off,
        }
    }

    fn probe(self) -> bool {
        matches!(self, Self::Probe | Self::Both)
    }

    fn guard(self) -> bool {
        matches!(self, Self::SwitchGuard | Self::Both)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Start {
    BruteForce,
    Batches,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FilterKind {
    Tag,
    Not,
    Intersect,
    Union,
}

pub(crate) struct RamAutoPolicy {
    pub(crate) start: Start,
    pub(crate) cost: Option<BatchCost>,
    pub(crate) estimated_matches: usize,
}

impl RamAutoPolicy {
    pub(crate) fn new(
        kind: FilterKind,
        n: usize,
        dim: usize,
        estimated_matches: usize,
        k: usize,
        refinement: Refinement,
    ) -> Self {
        let mut start = calibration::initial(n, estimated_matches);
        let mut cost = (start == Start::Batches || refinement.probe())
            .then(|| BatchCost::new(kind, n, dim, estimated_matches, k));
        if let Some(cost) = cost.as_mut() {
            cost.guard_short_switches = refinement.guard();
        }
        if start == Start::BruteForce {
            if let Some(probe) = cost.as_mut().filter(|cost| {
                cost.brute_force_ms(cost.estimated_fraction) >= PROBE_MIN_BRUTE_FORCE_MS
            }) {
                start = Start::Batches;
                probe.probe_candidates = NonZeroUsize::new(k.clamp(32, 100));
            } else {
                cost = None;
            }
        }
        Self {
            start,
            cost,
            estimated_matches,
        }
    }
}

#[derive(Default)]
struct Observed {
    started: Option<Instant>,
    recent_candidates: usize,
    candidates: usize,
    accepted: usize,
    batches: usize,
    elapsed_ms: f64,
    confirmed_once: bool,
    continuation_cap: Option<NonZeroUsize>,
    switch_deferrals: usize,
}

pub(crate) struct BatchCost {
    index_size: usize,
    estimated_fraction: f64,
    cardinality_is_exact: bool,
    log_bf_base: f64,
    bf_fraction_coefficient: f64,
    observed: Observed,
    pub(crate) probe_candidates: Option<NonZeroUsize>,
    guard_short_switches: bool,
    pub(crate) last_estimate_ms: Option<(f64, f64)>,
}

impl BatchCost {
    fn new(kind: FilterKind, n: usize, dim: usize, estimated_matches: usize, k: usize) -> Self {
        let [intercept, size, dimensions, fraction, count] =
            calibration::brute_force_coefficients(kind);
        Self {
            index_size: n,
            estimated_fraction: estimated_matches as f64 / n as f64,
            cardinality_is_exact: kind == FilterKind::Tag,
            log_bf_base: intercept
                + size * (n as f64 / 1_000_000.0).ln()
                + dimensions * (dim as f64 / 128.0).ln()
                + count * (k as f64).ln(),
            bf_fraction_coefficient: fraction,
            observed: Observed::default(),
            probe_candidates: None,
            guard_short_switches: false,
            last_estimate_ms: None,
        }
    }

    pub(crate) fn start_batch(&mut self) {
        self.observed.started = Some(Instant::now());
        self.observed.recent_candidates = 0;
    }

    pub(crate) fn set_candidate_count(&mut self, candidates: usize) {
        self.observed.recent_candidates = candidates;
    }

    pub(crate) fn finish_batch(&mut self, accepted: usize, remaining: usize) -> bool {
        let Some(start) = self.observed.started.take() else {
            return false;
        };
        self.observe(
            self.observed.recent_candidates,
            accepted,
            remaining,
            start.elapsed().as_secs_f64() * 1000.0,
        )
    }

    pub(crate) fn reset(&mut self) {
        self.observed = Observed::default();
        self.last_estimate_ms = None;
    }

    pub(crate) fn initial_probe_size(&self) -> Option<NonZeroUsize> {
        if self.observed.batches == 0 {
            self.probe_candidates
        } else {
            None
        }
    }

    pub(crate) fn continuation_cap(&self) -> Option<NonZeroUsize> {
        self.observed.continuation_cap
    }

    pub(crate) fn switch_deferrals(&self) -> usize {
        self.observed.switch_deferrals
    }

    fn brute_force_ms(&self, fraction: f64) -> f64 {
        (self.log_bf_base + self.bf_fraction_coefficient * fraction.max(0.001).ln()).exp()
    }

    fn observe(&mut self, candidates: usize, accepted: usize, remaining: usize, ms: f64) -> bool {
        let observed = &mut self.observed;
        observed.candidates = observed.candidates.saturating_add(candidates);
        observed.accepted = observed.accepted.saturating_add(accepted);
        observed.batches += 1;
        observed.elapsed_ms += ms;
        observed.continuation_cap = None;
        let unreturned = self.index_size.saturating_sub(observed.candidates);
        if remaining == 0 || unreturned == 0 || candidates == 0 {
            return false;
        }
        // An empty probe provides no evidence to depart from the tree's brute-force route.
        if observed.batches == 1 && self.probe_candidates.is_some() && accepted == 0 {
            return true;
        }
        if observed.batches < 2 || (observed.candidates < 32 && observed.batches < 4) {
            return false;
        }

        // Prefer the more optimistic of recent and cumulative yield. Far filters can
        // become much denser as the vector search moves away from the query.
        let cumulative_rate = (observed.accepted as f64 + 1.0) / (observed.candidates as f64 + 2.0);
        let recent_rate = (accepted as f64 + 1.0) / (candidates as f64 + 2.0);
        let yield_rate = cumulative_rate.max(recent_rate);
        let candidates_needed = (remaining as f64 / yield_rate).min(unreturned as f64);
        let ms_per_candidate =
            (observed.elapsed_ms / observed.candidates as f64).min(ms / candidates as f64);
        let batch_ms = candidates_needed * ms_per_candidate;

        // The local pass rate is only a hint for Boolean filters. Discount their
        // upper-bound estimates cautiously and keep the exact tag posting count.
        let bf_fraction = if self.cardinality_is_exact {
            self.estimated_fraction
        } else {
            self.estimated_fraction
                .min((4.0 * yield_rate).max(self.estimated_fraction * 0.02))
        };
        let bf_ms = self.brute_force_ms(bf_fraction);
        self.last_estimate_ms = Some((batch_ms, bf_ms));
        self.should_switch(batch_ms, bf_ms, candidates)
    }

    fn should_switch(&mut self, batch_ms: f64, bf_ms: f64, candidates: usize) -> bool {
        let switch = batch_ms > bf_ms * 1.35 + 0.10;
        if !self.guard_short_switches || !switch || batch_ms > SHORT_CONTINUATION_MS {
            self.observed.confirmed_once = false;
            return switch;
        }

        // For short projected tails, require repeatable savings over a conservative restart cost.
        // Large projected tails keep the existing trigger to preserve the costly far-filter wins.
        let strong = batch_ms > bf_ms * RESTART_COST_MULTIPLIER + RESTART_MARGIN_MS;
        let confirmed = strong && self.observed.confirmed_once;
        self.observed.confirmed_once = strong;
        if !confirmed {
            self.observed.continuation_cap =
                NonZeroUsize::new(candidates.saturating_mul(2).max(32));
            self.observed.switch_deferrals += 1;
        }
        confirmed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_expensive_batches_switch_after_enough_observations() {
        let mut cost = BatchCost::new(FilterKind::Tag, 1_000_000, 128, 1_000, 10);
        assert!(!cost.observe(80, 0, 10, 6.0));
        assert!(cost.observe(160, 0, 10, 8.0));
        cost.reset();
        assert!(!cost.observe(160, 0, 10, 8.0));
    }

    #[test]
    fn recent_hits_raise_the_projected_yield() {
        let mut cost = BatchCost::new(FilterKind::Tag, 1_000_000, 128, 100_000, 20);
        assert!(!cost.observe(80, 0, 20, 1.0));
        assert!(!cost.observe(160, 16, 4, 1.0));
        assert!(cost.last_estimate_ms.unwrap().0 < 1.0);
    }

    #[test]
    fn initial_tree_uses_the_planner_estimate() {
        let sparse =
            RamAutoPolicy::new(FilterKind::Tag, 1_000_000, 128, 10_000, 10, Refinement::Off);
        assert_eq!(sparse.start, Start::BruteForce);
        assert!(sparse.cost.is_none());
        let broad = RamAutoPolicy::new(
            FilterKind::Tag,
            1_000_000,
            128,
            900_000,
            10,
            Refinement::Off,
        );
        assert_eq!(broad.start, Start::Batches);
        assert!(broad.cost.is_some());
    }

    #[test]
    fn probe_keeps_cheap_scans_and_falls_back_after_an_empty_prefix() {
        let cheap =
            RamAutoPolicy::new(FilterKind::Tag, 1_000_000, 128, 1_000, 1, Refinement::Probe);
        assert_eq!(cheap.start, Start::BruteForce);
        let expensive = RamAutoPolicy::new(
            FilterKind::Tag,
            1_000_000,
            128,
            100_000,
            1,
            Refinement::Probe,
        );
        assert_eq!(expensive.start, Start::Batches);
        let mut probe = expensive.cost.unwrap();
        assert_eq!(probe.initial_probe_size().unwrap().get(), 32);
        assert!(probe.observe(32, 0, 1, 0.5));
        assert!(probe.initial_probe_size().is_none());
        probe.reset();
        assert_eq!(probe.initial_probe_size().unwrap().get(), 32);
    }

    #[test]
    fn short_switches_need_repeatable_savings_and_continue_with_a_cap() {
        let mut cost = BatchCost::new(FilterKind::Intersect, 1_000_000, 128, 374_915, 1);
        assert!(cost.should_switch(15.0, 7.31, 16));
        cost.guard_short_switches = true;
        assert!(!cost.should_switch(15.0, 7.31, 16));
        assert_eq!(cost.continuation_cap().unwrap().get(), 32);
        assert!(!cost.should_switch(25.0, 7.31, 32));
        assert!(cost.should_switch(25.0, 7.31, 64));
        assert_eq!(cost.switch_deferrals(), 2);
        cost.reset();
        assert!(cost.continuation_cap().is_none());
        assert!(!cost.should_switch(25.0, 7.31, 32));
    }

    #[test]
    fn large_projected_tails_keep_the_existing_trigger() {
        let mut cost = BatchCost::new(FilterKind::Union, 10_000_000, 1024, 10_000_000, 5);
        cost.guard_short_switches = true;
        assert!(cost.should_switch(688.373, 497.377, 100));
        assert_eq!(cost.switch_deferrals(), 0);
    }

    #[test]
    fn enough_results_or_exhausted_candidates_skip_the_switch() {
        let mut cost = BatchCost::new(FilterKind::Tag, 1_000, 128, 1_000, 10);
        assert!(!cost.observe(500, 0, 10, 5.0));
        assert!(!cost.observe(300, 10, 0, 7.0));
        assert!(!cost.observe(200, 0, 10, 9.0));
        assert!(cost.last_estimate_ms.is_none());
    }
}

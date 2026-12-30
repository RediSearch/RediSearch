/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! QN_NESTED evaluation stopped by memory pressure partway through, in a test
//! binary of its own because [`FakeMemoryPressure`] arms process-wide state
//! that any concurrently running test's checkpoints would count.
//!
//! Disabled under Miri: [`TestContext`] calls into the C library, which Miri
//! cannot execute.
#![cfg(not(miri))]
#![expect(
    dead_code,
    reason = "only part of the shared NESTED fixture is used here"
)]

use rqe_iterators_test_utils::FakeMemoryPressure;

redis_mock::mock_or_stub_missing_redis_c_symbols!();
extern crate redisearch_rs;

include!("integration/nested_fixture.rs");

impl NestedFixture {
    /// Makes the request's `call`-th memory checkpoint report memory pressure,
    /// as a search request evaluated under a memory limit would, until the
    /// returned guard is dropped.
    fn request_memory_pressure_at_checkpoint(&mut self, call: u64) -> FakeMemoryPressure {
        // Attaches the request's limits, with the timeout unarmed.
        self.context.set_search_time(EXPIRED_DEADLINE, true);
        self.set_request_flag(QEFlag::IsSearch);
        FakeMemoryPressure::at_checkpoint(call)
    }

    /// Whether the request has been stopped for memory pressure.
    const fn memory_stopped(&self) -> bool {
        // SAFETY: `sctx` is valid for as long as `context` lives, and nothing is evaluating.
        let sctx = unsafe { self.context.sctx.as_ref() };
        // SAFETY: when non-null, `limits` points to the limits `set_search_time`
        // installed, which live as long as `context`.
        let limits = unsafe { sctx.limits.as_ref() }.expect("limits installed by set_search_time");
        limits.memory.stopped
    }
}

#[test]
fn a_group_stops_opening_numeric_terminals_on_memory_pressure() {
    // Three terminals under size M. The first is opened before the second checkpoint stops the
    // request, and the group returns what it opened.
    let docs = vec![
        (1, vec![priced("red", "m", 1.0)]),
        (2, vec![priced("blue", "m", 2.0)]),
        (3, vec![priced("green", "m", 3.0)]),
    ];
    let mut fixture = NestedFixture::priced(&docs);
    let field = fixture.field_index;
    let mut q = Query::default();
    let m = q.tag_values(field, 1, &["m"]);
    q.group(field, m);
    let _pressure = fixture.request_memory_pressure_at_checkpoint(2);
    let ids = fixture.eval(&mut q).expect("the first terminal was opened");
    assert!(fixture.memory_stopped());
    assert_eq!(ids.len(), 1, "{ids:?}");
}

#[test]
fn a_group_stops_opening_tag_values_on_memory_pressure() {
    // Three values in one tag terminal. The first value's reader is opened before the second
    // checkpoint stops the request.
    let docs = vec![
        (1, vec![tags(&["red", "steel"])]),
        (2, vec![tags(&["red", "stone"])]),
        (3, vec![tags(&["red", "wood"])]),
    ];
    let mut fixture = NestedFixture::new(&[COLOR, MATERIAL], &docs);
    let field = fixture.field_index;
    let mut q = Query::default();
    let red = q.tag_values(field, 0, &["red"]);
    q.group(field, red);
    let _pressure = fixture.request_memory_pressure_at_checkpoint(2);
    let ids = fixture.eval(&mut q).expect("the first value was opened");
    assert!(fixture.memory_stopped());
    assert_eq!(ids.len(), 1, "{ids:?}");
}

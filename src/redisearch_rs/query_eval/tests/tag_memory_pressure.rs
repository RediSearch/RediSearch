/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! QN_TAG evaluation stopped by memory pressure partway through, in a test
//! binary of its own because [`FakeMemoryPressure`] arms process-wide state
//! that any concurrently running test's checkpoints would count.
//!
//! Disabled under Miri: [`TestContext`] calls into the C library, which Miri
//! cannot execute.
#![cfg(not(miri))]
#![expect(dead_code, reason = "only part of the shared tag fixture is used here")]

use rqe_iterators_test_utils::FakeMemoryPressure;

redis_mock::mock_or_stub_missing_redis_c_symbols!();
extern crate redisearch_rs;

include!("integration/tag_fixture.rs");

impl TagFixture {
    /// Makes the request's `call`-th memory checkpoint report memory pressure,
    /// as a search request evaluated under a memory limit would, until the
    /// returned guard is dropped.
    fn request_memory_pressure_at_checkpoint(&mut self, call: u64) -> FakeMemoryPressure {
        self._context.set_search_time(EXPIRED_DEADLINE, true);
        // SAFETY: `qctx()` is a valid, exclusively-owned `QueryEvalCtx`, and nothing is
        // evaluating.
        let qctx = unsafe { self._context.qctx().as_mut() };
        qctx.reqFlags |= QEFlags::from(QEFlag::IsSearch).bits();
        FakeMemoryPressure::at_checkpoint(call)
    }

    /// Whether the request has been stopped for memory pressure.
    const fn memory_stopped(&self) -> bool {
        // SAFETY: `sctx` is valid for as long as `_context` lives, and nothing is evaluating.
        let sctx = unsafe { self._context.sctx.as_ref() };
        // SAFETY: when non-null, `limits` points to the limits `set_search_time`
        // installed, which live as long as `_context`.
        let limits = unsafe { sctx.limits.as_ref() }.expect("limits installed by set_search_time");
        limits.memory.stopped
    }
}

#[test]
fn eval_tag_stops_between_alternatives_on_memory_pressure() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![
            Child::Prefix {
                pattern: b"ap",
                prefix: true,
                suffix: false,
            },
            Child::Token(TAG_BANANA),
        ],
        ..TagOptions::default()
    });
    // The prefix opens the `apple` reader before its second checkpoint stops the
    // request, so neither `apricot` nor the `banana` alternative is read.
    let _pressure = fixture.request_memory_pressure_at_checkpoint(2);
    let ids = drain_doc_ids(&mut fixture.eval().unwrap());
    assert!(fixture.memory_stopped());
    assert_eq!(ids, vec![1, 2]);
}

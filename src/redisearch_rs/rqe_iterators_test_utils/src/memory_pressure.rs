/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Fake memory pressure for tests of the query memory checkpoint.

use std::sync::{Mutex, MutexGuard, PoisonError};

/// Serializes [`FakeMemoryPressure`] guards within a test binary.
static FAKE_MEMORY_PRESSURE_LOCK: Mutex<()> = Mutex::new(());

/// Makes memory checkpoints report memory pressure until dropped, when the
/// real memory read is restored.
///
/// The pressure is process-wide and affects every request's checkpoints, not
/// only those of the test that armed it. A test using this guard therefore
/// needs a test binary of its own, so that no concurrently running test
/// reaches a checkpoint while it is armed; within one binary the guards are
/// serialized.
#[must_use = "the fake pressure is disarmed when the guard is dropped"]
pub struct FakeMemoryPressure(
    #[expect(dead_code, reason = "held to serialize the guards")] MutexGuard<'static, ()>,
);

impl FakeMemoryPressure {
    /// Makes every memory checkpoint read `ratio` as the used-memory ratio.
    pub fn forced_ratio(ratio: f32) -> Self {
        let guard = Self::lock();
        // SAFETY: a plain store of process-wide test state.
        unsafe { ffi::QueryMemory_SetForcedRatio(ratio) };
        Self(guard)
    }

    /// Makes the `call`-th memory checkpoint from now (1-based) report memory
    /// pressure, whatever the used-memory ratio.
    ///
    /// # Panics
    ///
    /// If `call` is 0.
    pub fn at_checkpoint(call: u64) -> Self {
        assert_ne!(call, 0, "checkpoint calls are counted from 1");
        let guard = Self::lock();
        // SAFETY: a plain store of process-wide test state.
        unsafe { ffi::QueryMemory_SetPressureAtCall(call) };
        Self(guard)
    }

    fn lock() -> MutexGuard<'static, ()> {
        FAKE_MEMORY_PRESSURE_LOCK
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for FakeMemoryPressure {
    fn drop(&mut self) {
        // SAFETY: a plain store of process-wide test state.
        unsafe { ffi::QueryMemory_ResetFakePressure() };
    }
}

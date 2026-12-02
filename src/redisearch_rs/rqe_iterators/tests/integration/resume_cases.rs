/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

/// Schedule every child position and resume outcome independently, including error teardown.
#[rstest_reuse::template]
#[rstest::rstest]
fn child_resume_cases(
    #[values(0, 1, 2)] position: usize,
    #[values(
        MockRevalidateResult::Ok,
        MockRevalidateResult::Move,
        MockRevalidateResult::Abort,
        MockRevalidateResult::TimedOut
    )]
    outcome: MockRevalidateResult,
) {
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`RQEIterator`](crate::RQEIterator) utilities

mod min_heap;
mod owned_slice;
mod timeout;
mod timespec;

#[doc(inline)]
pub use self::owned_slice::OwnedSlice;
pub use min_heap::{DocIdMinHeap, HeapEntry};
pub use timeout::{
    AnyTimeoutContext, CANDIDATE_TIMEOUT_CHECK_GRANULARITY, DeadlineTimeoutChecker,
    NoTimeoutChecker, RequestLimits, TimeoutCheckResult, TimeoutChecker, TimeoutContext,
    TimeoutContextDeadline, TimeoutContextRequest,
};
pub use timespec::{deadline_passed, duration_from_redis_timespec};

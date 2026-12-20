/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Exercise the adapter through Box as well as direct GlobalAlloc calls.
#[global_allocator]
static ALLOCATOR: over_aligned_alloc::OverAligned<std::alloc::System> =
    over_aligned_alloc::OverAligned(std::alloc::System);

mod over_aligned;

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

include!("integration/preamble.rs");

#[path = "integration/resume_cases.rs"]
mod resume_cases;
#[macro_use]
#[path = "integration/union_common.rs"]
mod union_common;
#[path = "integration/union_heap.rs"]
mod union_heap;

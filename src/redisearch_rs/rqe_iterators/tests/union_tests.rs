/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#[path = "integration/utils/mod.rs"]
mod utils;

#[path = "integration/utils/resume.rs"]
mod resume;

#[macro_use]
#[path = "integration/union_common.rs"]
mod union_common;
#[path = "integration/union_flat.rs"]
mod union_flat;
#[path = "integration/union_heap.rs"]
mod union_heap;
#[path = "integration/union_opaque.rs"]
mod union_opaque;
#[path = "integration/union_reducer.rs"]
mod union_reducer;
#[path = "integration/union_trimmed.rs"]
mod union_trimmed;

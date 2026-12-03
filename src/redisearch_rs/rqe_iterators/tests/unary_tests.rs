/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#![cfg_attr(
    miri,
    expect(unused_imports, reason = "imports for tests unavailable under Miri")
)]

#[path = "integration/utils/mod.rs"]
mod utils;

#[path = "integration/not.rs"]
mod not;
#[path = "integration/not_optimized.rs"]
mod not_optimized;
#[path = "integration/not_reducer.rs"]
mod not_reducer;
#[path = "integration/optional.rs"]
mod optional;
#[path = "integration/optional_optimized.rs"]
mod optional_optimized;
#[path = "integration/optional_reducer.rs"]
mod optional_reducer;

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
    expect(
        dead_code,
        unused_imports,
        reason = "helpers for tests unavailable under Miri"
    )
)]

#[path = "integration/utils/mod.rs"]
mod utils;

#[path = "integration/inverted_index/mod.rs"]
mod inverted_index;

// The tuple tests share its fixtures; their tests run here as well as in the integration target.
#[path = "integration/index_load.rs"]
mod index_load;

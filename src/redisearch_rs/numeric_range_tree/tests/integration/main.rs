/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Integration tests for numeric_range_tree.

#[cfg(not(miri))]
mod debug;
mod dense_values;

// Miri cannot call the C memory-pressure helper. These tests exercise the
// independent payload limit with memory pressure disabled.
#[cfg(miri)]
#[unsafe(no_mangle)]
extern "C" fn RSConfig_DenseNumericKnnCanCache() -> bool {
    true
}
mod find;
mod gc;
mod iter;
mod node;
mod properties;
mod range;
mod tree;

// Link both Rust-provided and C-provided symbols
extern crate redisearch_rs;
// Mock or stub the ones that aren't provided by the line above
redis_mock::mock_or_stub_missing_redis_c_symbols!();

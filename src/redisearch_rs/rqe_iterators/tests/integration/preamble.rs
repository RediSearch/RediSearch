/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Miri compiles the test harness for every nextest invocation. Keep the suites in
// separate binaries so that cost does not grow with every unrelated iterator test.
#[expect(dead_code, unused_imports, reason = "helpers shared by separate test binaries")]
pub(crate) mod utils;

redis_mock::mock_or_stub_missing_redis_c_symbols!();
extern crate redisearch_rs;

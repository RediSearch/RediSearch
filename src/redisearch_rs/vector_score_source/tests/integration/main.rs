/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Provide stubs for C symbols that the linked C archive references but that
// these tests never exercise (Redis module API surface).
redis_mock::mock_or_stub_missing_redis_c_symbols!();
extern crate redisearch_rs;

mod key_slot;
mod policy;
mod source;
mod source_pytest_parity;

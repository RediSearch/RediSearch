/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "gtest/gtest.h"
#include "redismock/redismock.h"

#include <exception>

extern "C" {
#include "disk_events.h"
extern bool isFlex;
}

// No disk backend is linked into the unit tests, so initialization cannot succeed.
TEST(DiskInitFailureTest, ServerReadyAbortsWhenDiskCannotBeInitialized) {
  RedisModuleCtx *ctx = RedisModule_GetThreadSafeContext(nullptr);
  const bool savedFlex = isFlex;
  isFlex = true;
  DiskEvents_Register(ctx, true);
  // The mock reports a failed assertion as an exception.
  EXPECT_THROW(RMCK_FireServerEvent(ctx, RedisModuleEvent_ServerReady, 0, nullptr), std::exception);
  isFlex = savedFlex;
  RedisModule_FreeThreadSafeContext(ctx);
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "disk_module.h"

#include "search_disk.h"
#include "slot_cleanup.h"

bool DiskModule_CheckLoad(RedisModuleCtx *ctx) {
  // Disk-based indexes cannot be enabled after server startup
  if (SearchDisk_IsEnabled() &&
      !(RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_SERVER_STARTUP)) {
    RedisModule_Log(ctx, "error", "Cannot load module with disk indexes after server startup");
    return false;
  }
  return true;
}

void DiskModule_BeforeCleanup(void) {
  if (SearchDisk_IsEnabled()) {
    SlotCleanup_StopDiskJobs();
  }
  SearchDisk_StopMetrics();
}

bool DiskModule_RejectUnsupportedDrop(RedisModuleCtx *ctx, bool dropCommand, bool ddArg) {
  if (!SearchDisk_IsEnabledForValidation()) {
    return false;
  }
  if (dropCommand) {
    RedisModule_ReplyWithError(ctx, "FT.DROP is not supported in Redis Flex");
    return true;
  }
  if (ddArg) {
    RedisModule_ReplyWithError(ctx, "DD is not supported in Redis Flex");
    return true;
  }
  return false;
}

void DiskModule_DropIndex(RedisModuleCtx *ctx, IndexSpec *sp) {
  if (sp->diskSpec) {
    SearchDisk_CloseIndexOnMainThread(ctx, sp);
    SearchDisk_MarkIndexForDeletion(sp->diskSpec);
  }
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#pragma once

#include "redismodule.h"
#include "spec.h"

#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Module-level Flex hooks: load-time validation, cleanup and the Flex limits on index drop.
 * Each decides for itself whether Flex is involved, so module.c needs no disk checks of its own.
 */

/**
 * Validate that the module may load. Flex cannot be enabled after server startup. Logs an error
 * and returns false when the module must not load; true otherwise (always true without Flex).
 */
bool DiskModule_CheckLoad(RedisModuleCtx *ctx);

// Stop the disk's background jobs and metrics at the start of module cleanup, before indexes are
// freed. Safe to call without Flex.
void DiskModule_BeforeCleanup(void);

/**
 * Flex does not support FT.DROP, nor the DD argument of FT.DROPINDEX. Replies with the error and
 * returns true when the request is one of these under Flex; the caller must then return without
 * replying again. Call with `ddArg` false before the arguments are parsed to check the command,
 * and with `dropCommand` false and `ddArg` true once DD has been parsed.
 */
bool DiskModule_RejectUnsupportedDrop(RedisModuleCtx *ctx, bool dropCommand, bool ddArg);

/**
 * Flex does not support some commands. Returns the handler to register for command `name` (a
 * command or a "COMMAND|SUBCOMMAND" full name): `handler` itself, or, when the command is one Flex
 * does not support and Flex is enabled, a handler that replies "<command> is not supported in
 * Redis Flex". The set of unsupported commands lives here, so a change in what Flex supports does
 * not touch module.c. Call once, while registering the command.
 */
RedisModuleCmdFunc DiskModule_GateCommand(const char *name, RedisModuleCmdFunc handler);

// Close a dropped index's disk side on the main thread and mark it for deletion. No-op for an
// index with no disk side.
void DiskModule_DropIndex(RedisModuleCtx *ctx, IndexSpec *sp);

#ifdef __cplusplus
}
#endif

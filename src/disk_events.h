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

#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Subscribe the server events that only exist when Flex (disk) is enabled: slot-cleanup retry on
 * the cron loop, disk close on shutdown, server-ready initialization, and the persistence and SST
 * replication handlers that drive the disk consistency window. A no-op when Flex is disabled, so
 * callers do not need their own check.
 *
 * @param shutdownEventHandled true when a generic shutdown handler already owns the Shutdown
 *        event (RS_GLOBAL_DTORS), in which case the disk close is not subscribed.
 */
void DiskEvents_Register(RedisModuleCtx *ctx, bool shutdownEventHandled);

// Close disk indexes and the disk context on shutdown. Exposed for tests that drive it directly.
void ShutdownDiskClose(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data);

// Whether the per-index disk consistency hooks are currently open. An index created while
// they are must open its own window, or the close at POST_FORK finds it unpaired.
bool DiskConsistencyWindow_IsIndexWindowOpen(void);

#ifdef __cplusplus
}
#endif

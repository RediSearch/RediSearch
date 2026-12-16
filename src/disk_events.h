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

/**
 * React to a change of a server config. Refreshes Flex state derived from it (the disk memory
 * limit follows `bigredis-max-ram`). Ignores configs it does not own and is a no-op when the disk
 * is not initialized, so the generic config-change handler can forward every name.
 */
void DiskEvents_OnConfigChange(RedisModuleCtx *ctx, const char *confName);

// `hide-user-data-from-log` changed: push RSGlobalConfig.hideUserDataFromLog to the disk's log
// obfuscation. Call after the global config is updated. A no-op when the disk is not open.
void DiskEvents_OnHideUserDataFromLogsChanged(void);

/**
 * Loading-event hooks (RDB file, AOF or replication load) for the SST replication round that Flex
 * can ride on. They keep the "SST load staged" latch, so the generic loading handler needs no
 * disk state of its own.
 *
 * DiskEvents_LoadingStarted: call at any LOADING_*_START.
 * DiskEvents_SstRdbBaseReady: call at LOADING_SST_RDB_BASE_READY; opens the disk indexes of the
 *   SST load.
 * DiskEvents_HandleLoadingEnded: call once at LOADING_ENDED. Returns true when Flex handled the end
 *   of the load (opening the disk indexes of a hot restart, which gets no BASE_READY); the caller
 *   must then skip the legacy in-memory end-of-load. *finishSst is set to whether the load reused
 *   SST.
 * DiskEvents_LoadingFailed: call at LOADING_FAILED; tears down anything staged for the round.
 */
void DiskEvents_LoadingStarted(bool useSst);
void DiskEvents_SstRdbBaseReady(RedisModuleCtx *ctx);
bool DiskEvents_HandleLoadingEnded(RedisModuleCtx *ctx, bool useSst, bool *finishSst);
void DiskEvents_LoadingFailed(RedisModuleCtx *ctx);

/**
 * Keyspace-event hooks. HandleKeyspaceNotification calls the one that matches the event and keeps
 * the in-memory handling itself; everything Flex does differently lives behind these.
 *
 * DiskEvents_KeyLoaded: a key was loaded (non-SST load). Drops the D-ID the key arrived with, which
 *   names the saving process's documents, before the caller reindexes it. `key` must be a copy.
 * DiskEvents_KeyRestored: a key was RESTOREd. Drops the foreign D-ID before the caller reindexes.
 * DiskEvents_HandleKeyTtlChange: EXPIRE or PERSIST. Returns true when Flex handled it (by
 *   reindexing the key); false means the caller takes the in-memory expiration-only path.
 * DiskEvents_HandleHashFieldExpired / DiskEvents_HandleHashFieldTtlChange: HEXPIRED, or HEXPIRE and
 *   HPERSIST. Return true when Flex handled the event, which it does by ignoring it (logging a
 *   warning once); the caller then does nothing. False means the caller handles it in memory.
 *
 * The Handle* hooks act as well as answer, so call each exactly once per event and not inside a
 * wider condition.
 */
void DiskEvents_KeyLoaded(RedisModuleCtx *ctx, RedisModuleString *key);
void DiskEvents_KeyRestored(RedisModuleCtx *ctx, RedisModuleString *key);
bool DiskEvents_HandleKeyTtlChange(RedisModuleCtx *ctx, RedisModuleString *key,
                                   RedisModuleString **changedFields, size_t numChangedFields);
bool DiskEvents_HandleHashFieldExpired(RedisModuleCtx *ctx);
bool DiskEvents_HandleHashFieldTtlChange(RedisModuleCtx *ctx);

// Extra RedisModule_SetModuleOptions flags Flex needs on top of the generic ones; 0 when disabled.
int DiskEvents_ModuleOptions(void);

// Close disk indexes and the disk context on shutdown. Exposed for tests that drive it directly.
void ShutdownDiskClose(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data);

// Whether the per-index disk consistency hooks are currently open. An index created while
// they are must open its own window, or the close at POST_FORK finds it unpaired.
bool DiskConsistencyWindow_IsIndexWindowOpen(void);

#ifdef __cplusplus
}
#endif

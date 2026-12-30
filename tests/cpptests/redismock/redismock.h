/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef REDISMOCK_H
#define REDISMOCK_H
#include "redismodule.h"

// Forward declarations for C++
#ifdef __cplusplus
#include <functional>
#include <vector>
#include <map>
#include <string>
#include <cstdint>

struct RedisModuleIO {
  std::vector<uint8_t> buffer;
  size_t read_pos = 0;
  bool error_flag = false;
  // Runs once, after the next RMCK_SaveUnsigned, so a test can change state partway through a save.
  std::function<void()> after_next_save_unsigned;
};

// Minimal INFO-context recorder: RMCK_InfoAddFieldCString appends the
// (field, value) pairs a module writes, so tests can assert on them.
struct RedisModuleInfoCtx {
  std::vector<std::pair<std::string, std::string>> fields;
};

std::vector<std::vector<std::string>> &RMCK_GetPropagatedCommands(RedisModuleCtx *ctx);

// External interface for clearing KeyMeta storage
void RMCK_ClearKeyMetaStorage();
RedisModuleKeyMetaClassId RMCK_GetKeyMetaClassByName(const char *name);
// The encver the class was registered with; what a save of this build is tagged with.
int RMCK_GetKeyMetaClassVersion(RedisModuleKeyMetaClassId classId);
bool RMCK_KeyMetaSlotExists(const char *key, RedisModuleKeyMetaClassId classId);
// Dirty flag set by every SetKeyMeta on (key, class); tests clear it to simulate a key loaded
// clean from storage and then check that a change was reported through SetKeyMeta.
void RMCK_KeyMetaClearDirty(const char *key, RedisModuleKeyMetaClassId classId);
bool RMCK_KeyMetaIsDirty(const char *key, RedisModuleKeyMetaClassId classId);
int RMCK_KeyMetaRdbLoad(RedisModuleKeyMetaClassId classId, RedisModuleIO *io,
                        uint64_t *meta, int encver);
void RMCK_KeyMetaRdbSave(RedisModuleKeyMetaClassId classId, RedisModuleIO *io,
                         uint64_t *meta);
void RMCK_KeyMetaUnlink(RedisModuleKeyMetaClassId classId, uint64_t *meta);
bool RMCK_KeyMetaHasRename(RedisModuleKeyMetaClassId classId);
std::string &RMCK_GetLastError(RedisModuleCtx *ctx);
// Sequence of collection opens ("array:N", "map:N", ":postponed") and deferred-length closes
// ("setarray:N", "setmap:N") issued on this ctx.
std::vector<std::string> &RMCK_GetReplyLog(RedisModuleCtx *ctx);

// Configure the mock cluster topology used by RedisModule_GetClusterNodesList /
// GetClusterNodeInfo / GetClusterNodeSlotRanges / GetMyClusterID. Tests
// should call RMCK_ClusterMock_Reset() between cases. Pass an empty `slots`
// for a slot-less node. Mark the local node by including REDISMODULE_NODE_MYSELF
// in `flags`.
void RMCK_ClusterMock_Reset();
void RMCK_ClusterMock_AddNode(const char *id, const char *ip, int port, int flags,
                              const std::vector<RedisModuleSlotRange> &slots = {});

extern "C" {
#else
struct RedisModuleIO;
#endif

typedef int (*RMCKModuleLoadFunction)(RedisModuleCtx *, RedisModuleString **, int);

void RMCK_Bootstrap(RMCKModuleLoadFunction fn, const char **s, size_t n);

void RMCK_Notify(const char *action, int events, const char *key);

// While set, post-notification jobs for a key are refused, as Redis does on API misuse.
void RMCK_RefusePostNotificationJobsForKey(bool refuse);

// Calls every callback subscribed to `event`.
void RMCK_FireServerEvent(RedisModuleCtx *ctx, RedisModuleEvent event, uint64_t subevent, void *data);

// Destroy all globals
void RMCK_Shutdown(void);

// Create a new RDB IO context for testing
RedisModuleIO *RMCK_CreateRdbIO(void);

// Free an RDB IO context
void RMCK_FreeRdbIO(RedisModuleIO *io);

// Reset RDB IO context for reuse
void RMCK_ResetRdbIO(RedisModuleIO *io);

// RDB save/load functions
void RMCK_SaveUnsigned(RedisModuleIO *io, uint64_t value);
uint64_t RMCK_LoadUnsigned(RedisModuleIO *io);
void RMCK_SaveSigned(RedisModuleIO *io, int64_t value);
int64_t RMCK_LoadSigned(RedisModuleIO *io);
void RMCK_SaveDouble(RedisModuleIO *io, double value);
double RMCK_LoadDouble(RedisModuleIO *io);
void RMCK_SaveString(RedisModuleIO *io, RedisModuleString *s);
void RMCK_SaveStringBuffer(RedisModuleIO *io, const char *str, size_t len);
RedisModuleString *RMCK_LoadString(RedisModuleIO *io);
char *RMCK_LoadStringBuffer(RedisModuleIO *io, size_t *lenptr);
int RMCK_IsIOError(RedisModuleIO *io);
void RMCK_LogIOError(RedisModuleIO *io, const char *levelstr, const char *fmt, ...);
RedisModuleCtx *RMCK_GetContextFromIO(RedisModuleIO *io);
int RMCK_StringToULongLong(const RedisModuleString *str, unsigned long long *ull);


#ifdef __cplusplus
}
#endif
#endif

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

#ifdef ENABLE_ASSERT
#include "debug_commands.h" // IWYU pragma: keep
#endif

#include "config.h"
#include "notifications.h"
#include "disk_events.h"
#include "doc_id_meta.h"
#include "spec.h"
#include "indexes.h"
#include "indexer.h"
#include "doc_types.h"
#include "redismodule.h"
#include "rdb.h"
#include "module.h"
#include "util/workers.h"
#include "dictionary.h"
#include "asm_state_machine.h"
#include "disk_asm_import_window.h"
#include "disk_asm_import_rebuild.h"
#include "disk_asm_replica_wait.h"
#include "slot_cleanup.h"
#include "coord/rmr/redis_cluster.h"
#include "coord/config.h"
#include "cursor.h"
#include "search_disk.h"
#include "doc_id_meta.h"
#include "module_init_ffi.h"
#include "document_rs.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "slots_tracker_ffi.h"
#include "util/dict/dict.h"
#include "util/references.h"

RedisModuleString *global_RenameFromKey = NULL;
extern RedisModuleCtx *RSDummyContext;

// The list of events we handle in the notification callback.
#define REDIS_NOTIFICATION_EVENT_LIST(X)  \
  X(hset)                                 \
  X(hmset)                                \
  X(hsetnx)                               \
  X(hincrby)                              \
  X(hincrbyfloat)                         \
  X(hdel)                                 \
  X(del)                                  \
  X(set)                                  \
  X(rename_from)                          \
  X(rename_to)                            \
  X(restore)                              \
  X(hexpire)                              \
  X(hexpired)                             \
  X(expire)                               \
  X(persist)                              \
  X(hpersist)                             \
  X(change)                               \
  X(loaded)                               \
  X(copy_to)

// RedisJSON write events that should trigger a document reindex. Unlike the
// events above, the event string contains a dot, which is not a valid C token,
// so each entry carries both an identifier (used to generate the enum value)
// and the actual event string. Each gets its own enum value so individual
// commands can be handled differently in the future.
//
// Every write event RedisJSON emits must be listed here: one that is missing
// maps to _null_cmd and is dropped, so every index over the key keeps serving
// the document's previous value.
//
// These events are NOT pointer-cached like the core events: RedisJSON emits
// them through redismodule-rs, which builds a fresh temporary CString per call
// and frees it once the notification returns (see notify_keyspace_event in
// raw.rs). The pointer is therefore neither stable nor long-lived, so we always
// match them with strcmp instead of caching the pointer.
#define REDIS_JSON_NOTIFICATION_EVENT_LIST(X) \
  X(json_set,       "json.set")               \
  X(json_merge,     "json.merge")             \
  X(json_mset,      "json.mset")              \
  X(json_del,       "json.del")               \
  X(json_numincrby, "json.numincrby")         \
  X(json_nummultby, "json.nummultby")         \
  X(json_strappend, "json.strappend")         \
  X(json_arrappend, "json.arrappend")         \
  X(json_arrinsert, "json.arrinsert")         \
  X(json_arrpop,    "json.arrpop")            \
  X(json_arrtrim,   "json.arrtrim")           \
  X(json_toggle,    "json.toggle")            \
  X(json_clear,     "json.clear")             \
  X(json_numpowby,  "json.numpowby")

// Define an enum value for each event.
#define DECLARE_EVENT_ENUM(E) E##_cmd,
#define DECLARE_JSON_EVENT_ENUM(ID, STR) ID##_cmd,
enum RedisCmd {
  _null_cmd = 0,
  REDIS_NOTIFICATION_EVENT_LIST(DECLARE_EVENT_ENUM)
  REDIS_JSON_NOTIFICATION_EVENT_LIST(DECLARE_JSON_EVENT_ENUM)
};
#undef DECLARE_EVENT_ENUM
#undef DECLARE_JSON_EVENT_ENUM

// Declare a static variable for each event to hold the cached pointer.
// This caches the event string pointer for future comparisons to avoid strcmp in hot paths.
#define DECLARE_REDIS_NOTIFICATION_EVENT_CACHE(E) static const char *E##_event = NULL;
REDIS_NOTIFICATION_EVENT_LIST(DECLARE_REDIS_NOTIFICATION_EVENT_CACHE)
#undef DECLARE_REDIS_NOTIFICATION_EVENT_CACHE

int HandleKeyspaceNotification(RedisModuleCtx *ctx, enum RedisCmd redisCommand,
                               RedisModuleString *key, RedisModuleString **changedFields,
                               size_t numChangedFields);

// Transform the event string into its corresponding enum value. The core events
// (REDIS_NOTIFICATION_EVENT_LIST) are pointer-cached: Redis core passes static
// string literals, so once we have matched an event with strcmp we remember its
// pointer and short-circuit future notifications with a pointer comparison. The
// RedisJSON events cannot be cached this way (see REDIS_JSON_NOTIFICATION_EVENT_LIST)
// and are always matched with strcmp. Returns _null_cmd for anything we don't
// subscribe to.
static enum RedisCmd GetRedisCmd(const char *event) {

#define CHECK_CACHED_EVENT(E)     \
  else if (event == E##_event) {  \
    redisCommand = E##_cmd;       \
  }

#define CHECK_AND_CACHE_EVENT(E)  \
  else if (!strcmp(event, #E)) {  \
    redisCommand = E##_cmd;       \
    E##_event = event;            \
  }

#define CHECK_JSON_EVENT(ID, STR)  \
  else if (!strcmp(event, STR)) {  \
    redisCommand = ID##_cmd;       \
  }

  enum RedisCmd redisCommand;
  if (false) {} // dummy first statement to allow the else-if chain
  REDIS_NOTIFICATION_EVENT_LIST(CHECK_CACHED_EVENT)
  REDIS_NOTIFICATION_EVENT_LIST(CHECK_AND_CACHE_EVENT)
  REDIS_JSON_NOTIFICATION_EVENT_LIST(CHECK_JSON_EVENT)
  else redisCommand = _null_cmd;
  return redisCommand;

#undef CHECK_CACHED_EVENT
#undef CHECK_AND_CACHE_EVENT
#undef CHECK_JSON_EVENT
}

// The event enum travels in the payload pointer itself, so deferring allocates
// nothing per notification. We deliberately do not carry the raw event string:
// RedisJSON frees it once the notification returns (see GetRedisCmd).
void HandlePerKeyJobFunc(RedisModuleCtx *ctx, RedisModuleString *key, void *pd) {
  HandleKeyspaceNotification(ctx, (enum RedisCmd)(uintptr_t)pd, key, NULL, 0);
}

/**
 * Deferred payload for a subkey notification.
 *
 * The plain path packs its event enum into the payload pointer and allocates
 * nothing, but subkeys cannot travel that way: Redis owns `subkeys[]` and it is
 * only valid for the duration of the callback, while the indexing work runs
 * later in a post-notification job. So the array is copied and each element
 * retained here, and released by `freeSubkeyJobCtx`.
 */
typedef struct {
  enum RedisCmd redisCommand;
  size_t numFields;
  RedisModuleString **fields;
} SubkeyJobCtx;

static void freeSubkeyJobCtx(void *pd) {
  SubkeyJobCtx *jobCtx = pd;
  for (size_t i = 0; i < jobCtx->numFields; ++i) {
    RedisModule_FreeString(RSDummyContext, jobCtx->fields[i]);
  }
  rm_free(jobCtx->fields);
  rm_free(jobCtx);
}

static void HandleSubkeyPerKeyJobFunc(RedisModuleCtx *ctx, RedisModuleString *key, void *pd) {
  SubkeyJobCtx *jobCtx = pd;
  HandleKeyspaceNotification(ctx, jobCtx->redisCommand, key, jobCtx->fields, jobCtx->numFields);
}

static bool ShouldDeferKeyspaceNotification(enum RedisCmd redisCommand) {
  switch (redisCommand) {
    case _null_cmd:
    case loaded_cmd:
    case rename_from_cmd:
      return false;
    default:
      return true;
  }
}

int KeySpaceNotificationCallback(RedisModuleCtx *ctx, int type, const char *event,
                                 RedisModuleString *key) {
  REDISMODULE_NOT_USED(type);
  if (SearchDisk_IsEnabled() && DiskASM_IsKeyBeingImported(key)) {
    RS_LOG_ASSERT(GetRedisCmd(event) == _null_cmd || !DiskASM_ImportRebuild_IsRebuildingKey(key),
                  "ASM import: a write reached a slot being rebuilt");
    return REDISMODULE_OK;
  }
  enum RedisCmd redisCommand = GetRedisCmd(event);
  // Post-notification jobs run after the mutating command/module callback returns and any open
  // RedisModuleKey handles it held during notification emission are closed. Defer all handled
  // non-loaded notifications except rename_from, which only stores an owned source-key copy for
  // the following rename_to job.
  if (ShouldDeferKeyspaceNotification(redisCommand)) {
    int rc = RedisModule_AddPostNotificationJobForKey(ctx, HandlePerKeyJobFunc, key,
                                                     (void *)(uintptr_t)redisCommand, NULL);
    RS_LOG_ASSERT(rc == REDISMODULE_OK, "Failed to add post-notification job for key");
    return REDISMODULE_OK;
  }
  return HandleKeyspaceNotification(ctx, redisCommand, key, NULL, 0);
}

/**
 * Hash notifications, carrying the fields the command modified.
 *
 * Registered only when the running Redis exposes subkey notifications, and only
 * for `REDISMODULE_NOTIFY_HASH`. JSON and every other type keep
 * `KeySpaceNotificationCallback`
 *
 * `subkeys` may contain duplicates: Redis does not dedupe them, and neither do
 * we — a repeated field only costs a redundant comparison in the schema match.
 *
 * `count` of zero is a real case, not a defensive check: a module mutating a hash and
 * emitting `RedisModule_NotifyKeyspaceEvent` names no fields. It is passed on as an absent
 * change set rather than an empty one, which is the difference between "we do not know what
 * changed" and "nothing the index reads changed" — the former reindexes, the latter would
 * let the write be skipped and leave the document stale.
 */
void KeySpaceNotificationWithSubkeysCallback(RedisModuleCtx *ctx, int type, const char *event,
                                             RedisModuleString *key, RedisModuleString **subkeys,
                                             int count) {
  REDISMODULE_NOT_USED(type);
  if (SearchDisk_IsEnabled() && DiskASM_IsKeyBeingImported(key)) {
    RS_LOG_ASSERT(GetRedisCmd(event) == _null_cmd || !DiskASM_ImportRebuild_IsRebuildingKey(key),
                  "ASM import: a write reached a slot being rebuilt");
    return;
  }
  enum RedisCmd redisCommand = GetRedisCmd(event);
  if (redisCommand == _null_cmd) {
    return;
  }

  // Hash events are always deferred (ShouldDeferKeyspaceNotification only
  // exempts _null_cmd / loaded / rename_from, none of which reach here), so the
  // subkeys must outlive this callback.
  RS_LOG_ASSERT(ShouldDeferKeyspaceNotification(redisCommand),
                "hash subkey notifications are expected to be deferred");

  SubkeyJobCtx *jobCtx = rm_new(SubkeyJobCtx);
  jobCtx->redisCommand = redisCommand;
  jobCtx->numFields = count > 0 ? (size_t)count : 0;
  jobCtx->fields = jobCtx->numFields ? rm_malloc(jobCtx->numFields * sizeof(*jobCtx->fields)) : NULL;
  for (size_t i = 0; i < jobCtx->numFields; ++i) {
    jobCtx->fields[i] = RedisModule_HoldString(RSDummyContext, subkeys[i]);
  }

  int rc = RedisModule_AddPostNotificationJobForKey(ctx, HandleSubkeyPerKeyJobFunc, key, jobCtx,
                                                   freeSubkeyJobCtx);
  if (rc != REDISMODULE_OK) {
    // The job never runs, so nothing else will release the payload.
    freeSubkeyJobCtx(jobCtx);
    RS_LOG_ASSERT(false, "Failed to add post-notification job for key");
  }
}

int HandleKeyspaceNotification(RedisModuleCtx *ctx, enum RedisCmd redisCommand,
                               RedisModuleString *key, RedisModuleString **changedFields,
                               size_t numChangedFields) {

  RedisModuleKey *kp;
  DocumentType kType;

  switch (redisCommand) {

/********************************************************
 *  GROUP A: Normal operation (same handling in RAM and SearchDisk)
 ********************************************************/
    case loaded_cmd:
      // on loaded event the key is stack allocated so to use it to load the
      // document we must copy it
      if (!IS_SST_RDB_LOADING(ctx)) {
        key = RedisModule_CreateStringFromString(ctx, key);
        // Without SST the index is rebuilt from the keyspace, so any D-ID the key
        // arrived with names the saving process's documents. Clearing it here, rather
        // than dropping it in docIdMetaRDBLoad, keeps that callback faithful for Flex,
        // which reuses it to read keys back from flash during the load.
        if (SearchDisk_IsEnabled()) {
          DocIdMeta_Clear(ctx, key);
        }
        Indexes_UpdateMatchingWithSchemaRules(ctx, key, getDocTypeFromString(key), changedFields, numChangedFields); //TODO: avoid getDocTypeFromString ?
        RedisModule_FreeString(ctx, key);
      }
      break;

    case hset_cmd:
    case hmset_cmd:
    case hsetnx_cmd:
    case hincrby_cmd:
    case hincrbyfloat_cmd:
    case hdel_cmd:
      if (!IS_SST_RDB_LOADING(ctx)) {
        Indexes_UpdateMatchingWithSchemaRules(ctx, key, DocumentType_Hash, changedFields, numChangedFields);
      }
      break;
    case hexpired_cmd:
      if (!SearchDisk_IsEnabled()) {
        Indexes_UpdateMatchingWithSchemaRules(ctx, key, DocumentType_Hash, changedFields, numChangedFields);
      } else {
        static bool hexpired_warned = false;
        if (!hexpired_warned && Indexes_Count() > 0) {
          RedisModule_Log(ctx, "warning", "HEXPIRED event is not supported on Search when Flex is enabled. Ignoring HEXPIRED on Search");
          hexpired_warned = true;
        }
      }
      break;

    case expire_cmd:
    case persist_cmd:
      // EXPIRE/PERSIST only change the key's TTL; the document content,
      // schema-rule filters and inverted indexes are all unaffected. In the
      // in-memory flow we only need to refresh the doc-level expiration on
      // the matching DMDs. Disk-backed indexes still take the full reindex
      // path until they grow an equivalent fast path.
      if (SearchDisk_IsEnabled()) {
        Indexes_UpdateMatchingWithSchemaRules(ctx, key, getDocTypeFromString(key), changedFields, numChangedFields);
      } else {
        Indexes_UpdateMatchingDocExpiration(ctx, key, getDocTypeFromString(key));
      }
      break;

    case restore_cmd:
      // The payload's D-ID was saved by whichever process ran DUMP: its docIds name
      // other documents here, or this key's previous, already-unlinked incarnation.
      // No index here has indexed this new key yet, so every entry is foreign.
      // Optimization option: Open Key once and pass the open key down the stack to Indexes_UpdateMatchingWithSchemaRules.
      // Split of logic would be the risk (Indexes_UpdateMatchingWithSchemaRules is a clear signal on all the notifications that reindex a key)
      // Only processes that register the D-ID rdb_load can receive it (DocIdMeta_Init).
      if (SearchDisk_IsEnabledForValidation()) {
        DocIdMeta_Clear(ctx, key);
      }
      Indexes_UpdateMatchingWithSchemaRules(ctx, key, getDocTypeFromString(key), changedFields, numChangedFields);
      break;
    case copy_to_cmd:
      Indexes_UpdateMatchingWithSchemaRules(ctx, key, getDocTypeFromString(key), changedFields, numChangedFields);
      break;

    // Any RedisJSON write event reindexes the doc. Each command has its own enum
    // value, so if a command ever needs different handling, split it out of this
    // group instead of changing the whole set.
    case json_set_cmd:
    case json_merge_cmd:
    case json_mset_cmd:
    case json_del_cmd:
    case json_numincrby_cmd:
    case json_nummultby_cmd:
    case json_numpowby_cmd:
    case json_strappend_cmd:
    case json_arrappend_cmd:
    case json_arrinsert_cmd:
    case json_arrpop_cmd:
    case json_arrtrim_cmd:
    case json_toggle_cmd:
    case json_clear_cmd:
      Indexes_UpdateMatchingWithSchemaRules(ctx, key, DocumentType_Json, changedFields, numChangedFields);
      break;

    case rename_from_cmd:
      if (global_RenameFromKey) {
        RedisModule_FreeString(ctx, global_RenameFromKey);
      }
      global_RenameFromKey = RedisModule_CreateStringFromString(ctx, key);
      break;

    case rename_to_cmd:
      if (global_RenameFromKey) {
        Indexes_ReplaceMatchingWithSchemaRules(ctx, global_RenameFromKey, key);
        RedisModule_FreeString(ctx, global_RenameFromKey);
        global_RenameFromKey = NULL;
      }
      break;

/********************************************************
 *  GROUP B: Physical key removal — DocIdMeta unlink handles it (both modes)
 ********************************************************/
    case del_cmd:
    case set_cmd:
      // DEL/SET arrive because we subscribe to GENERIC/STRING for other events.
      // De-indexing is done earlier, by the DocIdMeta `unlink` callback (both
      // modes); for SET overwrites Redis unlinks the old value first.
      break;

/********************************************************
 *  GROUP C: Ignore in SearchDisk (field-TTL metadata only)
 ********************************************************/
    case hexpire_cmd:
    case hpersist_cmd:
      // HEXPIRE/HPERSIST only change per-field TTL metadata, so refresh the
      // matching specs' TTL tables without re-indexing the document. Disk-
      // backed indexes do not support field-TTL metadata and are skipped.
      if (!SearchDisk_IsEnabled()) {
        Indexes_UpdateMatchingHashFieldExpiration(ctx, key, getDocTypeFromString(key));
      } else {
        static bool hpexpire_warned = false;
        if (!hpexpire_warned && Indexes_Count() > 0) {
          RedisModule_Log(ctx, "warning", "Field-level expiration is not supported on Search when Flex is enabled. Ignoring HPEXPIRE/HPERSIST on Search");
          hpexpire_warned = true;
        }
      }
      break;

/********************************************************
 *  GROUP D: `change` — update; the empty-key (delete) branch is unlink-handled
 ********************************************************/
    case change_cmd:
      kp = RedisModule_OpenKey(ctx, key, REDISMODULE_READ);
      kType = DocumentType_Unsupported;
      if (kp) {
        kType = getDocType(kp);
        RedisModule_CloseKey(kp);
      }
      if (kType == DocumentType_Unsupported) {
        // In CRDT, an empty key means the key was deleted; de-indexing is done
        // by the DocIdMeta `unlink` callback (both modes).
        break;
      }
      // todo: here we will open the key again, we can optimize it by
      //       somehow passing the key pointer
      Indexes_UpdateMatchingWithSchemaRules(ctx, key, kType, changedFields, numChangedFields);
      break;
  }

  return REDISMODULE_OK;
}


// These events do not use ASM State Machine
void ShardingEvent(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  /**
   * On sharding event we need to do couple of things depends on the subevent given:
   *
   * 1. REDISMODULE_SUBEVENT_SHARDING_SLOT_RANGE_CHANGED
   *    On this event we know that the slot range changed and we might have data
   *    which no longer belongs to this shard, we must ignore it on searches
   *
   * 2. REDISMODULE_SUBEVENT_SHARDING_TRIMMING_STARTED
   *    This event tells us that the trimming process has started and keys will start to be
   *    deleted, we do not need to do anything on this event
   *
   * 3. REDISMODULE_SUBEVENT_SHARDING_TRIMMING_ENDED
   *    This event tells us that the trimming process has finished, we are not longer
   *    have data that are not belong to us and its safe to stop checking this on searches.
   */
  if (eid.id != REDISMODULE_EVENT_SHARDING) {
    RedisModule_Log(RSDummyContext, "warning", "Bad event given, ignored.");
    return;
  }

  switch (subevent) {
    case REDISMODULE_SUBEVENT_SHARDING_SLOT_RANGE_CHANGED:
      RedisModule_Log(ctx, "notice", "%s", "Got slot range change event, enter trimming phase.");
      isTrimming = true;
      break;
    case REDISMODULE_SUBEVENT_SHARDING_TRIMMING_STARTED:
      RedisModule_Log(ctx, "notice", "%s", "Got trimming started event, enter trimming phase.");
      isTrimming = true;
      workersThreadPool_OnEventStart();
      break;
    case REDISMODULE_SUBEVENT_SHARDING_TRIMMING_ENDED:
      RedisModule_Log(ctx, "notice", "%s", "Got trimming ended event, exit trimming phase.");
      isTrimming = false;
      // Since trimming is done in a part-time job while redis is running other commands, we notify
      // the thread pool to no longer receive new jobs (in RCE mode), and terminate the threads
      // ONCE ALL PENDING JOBS ARE DONE.
      workersThreadPool_OnEventEnd(false);
      break;
    default:
      RedisModule_Log(RSDummyContext, "warning", "Bad subevent given, ignored.");
  }
}

//We still do not rely on the TIMER_ID being 0 to check initialization state.
#define UNITIALIZED_TIMER_ID 0

struct TrimmingDelayCtx {
  bool checkTrimmingStateTimerIdScheduled;
  bool enableTrimmingTimerIdScheduled;
  RedisModuleTimerID checkTrimmingStateTimerId;
  RedisModuleTimerID enableTrimmingTimerId;
};

static struct TrimmingDelayCtx trimmingDelayCtx = {
  .checkTrimmingStateTimerIdScheduled = false,
  .enableTrimmingTimerIdScheduled = false,
  .checkTrimmingStateTimerId = UNITIALIZED_TIMER_ID,
  .enableTrimmingTimerId = UNITIALIZED_TIMER_ID
};

static void checkTrimmingStateCallback(RedisModuleCtx *ctx, void *privdata) {
  REDISMODULE_NOT_USED(privdata);
  // 1. Check counter of queries with old version
  // 2. If counter is 0, enable trimming and stop enableTrimmingTimer.
  // 3. Otherwise, reschedule the timer after TRIMMING_STATE_CHECK_DELAY.

  RedisModule_Log(ctx, "verbose", "Checking if we can start trimming migrated slots.");
  if (ASM_CanStartTrimming()) {
    RedisModule_Log(ctx, "notice", "No queries using the old version, Enabling trimming.");
    RS_ASSERT(trimmingDelayCtx.enableTrimmingTimerIdScheduled);
    RedisModule_StopTimer(ctx, trimmingDelayCtx.enableTrimmingTimerId, NULL);
    trimmingDelayCtx.enableTrimmingTimerId = UNITIALIZED_TIMER_ID;
    trimmingDelayCtx.enableTrimmingTimerIdScheduled = false;
    trimmingDelayCtx.checkTrimmingStateTimerId = UNITIALIZED_TIMER_ID;
    trimmingDelayCtx.checkTrimmingStateTimerIdScheduled = false;
    RedisModule_ClusterEnableTrim(ctx);
  } else {
    RedisModule_Log(ctx, "verbose", "Queries still using the old version, rescheduling check in %d milliseconds.", RSGlobalConfig.trimmingStateCheckDelayMS);
    trimmingDelayCtx.checkTrimmingStateTimerId = RedisModule_CreateTimer(ctx, RSGlobalConfig.trimmingStateCheckDelayMS, checkTrimmingStateCallback, NULL);
    trimmingDelayCtx.checkTrimmingStateTimerIdScheduled = true;
  }
}

static void enableTrimmingCallback(RedisModuleCtx *ctx, void *privdata) {
  REDISMODULE_NOT_USED(privdata);
  // Cancel the checkTrimmingStateCallback timer (Ignore error if it did not exist it does not matter)
  RedisModule_Log(ctx, "verbose", "Maximum delay reached. Enabling trimming.");
  if (!ASM_CanStartTrimming()) {
    RedisModule_Log(ctx, "warning", "Queries still using the old version, potential result inaccuracy.");
    CursorList_MarkASMInaccuracy();
  }
  RS_ASSERT(trimmingDelayCtx.checkTrimmingStateTimerIdScheduled);
  RedisModule_StopTimer(ctx, trimmingDelayCtx.checkTrimmingStateTimerId, NULL);
  trimmingDelayCtx.checkTrimmingStateTimerId = UNITIALIZED_TIMER_ID;
  trimmingDelayCtx.checkTrimmingStateTimerIdScheduled = false;
  trimmingDelayCtx.enableTrimmingTimerId = UNITIALIZED_TIMER_ID;
  trimmingDelayCtx.enableTrimmingTimerIdScheduled = false;
  RedisModule_ClusterEnableTrim(ctx);
}

void ClusterSlotMigrationEvent(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  REDISMODULE_NOT_USED(eid);
  RedisModuleClusterSlotMigrationInfo *info = (RedisModuleClusterSlotMigrationInfo *)data;
  RedisModuleSlotRangeArray *slots = info->slots;

  switch (subevent) {

    case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_IMPORT_STARTED:
      RedisModule_Log(RSDummyContext, "notice", "Got ASM import started event.");
      ASM_StateMachine_StartImport(slots);
      workersThreadPool_OnEventStart();
      break;
    case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_IMPORT_COMPLETED:
      ASM_StateMachine_CompleteImport(slots);
    case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_IMPORT_FAILED:
      if (!DiskASM_ImportRebuild_OnImportEnded(
              subevent == REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_IMPORT_COMPLETED)) {
        ASM_StateMachine_FailImport(slots);
      }
      RedisModule_Log(RSDummyContext, "notice", "Got ASM import %s event.", subevent == REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_IMPORT_FAILED ? "failed" : "completed");
      // Since importing is done in a part-time job while redis is running other commands, we notify
      // the thread pool to no longer receive new jobs, and terminate the threads ONCE ALL PENDING JOBS ARE DONE.
      workersThreadPool_OnEventEnd(false);
      break;

    // Flex sends the import stage events only to modules that set
    // REDISMODULE_OPTIONS_HANDLE_ASM_KEYSPACE_SST, which search does only on disk.
    case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_IMPORT_SST_BASE_READY:
      RS_ASSERT(SearchDisk_IsEnabled());
      RedisModule_Log(RSDummyContext, "notice", "Got ASM import SST base ready event, task %s.",
                      info->task_id);
      DiskASM_ImportRebuild_OnBaseReady(ctx, info);
      break;
    case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_IMPORT_RAM_OVERLAY_RESTORE_START:
      RS_ASSERT(SearchDisk_IsEnabled());
      RedisModule_Log(RSDummyContext, "notice", "Got ASM import RAM overlay start event, task %s.",
                      info->task_id);
      ASM_StateMachine_StartImportOverlay(slots);
      DiskASM_ImportRebuild_OnOverlayStart();
      break;
    case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_IMPORT_RAM_OVERLAY_RESTORE_END:
      RS_ASSERT(SearchDisk_IsEnabled());
      RedisModule_Log(RSDummyContext, "notice", "Got ASM import RAM overlay end event, task %s.",
                      info->task_id);
      // The slots stay in the import window until the rebuild this starts completes.
      DiskASM_ImportRebuild_OnOverlayEnd(ctx, info->task_id);
      break;

    // case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_MIGRATE_STARTED:
    // case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_MIGRATE_FAILED:
    case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_MIGRATE_COMPLETED:
      ASM_StateMachine_CompleteMigration(slots);
      // Start 2 timers. One for the minimal delay, and one for the maximal delay.
      RedisModule_Log(ctx, "notice", "Got ASM migrate completed event.");
      RS_ASSERT(trimmingDelayCtx.enableTrimmingTimerIdScheduled == trimmingDelayCtx.checkTrimmingStateTimerIdScheduled);
      if (trimmingDelayCtx.checkTrimmingStateTimerIdScheduled && trimmingDelayCtx.enableTrimmingTimerIdScheduled) {
        RedisModule_StopTimer(ctx, trimmingDelayCtx.checkTrimmingStateTimerId, NULL);
        trimmingDelayCtx.checkTrimmingStateTimerId = UNITIALIZED_TIMER_ID;
        trimmingDelayCtx.checkTrimmingStateTimerIdScheduled = false;
        RedisModule_StopTimer(ctx, trimmingDelayCtx.enableTrimmingTimerId, NULL);
        trimmingDelayCtx.enableTrimmingTimerId = UNITIALIZED_TIMER_ID;
        trimmingDelayCtx.enableTrimmingTimerIdScheduled = false;
        // This involves that a previous MIGRATION had already completed so we disable trimming, we need to enable trim to avoid a leak in
        // counter of Modules enabling trimming
        RedisModule_Log(ctx, "warning", "A migration completed while waiting to enable trimming from a previous migration");
        RedisModule_ClusterEnableTrim(ctx);
      }

      // Check if number of indices is 0. If so, we can start trimming immediately.
      if (Indexes_Count() == 0) {
        RedisModule_Log(ctx, "notice", "No indices found, allowing trimming immediately.");
        break;
      }

      RedisModule_ClusterDisableTrim(ctx);
      trimmingDelayCtx.checkTrimmingStateTimerId = RedisModule_CreateTimer(ctx, RSGlobalConfig.minTrimDelayMS, checkTrimmingStateCallback, NULL);
      trimmingDelayCtx.enableTrimmingTimerId = RedisModule_CreateTimer(ctx, RSGlobalConfig.maxTrimDelayMS, enableTrimmingCallback, NULL);
      trimmingDelayCtx.checkTrimmingStateTimerIdScheduled = true;
      trimmingDelayCtx.enableTrimmingTimerIdScheduled = true;
      break;

    case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_MIGRATE_MODULE_PROPAGATE:
      RedisModule_Log(RSDummyContext, "notice", "Got ASM migrate module propagate event.");
      // We need to propagate all auxiliary data (schemas and dictionaries)
      // If a new type implement `aux_save` and `aux_load` (of any version) we MUST propagate it here too.

      RedisModule_Log(RSDummyContext, "notice", "Propagating %zu schemas.", Indexes_Count());
      Indexes_Propagate(ctx);
      RedisModule_Log(RSDummyContext, "notice", "Finished propagating schemas.");

      RedisModule_Log(RSDummyContext, "notice", "Propagating %zu dictionaries.", Dictionary_Size());
      Dictionary_Propagate(ctx);
      RedisModule_Log(RSDummyContext, "notice", "Finished propagating dictionaries.");
      break;
  }
}


void ClusterSlotMigrationTrimEvent(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  REDISMODULE_NOT_USED(ctx);
  REDISMODULE_NOT_USED(eid);
  RedisModuleClusterSlotMigrationTrimInfo *info = (RedisModuleClusterSlotMigrationTrimInfo *)data;
  RedisModuleSlotRangeArray *slots = info->slots;

  switch (subevent) {

    case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_TRIM_STARTED:
      RedisModule_Log(RSDummyContext, "notice", "Got ASM trim started event.");
      workersThreadPool_OnEventStart();
      ASM_StateMachine_StartTrim(slots);
      break;
    case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_TRIM_COMPLETED:
      RedisModule_Log(RSDummyContext, "notice", "Got ASM trim completed event.");
      // Since trimming is done in a part-time job while redis is running other commands, we notify
      // the thread pool to no longer receive new jobs, and terminate the threads ONCE ALL PENDING JOBS ARE DONE.
      workersThreadPool_OnEventEnd(false);
      ASM_StateMachine_CompleteTrim(slots);
      break;
    case REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_TRIM_BACKGROUND:
      RedisModule_Log(RSDummyContext, "notice", "Got ASM background trim event.");
      // Redis detaches the slots' keys at once and frees them without running the key-meta
      // `unlink` callback, and no completion event follows, so both trim transitions happen here.
      ASM_StateMachine_StartTrim(slots);
      Indexes_DeleteSlots(slots);
      ASM_StateMachine_CompleteTrim(slots);
      break;
  }
}

static void ClusterTopologyChangeEvent(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent,
                                       void *data) {
  REDISMODULE_NOT_USED(eid);
  REDISMODULE_NOT_USED(subevent);
  RedisModuleClusterTopologyChangeInfo *info = data;
  RedisModule_Log(ctx, "verbose", "Got cluster topology change event (change flags: 0x%llx)", (unsigned long long)info->change_flags);
  RedisTopologyUpdater_OnTopologyChanged(ctx);
}

void ShutdownEvent(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  RedisModule_Log(ctx, "notice", "%s", "Begin releasing RediSearch resources on shutdown");
  RediSearch_CleanupModule(ctx);
  RedisModule_Log(ctx, "notice", "%s", "End releasing RediSearch resources");
}

#define BIGREDIS_MAX_RAM "bigredis-max-ram"

#define HIDE_USER_DATA_FROM_LOGS "hide-user-data-from-log"
#define REDIS_LOGLEVEL "loglevel"

bool getHideUserDataFromLogs() {
  return getRedisConfigBool(RSDummyContext, HIDE_USER_DATA_FROM_LOGS, false);
}

void onUpdatedHideUserDataFromLogs(RedisModuleCtx *ctx) {
  RSGlobalConfig.hideUserDataFromLog = getHideUserDataFromLogs();
  SearchDisk_UpdateLogObfuscation();
  if (RSGlobalConfig.hideUserDataFromLog) {
    RedisModule_Log(ctx, "notice", "Hide user data from search logs is now enabled, "
                   "search entity names (such as indexes and fields) in the logs will now be obfuscated");
  } else {
    RedisModule_Log(ctx, "notice", "Hide user data from search logs is now disabled, "
                   "search entity names (such as indexes and fields) in the logs will now be visible");
  }
}

static void onUpdatedLogLevel(RedisModuleCtx *ctx) {
  RedisModuleString *level = getRedisConfigValue(ctx, REDIS_LOGLEVEL);
  if (!level) {
    return;
  }
  TracingRedisModule_SetLogLevel(RedisModule_StringPtrLen(level, NULL));
  RedisModule_FreeString(ctx, level);
}

static void refreshDiskResourceState(RedisModuleCtx *ctx) {
  if (!SearchDisk_IsInitialized()) {
    return;
  }
  long long configured_memory_limit = getRedisConfigNumeric(ctx, BIGREDIS_MAX_RAM, 0);
  SearchDisk_UpdateMemoryLimit((size_t)configured_memory_limit);
}

void ConfigChangedCallback(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t event, void *data) {
  if (eid.id != REDISMODULE_EVENT_CONFIG ||
      event != REDISMODULE_SUBEVENT_CONFIG_CHANGE) {
    return;
  }
  RedisModuleConfigChangeV1 *ei = data;
  for (unsigned int i = 0; i < ei->num_changes; i++) {
    const char *conf = ei->config_names[i];
    if (!strcmp(conf, HIDE_USER_DATA_FROM_LOGS)) {
      onUpdatedHideUserDataFromLogs(ctx);
    }
    if (!strcmp(conf, BIGREDIS_MAX_RAM)) {
      refreshDiskResourceState(ctx);
    }
    if (strcmp(conf, REDIS_LOGLEVEL) == 0) {
      onUpdatedLogLevel(ctx);
    }
  }
}

// Set when a subkey subscription attempt has been made and rejected. Stays false until an
// attempt happens, so the probe below can still answer from capability alone before the first
// index exists -- the subscription is lazy, and a caller asking early needs a useful answer.
static bool RS_HashSubkeyRegistrationFailed = false;

// Whether the plain channel was forced, for testing the degraded path. Owned here rather
// than in the config: the lever exists only for tests, and `_FT.DEBUG` is unavailable
// unless the module was loaded with DEBUG, so it cannot be reached in production at all.
static bool RS_ForcePlainHashNotifications = false;

// File scope so `ForcePlainHashNotifications_Set` can refuse once the channel is chosen.
static bool RS_KeyspaceEvents_Initialized = false;

bool HashSubkeyNotificationsSupported(void) {
  return RedisModule_SubscribeToKeyspaceEventsWithSubkeys != NULL &&
         !RS_HashSubkeyRegistrationFailed && !RS_ForcePlainHashNotifications;
}

bool ForcePlainHashNotifications_Set(bool force) {
  // Refused after the subscription, not merely ineffective: the channel is chosen once, so
  // a later flip would leave `HashSubkeyNotificationsSupported` describing a channel that is
  // not in use, and a test could not tell the fallback from a working subscription.
  if (RS_KeyspaceEvents_Initialized) {
    return false;
  }
  RS_ForcePlainHashNotifications = force;
  return true;
}

void Initialize_KeyspaceNotifications() {
  if (!RS_KeyspaceEvents_Initialized) {
    // Physical key removal (EXPIRED/EVICTED) is de-indexed via the DocIdMeta
    // `unlink` callback in both modes, so we don't subscribe to those.
    int notifyFlags = REDISMODULE_NOTIFY_GENERIC | REDISMODULE_NOTIFY_HASH |
                      REDISMODULE_NOTIFY_STRING | REDISMODULE_NOTIFY_LOADED |
                      REDISMODULE_NOTIFY_MODULE;
    // Not KEY_TRIMMED: subscribing to it would force Redis onto per-key active trim. Background
    // trim is handled by the TRIM_BACKGROUND event. When someone else needs per-key trim, Redis
    // still trims actively, and those keys go through the DocIdMeta `unlink` callback like any
    // other deletion.
    // Take hash events over the subkey channel when the server has one: it names
    // the fields the command touched, letting a spec that indexes none of them
    // skip the reindex. Hash moves off the plain subscription entirely rather than
    // being served by both -- subscribing twice would deliver each hash event to
    // both callbacks and index it twice.
    //
    // Deliberately not SUBKEYS_REQUIRED. Not every hash event carries subkeys: a module
    // mutating a hash and emitting `RedisModule_NotifyKeyspaceEvent(..., NOTIFY_HASH, ...)`
    // names none. Requiring them would drop such an event from this subscription while the
    // plain one no longer covers hash either, so the write would reach neither callback and
    // the document's index entries would go stale. Instead the callback treats an event with
    // no subkeys as an unknown change set, which reindexes unconditionally.
    //
    // The pointer is NULL against a Redis that predates subkey notifications
    // (REDISMODULE_GET_API leaves it unset rather than failing the load); there
    // hash stays on the plain path and reindexes unconditionally, as before.
    //
    // Hash is dropped from the plain subscription only once the subkey one has actually been
    // accepted. Clearing the flag first and then ignoring the return would leave a server
    // whose registration failed with no hash subscription at all, and every later HSET and
    // HDEL would stop reaching the index -- silently, since nothing else reports it.
    // `_FT.DEBUG FORCE_PLAIN_HASH_NOTIFICATIONS` selects the plain channel regardless, so a test can
    // drive the path an older Redis takes. Nothing else reaches it: every CI lane runs a
    // server that has the API.
    if (RedisModule_SubscribeToKeyspaceEventsWithSubkeys &&
        !RS_ForcePlainHashNotifications) {
      if (RedisModule_SubscribeToKeyspaceEventsWithSubkeys(
              RSDummyContext, REDISMODULE_NOTIFY_HASH, /* flags */ 0,
              KeySpaceNotificationWithSubkeysCallback) == REDISMODULE_OK) {
        notifyFlags &= ~REDISMODULE_NOTIFY_HASH;
      } else {
        // Recorded, not just logged: the fallback is indistinguishable from an active subkey
        // subscription otherwise, and `HashSubkeyNotificationsSupported` is what tests and
        // operators ask.
        RS_HashSubkeyRegistrationFailed = true;
        RedisModule_Log(RSDummyContext, "warning",
                        "Failed to subscribe to hash subkey keyspace notifications; falling "
                        "back to reindexing the whole document on every hash write.");
      }
    }
    RedisModule_SubscribeToKeyspaceEvents(RSDummyContext, notifyFlags, KeySpaceNotificationCallback);
    RS_KeyspaceEvents_Initialized = true;
  }
}

void Initialize_ServerEventNotifications(RedisModuleCtx *ctx) {
  // RedisModule_SubscribeToServerEvent should exist since redis 6.0
  // We can assume it is always present

  // we do not need to scan after rdb load, i.e, there is not danger of losing results
  // after resharding, its safe to filter keys which are not in our slot range.
  if (RedisModule_ShardingGetKeySlot) {
    // we have server events support, lets subscribe to relevant events.
    RedisModule_Log(ctx, "notice", "Subscribe to sharding events");
    RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Sharding, ShardingEvent);
  }
  bool shutdownEventHandled = false;
  if (getenv("RS_GLOBAL_DTORS")) {
    // clear resources when the server exits
    // used only with sanitizer or valgrind
    RedisModule_Log(ctx, "notice", "Subscribe to clear resources on shutdown");
    RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Shutdown, ShutdownEvent);
    shutdownEventHandled = true;
  }

  RedisModule_Log(ctx, "notice", "Subscribe to config changes");
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Config, ConfigChangedCallback);

  RedisModule_Log(ctx, "notice", "Subscribe to cluster slot migration events");
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_ClusterSlotMigration, ClusterSlotMigrationEvent);
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_ClusterSlotMigrationTrim, ClusterSlotMigrationTrimEvent);
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_ForkChild, DiskASMReplicaWait_OnForkChild);

  // Proxy coordination receives topology through SEARCH.CLUSTERSET.
  if (!RS_UsesProxyCoordination()) {
    RedisModule_Log(ctx, "notice", "Subscribe to cluster topology change events");
    if (RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_ClusterTopologyChange, ClusterTopologyChangeEvent) != REDISMODULE_OK) {
      RedisModule_Log(ctx, "warning", "Cluster topology change event is not supported by the server. The cluster "
                                      "topology will not be refreshed automatically");
    }
  }

  // A no-op unless Flex is enabled. Must come after the generic shutdown handler is decided.
  DiskEvents_Register(ctx, shutdownEventHandled);
}



static int moduleOptions(bool asmKeyspaceSST) {
  int optionsFlags = SearchDisk_IsEnabled() ? REDISMODULE_OPTIONS_HANDLE_IO_ERRORS | REDISMODULE_OPTIONS_REQUIRE_LOADED_KEYS_IN_RAM : REDISMODULE_OPTIONS_HANDLE_IO_ERRORS;
  return asmKeyspaceSST ? optionsFlags | REDISMODULE_OPTIONS_HANDLE_ASM_KEYSPACE_SST : optionsFlags;
}

bool ASM_KeyspaceSSTSupported(void) {
  // The import rebuild (disk_asm_import_rebuild.h) calls these unchecked.
  return SearchDisk_IsEnabled() && RedisModule_ClusterAcquireImportGate &&
         RedisModule_ClusterReleaseImportGate && RedisModule_ClusterAbortSlotMigration &&
         RedisModule_ReplicaRequestFullSync && RedisModule_GetInternalSecret && RedisModule_IsKeyExpired &&
         RedisModule_AsyncScanStart;
}

void Initialize_RdbNotifications(RedisModuleCtx *ctx) {
  bool asmKeyspaceSST = ASM_KeyspaceSSTSupported();
  if (SearchDisk_IsEnabled() && !asmKeyspaceSST) {
    RedisModule_Log(ctx, "notice", "Slot migrations stay logical: the server lacks an SST import API");
  }
  RedisModule_SetModuleOptions(ctx, moduleOptions(asmKeyspaceSST));
}

void ASM_SetKeyspaceSSTModeForTests(RedisModuleCtx *ctx, bool enabled) {
  RS_ASSERT(ASM_KeyspaceSSTSupported());
  RedisModule_SetModuleOptions(ctx, moduleOptions(enabled));
}

void RoleChangeCallback(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  REDISMODULE_NOT_USED(eid);
  switch(subevent) {
  case REDISMODULE_EVENT_REPLROLECHANGED_NOW_MASTER:
    Indexes_SetTempSpecsTimers(TimerOp_Add);
    break;
  case REDISMODULE_EVENT_REPLROLECHANGED_NOW_REPLICA:
    Indexes_SetTempSpecsTimers(TimerOp_Del);
    break;
  }
}

void Initialize_RoleChangeNotifications(RedisModuleCtx *ctx) {
  int success = RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_ReplicationRoleChanged, RoleChangeCallback);
  RS_ASSERT(success != REDISMODULE_ERR); // should be supported in this redis version/release
  RedisModule_Log(ctx, "notice", "Enabled role change notification");
}

// Latched at any LOADING_*_START when an SST load is staged.
//
// The SST_RDB context flag is reliably ON when a load starts, but the server may
// clear it before LOADING_ENDED fires: a hot restart always does, and an SST
// replication does so once its RDB and SST phases are done, before the final
// ingestion wait. Latching at start lets the LOADING_ENDED handler run the
// finish step regardless of the flag's clear-timing.
static bool g_sstLoadStaged = false;

// This function is called in case the server is started or
// when the replica is loading the RDB file from the master.
void RDB_LoadingEvent(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  bool useSst = IS_SST_RDB_IN_PROCESS(ctx);

  switch (subevent) {
  case REDISMODULE_SUBEVENT_LOADING_RDB_START:
  case REDISMODULE_SUBEVENT_LOADING_AOF_START:
  case REDISMODULE_SUBEVENT_LOADING_REPL_START: {
    if (useSst) {
      g_sstLoadStaged = true;
    }
    // Two orthogonal dimensions here, logged separately:
    //  - source: where the data arrives from (chosen by rdbflags in the
    //    server's loadingFireEvent) — an RDB file, an AOF, or a replication
    //    full-sync stream.
    //  - disk strategy (driven by useSst): on an SST load the disk state
    //    arrives via the SST files and the streamed keys carry their DocIdMeta,
    //    so we KEEP the meta and reuse the on-disk index. On any non-SST load
    //    the index is rebuilt from the keyspace, and the loaded_cmd handler
    //    clears each key's stale DocIdMeta before reindexing it. A replication
    //    or RDB-file load can be either SST or non-SST, so source and strategy
    //    are independent.
    // The DocIdMeta RDB callbacks stay on for the whole load: Flex swaps keys
    // to and from flash through them, and a swap that dropped the meta would
    // lose the docIds the reindex just assigned.
    const char *source = subevent == REDISMODULE_SUBEVENT_LOADING_AOF_START    ? "AOF"
                         : subevent == REDISMODULE_SUBEVENT_LOADING_REPL_START ? "REPLICATION"
                                                                               : "RDB_FILE";
    Indexes_StartRDBLoadingEvent(ctx);
    if (SearchDisk_IsEnabled()) {
      DiskASM_ImportRebuild_OnLoadingStarted();
    }
    workersThreadPool_OnEventStart();
    RedisModule_Log(RSDummyContext, "notice", "LOAD start source=%s sst=%s disk=%s", source,
                    useSst ? "true" : "false", useSst ? "reuse-from-SST" : "rebuild-from-keyspace");
    break;
  }
  case REDISMODULE_SUBEVENT_LOADING_SST_START:
    RedisModule_Log(RSDummyContext, "notice", "LOAD sst-ingest start");
    break;
  case REDISMODULE_SUBEVENT_LOADING_SST_ENDED:
    RedisModule_Log(RSDummyContext, "notice", "LOAD sst-ingest end");
    break;
  case REDISMODULE_SUBEVENT_LOADING_RDB_ENDED:
    RedisModule_Log(RSDummyContext, "notice", "LOAD rdb-stream end");
    break;
  case REDISMODULE_SUBEVENT_LOADING_ENDED: {
    // The server may have cleared the SST_RDB flag before firing this event
    // (see g_sstLoadStaged), so decide from the latch as well as the flag.
    bool finishSst = useSst || g_sstLoadStaged;
    g_sstLoadStaged = false;
    if (!SearchDisk_IsEnabled()) {
      // This only handles legacy indices that are not available in disk
      Indexes_EndRDBLoadingEvent(ctx);
    } else if (finishSst) {
      Indexes_FinishSSTReplication(ctx);
    }
    workersThreadPool_OnEventEnd(true);
    Indexes_EndLoading();
    if (SearchDisk_IsEnabled()) {
      DiskASM_ImportRebuild_OnLoadingEnded(ctx, finishSst);
    }
    RedisModule_Log(RSDummyContext, "notice", "LOAD end disk=%s ok=true",
                    finishSst ? "reuse-from-SST" : "rebuild-from-keyspace");
    break;
  }
  case REDISMODULE_SUBEVENT_LOADING_FAILED:
    // If the failure happens in the middle of an SST replication round (master
    // aborted, network dropped, validation rejected, etc.) Redis fires LOADING_FAILED. Tear down anything we
    // staged for the round so the next attempt starts from a clean slate.
    // No-op when no specs are staged.
    g_sstLoadStaged = false;
    if (SearchDisk_IsEnabled()) {
      Indexes_AbortSSTReplicationLoading(ctx);
      DiskASM_ImportRebuild_OnLoadingFailed();
    }
    workersThreadPool_OnEventEnd(true);
    Indexes_EndLoading();
    RedisModule_Log(RSDummyContext, "notice", "LOAD end ok=false");
    break;
  default:
    RS_LOG_ASSERT_FMT(0, "Unknown sub-event %llu", (unsigned long long)subevent);
    break;
  }
}

void LoadingProgressCallback(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  RedisModule_Log(RSDummyContext, "debug", "Waiting for background jobs to be executed while loading is in progress (progress is %d)",
  ((RedisModuleLoadingProgress *)data)->progress);
  // Here draining is safe because no read queries are expected to run while loading is in progress.
  workersThreadPool_Drain(ctx, 100);
}

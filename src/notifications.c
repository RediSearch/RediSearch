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
#include "slot_cleanup.h"
#include "coord/rmr/redis_cluster.h"
#include "coord/config.h"
#include "cursor.h"
#include "search_disk.h"
#include "gc/disk_gc.h"
#include "gc/gc.h"
#include "doc_id_meta.h"
#include "module_init_ffi.h"
#include "document_rs.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "search_disk_api.h"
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
      RedisModule_Log(RSDummyContext, "notice", "Got ASM import %s event.", subevent == REDISMODULE_SUBEVENT_CLUSTER_SLOT_MIGRATION_IMPORT_FAILED ? "failed" : "completed");
      // Since importing is done in a part-time job while redis is running other commands, we notify
      // the thread pool to no longer receive new jobs, and terminate the threads ONCE ALL PENDING JOBS ARE DONE.
      workersThreadPool_OnEventEnd(false);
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

static void ServerReadyEvent(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  REDISMODULE_NOT_USED(eid);
  REDISMODULE_NOT_USED(subevent);
  REDISMODULE_NOT_USED(data);
  RS_ASSERT(SearchDisk_IsEnabled());
  RedisModule_Log(ctx, "notice", "Got Server ready event.");
  bool disk_initialized = SearchDisk_Initialize(ctx);
  RS_LOG_ASSERT(disk_initialized, "Search Disk is enabled but could not be initialized")
  if (RSGlobalConfig.numWorkerThreads == 0) {
    RSGlobalConfig.numWorkerThreads = DEFAULT_WORKER_THREADS_FLEX;
    workersThreadPool_SetNumWorkers();
    RedisModule_Log(ctx, "notice", "WORKERS set to 1 (Flex mode default)");
  }
}

void ShutdownEvent(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  RedisModule_Log(ctx, "notice", "%s", "Begin releasing RediSearch resources on shutdown");
  RediSearch_CleanupModule(ctx);
  RedisModule_Log(ctx, "notice", "%s", "End releasing RediSearch resources");
}

// Latched true when a foreground hot-restart save runs (see PersistenceEvent for
// how SYNC_RDB_START is recognised as one). On a successful save it stays set, because the save is
// immediately followed by process exit and the shutdown handler below reads it
// to decide whether the on-disk DBs must be preserved for the restart. It is
// cleared again if the save fails (PERSISTENCE_FAILED): the process keeps
// running after a failed save, so a later ordinary shutdown must not mistake the
// stale latch for a successful hot restart and skip the on-disk index deletion.
static bool g_hotRestartSave = false;

// Whether the server marks hot-restart saves with REDISMODULE_PERSISTENCE_FLAG_HOT_RESTART.
// Servers that have RedisModuleEvent_SSTPersistence do. On older ones a hot restart is the
// only foreground save with the SST flag on, so the flag alone identifies it.
static bool g_serverReportsHotRestart = false;

// True while the disk consistency window belongs to an SST persistence backup: opened at
// its PRE_CHECKPOINT, closed at its SNAPSHOT_TAKEN or ABORT. A hot-restart save that takes a
// backup clears it at SYNC_RDB_START and ends the window the hot-restart way instead.
static bool g_sstPersistenceWindow = false;

// Delete every disk-backed index's on-disk database on a normal shutdown.
//
// Why an *explicit* close (and not just a mark) is required here:
//
// The actual file deletion lives in the Rust side, in the database's Drop.
// The catch is *ownership*: the Rust index handle is owned by
// the C IndexSpec as a raw pointer (sp->diskSpec, a Box::into_raw), and the
// ONLY thing that ever drops that Box is SearchDisk_CloseIndex.
//
// The teardown runs in three steps, waiting out any in-flight disk GC run in the
// middle. This close force-drops the Box directly, bypassing the StrongRef refcount
// that normally serialises a background GC cycle against the close (on FT.DROPINDEX
// the StrongRef destructor defers the close until periodicCb releases its ref).
// Without the wait, a GC compaction cycle still running run_gc against a spec we
// drop here dereferences a freed database -> SIGSEGV (see
// docs/design/gc-shutdown-teardown-race-crash.md).
static void DeleteDiskIndexesOnShutdown(RedisModuleCtx *ctx) {
  if (!specDict_g) {
    return;
  }

  // Pass 1: main-thread teardown + mark for deletion on every disk spec.
  // SearchDisk_MarkIndexForDeletion also disable_compactions(), which cancels the
  // in-flight GC cycle (the GC pool has a single thread) so the wait below returns
  // promptly instead of sitting through a full compaction.
  dictIterator *iter = dictGetIterator(specDict_g);
  dictEntry *entry = NULL;
  while ((entry = dictNext(iter))) {
    StrongRef spec_ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(spec_ref);
    if (sp && sp->diskSpec) {
      // Main-thread teardown must always precede close (see SearchDisk_CloseIndex docs).
      SearchDisk_CloseIndexOnMainThread(ctx, sp);
      SearchDisk_MarkIndexForDeletion(sp->diskSpec);
    }
  }
  dictReleaseIterator(iter);

  // Take the run lock and disable disk GC, waiting out any in-flight run: after this
  // no run is executing and none will start.
  DiskGC_LockRunsAndDisable();

  // Pass 2: drop each Rust handle — closes SpeedB and deletes the marked files.
  iter = dictGetIterator(specDict_g);
  while ((entry = dictNext(iter))) {
    StrongRef spec_ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(spec_ref);
    if (sp && sp->diskSpec) {
      SearchDisk_CloseIndex(sp->diskSpec);
      sp->diskSpec = NULL;
    }
  }
  dictReleaseIterator(iter);

  DiskGC_UnlockRuns();

#ifdef ENABLE_ASSERT
  SyncPoint_Wait(SYNC_POINT_AFTER_DISK_INDEX_CLOSE);
#endif
}

// Workers are not waited for: one that still holds a dropped index (for example after FLUSHALL)
// finds the disk context closed when it releases it, and SearchDisk_CloseIndex then leaks the
// index instead of closing it. Its files are reclaimed by the startup cleanup of the storage.
void ShutdownDiskClose(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  SlotCleanup_StopDiskJobs();
  RedisModule_Log(ctx, "notice", "%s", "Begin releasing RediSearch DiskAPI resources on shutdown");
  if (!g_hotRestartSave) {
    RedisModule_Log(ctx, "notice", "%s",
                    "Deleting on-disk search indexes on shutdown (not a hot restart)");
    DeleteDiskIndexesOnShutdown(ctx);
  } else {
    // Hot restart preserves the on-disk DBs, but SearchDisk_Close still closes the
    // shared DiskContext; wait out any in-flight disk GC run first so no compaction
    // races that close. The checkpoint (index_spec_open_consistency_window) already
    // disable_compactions()d during the save, so this wait is prompt. Nothing clears
    // sp->diskSpec here, so release the lock immediately — the wait is all we need.
    DiskGC_LockRunsAndDisable();
    DiskGC_UnlockRuns();
  }
  SearchDisk_Close(ctx);
#ifdef ENABLE_ASSERT
  // Lets a worker that holds a dropped index release it now that the context is closed, and keeps
  // the process alive long enough for it to do so.
  SyncPoint_Signal(SYNC_POINT_BEFORE_AREQ_SPEC_RELEASE);
  SyncPoint_Wait(SYNC_POINT_AFTER_DISK_CONTEXT_CLOSE);
#endif
  RedisModule_Log(ctx, "notice", "%s", "End releasing RediSearch DiskAPI resources");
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

// Iterate every live IndexSpec with a disk-backed companion and invoke `fn`
// against the IndexSpec. This must be called from the main thread
static void ForEachIndex(void (*fn)(IndexSpec *)) {
  if (!specDict_g) {
    return;
  }
  dictIterator *iter = dictGetIterator(specDict_g);
  dictEntry *entry = NULL;
  while ((entry = dictNext(iter))) {
    StrongRef spec_ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(spec_ref);
    if (sp) {
      RS_ASSERT(sp->diskSpec);
      fn(sp);
    }
  }
  dictReleaseIterator(iter);
}

static void PauseIndexGCScheduling(IndexSpec *sp) {
  if (sp->gc) {
    GCContext_PauseScheduling(sp->gc);
  }
}

static void ResumeIndexGCScheduling(IndexSpec *sp) {
  if (sp->gc) {
    GCContext_ResumeScheduling(sp->gc);
  }
}

static void FlushIndex(IndexSpec *sp) {
  if (sp->diskSpec) {
    SearchDisk_Flush(sp->diskSpec);
  }
}

// ForEachIndex takes a one-argument hook, so the gate flag rides in these two.
static void CloseWindowReopeningGate(IndexSpec *sp) {
  SearchDisk_CloseConsistencyWindow(sp, true);
}

static void CloseWindowKeepingGateClosed(IndexSpec *sp) {
  SearchDisk_CloseConsistencyWindow(sp, false);
}

static bool InForkChild(void) {
  return (RedisModule_GetContextFlags(RSDummyContext) & REDISMODULE_CTX_FLAGS_IS_CHILD) != 0;
}

// Backstop only; the begin hook cancels compactions first, so the expected wait is that
// cycle's cancellation tail. Bounded because it runs on the main thread under the GIL.
#define DISK_GC_CONSISTENCY_DRAIN_TIMEOUT_MS 5000

// TODO(MOD-17856): re-review this state machine's shape -- whether GC_PAUSED and INDEX_HOOKS
// need to be separate parts, and whether Quiesce/Seal and End's dispositions read well.
// What the window is currently holding. One variable rather than three flags, because the
// parts are acquired and released on different events and every unwind has to ask "which of
// these do I still hold?" -- as a bitmask that is one load, and DISK_WINDOW_NONE answers
// "anything at all?".
typedef enum {
  DISK_WINDOW_NONE = 0,
  // The vecsim_disk global lock, which keeps background vector index jobs off on-disk state.
  // The shortest-lived part: POST_CHECKPOINT drops it and PRE_FORK retakes it.
  DISK_WINDOW_VECSIM_LOCK = 1 << 0,
  // The disk GC pause (thread pool plus per-index scheduling). Held PRE_CHECKPOINT..POST_FORK
  // as one hold, and outlives the rest on a hot restart, which stays paused through exit.
  DISK_WINDOW_GC_PAUSED = 1 << 1,
  // The per-index disk hooks. This side owns their pairing, since it is the only side that
  // knows the event sequence: the disk side is told to open once and close once, so it needs
  // no idempotence of its own.
  DISK_WINDOW_INDEX_HOOKS = 1 << 2,
} DiskWindowParts;

static unsigned disk_window_held = DISK_WINDOW_NONE;

static bool DiskConsistencyWindow_IsOpen(void) {
  return disk_window_held != DISK_WINDOW_NONE;
}

bool DiskConsistencyWindow_IsIndexWindowOpen(void) {
  return (disk_window_held & DISK_WINDOW_INDEX_HOOKS) != 0;
}

// One close per open. Two End paths can fire for one failed save - PERSISTENCE_FAILED is gated
// on DiskConsistencyWindow_IsOpen, SST ABORT is not - and the disk side no longer absorbs the
// repeat.
static void CloseIndexWindows(void (*how)(IndexSpec *)) {
  if (disk_window_held & DISK_WINDOW_INDEX_HOOKS) {
    ForEachIndex(how);
    disk_window_held &= ~(unsigned)DISK_WINDOW_INDEX_HOOKS;
  }
}

// Quiesce every background writer that could mutate on-disk state, and tell each index to
// open its window. Runs at the two points that start a window - SST PRE_CHECKPOINT and the
// foreground hot-restart save - and not at PRE_FORK, which inherits this quiesce and needs
// only DiskConsistencyWindow_Seal.
static void DiskConsistencyWindow_Quiesce(void) {
  if (disk_window_held & DISK_WINDOW_INDEX_HOOKS) {
    return;
  }
  if (!(disk_window_held & DISK_WINDOW_GC_PAUSED)) {
    GC_ThreadPoolPause();               // no queued job starts
    ForEachIndex(PauseIndexGCScheduling);  // no timer queues one
    disk_window_held |= DISK_WINDOW_GC_PAUSED;
  }

  SlotCleanup_PauseDiskJobs();
  ForEachIndex(SearchDisk_OpenConsistencyWindow);  // disable + cancel compactions
  disk_window_held |= DISK_WINDOW_INDEX_HOOKS;
}

// Seal the window against what the quiesce cannot stop on its own, immediately before the
// on-disk state is captured. Runs at every capture point, PRE_FORK included: the drain is
// what keeps a disk GC thread from holding one of its own in-memory structures mid-mutation
// when the fork lands, which a child would inherit locked with the owner thread gone, and it
// can only give that guarantee at the moment it runs.
//
// The step order is load-bearing. The quiesce cancelled compactions first, which is what
// lets this drain finish promptly; and flushing last, under the vector consistency lock, is
// what keeps both classes of background writer out of what gets captured.
static void DiskConsistencyWindow_Seal(void) {
  if (!GC_ThreadPoolWaitForPause(DISK_GC_CONSISTENCY_DRAIN_TIMEOUT_MS)) {
    // Cannot decline the snapshot from here - the subevent handler returns void.
    RedisModule_Log(RSDummyContext, "warning",
                    "Disk consistency window: %zu disk GC job(s) still running after %d ms; "
                    "proceeding without the fork-safety guarantee",
                    GC_ThreadPoolJobsInProgress(), DISK_GC_CONSISTENCY_DRAIN_TIMEOUT_MS);
  }

  // After the drain, never before: a GC run needing this lock would deadlock against us.
  VecSimDisk_AcquireConsistencyLock();
  disk_window_held |= DISK_WINDOW_VECSIM_LOCK;

  // Flush last, under the lock. Both classes of background writer are now excluded: the
  // disk GC by the drain, vector jobs by the lock. Flushing inside the quiesce would leave
  // the whole drain as a gap in which vector jobs could dirty on-disk state.
  ForEachIndex(FlushIndex);
}

// Open a full window: quiesce, then seal. Used by the two window-start points, so they cannot
// drift apart on the protocol. Pairs with DiskConsistencyWindow_End.
static void DiskConsistencyWindow_Begin(void) {
  DiskConsistencyWindow_Quiesce();
  DiskConsistencyWindow_Seal();
}

// How much of the window to give back. Which parts are released is correlated - the finalize
// hook and the disk-GC disposition cannot disagree - so it travels as one parameter.
typedef enum {
  // SST POST_CHECKPOINT: the checkpoint is taken but the fork has not happened, so release
  // only the vector lock (which PRE_FORK retakes) and leave the rest held.
  DISK_WINDOW_END_CHECKPOINT,
  // POST_FORK, SST ABORT, or a failed foreground save: the process keeps running.
  DISK_WINDOW_END_RESUME,
  // Successful hot restart: the process exits shortly and the kept on-disk DBs must stay
  // frozen at what restart.rdb serialized, so disk GC stays paused and the numeric
  // consistency gate stays closed.
  DISK_WINDOW_END_HOT_RESTART,
} DiskWindowEnd;

// Give back some or all of the window opened by DiskConsistencyWindow_Begin. Safe on a path
// where it was never opened, or was only partly opened (e.g. SST ABORT): each part is
// released only if held. The parts have different lifetimes - DISK_WINDOW_END_CHECKPOINT
// drops the vector lock but keeps disk GC paused - so an abort between POST_CHECKPOINT and
// PRE_FORK sees the pause held and the lock not.
static void DiskConsistencyWindow_End(DiskWindowEnd how) {
  if (InForkChild()) {
    // Reached because the child fires its own PERSISTENCE_ENDED/FAILED from stopSaving, and
    // sees these bits through COW - not a window this process opened. The child owns no GC
    // threads and must not run the finalize hooks: they re-enable compactions against DB
    // files the parent owns.
    disk_window_held = DISK_WINDOW_NONE;
    return;
  }

  switch (how) {
    case DISK_WINDOW_END_CHECKPOINT:
      // Nothing per-index: the fork still needs the quiesce, and re-seals over it.
      break;

    case DISK_WINDOW_END_HOT_RESTART:
      // Close the hooks but leave the GC paused, so the kept DBs cannot advance past what
      // restart.rdb captured in the moments before the process exits.
      CloseIndexWindows(CloseWindowKeepingGateClosed);
      break;

    case DISK_WINDOW_END_RESUME:
      CloseIndexWindows(CloseWindowReopeningGate);
      if (disk_window_held & DISK_WINDOW_GC_PAUSED) {
        ForEachIndex(ResumeIndexGCScheduling);
        GC_ThreadPoolResume();
        disk_window_held &= ~(unsigned)DISK_WINDOW_GC_PAUSED;
      }
      break;
  }

  // Given back on every path: PRE_FORK retakes it after POST_CHECKPOINT drops it.
  if (disk_window_held & DISK_WINDOW_VECSIM_LOCK) {
    VecSimDisk_ReleaseConsistencyLock();
    disk_window_held &= ~(unsigned)DISK_WINDOW_VECSIM_LOCK;
  }
  if (how == DISK_WINDOW_END_RESUME) {
    SlotCleanup_ResumeDiskJobs();
  }
}


// Native backup capture (Redis Flex BACKUP START), delivered only to a module that sets
// REDISMODULE_OPTIONS_NATIVE_SST_CAPTURE. It reuses the SST replication sub-events with a
// RedisModuleSSTCaptureInfo, all within one main-thread call: PRE_CHECKPOINT,
// POST_CHECKPOINT and PRE_FORK, then Redis takes its one checkpoint and forks, then
// POST_FORK or ABORT. Redis fails the backup unless every phase is answered OK.
static void NativeCaptureEvent(RedisModuleCtx *ctx, uint64_t subevent,
                               RedisModuleSSTCaptureInfo *info) {
  if (info->version != REDISMODULE_SST_CAPTURE_INFO_VERSION || info->size < sizeof(*info)) {
    RedisModule_Log(ctx, "warning", "Native capture: unsupported info version %llu",
                    (unsigned long long)info->version);
    return;
  }
  const unsigned long long op = info->operation_id;
  // Before the disk DB opens there are no disk indexes to hold.
  const bool disk = SearchDisk_IsInitialized();
  switch (subevent) {
    case REDISMODULE_SUBEVENT_SST_REPL_PRE_CHECKPOINT:
      RedisModule_Log(ctx, "notice", "Native capture %llu: PRE_CHECKPOINT", op);
      if (disk) {
        // Redis admits no capture while another snapshot holds the disk indexes.
        RS_ASSERT(!DiskConsistencyWindow_IsOpen());
        DiskConsistencyWindow_Begin();
      }
      break;
    case REDISMODULE_SUBEVENT_SST_REPL_POST_CHECKPOINT:
      // Unlike replication, no checkpoint precedes this and PRE_FORK follows in the same
      // call, so the seal stays on.
      RedisModule_Log(ctx, "notice", "Native capture %llu: POST_CHECKPOINT", op);
      break;
    case REDISMODULE_SUBEVENT_SST_REPL_PRE_FORK:
      RedisModule_Log(ctx, "notice", "Native capture %llu: PRE_FORK", op);
      RS_ASSERT(!disk || (disk_window_held & DISK_WINDOW_VECSIM_LOCK));
      break;
    case REDISMODULE_SUBEVENT_SST_REPL_POST_FORK:
    case REDISMODULE_SUBEVENT_SST_REPL_ABORT:
      RedisModule_Log(ctx, "notice", "Native capture %llu: %s", op,
                      subevent == REDISMODULE_SUBEVENT_SST_REPL_ABORT ? "ABORT" : "POST_FORK");
      DiskConsistencyWindow_End(DISK_WINDOW_END_RESUME);
      break;
    default:
      RS_LOG_ASSERT_FMT(false, "Received unknown sub-event %llu for native capture",
                        (unsigned long long)subevent);
      RedisModule_Log(ctx, "warning", "Native capture %llu: unknown sub-event %llu", op,
                      (unsigned long long)subevent);
      return;
  }
  info->status = REDISMODULE_SST_CAPTURE_OK;
}

// SST replication event handler.
//
// Dispatches each replication sub-event to the matching per-spec wrapper in
// search_disk.h. Replication passes no data; a native backup capture does.
//
static void SSTReplicationEvent(RedisModuleCtx *ctx, RedisModuleEvent eid,
                                uint64_t subevent, void *data) {
  REDISMODULE_NOT_USED(eid);
  RS_ASSERT(SearchDisk_IsEnabled());

  if (data) {
    NativeCaptureEvent(ctx, subevent, data);
    return;
  }
  if (!SearchDisk_IsInitialized()) {
    return;
  }

  switch (subevent) {
    case REDISMODULE_SUBEVENT_SST_REPL_PRE_CHECKPOINT:
      RedisModule_Log(ctx, "notice", "SST replication: PRE_CHECKPOINT");
      // Hold the consistency lock across the checkpoint so background vector
      // index jobs cannot mutate on-disk state while the checkpoint is taken.
      // Released at POST_CHECKPOINT (or unwound by ABORT); PRE_FORK re-seals with
      // it. The quiesce this opens stays held through POST_FORK.
      DiskConsistencyWindow_Begin();
      break;
    case REDISMODULE_SUBEVENT_SST_REPL_POST_CHECKPOINT:
      RedisModule_Log(ctx, "notice", "SST replication: POST_CHECKPOINT");
      // No matching disk hook here - OSS handles the checkpoint itself - so this gives back
      // only the vector lock and leaves the quiesce for PRE_FORK to inherit.
      RS_ASSERT(disk_window_held & DISK_WINDOW_VECSIM_LOCK);
      DiskConsistencyWindow_End(DISK_WINDOW_END_CHECKPOINT);
      break;
    case REDISMODULE_SUBEVENT_SST_REPL_PRE_FORK:
      RedisModule_Log(ctx, "notice", "SST replication: PRE_FORK");
      // Seal only: PRE_CHECKPOINT's quiesce still holds (POST_CHECKPOINT released the
      // VecSim lock and nothing else), so what the fork needs is the drain, the lock again,
      // and a flush of everything written since the checkpoint.
      //
      // Asserted rather than handled: the drain only means anything against a paused pool,
      // and Redis guarantees the pairing - a session fires PRE_CHECKPOINT before any fork,
      // and a second SST replica is refused while one is connected. If that ever relaxes,
      // this fires instead of draining a live pool.
      RS_ASSERT(DiskConsistencyWindow_IsIndexWindowOpen());
      DiskConsistencyWindow_Seal();
      break;
    case REDISMODULE_SUBEVENT_SST_REPL_POST_FORK:
      RedisModule_Log(ctx, "notice", "SST replication: POST_FORK");
      RS_ASSERT(disk_window_held & DISK_WINDOW_VECSIM_LOCK);
      DiskConsistencyWindow_End(DISK_WINDOW_END_RESUME);
      break;
    case REDISMODULE_SUBEVENT_SST_REPL_ABORT:
      RedisModule_Log(ctx, "notice", "SST replication: ABORT");
      // Can fire anywhere between PRE_CHECKPOINT and POST_FORK, so either half of the
      // window may or may not be held; End unwinds each only if it is.
      DiskConsistencyWindow_End(DISK_WINDOW_END_RESUME);
      break;
    default:
      RS_LOG_ASSERT_FMT(false, "Received unknown sub-event %llu for SST replication", (unsigned long long)subevent);
      RedisModule_Log(ctx, "warning",
                      "SST replication: unknown sub-event %llu",
                      (unsigned long long)subevent);
      break;
  }
}

// SST persistence (backup) event handler.
//
// Keeps the disk indexes frozen from the backup's checkpoint until the RAM snapshot paired
// with it is taken: after the fork for a background save, after the RDB body for a
// foreground one. No command runs in between, so only background writers need stopping.
static void SSTPersistenceEvent(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent,
                                void *data) {
  REDISMODULE_NOT_USED(eid);
  REDISMODULE_NOT_USED(data);
  RS_ASSERT(SearchDisk_IsEnabled());

  if (!SearchDisk_IsInitialized()) {
    return;
  }

  switch (subevent) {
    case REDISMODULE_SUBEVENT_SST_PERSISTENCE_PRE_CHECKPOINT:
      RedisModule_Log(ctx, "notice", "SST persistence: PRE_CHECKPOINT");
      // Redis starts no backup inside an SST replication session or another backup.
      RS_ASSERT(!DiskConsistencyWindow_IsOpen());
      DiskConsistencyWindow_Begin();
      g_sstPersistenceWindow = true;
      break;
    case REDISMODULE_SUBEVENT_SST_PERSISTENCE_SNAPSHOT_TAKEN:
    case REDISMODULE_SUBEVENT_SST_PERSISTENCE_ABORT:
      RedisModule_Log(
          ctx, "notice", "SST persistence: %s",
          subevent == REDISMODULE_SUBEVENT_SST_PERSISTENCE_ABORT ? "ABORT" : "SNAPSHOT_TAKEN");
      if (g_sstPersistenceWindow) {
        g_sstPersistenceWindow = false;
        DiskConsistencyWindow_End(DISK_WINDOW_END_RESUME);
      }
      break;
    default:
      RS_LOG_ASSERT_FMT(false, "Received unknown sub-event %llu for SST persistence",
                        (unsigned long long)subevent);
      RedisModule_Log(ctx, "warning", "SST persistence: unknown sub-event %llu",
                      (unsigned long long)subevent);
      break;
  }
}

// Whether a foreground save is a hot restart (SHUTDOWN hot_restart, DEBUG RELOAD HOT).
static bool IsHotRestartSave(uint64_t subevent, const RedisModulePersistenceInfo *info,
                             bool useSst) {
  if (subevent != REDISMODULE_SUBEVENT_PERSISTENCE_SYNC_RDB_START) {
    return false;
  }
  if (g_serverReportsHotRestart) {
    // A SAVE or RM_RdbSave under SST persistence is RAM-only too, so the SST flag no
    // longer tells. The data pointer is NULL only on servers too old to report.
    return info && (info->flags & REDISMODULE_PERSISTENCE_FLAG_HOT_RESTART);
  }
  return useSst;
}

// Persistence event handler.
// Called on BGSAVE/AOF rewrite start and end.
static void PersistenceEvent(RedisModuleCtx *ctx, RedisModuleEvent eid,
                             uint64_t subevent, void *data) {
  REDISMODULE_NOT_USED(eid);
  RS_ASSERT(SearchDisk_IsEnabled());
  bool useSst = IS_SST_RDB_IN_PROCESS(ctx);

  switch (subevent) {
  case REDISMODULE_SUBEVENT_PERSISTENCE_RDB_START:
  case REDISMODULE_SUBEVENT_PERSISTENCE_AOF_START:
    // In a fork child this bit is COW-inherited, not a lock this process holds.
    disk_window_held &= ~(unsigned)DISK_WINDOW_VECSIM_LOCK;
    g_hotRestartSave = false;
    // Async (fork child) save: BGSAVE / AOF rewrite / replication. This can never be a
    // hot restart (those only happen in the foreground, main-process SYNC_ variant)
    RedisModule_Log(ctx, "notice", "SAVE start mode=%s proc=fork sst=%s",
                    useSst ? "PARTIAL_RDB" : "FULL_RDB", useSst ? "true" : "false");
    if (!useSst) {
      DocIdMeta_SetForgetDocIdMetadata(true);
    }
    break;
  case REDISMODULE_SUBEVENT_PERSISTENCE_SYNC_RDB_START:
  case REDISMODULE_SUBEVENT_PERSISTENCE_SYNC_AOF_START:
    if (!useSst) {
      RedisModule_Log(ctx, "notice", "SAVE start mode=FULL_RDB proc=main sst=false");
      DocIdMeta_SetForgetDocIdMetadata(true);
    } else if (!IsHotRestartSave(subevent, data, useSst)) {
      // A foreground SST persistence save (SAVE, RM_RdbSave): the SSTPersistence
      // PRE_CHECKPOINT already froze the disk indexes and its SNAPSHOT_TAKEN resumes them.
      RedisModule_Log(ctx, "notice", "SAVE start mode=SST_PERSISTENCE proc=main sst=true");
    } else {
      // Hot restart: a RAM-only RDB (restart.rdb) is being saved in the
      // foreground alongside the on-disk state. The replication
      // SST_REPL_PRE_FORK consistency hook never fires for a foreground save,
      // so open the consistency window here instead.
      RedisModule_Log(ctx, "notice", "SAVE start mode=HOT_RESTART proc=main sst=true disk_index=preserved");
      // Latch so the upcoming shutdown keeps the on-disk DBs (see ShutdownDiskClose).
      g_hotRestartSave = true;
      // Redis starts no hot-restart save inside an SST replication session, so an open
      // window is this save's own SST backup. Take it over: the hot-restart end below keeps
      // the DBs frozen until exit, which the backup's SNAPSHOT_TAKEN would undo.
      RS_ASSERT(DiskConsistencyWindow_IsOpen() == g_sstPersistenceWindow);
      if (g_sstPersistenceWindow) {
        g_sstPersistenceWindow = false;
      } else {
        DiskConsistencyWindow_Begin();
      }
    }
    break;
  case REDISMODULE_SUBEVENT_PERSISTENCE_ENDED:
    // A window owned by an SST persistence backup ends at its SNAPSHOT_TAKEN instead.
    if (DiskConsistencyWindow_IsOpen() && !g_sstPersistenceWindow) {
      // Only a real hot restart freezes: the process exits shortly, so resuming GC or
      // reopening the gate would let the kept DBs advance past what restart.rdb captured.
      // Any other SST save reaching here leaves the process running, so it must unwind.
      DiskConsistencyWindow_End(g_hotRestartSave ? DISK_WINDOW_END_HOT_RESTART
                                                 : DISK_WINDOW_END_RESUME);
      RedisModule_Log(ctx, "notice", "SAVE end mode=%s sst=true ok=true",
                      g_hotRestartSave ? "HOT_RESTART" : "SST_REPL");
    } else if (!useSst) {
      RedisModule_Log(ctx, "notice", "SAVE end mode=FULL_RDB sst=false ok=true");
      DocIdMeta_SetForgetDocIdMetadata(false);
    }
    break;
  case REDISMODULE_SUBEVENT_PERSISTENCE_FAILED:
    // A window owned by an SST persistence backup ends at its ABORT instead.
    if (DiskConsistencyWindow_IsOpen() && !g_sstPersistenceWindow) {
      // Unwind the hot-restart consistency window opened at SYNC_RDB_START,
      // re-enabling compactions defensively on failure.
      DiskConsistencyWindow_End(DISK_WINDOW_END_RESUME);
      // The window may have been opened by a foreground hot-restart save
      // (g_hotRestartSave) or by an SST-replication fork (child observing the
      // COW-inherited flag) — log the actual mode before clearing the latch.
      RedisModule_Log(ctx, "warning", "SAVE end mode=%s sst=true ok=false",
                      g_hotRestartSave ? "HOT_RESTART" : "SST_REPL");
      // Clear the latch: the save failed, so the process keeps running and a
      // later ordinary shutdown must still delete the on-disk indexes rather
      // than treat this as a successful hot restart (see ShutdownDiskClose).
      g_hotRestartSave = false;
    } else if (!useSst) {
      RedisModule_Log(ctx, "notice", "SAVE end mode=FULL_RDB sst=false ok=false");
      DocIdMeta_SetForgetDocIdMetadata(false);
    }
    break;
  }
}

// Jobs can stall after startup on enqueue/storage failure or a checkpoint pause.
// Retry them periodically and reap completed jobs; disk work stays on CleanPool.
static void RetryDiskSlotCleanup(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent,
                                 void *data) {
  if (SearchDisk_IsInitialized() && !g_isLoading) {
    SlotCleanup_RetryDiskJobs();
  }
}

void Initialize_ServerEventNotifications(RedisModuleCtx *ctx) {
  if (SearchDisk_IsEnabled()) {
    RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_CronLoop, RetryDiskSlotCleanup);
  }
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

  if (!shutdownEventHandled && SearchDisk_IsEnabled()) {
    RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Shutdown, ShutdownDiskClose);
  }

  RedisModule_Log(ctx, "notice", "Subscribe to config changes");
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Config, ConfigChangedCallback);

  RedisModule_Log(ctx, "notice", "Subscribe to cluster slot migration events");
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_ClusterSlotMigration, ClusterSlotMigrationEvent);
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_ClusterSlotMigrationTrim, ClusterSlotMigrationTrimEvent);

  // Proxy coordination receives topology through SEARCH.CLUSTERSET.
  if (!RS_UsesProxyCoordination()) {
    RedisModule_Log(ctx, "notice", "Subscribe to cluster topology change events");
    if (RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_ClusterTopologyChange, ClusterTopologyChangeEvent) != REDISMODULE_OK) {
      RedisModule_Log(ctx, "warning", "Cluster topology change event is not supported by the server. The cluster "
                                      "topology will not be refreshed automatically");
    }
  }
  if (SearchDisk_IsEnabled()) {
    RedisModule_Log(ctx, "notice", "Subscribe to Server ready event");
    RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_ServerReady, ServerReadyEvent);

    RedisModule_Log(ctx, "notice", "Subscribe to persistence events");
    RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Persistence, PersistenceEvent);

    RedisModule_Log(ctx, "notice", "Subscribe to SST replication events");
    RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_SSTReplication, SSTReplicationEvent);

    RedisModule_Log(ctx, "notice", "Subscribe to SST persistence events");
    g_serverReportsHotRestart =
        RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_SSTPersistence,
                                           SSTPersistenceEvent) == REDISMODULE_OK;
    if (!g_serverReportsHotRestart) {
      RedisModule_Log(ctx, "notice", "SST persistence events are not supported by the server");
    }
  }
}



void Initialize_RdbNotifications(RedisModuleCtx *ctx) {
  int optionsFlags = SearchDisk_IsEnabled() ? REDISMODULE_OPTIONS_HANDLE_IO_ERRORS | REDISMODULE_OPTIONS_REQUIRE_LOADED_KEYS_IN_RAM : REDISMODULE_OPTIONS_HANDLE_IO_ERRORS;
  // Set at load: a native backup restore checks it before the server is ready.
  if (SearchDisk_IsEnabled() && RedisModule_GetModuleOptionsAll &&
      (RedisModule_GetModuleOptionsAll() & REDISMODULE_OPTIONS_NATIVE_SST_CAPTURE)) {
    optionsFlags |= REDISMODULE_OPTIONS_NATIVE_SST_CAPTURE;
  }
  RedisModule_SetModuleOptions(ctx, optionsFlags);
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
//
// A load that restores an SST persistence backup starts with the flag OFF: the server
// turns it on only when the RDB or the AOF manifest names the backup, and announces that
// with LOADING_SST_START / LOADING_SST_ENDED before the RDB body, which latch it too.
static bool g_sstLoadStaged = false;

// Set once the staged specs have been opened at LOADING_SST_RDB_READY, so LOADING_ENDED
// does not open them again. Servers without that subevent leave it false, and the specs
// are opened at LOADING_ENDED as before.
static bool g_sstLoadFinished = false;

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
    g_sstLoadFinished = false;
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
    workersThreadPool_OnEventStart();
    RedisModule_Log(RSDummyContext, "notice", "LOAD start source=%s sst=%s disk=%s", source,
                    useSst ? "true" : "false", useSst ? "reuse-from-SST" : "rebuild-from-keyspace");
    break;
  }
  case REDISMODULE_SUBEVENT_LOADING_SST_START:
    if (useSst) {
      g_sstLoadStaged = true;
    }
    RedisModule_Log(RSDummyContext, "notice", "LOAD sst-ingest start");
    break;
  case REDISMODULE_SUBEVENT_LOADING_SST_ENDED:
    if (useSst) {
      g_sstLoadStaged = true;
    }
    RedisModule_Log(RSDummyContext, "notice", "LOAD sst-ingest end");
    break;
  case REDISMODULE_SUBEVENT_LOADING_RDB_ENDED:
    RedisModule_Log(RSDummyContext, "notice", "LOAD rdb-stream end");
    break;
  case REDISMODULE_SUBEVENT_LOADING_SST_RDB_READY:
    // The SST files and the RDB are both in place and nothing has run on top of them yet:
    // for an AOF load its incremental tail replays next, for replication its buffered
    // stream. Fired once by every SST load, local or replication.
    RedisModule_Log(RSDummyContext, "notice", "LOAD sst-rdb ready");
    if (SearchDisk_IsEnabled() && (useSst || g_sstLoadStaged) && !g_sstLoadFinished) {
      Indexes_FinishSSTReplication(ctx);
      g_sstLoadFinished = true;
    }
    break;
  case REDISMODULE_SUBEVENT_LOADING_ENDED: {
    // The server may have cleared the SST_RDB flag before firing this event
    // (see g_sstLoadStaged), so decide from the latch as well as the flag.
    bool finishSst = (useSst || g_sstLoadStaged) && !g_sstLoadFinished;
    bool reusedSst = useSst || g_sstLoadStaged;
    g_sstLoadStaged = false;
    g_sstLoadFinished = false;
    if (!SearchDisk_IsEnabled()) {
      // This only handles legacy indices that are not available in disk
      Indexes_EndRDBLoadingEvent(ctx);
    } else if (finishSst) {
      Indexes_FinishSSTReplication(ctx);
    }
    workersThreadPool_OnEventEnd(true);
    Indexes_EndLoading();
    RedisModule_Log(RSDummyContext, "notice", "LOAD end disk=%s ok=true",
                    reusedSst ? "reuse-from-SST" : "rebuild-from-keyspace");
    break;
  }
  case REDISMODULE_SUBEVENT_LOADING_FAILED:
    // If the failure happens in the middle of an SST replication round (master
    // aborted, network dropped, validation rejected, etc.) Redis fires LOADING_FAILED. Tear down anything we
    // staged for the round so the next attempt starts from a clean slate.
    // No-op when no specs are staged.
    g_sstLoadStaged = false;
    g_sstLoadFinished = false;
    if (SearchDisk_IsEnabled()) {
      Indexes_AbortSSTReplicationLoading(ctx);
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

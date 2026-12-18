/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "disk_asm_import_rebuild.h"

#include <errno.h>
#include <string.h>

#include "asm_state_machine.h"
#include "commands.h"
#include "disk_asm_replica_wait.h"
#include "doc_id_meta.h"
#include "doc_types.h"
#include "indexes.h"
#include "indexes_asyncscan.h"
#include "indexes_scan.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "slot_cleanup.h"
#include "search_disk.h"
#include "spec.h"
#include "util/arr/arr.h"
#include "util/references.h"

#define NUM_SLOTS 16384

typedef enum {
  // The gate is held; waiting for the overlay to end.
  DISK_ASM_IMPORT_AWAITING_OVERLAY_END,
  // The sweep is queued or running, and owns the DiskASMImport until its finish.
  DISK_ASM_IMPORT_SCANNING,
  // The master rebuilt the slots and waits for every replica to rebuild them too, holding the gate.
  DISK_ASM_IMPORT_AWAITING_REPLICAS,
  // The slots are rebuilt, and on the master the gate released.
  DISK_ASM_IMPORT_REBUILT,
  // The rebuild cannot complete: the attempt is aborted, and the gate is kept so it cannot
  // complete meanwhile.
  DISK_ASM_IMPORT_REBUILD_FAILED,
  // The attempt ended (IMPORT_COMPLETED / IMPORT_FAILED).
  DISK_ASM_IMPORT_COMPLETED,
  DISK_ASM_IMPORT_FAILED,
  // A replica's dataset was replaced; the load restores what its master's snapshot shows.
  DISK_ASM_IMPORT_ABANDONED,
} DiskASMImportPhase;

static const char *phaseName(DiskASMImportPhase phase) {
  switch (phase) {
    case DISK_ASM_IMPORT_AWAITING_OVERLAY_END:
      return "awaiting_overlay_end";
    case DISK_ASM_IMPORT_SCANNING:
      return "scanning";
    case DISK_ASM_IMPORT_AWAITING_REPLICAS:
      return "awaiting_replicas";
    case DISK_ASM_IMPORT_REBUILT:
      return "rebuilt";
    case DISK_ASM_IMPORT_REBUILD_FAILED:
      return "rebuild_failed";
    case DISK_ASM_IMPORT_COMPLETED:
      return "completed";
    case DISK_ASM_IMPORT_FAILED:
      return "failed";
    case DISK_ASM_IMPORT_ABANDONED:
      return "abandoned";
  }
  return "unknown";
}

typedef struct {
  char taskId[128];
  bool gateHeld;
  bool abortRequested;
  // The master's wait for its replicas, once it settled.
  DiskASMReplicaWaitStats replicaWait;
  // Restored from a snapshot by a load, rather than started by the stage events.
  bool restored;
  // This replica asked its master for a full sync, to load the slots rebuilt.
  bool fullSyncRequested;
  size_t keysScanned;
  size_t keysIndexed;
  // A static string, or NULL.
  const char *lastError;
} DiskASMImportStats;

typedef struct {
  AsyncScanJob job;
  char *taskId;
  char *nameForLogs;
  RedisModuleSlotRangeArray *slots;
  DiskASMImportPhase phase;
  DiskASMImportStats stats;
  // The participating indexes, frozen when the overlay ends. All have a specId of at most
  // frozenMaxSpecId: specIds only grow, so an index created later, even under a reused name, is
  // never swept; its backfill waits for the import to end instead
  // (DiskASM_ImportRebuild_DefersBackfill).
  arrayof(WeakRef) specs;
  uint64_t frozenMaxSpecId;
  // The attempt ended while the sweep ran: the sweep stops and frees the import. Read by the sweep
  // without the GIL.
  bool ended;
  // A replica follows its master's attempt: the master holds the gate, and aborts the attempt when
  // a replica reports a failed rebuild.
  bool replica;
  // The overlay started: the slots are in the import window.
  bool overlayStarted;
  // Set in DISK_ASM_IMPORT_AWAITING_REPLICAS.
  DiskASMReplicaWait *replicaWait;
} DiskASMImport;

// Flex runs at most one ASM task per node, and ends an attempt before retrying it. An ended
// attempt whose sweep still runs is owned by that sweep, not by this.
static DiskASMImport *activeImport = NULL;
// The latest attempt that ended, for INFO once no import is active.
static DiskASMImportStats lastEnded;
static DiskASMImportPhase lastEndedPhase;
static bool anyEnded = false;
static bool lastEndedOnReplica = false;
// Set by FT.DEBUG ASM_IMPORT_FAIL_REBUILD.
static bool failNextRebuild = false;
static bool skipNextReplicaWait = false;
// The active import's frozen specId once its overlay ended, or UINT64_MAX. Written under the GIL,
// read by reindex threads without it.
static uint64_t backfillDeferredAboveSpecId = UINT64_MAX;

static void deferBackfillAbove(uint64_t specId) {
  __atomic_store_n(&backfillDeferredAboveSpecId, specId, __ATOMIC_RELEASE);
}

// The deferral the live attempt needs, once a loaded snapshot's no longer applies.
static void resetBackfillDeferral(void) {
  bool frozen = activeImport && activeImport->phase != DISK_ASM_IMPORT_AWAITING_OVERLAY_END;
  deferBackfillAbove(frozen ? activeImport->frozenMaxSpecId : UINT64_MAX);
}

bool DiskASM_ImportRebuild_DefersBackfill(uint64_t specId) {
  return specId > __atomic_load_n(&backfillDeferredAboveSpecId, __ATOMIC_ACQUIRE);
}

static RedisModuleSlotRangeArray *copySlots(const RedisModuleSlotRangeArray *slots) {
  size_t size = sizeof(*slots) + slots->num_ranges * sizeof(slots->ranges[0]);
  RedisModuleSlotRangeArray *copy = rm_malloc(size);
  memcpy(copy, slots, size);
  return copy;
}

static void importFree(DiskASMImport *imp) {
  if (imp->specs) {
    for (size_t i = 0; i < array_len(imp->specs); i++) {
      WeakRef_Release(imp->specs[i]);
    }
    array_free(imp->specs);
  }
  rm_free(imp->slots);
  rm_free(imp->nameForLogs);
  rm_free(imp->taskId);
  rm_free(imp);
}

// Flex ends the attempt with IMPORT_FAILED and does not retry it. It can do so before the call
// returns, and IMPORT_FAILED then frees `imp`: the request is recorded first, and `imp` is touched
// again only when the call failed.
static void abortAttempt(DiskASMImport *imp, const char *error) {
  imp->stats.abortRequested = true;
  if (RedisModule_ClusterAbortSlotMigration(RSDummyContext, imp->taskId, error) == REDISMODULE_OK) {
    return;
  }
  // EALREADY: an abort is already scheduled.
  if (errno == EALREADY) {
    return;
  }
  imp->stats.abortRequested = false;
  // ENOENT: the attempt is gone, and its IMPORT_FAILED ends this import.
  if (errno == ENOENT) {
    return;
  }
  RedisModule_Log(RSDummyContext, "warning", "ASM import %s: aborting the import failed: %s",
                  imp->taskId, strerror(errno));
}

//---------------------------------------------------------------------------------------------
// Replica full sync
//
// A replica can miss the whole hold: it disconnected before IMPORT_STARTED and returned by PSYNC
// after the release, so it applies the stages and the tail from one backlog. It cannot repair its
// documents in the slots, and loads them rebuilt from its master's dataset instead. Flex refuses
// the request while the replica cannot take a full sync yet (EBUSY), so it is retried until Flex
// takes it or a load starts.

#define FULL_SYNC_RETRY_MS 1000

// A static string; NULL when no full sync is pending.
static const char *pendingFullSyncReason = NULL;
static RedisModuleTimerID fullSyncRetryTimer;
static bool fullSyncRetryArmed = false;

static void requestFullSync(RedisModuleCtx *ctx);

static void fullSyncRetry(RedisModuleCtx *ctx, void *unused) {
  REDISMODULE_NOT_USED(unused);
  fullSyncRetryArmed = false;
  requestFullSync(ctx);
}

static void requestFullSync(RedisModuleCtx *ctx) {
  if (!pendingFullSyncReason) return;
  if (RedisModule_ReplicaRequestFullSync(ctx, pendingFullSyncReason) == REDISMODULE_OK) {
    RedisModule_Log(ctx, "warning", "ASM import: requested a full sync from the master: %s",
                    pendingFullSyncReason);
    pendingFullSyncReason = NULL;
    return;
  }
  if (errno == EBUSY) {
    fullSyncRetryTimer = RedisModule_CreateTimer(ctx, FULL_SYNC_RETRY_MS, fullSyncRetry, NULL);
    fullSyncRetryArmed = true;
    return;
  }
  // EPERM: repl-no-fullsync is set. ENOTSUP: this node is no longer a replica.
  RedisModule_Log(ctx, "warning",
                  "ASM import: requesting a full sync failed: %s; the indexes miss or hold stale "
                  "documents of the imported slots",
                  strerror(errno));
  pendingFullSyncReason = NULL;
}

static void cancelFullSyncRequest(void) {
  pendingFullSyncReason = NULL;
  if (fullSyncRetryArmed) {
    RedisModule_StopTimer(RSDummyContext, fullSyncRetryTimer, NULL);
    fullSyncRetryArmed = false;
  }
}

static void requestReplicaFullSync(DiskASMImport *imp, const char *why) {
  imp->stats.lastError = why;
  imp->stats.fullSyncRequested = true;
  RedisModule_Log(RSDummyContext, "warning", "ASM import %s: %s, requesting a full sync",
                  imp->taskId, why);
  bool requesting = pendingFullSyncReason != NULL;
  pendingFullSyncReason = why;
  if (!requesting && !fullSyncRetryArmed) {
    requestFullSync(RSDummyContext);
  }
}

static void fail(DiskASMImport *imp, const char *error) {
  imp->phase = DISK_ASM_IMPORT_REBUILD_FAILED;
  imp->stats.lastError = error;
  if (imp->replica) {
    // The master learns it from _FT.ASM_REBUILD_STATUS, and aborts the attempt.
    RedisModule_Log(RSDummyContext, "warning",
                    "ASM import %s: search cannot rebuild the imported slots: %s", imp->taskId,
                    error);
    return;
  }
  RedisModule_Log(RSDummyContext, "warning",
                  "ASM import %s: search cannot rebuild the imported slots, aborting it: %s",
                  imp->taskId, error);
  abortAttempt(imp, error);
}

// Clears `activeImport` and frees it, or leaves it to its running sweep.
static void detach(DiskASMImportPhase endPhase) {
  DiskASMImport *imp = activeImport;
  activeImport = NULL;
  deferBackfillAbove(UINT64_MAX);
  lastEnded = imp->stats;
  lastEndedPhase = endPhase;
  lastEndedOnReplica = imp->replica;
  lastEnded.gateHeld = false;
  anyEnded = true;
  if (imp->replicaWait) {
    DiskASMReplicaWait_Cancel(imp->replicaWait);
    imp->replicaWait = NULL;
  }
  if (imp->phase == DISK_ASM_IMPORT_SCANNING) {
    __atomic_store_n(&imp->ended, true, __ATOMIC_RELAXED);
  } else {
    importFree(imp);
  }
}

//---------------------------------------------------------------------------------------------
// The sweep

static bool importShouldStop(AsyncScanJob *job) {
  DiskASMImport *imp = (DiskASMImport *)job;
  return __atomic_load_n(&imp->ended, __ATOMIC_RELAXED);
}

static RedisModuleAsyncScanResult importStart(AsyncScanJob *job, RedisModuleCtx *ctx,
                                              RedisModuleScanCursor *cursor,
                                              RedisModuleAsyncScanKeyCB key_cb,
                                              RedisModuleAsyncScanCallDoneCB done_cb,
                                              size_t batchSizeHint, void *privdata) {
  DiskASMImport *imp = (DiskASMImport *)job;
  // Expired keys are delivered too: their DocIdMeta must be cleared, or a later expiry or a
  // delete of the live tail would unlink the source's docIds.
  const int openMode = REDISMODULE_OPEN_KEY_ACCESS_EXPIRED | REDISMODULE_OPEN_KEY_NOEXPIRE;
  // Only a slot scope, no prefix or type filter: every key's DocIdMeta must be cleared, whether
  // an index selects it or not.
  const RedisModuleAsyncScanSlotScope scope = {.slots = imp->slots, .include_importing = 1};
  RedisModuleAsyncScanFilter filter = {.slot_scope = &scope};
  return RedisModule_AsyncScanStart(ctx, cursor, &filter, REDISMODULE_ASYNCSCAN_MODE_META_AND_VALUE,
                                    &openMode, key_cb, done_cb, batchSizeHint, privdata);
}

// The sweep delivers each key at most once, so the clear never drops a docId this sweep wrote,
// and Indexes_AsyncScanIndexKey never meets a foreign docId.
static bool importOnKey(AsyncScanJob *job, RedisModuleCtx *ctx, RedisModuleKey *key,
                        RedisModuleString *name) {
  DiskASMImport *imp = (DiskASMImport *)job;
  if (importShouldStop(job)) {
    return false;
  }
  imp->stats.keysScanned++;
  if (DocIdMeta_ClearWithOpenKey(key) != REDISMODULE_OK) {
    // The slots cannot leave the window; the finish fails the rebuild with this error.
    imp->stats.lastError = "clearing the DocIdMeta of an imported key failed";
    return false;
  }
  if (RedisModule_IsKeyExpired(key)) {
    return true;
  }
  DocumentType type = getDocType(key);
  if (type == DocumentType_Unsupported) {
    return true;
  }
  bool indexed = false;
  for (size_t i = 0; i < array_len(imp->specs); i++) {
    StrongRef ref = IndexSpecRef_Promote(imp->specs[i]);
    IndexSpec *sp = StrongRef_Get(ref);
    if (!sp) {
      continue;
    }
    RS_ASSERT(sp->specId <= imp->frozenMaxSpecId);
    indexed |= Indexes_AsyncScanIndexKey(sp, ctx, key, name, type);
    IndexSpecRef_Release(ref);
  }
  if (indexed) {
    imp->stats.keysIndexed++;
  }
  return true;
}

static void onReplicaWaitEnded(DiskASMReplicaWaitOutcome outcome,
                               const DiskASMReplicaWaitStats *stats, void *privdata);

static void importFinish(AsyncScanJob *job, RedisModuleCtx *ctx, const AsyncScanEnd *end) {
  DiskASMImport *imp = (DiskASMImport *)job;
  RS_ASSERT(imp->phase == DISK_ASM_IMPORT_SCANNING);
  if (imp->ended) {
    importFree(imp);
    return;
  }
  if (imp->stats.lastError) {
    fail(imp, imp->stats.lastError);
    return;
  }
  if (failNextRebuild) {
    failNextRebuild = false;
    fail(imp, "failure injected by FT.DEBUG ASM_IMPORT_FAIL_REBUILD");
    return;
  }
  if (end->outcome != ASYNC_SCAN_OUTCOME_COMPLETED) {
    static const char *errors[] = {
        [ASYNC_SCAN_OUTCOME_CANCELLED] = "the rebuild scan was cancelled",
        [ASYNC_SCAN_OUTCOME_RESET] = "a dataset reset ended the rebuild scan",
        [ASYNC_SCAN_OUTCOME_OOM] = "the rebuild scan ran out of memory",
        [ASYNC_SCAN_OUTCOME_IO_ERROR] = "the rebuild scan hit an I/O error",
        [ASYNC_SCAN_OUTCOME_ERROR] = "the rebuild scan could not run",
    };
    fail(imp, errors[end->outcome]);
    return;
  }

  // Leave the window first: the gate release lets the live tail in, whose writes must be indexed
  // and whose deletes must find the docIds the sweep wrote.
  ASM_StateMachine_FinishImportRebuild(imp->slots);
  RedisModule_Log(ctx, "notice",
                  "ASM import %s: rebuilt the imported slots (scanned=%zu, indexed=%zu)",
                  imp->taskId, imp->stats.keysScanned, imp->stats.keysIndexed);
  if (imp->replica) {
    imp->phase = DISK_ASM_IMPORT_REBUILT;
    return;
  }
  imp->phase = DISK_ASM_IMPORT_AWAITING_REPLICAS;
  if (skipNextReplicaWait) {
    skipNextReplicaWait = false;
    const DiskASMReplicaWaitStats none = {0};
    onReplicaWaitEnded(DISK_ASM_REPLICAS_REBUILT, &none, imp);
    return;
  }
  imp->replicaWait = DiskASMReplicaWait_Start(imp->taskId, onReplicaWaitEnded, imp);
}

static void onReplicaWaitEnded(DiskASMReplicaWaitOutcome outcome,
                               const DiskASMReplicaWaitStats *stats, void *privdata) {
  DiskASMImport *imp = privdata;
  RedisModuleCtx *ctx = RSDummyContext;
  RS_ASSERT(imp == activeImport && imp->phase == DISK_ASM_IMPORT_AWAITING_REPLICAS);
  imp->replicaWait = NULL;
  imp->stats.replicaWait = *stats;
  if (outcome == DISK_ASM_REPLICA_FAILED) {
    fail(imp, "a replica cannot rebuild the imported slots");
    return;
  }
  if (outcome == DISK_ASM_REPLICA_UNREACHABLE) {
    fail(imp, "a replica cannot be asked whether it rebuilt the imported slots");
    return;
  }
  imp->phase = DISK_ASM_IMPORT_REBUILT;
  imp->stats.gateHeld = false;
  RedisModule_Log(ctx, "notice", "ASM import %s: every replica rebuilt the slots, releasing the gate",
                  imp->taskId);
  // Kept out of the AOF: only a replica's stream needs it.
  RedisModule_Replicate(ctx, RS_ASM_GATE_RELEASED_CMD, "cA", imp->taskId);
  if (RedisModule_ClusterReleaseImportGate(ctx, imp->taskId) != REDISMODULE_OK) {
    // ENOENT: the attempt is gone, and its IMPORT_FAILED ends this import.
    imp->stats.lastError = "releasing the import gate failed";
    RedisModule_Log(ctx, "warning", "ASM import %s: releasing the import gate failed: %s",
                    imp->taskId, strerror(errno));
  }
}

static void importScanTask(void *arg) {
  AsyncScan_Drive(&((DiskASMImport *)arg)->job);
}

//---------------------------------------------------------------------------------------------
// Stage events

static DiskASMImport *importCreate(RedisModuleCtx *ctx, const char *taskId,
                                   const RedisModuleSlotRangeArray *slots) {
  DiskASMImport *imp = rm_calloc(1, sizeof(*imp));
  imp->taskId = rm_strdup(taskId);
  rm_asprintf(&imp->nameForLogs, "ASM import %s", imp->taskId);
  imp->slots = copySlots(slots);
  snprintf(imp->stats.taskId, sizeof(imp->stats.taskId), "%s", imp->taskId);
  imp->phase = DISK_ASM_IMPORT_AWAITING_OVERLAY_END;
  imp->job = (AsyncScanJob){
      .nameForLogs = imp->nameForLogs,
      .scannedKeys = &imp->stats.keysScanned,
      .shouldStop = importShouldStop,
      .isCancelled = importShouldStop,
      .start = importStart,
      .onKey = importOnKey,
      .finish = importFinish,
  };
  imp->replica = RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_SLAVE;
  return imp;
}

// A stage that a restored attempt's snapshot already showed: the stream may replay the one in
// flight when the snapshot was taken.
static bool isRestoredAgain(const DiskASMImport *imp, const char *taskId) {
  if (!imp || !imp->stats.restored || strcmp(imp->taskId, taskId) != 0) return false;
  RedisModule_Log(RSDummyContext, "notice", "ASM import %s: a stage the snapshot already showed",
                  taskId);
  return true;
}

void DiskASM_ImportRebuild_OnOverlayStart(void) {
  if (activeImport) activeImport->overlayStarted = true;
}

void DiskASM_ImportRebuild_OnBaseReady(RedisModuleCtx *ctx,
                                       const RedisModuleClusterSlotMigrationInfo *info) {
  if (isRestoredAgain(activeImport, info->task_id)) return;
  RS_LOG_ASSERT(!activeImport, "ASM import: IMPORT_SST_BASE_READY while another attempt is live");

  DiskASMImport *imp = importCreate(ctx, info->task_id, info->slots);
  activeImport = imp;
  if (imp->replica) {
    RedisModule_Log(ctx, "notice", "ASM import %s: following the master's import", imp->taskId);
    return;
  }

  // Every refusal is a misuse: base-ready is where the gate is taken, for a live SST attempt.
  int rc = RedisModule_ClusterAcquireImportGate(ctx, imp->taskId);
  RS_LOG_ASSERT_FMT(rc == REDISMODULE_OK, "ASM import %s: acquiring the import gate failed: %s",
                    imp->taskId, strerror(errno));
  imp->stats.gateHeld = true;
  RedisModule_Log(ctx, "notice", "ASM import %s: holding the import gate", imp->taskId);
}

typedef struct {
  DiskASMImport *imp;
  uint64_t maxSpecId;
} FreezeCtx;

static void freezeSpec(IndexSpec *sp, void *ud) {
  FreezeCtx *fc = ud;
  if (sp->specId > fc->maxSpecId) return;
  array_append(fc->imp->specs, StrongRef_Demote(IndexSpec_GetStrongRefUnsafe(sp)));
  if (sp->specId > fc->imp->frozenMaxSpecId) fc->imp->frozenMaxSpecId = sp->specId;
}

// Freezes the indexes with a specId of at most `maxSpecId` and starts the sweep.
static void startSweep(RedisModuleCtx *ctx, DiskASMImport *imp, uint64_t maxSpecId) {
  imp->specs = array_new(WeakRef, 1);
  imp->frozenMaxSpecId = 0;
  FreezeCtx fc = {.imp = imp, .maxSpecId = maxSpecId};
  Indexes_ForEachSpec(freezeSpec, &fc);
  deferBackfillAbove(imp->frozenMaxSpecId);
  imp->phase = DISK_ASM_IMPORT_SCANNING;
  RedisModule_Log(ctx, "notice",
                  "ASM import %s: rebuilding the imported slots for %u indexes (max specId %lu)",
                  imp->taskId, array_len(imp->specs), (unsigned long)imp->frozenMaxSpecId);
  ReindexPool_AddImportTask(importScanTask, imp);
}

void DiskASM_ImportRebuild_OnOverlayEnd(RedisModuleCtx *ctx, const char *taskId) {
  DiskASMImport *imp = activeImport;
  if (imp && imp->phase != DISK_ASM_IMPORT_AWAITING_OVERLAY_END && isRestoredAgain(imp, taskId)) {
    return;
  }
  RS_LOG_ASSERT(imp && imp->phase == DISK_ASM_IMPORT_AWAITING_OVERLAY_END,
                "ASM import: the overlay ended before the base was ready, or twice");
  // FT._RESTOREIFNX in the overlay starts no backfill, so these are all the indexes the imported
  // keys belong to.
  startSweep(ctx, imp, UINT64_MAX);
}

bool DiskASM_ImportRebuild_OnImportEnded(bool completed) {
  // Only an SST import creates a DiskASMImport: a logical import, or one that failed before its
  // base was ready, ends with none.
  if (!activeImport) return false;
  if (completed && activeImport->replica && activeImport->phase != DISK_ASM_IMPORT_REBUILT) {
    // The master waited for every replica it could reach; this one missed the hold. Its
    // _FT.ASM_GATE_RELEASED came first, unless it started from a snapshot taken after it.
    if (!activeImport->stats.fullSyncRequested) {
      requestReplicaFullSync(activeImport, "the import completed before this replica rebuilt its slots");
    }
  } else if (completed) {
    // The gate is held until the rebuild completed, and Flex completes no import before.
    RS_LOG_ASSERT(activeImport->phase == DISK_ASM_IMPORT_REBUILT,
                  "ASM import: completed before search rebuilt its slots");
  } else {
    // The keys carry the source's docIds, or the sweep's, until Flex trims them, so an unlink
    // must not delete a document by them. Also covers an attempt that failed before its overlay.
    ASM_StateMachine_AwaitFailedImportTrim(activeImport->slots);
  }
  detach(completed ? DISK_ASM_IMPORT_COMPLETED : DISK_ASM_IMPORT_FAILED);
  return !completed;
}

//---------------------------------------------------------------------------------------------
// Snapshots

// What a snapshot shows of the attempt, in the order the attempt goes through. Persisted values:
// never renumber them.
typedef enum {
  SAVED_AWAITING_OVERLAY_END = 1,
  // The sweep had started: the snapshot's documents in the slots are partial.
  SAVED_REBUILDING = 2,
  // Rebuilt, with the gate still held: no write of the tail is in the snapshot.
  SAVED_REBUILT_HELD = 3,
  // The gate was released: the tail may follow in the stream.
  SAVED_RELEASED = 4,
  SAVED_REBUILD_FAILED = 5,
} DiskASMSavedStage;

#define DISK_ASM_GATE_ENCVER 1

static DiskASMSavedStage savedStage(const DiskASMImport *imp) {
  switch (imp->phase) {
    case DISK_ASM_IMPORT_AWAITING_OVERLAY_END:
      return SAVED_AWAITING_OVERLAY_END;
    case DISK_ASM_IMPORT_SCANNING:
      return SAVED_REBUILDING;
    case DISK_ASM_IMPORT_AWAITING_REPLICAS:
      return SAVED_REBUILT_HELD;
    case DISK_ASM_IMPORT_REBUILT:
      // A replica cannot tell whether its master released the gate since.
      return imp->replica ? SAVED_REBUILT_HELD : SAVED_RELEASED;
    default:
      return SAVED_REBUILD_FAILED;
  }
}

static void auxSave(RedisModuleIO *rdb, int when) {
  REDISMODULE_NOT_USED(when);
  const DiskASMImport *imp = activeImport;
  RedisModule_SaveStringBuffer(rdb, imp->taskId, strlen(imp->taskId));
  RedisModule_SaveUnsigned(rdb, imp->slots->num_ranges);
  for (int32_t i = 0; i < imp->slots->num_ranges; i++) {
    RedisModule_SaveUnsigned(rdb, imp->slots->ranges[i].start);
    RedisModule_SaveUnsigned(rdb, imp->slots->ranges[i].end);
  }
  RedisModule_SaveUnsigned(rdb, savedStage(imp));
  RedisModule_SaveUnsigned(rdb, imp->overlayStarted);
  RedisModule_SaveUnsigned(rdb, imp->frozenMaxSpecId);
}

// Saves only while an attempt is live, so other snapshots carry none of this type.
static void auxSave2(RedisModuleIO *rdb, int when) {
  if (activeImport) auxSave(rdb, when);
}

typedef struct {
  char *taskId;
  RedisModuleSlotRangeArray *slots;
  DiskASMSavedStage stage;
  bool overlayStarted;
  uint64_t frozenMaxSpecId;
} SavedAttempt;

// Read by a load, applied once it ended.
static SavedAttempt *loadedAttempt = NULL;

static void savedAttemptFree(SavedAttempt *sa) {
  if (!sa) return;
  rm_free(sa->taskId);
  rm_free(sa->slots);
  rm_free(sa);
}

static int auxLoad(RedisModuleIO *rdb, int encver, int when) {
  REDISMODULE_NOT_USED(when);
  if (encver != DISK_ASM_GATE_ENCVER) return REDISMODULE_ERR;
  SavedAttempt *sa = rm_calloc(1, sizeof(*sa));
  size_t len;
  char *taskId = RedisModule_LoadStringBuffer(rdb, &len);
  uint64_t numRanges = RedisModule_LoadUnsigned(rdb);
  if (RedisModule_IsIOError(rdb) || numRanges == 0 || numRanges > NUM_SLOTS) goto err;
  sa->taskId = rm_strndup(taskId, len);
  sa->slots = rm_malloc(sizeof(*sa->slots) + numRanges * sizeof(sa->slots->ranges[0]));
  sa->slots->num_ranges = numRanges;
  for (uint64_t i = 0; i < numRanges; i++) {
    uint64_t start = RedisModule_LoadUnsigned(rdb);
    uint64_t end = RedisModule_LoadUnsigned(rdb);
    if (start > end || end >= NUM_SLOTS) goto err;
    sa->slots->ranges[i].start = start;
    sa->slots->ranges[i].end = end;
  }
  sa->stage = RedisModule_LoadUnsigned(rdb);
  sa->overlayStarted = RedisModule_LoadUnsigned(rdb);
  sa->frozenMaxSpecId = RedisModule_LoadUnsigned(rdb);
  if (RedisModule_IsIOError(rdb) || sa->stage < SAVED_AWAITING_OVERLAY_END ||
      sa->stage > SAVED_REBUILD_FAILED) {
    goto err;
  }
  RedisModule_Free(taskId);
  savedAttemptFree(loadedAttempt);
  loadedAttempt = sa;
  // Read before the indexes: the backfills the load starts for indexes the attempt does not sweep
  // wait for it.
  if (sa->stage != SAVED_AWAITING_OVERLAY_END) deferBackfillAbove(sa->frozenMaxSpecId);
  return REDISMODULE_OK;
err:
  if (taskId) RedisModule_Free(taskId);
  savedAttemptFree(sa);
  return REDISMODULE_ERR;
}

int DiskASM_ImportRebuild_RegisterType(RedisModuleCtx *ctx) {
  RedisModuleTypeMethods tm = {
      .version = REDISMODULE_TYPE_METHOD_VERSION,
      .aux_load = auxLoad,
      .aux_save = auxSave2,
      .aux_save_triggers = REDISMODULE_AUX_BEFORE_RDB,
      .aux_save2 = auxSave2,
  };
  if (!RedisModule_CreateDataType(ctx, "ft_asmgt0", DISK_ASM_GATE_ENCVER, &tm)) {
    RedisModule_Log(ctx, "warning", "Could not create the ASM import gate type");
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

// A replica's dataset is replaced: its rebuild cannot finish over it, and must not report a
// failure its master would abort the attempt for. The load restores what the new dataset shows.
static void abandonReplicaImport(const char *why) {
  if (!activeImport || !activeImport->replica) return;
  RedisModule_Log(RSDummyContext, "notice", "ASM import %s: %s, abandoning this replica's rebuild",
                  activeImport->taskId, why);
  ASM_StateMachine_FailImport(activeImport->slots);
  detach(DISK_ASM_IMPORT_ABANDONED);
}

void DiskASM_ImportRebuild_OnFlush(void) {
  abandonReplicaImport("the dataset is flushed");
}

void DiskASM_ImportRebuild_OnLoadingStarted(void) {
  abandonReplicaImport("a load replaces the dataset");
  // This load is the full sync, or replaces the dataset the request was for.
  cancelFullSyncRequest();
  savedAttemptFree(loadedAttempt);
  loadedAttempt = NULL;
}

void DiskASM_ImportRebuild_OnLoadingFailed(void) {
  savedAttemptFree(loadedAttempt);
  loadedAttempt = NULL;
  resetBackfillDeferral();
}

// The master's snapshot showed its attempt live: this replica resumes it from that stage. The
// stages the master went through after the snapshot reach it in the stream, its tail only after
// the master released the gate, which waits for this replica's answer.
static void restore(RedisModuleCtx *ctx, SavedAttempt *sa, bool fromSst) {
  DiskASMImport *imp = importCreate(ctx, sa->taskId, sa->slots);
  imp->stats.restored = true;
  imp->overlayStarted = sa->overlayStarted;
  activeImport = imp;
  DiskASMSavedStage stage = sa->stage;
  // A load from the keyspace indexes no key of the slots: this node does not serve them yet.
  if (!fromSst && stage == SAVED_REBUILT_HELD) stage = SAVED_REBUILDING;
  switch (stage) {
    case SAVED_AWAITING_OVERLAY_END:
      if (imp->overlayStarted) ASM_StateMachine_StartImportOverlay(imp->slots);
      break;
    case SAVED_REBUILDING:
      // The snapshot caught the sweep part way: its documents in the slots go, and the slots are
      // swept again into the indexes the master froze. A keyspace load gives the indexes it loads
      // new specIds, so it freezes them all: they are the master's, its late indexes included.
      ASM_StateMachine_StartImportOverlay(imp->slots);
      Indexes_DeleteSlots(imp->slots);
      startSweep(ctx, imp, fromSst ? sa->frozenMaxSpecId : UINT64_MAX);
      break;
    case SAVED_REBUILT_HELD:
      imp->frozenMaxSpecId = sa->frozenMaxSpecId;
      imp->phase = DISK_ASM_IMPORT_REBUILT;
      break;
    case SAVED_RELEASED:
      // A keyspace load cannot rebuild the slots now: the tail may already follow.
      if (!fromSst) {
        imp->stats.lastError = "a keyspace load after the gate was released";
        RedisModule_Log(ctx, "warning",
                        "ASM import %s: loaded from the keyspace after the master released the "
                        "gate; the imported slots are not indexed on this replica",
                        imp->taskId);
      }
      imp->frozenMaxSpecId = sa->frozenMaxSpecId;
      imp->phase = DISK_ASM_IMPORT_REBUILT;
      break;
    case SAVED_REBUILD_FAILED:
      // Its IMPORT_FAILED follows; the keys keep stale docIds until the trim.
      ASM_StateMachine_AwaitFailedImportTrim(imp->slots);
      imp->frozenMaxSpecId = sa->frozenMaxSpecId;
      imp->phase = DISK_ASM_IMPORT_REBUILD_FAILED;
      break;
  }
  RedisModule_Log(ctx, "notice", "ASM import %s: restored by a load, %s", imp->taskId,
                  phaseName(imp->phase));
}

void DiskASM_ImportRebuild_OnLoadingEnded(RedisModuleCtx *ctx, bool fromSst) {
  SavedAttempt *sa = loadedAttempt;
  loadedAttempt = NULL;
  if (!sa) return;
  if (!(RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_SLAVE)) {
    // Flex fails an attempt across a master's restart.
    RedisModule_Log(ctx, "notice", "ASM import %s: a master loaded a snapshot of it, ignoring it",
                    sa->taskId);
  } else if (activeImport) {
    RedisModule_Log(ctx, "warning",
                    "ASM import %s: loaded while attempt %s is live, ignoring the snapshot's",
                    sa->taskId, activeImport->taskId);
  } else {
    restore(ctx, sa, fromSst);
    savedAttemptFree(sa);
    return;
  }
  resetBackfillDeferral();
  savedAttemptFree(sa);
}

//---------------------------------------------------------------------------------------------
// Window checks and INFO

#ifdef ENABLE_ASSERT
static bool slotsContain(const RedisModuleSlotRangeArray *slots, unsigned int slot) {
  for (int32_t i = 0; i < slots->num_ranges; i++) {
    if (slot >= slots->ranges[i].start && slot <= slots->ranges[i].end) return true;
  }
  return false;
}

bool DiskASM_ImportRebuild_IsRebuildingKey(const RedisModuleString *key) {
  // The window also opens without an import, through _FT.DEBUG ASM_IMPORT_WINDOW.
  if (!activeImport || activeImport->phase != DISK_ASM_IMPORT_SCANNING) return false;
  size_t len;
  const char *name = RedisModule_StringPtrLen(key, &len);
  return slotsContain(activeImport->slots, RedisModule_ClusterKeySlotC(name, len));
}
#endif

void DiskASM_ImportRebuild_FailNextRebuildForTests(void) {
  failNextRebuild = true;
}

void DiskASM_ImportRebuild_SkipNextReplicaWaitForTests(void) {
  skipNextReplicaWait = true;
}

void DiskASM_ImportRebuild_AddInfo(RedisModuleInfoCtx *ctx) {
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_imports_active", activeImport != NULL);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_on_replica",
                                    activeImport ? activeImport->replica : lastEndedOnReplica);
  const DiskASMImportStats *stats = NULL;
  const char *phase = "none";
  if (activeImport) {
    stats = &activeImport->stats;
    phase = phaseName(activeImport->phase);
  } else if (anyEnded) {
    stats = &lastEnded;
    phase = phaseName(lastEndedPhase);
  }
  RedisModule_InfoAddFieldCString(ctx, "disk_asm_import_task_id", stats ? stats->taskId : "");
  RedisModule_InfoAddFieldCString(ctx, "disk_asm_import_phase", phase);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_gate_held", stats ? stats->gateHeld : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_abort_requested",
                                    stats ? stats->abortRequested : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_restored", stats ? stats->restored : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_full_sync_requested",
                                    stats ? stats->fullSyncRequested : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_keys_scanned",
                                    stats ? stats->keysScanned : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_keys_indexed",
                                    stats ? stats->keysIndexed : 0);
  RedisModule_InfoAddFieldCString(ctx, "disk_asm_import_last_error",
                                  stats && stats->lastError ? stats->lastError : "none");
  const DiskASMReplicaWaitStats *wait = NULL;
  if (activeImport && activeImport->replicaWait) {
    wait = DiskASMReplicaWait_Stats(activeImport->replicaWait);
  } else if (stats) {
    wait = &stats->replicaWait;
  }
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_replica_wait_rounds",
                                    wait ? wait->rounds : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_replica_wait_replicas",
                                    wait ? wait->replicas : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_replica_wait_done",
                                    wait ? wait->done : 0);
}

//---------------------------------------------------------------------------------------------
// _FT.ASM_REBUILD_STATUS

static const char *rebuildStatus(RedisModuleCtx *ctx, const char *taskId) {
  // Done only while in sync with the master: a replica that full-syncs, or lost its link, may
  // still have to rebuild the slots.
  int flags = RedisModule_GetContextFlags(ctx);
  if (!(flags & REDISMODULE_CTX_FLAGS_SLAVE) || !(flags & REDISMODULE_CTX_FLAGS_REPLICA_IS_ONLINE) ||
      (flags & REDISMODULE_CTX_FLAGS_LOADING)) {
    return "pending";
  }
  if (activeImport && !strcmp(activeImport->taskId, taskId)) {
    switch (activeImport->phase) {
      case DISK_ASM_IMPORT_REBUILT:
        return "done";
      case DISK_ASM_IMPORT_REBUILD_FAILED:
        return "failed";
      default:
        return "pending";
    }
  }
  // The master releases the gate before the attempt completes, so the completion may already
  // have reached this replica.
  if (!activeImport && anyEnded && lastEndedPhase == DISK_ASM_IMPORT_COMPLETED &&
      !strcmp(lastEnded.taskId, taskId)) {
    return "done";
  }
  return "pending";
}

int DiskASM_ImportRebuild_GateReleasedCommand(RedisModuleCtx *ctx, RedisModuleString **argv,
                                              int argc) {
  if (argc != 2) return RedisModule_WrongArity(ctx);
  const char *taskId = RedisModule_StringPtrLen(argv[1], NULL);
  // Only a replica applying its master's stream acts on it.
  int flags = RedisModule_GetContextFlags(ctx);
  if ((flags & REDISMODULE_CTX_FLAGS_SLAVE) && !(flags & REDISMODULE_CTX_FLAGS_LOADING) &&
      activeImport && !strcmp(activeImport->taskId, taskId) &&
      (activeImport->phase == DISK_ASM_IMPORT_AWAITING_OVERLAY_END ||
       activeImport->phase == DISK_ASM_IMPORT_SCANNING) &&
      !activeImport->stats.fullSyncRequested) {
    requestReplicaFullSync(activeImport, "the master released the gate before this replica rebuilt "
                                         "its slots");
  }
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

int DiskASM_ImportRebuild_StatusCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc != 2) return RedisModule_WrongArity(ctx);
  const char *taskId = RedisModule_StringPtrLen(argv[1], NULL);
  RedisModule_ReplyWithArray(ctx, 2);
  RedisModule_ReplyWithStringBuffer(ctx, RedisModule_GetMyClusterID(), REDISMODULE_NODE_ID_LEN);
  RedisModule_ReplyWithCString(ctx, rebuildStatus(ctx, taskId));
  return REDISMODULE_OK;
}

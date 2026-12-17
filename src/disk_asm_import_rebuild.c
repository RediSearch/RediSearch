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
#include "doc_id_meta.h"
#include "doc_types.h"
#include "indexes.h"
#include "indexes_asyncscan.h"
#include "indexes_scan.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "search_disk.h"
#include "spec.h"
#include "util/arr/arr.h"
#include "util/references.h"

typedef enum {
  // Waiting for the overlay to end; a master holds the gate.
  DISK_ASM_IMPORT_AWAITING_OVERLAY_END,
  // A pass of the sweep is queued or running, and owns the DiskASMImport until its finish.
  DISK_ASM_IMPORT_SCANNING,
  // Waiting until every slot can be scanned to run another pass.
  DISK_ASM_IMPORT_AWAITING_SLOTS,
  // The slots are rebuilt; a master released the gate.
  DISK_ASM_IMPORT_REBUILT,
  // The rebuild cannot complete: a master aborts the attempt and keeps the gate so it cannot
  // complete meanwhile, a replica requests a full sync.
  DISK_ASM_IMPORT_REBUILD_FAILED,
  // The attempt ended (IMPORT_COMPLETED / IMPORT_FAILED).
  DISK_ASM_IMPORT_COMPLETED,
  DISK_ASM_IMPORT_FAILED,
} DiskASMImportPhase;

static const char *phaseName(DiskASMImportPhase phase) {
  switch (phase) {
    case DISK_ASM_IMPORT_AWAITING_OVERLAY_END:
      return "awaiting_overlay_end";
    case DISK_ASM_IMPORT_SCANNING:
      return "scanning";
    case DISK_ASM_IMPORT_AWAITING_SLOTS:
      return "awaiting_slots";
    case DISK_ASM_IMPORT_REBUILT:
      return "rebuilt";
    case DISK_ASM_IMPORT_REBUILD_FAILED:
      return "rebuild_failed";
    case DISK_ASM_IMPORT_COMPLETED:
      return "completed";
    case DISK_ASM_IMPORT_FAILED:
      return "failed";
  }
  return "unknown";
}

typedef struct {
  char taskId[128];
  bool onReplica;
  bool gateHeld;
  bool abortRequested;
  bool fullSyncRequested;
  size_t passes;
  size_t keysScanned;
  size_t keysIndexed;
  // Keys a pass found already indexed under the import's tag, by the live tail or an earlier pass.
  size_t keysSkipped;
  // A static string, or NULL.
  const char *lastError;
} DiskASMImportStats;

typedef struct {
  AsyncScanJob job;
  char *taskId;
  char *nameForLogs;
  RedisModuleSlotRangeArray *slots;
  // Tags the DocIdMeta written in the slots while they are rebuilt (disk_asm_import_window.h).
  uint64_t tag;
  DiskASMImportPhase phase;
  DiskASMImportStats stats;
  // The participating indexes, frozen when the overlay ends. All have a specId of at most
  // frozenMaxSpecId: specIds only grow, so an index created later, even under a reused name, is
  // never swept. TODO(MOD-20203): make FT.CREATE during an import wait for it to end, so such an
  // index gets the imported keys.
  arrayof(WeakRef) specs;
  uint64_t frozenMaxSpecId;
  // A replica holds no gate: the master's live tail and its IMPORT_COMPLETED can reach it while its
  // sweep runs. The tag keeps both correct, and the rebuild outlives the attempt.
  bool onReplica;
  // The pass that runs may have missed keys: Flex delivers a slot's keys while the import is ready
  // or the slot is owned, and a replica can learn of the ownership after IMPORT_COMPLETED.
  bool rescan;
  // The rebuild is abandoned: the attempt failed, or a load or trim replaces the slots' keys. A
  // running pass stops and frees the import. Read by the pass without the GIL.
  bool stop;
  RedisModuleTimerID slotsTimer;
  bool slotsTimerArmed;
} DiskASMImport;

// The live attempt. Flex runs at most one ASM task per node, and ends an attempt before retrying
// it. A stopped import whose pass still runs is owned by that pass, not by this.
static DiskASMImport *activeImport = NULL;
// Rebuilds a replica continues after their attempt completed.
static arrayof(DiskASMImport *) completedRebuilds = NULL;
// The latest rebuild that ended, for INFO once none is active.
static DiskASMImportStats lastEnded;
static DiskASMImportPhase lastEndedPhase;
static bool anyEnded = false;
// Set by FT.DEBUG ASM_IMPORT_FAIL_REBUILD.
static bool failNextRebuild = false;

#define SLOTS_POLL_MS 100

static RedisModuleSlotRangeArray *copySlots(const RedisModuleSlotRangeArray *slots) {
  size_t size = sizeof(*slots) + slots->num_ranges * sizeof(slots->ranges[0]);
  RedisModuleSlotRangeArray *copy = rm_malloc(size);
  memcpy(copy, slots, size);
  return copy;
}

static bool slotsOverlap(const RedisModuleSlotRangeArray *a, const RedisModuleSlotRangeArray *b) {
  for (int32_t i = 0; i < a->num_ranges; i++) {
    for (int32_t j = 0; j < b->num_ranges; j++) {
      if (a->ranges[i].start <= b->ranges[j].end && b->ranges[j].start <= a->ranges[i].end) {
        return true;
      }
    }
  }
  return false;
}

// Whether Flex delivers every slot's keys to a scan that is not scoped to importing slots: the
// slots are owned by this node, or by the master of this replica.
static bool slotsScannable(const RedisModuleSlotRangeArray *slots) {
  for (int32_t i = 0; i < slots->num_ranges; i++) {
    for (int slot = slots->ranges[i].start; slot <= slots->ranges[i].end; slot++) {
      if (!RedisModule_ClusterCanAccessKeysInSlot(slot)) return false;
    }
  }
  return true;
}

// FNV-1a. The tag only has to differ from the tags of other imports, which the random task ids do.
static uint64_t tagOfTask(const char *taskId) {
  uint64_t hash = 0xcbf29ce484222325ULL;
  for (const unsigned char *c = (const unsigned char *)taskId; *c; c++) {
    hash = (hash ^ *c) * 0x100000001b3ULL;
  }
  return hash ? hash : 1;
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

static void recordEnded(DiskASMImport *imp, DiskASMImportPhase endPhase) {
  lastEnded = imp->stats;
  lastEndedPhase = endPhase;
  lastEnded.gateHeld = false;
  anyEnded = true;
}

static void removeCompleted(DiskASMImport *imp) {
  if (!completedRebuilds) return;
  for (size_t i = 0; i < array_len(completedRebuilds); i++) {
    if (completedRebuilds[i] == imp) {
      array_del_fast(completedRebuilds, i);
      return;
    }
  }
}

// Frees `imp`, or leaves it to its running pass, which frees it at its finish.
static void release(DiskASMImport *imp) {
  if (imp->slotsTimerArmed) {
    RedisModule_StopTimer(RSDummyContext, imp->slotsTimer, NULL);
    imp->slotsTimerArmed = false;
  }
  if (imp->phase == DISK_ASM_IMPORT_SCANNING) {
    __atomic_store_n(&imp->stop, true, __ATOMIC_RELAXED);
  } else {
    importFree(imp);
  }
}

// Ends the live attempt's tracking.
static void detach(DiskASMImportPhase endPhase) {
  DiskASMImport *imp = activeImport;
  activeImport = NULL;
  recordEnded(imp, endPhase);
  release(imp);
}

// Abandons a rebuild a replica continues after its attempt completed.
static void abandonCompleted(DiskASMImport *imp, const char *why) {
  RedisModule_Log(RSDummyContext, "notice", "ASM import %s: abandoning the rebuild: %s",
                  imp->taskId, why);
  removeCompleted(imp);
  DiskASM_RebuildSlots_Clear(imp->slots);
  recordEnded(imp, DISK_ASM_IMPORT_COMPLETED);
  release(imp);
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
// A replica cannot abort its master's import, and has no other way to repair its indexes for the
// imported slots: it reloads the master's dataset. Flex refuses the request while the replica
// cannot take a full sync yet (EBUSY), so it is retried until Flex takes it or a load starts.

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
                  "ASM import: requesting a full sync failed: %s; the indexes may be incomplete "
                  "for the imported slots",
                  strerror(errno));
  pendingFullSyncReason = NULL;
}

static void requestReplicaFullSync(DiskASMImport *imp, const char *error) {
  imp->stats.fullSyncRequested = true;
  bool requesting = pendingFullSyncReason != NULL;
  pendingFullSyncReason = error;
  if (!requesting) {
    requestFullSync(RSDummyContext);
  }
}

static void fail(DiskASMImport *imp, const char *error) {
  imp->phase = DISK_ASM_IMPORT_REBUILD_FAILED;
  imp->stats.lastError = error;
  RedisModule_Log(RSDummyContext, "warning",
                  "ASM import %s: search cannot rebuild the imported slots, %s: %s", imp->taskId,
                  imp->onReplica ? "requesting a full sync" : "aborting it", error);
  if (imp->onReplica) {
    // The slots stay rebuilding until the full sync replaces them, so the source's DocIdMeta that
    // no pass cleared keeps deleting nothing.
    requestReplicaFullSync(imp, error);
  } else {
    abortAttempt(imp, error);
  }
}

//---------------------------------------------------------------------------------------------
// The sweep

static void startPass(DiskASMImport *imp);
static void startPassWhenScannable(DiskASMImport *imp);

static bool importShouldStop(AsyncScanJob *job) {
  DiskASMImport *imp = (DiskASMImport *)job;
  return __atomic_load_n(&imp->stop, __ATOMIC_RELAXED);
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

// A key that carries the import's tag is already indexed, by the live tail or an earlier pass, so
// a pass indexes each key at most once and Indexes_AsyncScanIndexKey never meets a foreign docId.
static bool importOnKey(AsyncScanJob *job, RedisModuleCtx *ctx, RedisModuleKey *key,
                        RedisModuleString *name) {
  DiskASMImport *imp = (DiskASMImport *)job;
  if (importShouldStop(job)) {
    return false;
  }
  imp->stats.keysScanned++;
  if (DocIdMeta_HasTagWithOpenKey(key, imp->tag)) {
    imp->stats.keysSkipped++;
    return true;
  }
  if (DocIdMeta_ClearWithOpenKey(key) != REDISMODULE_OK) {
    // The finish fails the rebuild with this error.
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

static void rebuilt(RedisModuleCtx *ctx, DiskASMImport *imp) {
  // Leave the rebuilding slots first: the gate release lets the live tail in, whose writes must be
  // indexed and whose deletes must find the docIds the sweep wrote.
  ASM_StateMachine_FinishImportRebuild(imp->slots);
  imp->phase = DISK_ASM_IMPORT_REBUILT;
  RedisModule_Log(ctx, "notice",
                  "ASM import %s: rebuilt the imported slots in %zu pass(es) (scanned=%zu, "
                  "indexed=%zu, already indexed=%zu)",
                  imp->taskId, imp->stats.passes, imp->stats.keysScanned, imp->stats.keysIndexed,
                  imp->stats.keysSkipped);
  if (imp != activeImport) {
    // A replica's rebuild whose attempt already completed.
    removeCompleted(imp);
    recordEnded(imp, DISK_ASM_IMPORT_COMPLETED);
    importFree(imp);
    return;
  }
  if (imp->stats.gateHeld) {
    imp->stats.gateHeld = false;
    if (RedisModule_ClusterReleaseImportGate(ctx, imp->taskId) != REDISMODULE_OK) {
      // ENOENT: the attempt is gone, and its IMPORT_FAILED ends this import.
      imp->stats.lastError = "releasing the import gate failed";
      RedisModule_Log(ctx, "warning", "ASM import %s: releasing the import gate failed: %s",
                      imp->taskId, strerror(errno));
    }
  }
}

static void slotsPoll(RedisModuleCtx *ctx, void *arg) {
  REDISMODULE_NOT_USED(ctx);
  DiskASMImport *imp = arg;
  imp->slotsTimerArmed = false;
  startPassWhenScannable(imp);
}

// Runs a pass once every slot can be scanned: a pass started before would skip the keys of the
// slots that cannot.
static void startPassWhenScannable(DiskASMImport *imp) {
  if (slotsScannable(imp->slots)) {
    startPass(imp);
    return;
  }
  imp->phase = DISK_ASM_IMPORT_AWAITING_SLOTS;
  imp->slotsTimer = RedisModule_CreateTimer(RSDummyContext, SLOTS_POLL_MS, slotsPoll, imp);
  imp->slotsTimerArmed = true;
}

static void importFinish(AsyncScanJob *job, RedisModuleCtx *ctx, const AsyncScanEnd *end) {
  DiskASMImport *imp = (DiskASMImport *)job;
  RS_ASSERT(imp->phase == DISK_ASM_IMPORT_SCANNING);
  if (imp->stop) {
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
  if (imp->rescan) {
    imp->rescan = false;
    RedisModule_Log(ctx, "notice",
                    "ASM import %s: the import completed before this replica could scan every "
                    "slot it owns; scanning them again",
                    imp->taskId);
    startPassWhenScannable(imp);
    return;
  }
  rebuilt(ctx, imp);
}

static void importScanTask(void *arg) {
  AsyncScan_Drive(&((DiskASMImport *)arg)->job);
}

static void startPass(DiskASMImport *imp) {
  imp->phase = DISK_ASM_IMPORT_SCANNING;
  imp->stats.passes++;
  ReindexPool_AddImportTask(importScanTask, imp);
}

//---------------------------------------------------------------------------------------------
// Stage events

static DiskASMImport *importCreate(RedisModuleCtx *ctx,
                                   const RedisModuleClusterSlotMigrationInfo *info) {
  DiskASMImport *imp = rm_calloc(1, sizeof(*imp));
  imp->taskId = rm_strdup(info->task_id);
  rm_asprintf(&imp->nameForLogs, "ASM import %s", imp->taskId);
  imp->slots = copySlots(info->slots);
  imp->tag = tagOfTask(imp->taskId);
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
  imp->onReplica = RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_SLAVE;
  imp->stats.onReplica = imp->onReplica;
  return imp;
}

void DiskASM_ImportRebuild_OnBaseReady(RedisModuleCtx *ctx,
                                       const RedisModuleClusterSlotMigrationInfo *info) {
  RS_LOG_ASSERT(!activeImport, "ASM import: IMPORT_SST_BASE_READY while another attempt is live");

  DiskASMImport *imp = importCreate(ctx, info);
  activeImport = imp;
  if (imp->onReplica) {
    RedisModule_Log(ctx, "notice", "ASM import %s: on a replica, which holds no import gate",
                    imp->taskId);
    return;
  }

  // Every refusal is a misuse: base-ready is where the gate is taken, for a live SST attempt.
  int rc = RedisModule_ClusterAcquireImportGate(ctx, imp->taskId);
  RS_LOG_ASSERT_FMT(rc == REDISMODULE_OK, "ASM import %s: acquiring the import gate failed: %s",
                    imp->taskId, strerror(errno));
  imp->stats.gateHeld = true;
  RedisModule_Log(ctx, "notice", "ASM import %s: holding the import gate", imp->taskId);
}

static void freezeSpec(IndexSpec *sp, void *ud) {
  DiskASMImport *imp = ud;
  array_append(imp->specs, StrongRef_Demote(IndexSpec_GetStrongRefUnsafe(sp)));
  if (sp->specId > imp->frozenMaxSpecId) imp->frozenMaxSpecId = sp->specId;
}

void DiskASM_ImportRebuild_OnOverlayEnd(RedisModuleCtx *ctx,
                                        const RedisModuleClusterSlotMigrationInfo *info) {
  DiskASMImport *imp = activeImport;
  if (!imp) {
    // A replica that full-synced after its master's base was ready gets only the later stages.
    RS_LOG_ASSERT(RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_SLAVE,
                  "ASM import: the overlay ended before the base was ready");
    imp = importCreate(ctx, info);
    activeImport = imp;
    RedisModule_Log(ctx, "notice", "ASM import %s: the overlay ended on a replica that missed the "
                    "start of the import", imp->taskId);
  }
  RS_LOG_ASSERT(imp->phase == DISK_ASM_IMPORT_AWAITING_OVERLAY_END &&
                    strcmp(imp->taskId, info->task_id) == 0,
                "ASM import: the overlay ended twice, or for another attempt");
  // FT._RESTOREIFNX in the overlay starts no backfill, so these are all the indexes the imported
  // keys belong to.
  imp->specs = array_new(WeakRef, 1);
  Indexes_ForEachSpec(freezeSpec, imp);

  ASM_StateMachine_StartImportRebuild(imp->slots, imp->tag);
  RedisModule_Log(ctx, "notice",
                  "ASM import %s: rebuilding the imported slots for %u indexes (max specId %lu)",
                  imp->taskId, array_len(imp->specs), (unsigned long)imp->frozenMaxSpecId);
  startPass(imp);
}

bool DiskASM_ImportRebuild_OnImportEnded(bool completed) {
  // Only an SST import creates a DiskASMImport: a logical import, or one that failed before its
  // base was ready, ends with none.
  DiskASMImport *imp = activeImport;
  if (!imp) return false;
  if (!completed) {
    // The keys carry the source's docIds, or the sweep's, until Flex trims them, so an unlink
    // must not delete a document by them. Also covers an attempt that failed before its overlay.
    ASM_StateMachine_AwaitFailedImportTrim(imp->slots);
    detach(DISK_ASM_IMPORT_FAILED);
    return true;
  }
  if (imp->onReplica &&
      (imp->phase == DISK_ASM_IMPORT_SCANNING || imp->phase == DISK_ASM_IMPORT_AWAITING_SLOTS)) {
    // The master rebuilt first. The slots stay rebuilding, so the live tail and the rest of this
    // rebuild index each key once.
    activeImport = NULL;
    if (imp->phase == DISK_ASM_IMPORT_SCANNING && !slotsScannable(imp->slots)) {
      imp->rescan = true;
    }
    if (!completedRebuilds) completedRebuilds = array_new(DiskASMImport *, 1);
    array_append(completedRebuilds, imp);
    RedisModule_Log(RSDummyContext, "notice",
                    "ASM import %s: completed while this replica still rebuilds the slots",
                    imp->taskId);
    return false;
  }
  // The gate is held until the rebuild completed, and Flex completes no import before.
  RS_LOG_ASSERT(imp->onReplica || imp->phase == DISK_ASM_IMPORT_REBUILT,
                "ASM import: completed before search rebuilt its slots");
  detach(DISK_ASM_IMPORT_COMPLETED);
  return false;
}

void DiskASM_ImportRebuild_OnTrimStarted(const RedisModuleSlotRangeArray *slots) {
  if (!completedRebuilds) return;
  for (size_t i = array_len(completedRebuilds); i > 0; i--) {
    DiskASMImport *imp = completedRebuilds[i - 1];
    if (slotsOverlap(imp->slots, slots)) {
      abandonCompleted(imp, "its slots are trimmed");
    }
  }
}

void DiskASM_ImportRebuild_OnLoadingStarted(void) {
  pendingFullSyncReason = NULL;
  if (fullSyncRetryArmed) {
    RedisModule_StopTimer(RSDummyContext, fullSyncRetryTimer, NULL);
    fullSyncRetryArmed = false;
  }
  // The load replaces every key the rebuilds were for.
  if (activeImport) {
    detach(DISK_ASM_IMPORT_FAILED);
  }
  while (completedRebuilds && array_len(completedRebuilds) > 0) {
    abandonCompleted(completedRebuilds[array_len(completedRebuilds) - 1], "a load replaces them");
  }
  DiskASM_RebuildSlots_Reset();
  DiskASM_ImportWindow_Reset();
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

bool DiskASM_ImportRebuild_IsGatedKey(const RedisModuleString *key) {
  DiskASMImport *imp = activeImport;
  if (!key || !imp || !imp->stats.gateHeld || imp->phase != DISK_ASM_IMPORT_SCANNING) return false;
  size_t len;
  const char *name = RedisModule_StringPtrLen(key, &len);
  return slotsContain(imp->slots, RedisModule_ClusterKeySlotC(name, len));
}
#endif

void DiskASM_ImportRebuild_FailNextRebuildForTests(void) {
  failNextRebuild = true;
}

void DiskASM_ImportRebuild_AddInfo(RedisModuleInfoCtx *ctx) {
  size_t completed = completedRebuilds ? array_len(completedRebuilds) : 0;
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_imports_active", activeImport != NULL);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_rebuilds_after_completion", completed);
  const DiskASMImportStats *stats = NULL;
  const char *phase = "none";
  const DiskASMImport *latest = activeImport ? activeImport
                                : completed  ? completedRebuilds[completed - 1]
                                             : NULL;
  if (latest) {
    stats = &latest->stats;
    phase = phaseName(latest->phase);
  } else if (anyEnded) {
    stats = &lastEnded;
    phase = phaseName(lastEndedPhase);
  }
  RedisModule_InfoAddFieldCString(ctx, "disk_asm_import_task_id", stats ? stats->taskId : "");
  RedisModule_InfoAddFieldCString(ctx, "disk_asm_import_phase", phase);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_on_replica", stats ? stats->onReplica : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_gate_held", stats ? stats->gateHeld : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_abort_requested",
                                    stats ? stats->abortRequested : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_full_sync_requested",
                                    stats ? stats->fullSyncRequested : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_passes", stats ? stats->passes : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_keys_scanned",
                                    stats ? stats->keysScanned : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_keys_indexed",
                                    stats ? stats->keysIndexed : 0);
  RedisModule_InfoAddFieldULongLong(ctx, "disk_asm_import_keys_already_indexed",
                                    stats ? stats->keysSkipped : 0);
  RedisModule_InfoAddFieldCString(ctx, "disk_asm_import_last_error",
                                  stats && stats->lastError ? stats->lastError : "none");
}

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
#include "disk_asm_replica_wait.h"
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
  }
  return "unknown";
}

typedef struct {
  char taskId[128];
  bool gateHeld;
  bool abortRequested;
  // The master's wait for its replicas, once it settled.
  DiskASMReplicaWaitStats replicaWait;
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
  // never swept. TODO(MOD-20203): make FT.CREATE during an import wait for it to end, so such an
  // index gets the imported keys.
  arrayof(WeakRef) specs;
  uint64_t frozenMaxSpecId;
  // The attempt ended while the sweep ran: the sweep stops and frees the import. Read by the sweep
  // without the GIL.
  bool ended;
  // A replica follows its master's attempt: the master holds the gate, and aborts the attempt when
  // a replica reports a failed rebuild.
  bool replica;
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

void DiskASM_ImportRebuild_OnBaseReady(RedisModuleCtx *ctx,
                                       const RedisModuleClusterSlotMigrationInfo *info) {
  RS_LOG_ASSERT(!activeImport, "ASM import: IMPORT_SST_BASE_READY while another attempt is live");

  DiskASMImport *imp = rm_calloc(1, sizeof(*imp));
  imp->taskId = rm_strdup(info->task_id);
  rm_asprintf(&imp->nameForLogs, "ASM import %s", imp->taskId);
  imp->slots = copySlots(info->slots);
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

static void freezeSpec(IndexSpec *sp, void *ud) {
  DiskASMImport *imp = ud;
  array_append(imp->specs, StrongRef_Demote(IndexSpec_GetStrongRefUnsafe(sp)));
  if (sp->specId > imp->frozenMaxSpecId) imp->frozenMaxSpecId = sp->specId;
}

void DiskASM_ImportRebuild_OnOverlayEnd(RedisModuleCtx *ctx) {
  DiskASMImport *imp = activeImport;
  RS_LOG_ASSERT(imp && imp->phase == DISK_ASM_IMPORT_AWAITING_OVERLAY_END,
                "ASM import: the overlay ended before the base was ready, or twice");
  // FT._RESTOREIFNX in the overlay starts no backfill, so these are all the indexes the imported
  // keys belong to.
  imp->specs = array_new(WeakRef, 1);
  Indexes_ForEachSpec(freezeSpec, imp);

  imp->phase = DISK_ASM_IMPORT_SCANNING;
  RedisModule_Log(ctx, "notice",
                  "ASM import %s: rebuilding the imported slots for %u indexes (max specId %lu)",
                  imp->taskId, array_len(imp->specs), (unsigned long)imp->frozenMaxSpecId);
  ReindexPool_AddImportTask(importScanTask, imp);
}

bool DiskASM_ImportRebuild_OnImportEnded(bool completed) {
  // Only an SST import creates a DiskASMImport: a logical import, or one that failed before its
  // base was ready, ends with none.
  if (!activeImport) return false;
  if (completed && activeImport->replica && activeImport->phase != DISK_ASM_IMPORT_REBUILT) {
    // The master waited for every replica it could reach; this one missed the hold and gets the
    // tail behind its stages from one backlog. Its documents in the slots cannot be trusted.
    activeImport->stats.lastError = "the import completed before this replica rebuilt its slots";
    RedisModule_Log(RSDummyContext, "warning", "ASM import %s: %s", activeImport->taskId,
                    activeImport->stats.lastError);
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

int DiskASM_ImportRebuild_StatusCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc != 2) return RedisModule_WrongArity(ctx);
  const char *taskId = RedisModule_StringPtrLen(argv[1], NULL);
  RedisModule_ReplyWithArray(ctx, 2);
  RedisModule_ReplyWithStringBuffer(ctx, RedisModule_GetMyClusterID(), REDISMODULE_NODE_ID_LEN);
  RedisModule_ReplyWithCString(ctx, rebuildStatus(ctx, taskId));
  return REDISMODULE_OK;
}

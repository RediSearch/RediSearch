/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "disk_spec.h"

#include "search_disk.h"
#include "gc/gc.h"
#include "indexes.h"
#include "indexes_scan.h"
#include "module.h"
#include "spec.h"
#include "tag_index.h"
#include "util/dict/dict.h"
#include "util/references.h"

// Point a disk-backed vector field's diskCtx at the open sp->diskSpec.
static void populateVectorDiskParams(IndexSpec *sp, FieldSpec *fs) {
  // Disk mode supports FLAT, and HNSW as a tiered index with an HNSW primary.
  const VecSimParams *params = &fs->vectorOpts.vecSimParams;
  RS_ASSERT(params->algo == VecSimAlgo_BF || params->algo == VecSimAlgo_TIERED);
  if (params->algo == VecSimAlgo_TIERED) {
    const VecSimParams *primaryParams = params->algoParams.tieredParams.primaryIndexParams;
    RS_ASSERT(primaryParams && primaryParams->algo == VecSimAlgo_HNSWLIB);
  }

  size_t nameLen;
  const char *namePtr = HiddenString_GetUnsafe(fs->fieldName, &nameLen);

  // Free any existing indexName to avoid memory leak
  if (fs->vectorOpts.diskCtx.indexName) {
    rm_free((void *)fs->vectorOpts.diskCtx.indexName);
  }

  fs->vectorOpts.diskCtx.storage = sp->diskSpec;
  fs->vectorOpts.diskCtx.indexName = rm_strndup(namePtr, nameLen);
  fs->vectorOpts.diskCtx.indexNameLen = nameLen;
  // The disk storage layer keys this field's data by its stable field index.
  fs->vectorOpts.diskCtx.userData = fs->index;
}

void DiskSpec_BindFieldsStorage(IndexSpec *sp) {
  RS_ASSERT(sp->diskSpec);
  for (size_t i = 0; i < sp->numFields; ++i) {
    FieldSpec *fs = sp->fields + i;
    if (FIELD_IS(fs, INDEXFLD_T_VECTOR)) {
      populateVectorDiskParams(sp, fs);
    }
    if (FIELD_IS(fs, INDEXFLD_T_TAG)) {
      TagIndex_Ensure(fs, sp->diskSpec, FieldSpec_HasSuffixTrie(fs));
    }
  }
  IndexSpec_RefreshSpecCache(sp);
}

// Replace a spec whose disk index could not be opened from its SST state with one built from the
// same schema, as a load without SST builds it: a fresh spec id, so no key's DocIdMeta matches it,
// and an empty disk index that a keyspace scan fills. Neither aborting nor failing the load would
// help: LOADING_ENDED cannot report an error, and the same image fails the same way on restart.
static void rebuildSpecFromKeyspace(RedisModuleCtx *ctx, StrongRef spec_ref) {
  IndexSpec *sp = StrongRef_Get(spec_ref);
  char *name = rm_strdup(IndexSpec_FormatName(sp, RSGlobalConfig.hideUserDataFromLog));
  // Saved under the SST flag, the schema would carry the disk state that just failed to open.
  RedisModuleString *schema = IS_SST_RDB_IN_PROCESS(ctx) ? NULL : IndexSpec_Serialize(sp);
  SearchDisk_CloseSpec(ctx, sp, true);
  Indexes_RemoveSpecFromGlobals(spec_ref, false);

  IndexSpec *rebuilt = NULL;
  if (schema) {
    rebuilt = IndexSpec_Deserialize(schema, INDEX_CURRENT_VERSION);
    RedisModule_FreeString(NULL, schema);
  }
  // Deserializing opens the disk index, so storing the spec starts its GC and activates its
  // usage, as after a plain RDB load.
  if (!rebuilt || Indexes_StoreSpecAfterRdbLoad(rebuilt) != REDISMODULE_OK) {
    RedisModule_Log(ctx, "warning", "SST load: dropped index %s, whose disk index could not be opened or rebuilt", name);
  } else {
    RedisModule_Log(ctx, "warning", "SST load: rebuilding index %s from the keyspace, as its disk index could not be opened", name);
    IndexSpec_ScanAndReindex(ctx, rebuilt->own_ref);
  }
  rm_free(name);
}

// Replica-side SST replication: Open with the pending RDB State every spec
// that was staged in this round.
void Indexes_FinishSSTReplication(RedisModuleCtx *ctx) {
  RS_ASSERT(SearchDisk_IsEnabled());
  // Safe iterator: the loop body may look up specDict_g, and an unsafe
  // iterator lets those lookups advance a pending rehash, which makes the
  // iterator skip specs or return them twice.
  dictIterator *iter = dictGetSafeIterator(specDict_g);
  dictEntry *entry = NULL;
  // Rebuilt after the walk, which would otherwise visit the replacement specs it adds.
  arrayof(StrongRef) failed = array_new(StrongRef, 0);
  while ((entry = dictNext(iter))) {
    StrongRef spec_ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(spec_ref);
    RS_ASSERT(sp);
    RS_ASSERT(sp->pendingDiskRdbState);
    RS_ASSERT(sp->diskSpec == NULL);
    RS_ASSERT(!sp->diskRegistered);
    if (!IndexSpec_SSTRdbOpenAndApply(ctx, sp)) {
      array_append(failed, spec_ref);
      continue;
    }
    // The spec was published while diskSpec was still NULL, so its usage was
    // not activated then.
    SearchDisk_ActivateUsage(sp);
    // GC start was deferred by IndexSpec_StoreAfterRdbLoad for the SST path
    // (diskSpec was NULL there); start it now that the disk handle exists.
    IndexSpec_StartGC(spec_ref, sp, GCPolicy_Disk);
    IndexSpec_ResumeDiskSlotTrims(sp);

    // If the source node was still background-indexing when the snapshot was
    // taken, the on-disk index is only partially populated. Restart the async
    // scan to backfill the remaining documents. Redelivery of an already
    // indexed document is a no-op (DocIdMeta skip / ADD_REPLACE), so this is a
    // safe backfill rather than a duplicate insert.
    if (sp->resume_bg_indexing) {
      sp->resume_bg_indexing = false;
      // Reset any persisted OOM failure so the restarted scan runs clean and
      // FT.INFO reflects it correctly while it progresses.
      RS_AtomicBoolStoreRelaxed(&sp->scan_failed_OOM, false);
      IndexSpec_ScanAndReindex(ctx, spec_ref);
    }
  }
  dictReleaseIterator(iter);

  for (size_t i = 0; i < array_len(failed); ++i) {
    rebuildSpecFromKeyspace(ctx, failed[i]);
  }
  array_free(failed);
}

// Replica-side SST replication: abort the in-progress replication round.
//
// Drops every spec that was built or staged in this round, freeing any
// pending disk RDB state and closing or unregistering+closing the disk index
// as appropriate. Specs at every replication phase are torn down — the
// replica is left as if replication had never started, and Flex will retry
// from scratch on the next attempt.
void Indexes_AbortSSTReplicationLoading(RedisModuleCtx *ctx) {
  RS_ASSERT(SearchDisk_IsEnabled());
  if (dictSize(specDict_g) == 0) return;

  RedisModule_Log(ctx, "warning",
                  "SST replication aborted; tearing down %lu staged index(es)",
                  (unsigned long)dictSize(specDict_g));

  // Snapshot the refs first since Indexes_RemoveSpecFromGlobals mutates specDict_g.
  arrayof(StrongRef) specs = array_new(StrongRef, dictSize(specDict_g));
  dictIterator *iter = dictGetIterator(specDict_g);
  dictEntry *entry = NULL;
  while ((entry = dictNext(iter))) {
    array_append(specs, (StrongRef)dictGetRef(entry));
  }
  dictReleaseIterator(iter);

  for (size_t i = 0; i < array_len(specs); ++i) {
    IndexSpec *spec = StrongRef_Get(specs[i]);
    if (!spec) continue;
    // Run the main-thread teardown here (not in the destructor) because the
    // destructor may run on a background thread when the last StrongRef drops,
    // and the teardown needs the main-thread RedisModuleCtx. Must precede the
    // close that IndexSpec_FreeUnlinkedData performs.
    // SearchDisk_CloseIndexOnMainThread is idempotent, so it safely handles
    // specs aborted before LOADING_ENDED finalised them.
    SearchDisk_CloseSpec(ctx, spec, false);
    // pendingDiskRdbState and diskSpec are freed by IndexSpec_FreeUnlinkedData
    // once the last StrongRef is dropped below.
    Indexes_RemoveSpecFromGlobals(specs[i], false);
  }
  array_free(specs);
}

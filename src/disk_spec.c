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

// Replica-side SST replication: Open with the pending RDB State every spec
// that was staged in this round.
void Indexes_FinishSSTReplication(RedisModuleCtx *ctx) {
  RS_ASSERT(SearchDisk_IsEnabled());
  // Safe iterator: the loop body may look up specDict_g, and an unsafe
  // iterator lets those lookups advance a pending rehash, which makes the
  // iterator skip specs or return them twice.
  dictIterator *iter = dictGetSafeIterator(specDict_g);
  dictEntry *entry = NULL;
  while ((entry = dictNext(iter))) {
    StrongRef spec_ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(spec_ref);
    RS_ASSERT(sp);
    RS_ASSERT(sp->pendingDiskRdbState);
    RS_ASSERT(sp->diskSpec == NULL);
    RS_ASSERT(!sp->diskRegistered);
    bool ok = IndexSpec_SSTRdbOpenAndApply(ctx, sp);
    RS_LOG_ASSERT_ALWAYS(ok, "SST replication: failed to open disk index for spec during LOADING_ENDED");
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
}

// Abort an in-progress load on Flex.
//
// Drops every spec that was built or staged by the load, freeing any pending
// disk RDB state and closing or unregistering+closing the disk index as
// appropriate. Specs at every load phase are torn down, so the node is left as
// if the load had never started and the next attempt starts from scratch.
void Indexes_AbortSSTReplicationLoading(RedisModuleCtx *ctx, bool useSst) {
  RS_ASSERT(SearchDisk_IsEnabled());
  if (dictSize(specDict_g) == 0) return;

  RedisModule_Log(ctx, "warning",
                  "%s load aborted; tearing down %lu staged index(es)",
                  useSst ? "SST" : "Non-SST", (unsigned long)dictSize(specDict_g));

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
    // A non-SST load opened this index under a fresh specId, so no later load
    // reopens its storage path. An SST load's files belong to the SST round and
    // are kept.
    SearchDisk_CloseSpec(ctx, spec, !useSst);
    // pendingDiskRdbState and diskSpec are freed by IndexSpec_FreeUnlinkedData
    // once the last StrongRef is dropped below.
    Indexes_RemoveSpecFromGlobals(specs[i], false);
  }
  array_free(specs);
}

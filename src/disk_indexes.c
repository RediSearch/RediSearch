/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "disk_indexes.h"

#include "search_disk.h"
#include "gc/gc.h"
#include "indexes.h"
#include "indexes_scan.h"
#include "util/dict/dict.h"
#include "util/references.h"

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

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef __INDEXES_SCAN_H__
#define __INDEXES_SCAN_H__

#include "redismodule.h"
#include "util/references.h"
// The IndexesScanner type, its lifecycle, and the OOM helpers are shared with the
// AsyncScan strategy and live in the scanner core. Re-exported here so existing
// includers of indexes_scan.h keep seeing the scanner types.
#include "indexes_scanner.h"

#ifdef __cplusplus
extern "C" {
#endif

///////////////////////////////////////////////////////////////////////////////////////////////

// Schedule a background scan + reindex of the keyspace into the given spec.
// Assumes that the spec is in a safe state to set a scanner on it (write lock
// or main thread).
void IndexSpec_ScanAndReindex(RedisModuleCtx *ctx, StrongRef ref);

// Schedules indexing for a successful ALTER. addedFieldsStart is the schema size before
// that command added its fields. When safe, skips documents with none of those fields;
// otherwise schedules the same full scan as IndexSpec_ScanAndReindex.
// Same locking assumption as IndexSpec_ScanAndReindex.
void IndexSpec_ScanAndReindexForAlter(RedisModuleCtx *ctx, StrongRef ref,
                                      t_fieldIndex addedFieldsStart);

// Schedule a background scan + reindex of all registered indexes.
void Indexes_ScanAndReindex();

// Upgrade legacy (pre-RDB-event) indexes by dropping their old keyspace
// representation and publishing them into the global registry.
void Indexes_UpgradeLegacyIndexes();

// Called with the GIL and no spec lock; schedules at most one lazy map build.
void IndexSpec_ActivateKeyMap(IndexSpec *spec);

// Expose reindexpool for debug
void ReindexPool_ThreadPoolDestroy();
void ReindexPool_ThreadPoolDrain();

// Track the slot-migration imports in progress on this node, by task ID, from its import events.
// Main thread.
//
// A backfill that starts during an import waits until every import has ended: both the keyspace
// scan and AsyncScan skip the slots a node does not serve yet, so a backfill would never see the
// keys imported before its index was created, and nothing scans those slots once the import
// completes. Keys that arrive while it waits are indexed by their keyspace notifications, as for
// any existing index.
void Indexes_OnImportStarted(const char *task_id);
void Indexes_OnImportEnded(const char *task_id);

// Called by a backfill on its reindex thread, without the GIL, before it scans: waits while an
// import is in progress (see Indexes_OnImportStarted). Returns early when the scan is cancelled,
// its index is dropped or the reindex pool shuts down; the scan then ends as it would have.
void ReindexPool_WaitForImports(IndexesScanner *scanner);

///////////////////////////////////////////////////////////////////////////////////////////////

#ifdef __cplusplus
}
#endif

#endif  // __INDEXES_SCAN_H__

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// indexes.c -- the global index registry and keyspace dispatch.
//
// Owns the global spec dictionaries (specDict_g / specIdDict_g) and everything
// that operates over them: RDB load/save, propagation, the
// Indexes_*MatchingWithSchemaRules keyspace-notification dispatch, the RDB-load
// lifecycle events, and replica-side SST replication completion/abort.
//
// Dependency direction (one-way): indexes.c -> spec.h (IndexSpec lifecycle) and
// indexes.c -> indexes_scan.h (RDB-load events trigger full rescans). The
// scanner only reads specDict_g as a data dependency; it never calls back here.

#include "sorting_vector_ffi.h"
#include <errno.h>
#include <stdint.h>
#include <string.h>

#ifdef ENABLE_ASSERT
#include "module.h" // IWYU pragma: keep
#endif

#include "spec.h"
#include "indexes.h"
#include "indexes_scan.h"
#include "slot_cleanup.h"
#include "document.h"
#include "util/likely.h"
#include "util/misc.h"
#include "triemap_ffi.h"
#include "commands.h"
#include "dictionary.h"
#include "rmutil/rm_assert.h"
#include "notifications.h"
#include "search_disk.h"
#include "rmalloc.h"
#include "config.h"
#include "cursor.h"
#include "indexer.h"
#include "alias.h"
#include "rules.h"
#include "doc_types.h"
#include "doc_id_meta.h"
#include "rdb.h"
#include "info/global_stats.h"
#include "info/info_redis/threads/current_thread.h"
#include "reply_macros.h"
#include "notifications.h"
#include "search_disk.h"
#include "search_disk_utils.h"
#include "aggregate/expr/expression.h"
#include "doc_table.h"
#include "field_spec.h"
#include "indexes_scanner.h"
#include "obfuscation/hidden.h"
#include "vector_index.h"
#include "redis_index.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "result_processor.h"
#include "rlookup_ffi.h"
#include "rqe_core.h"
#include "search_ctx.h"
#include "search_disk_api.h"
#include "search_result_rs.h"
#include "ttl_table.h"
#include "ttl_table_rs.h"
#include "util/arr/arr.h"
#include "rs_wall_clock.h"

// The global index registry, keyed by name and by spec id. Other translation
// units read these as externs (declared in indexes.h).
dict *specDict_g = NULL;
dict *specIdDict_g = NULL;

// Legacy (pre-RDB-event) spec staging dictionaries are defined in spec.c.
extern dict *legacySpecDict;
extern dict *legacySpecRules;
extern uint32_t maxIndexes_g;

static bool checkIfSpecExists(const char *rawSpecName, size_t rawSpecNameLen) {
  HiddenString *specName = NewHiddenString(rawSpecName, rawSpecNameLen, false);
  bool found = dictFetchValue(specDict_g, specName) != NULL;
  HiddenString_Free(specName, false);
  return found;
}

// Open the disk consistency window on `sp` if one is currently open, so its compactions and
// numeric gate match every other registered spec. Main thread; the caller has not published
// `sp` yet, and the replication subevents run here too, so the window cannot close in between.
static void quiesceSpecIfWindowOpen(IndexSpec *sp) {
  if (sp->diskSpec && DiskConsistencyWindow_IsIndexWindowOpen()) {
    SearchDisk_OpenConsistencyWindow(sp);
  }
}

// Entry point for FT.CREATE: enforce the registry preconditions (name
// uniqueness, index-count limit), build the spec via the IndexSpec core, publish
// it into the global registry, and schedule its initial scan.
IndexSpec *Indexes_CreateNewSpec(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                             QueryError *status) {
  size_t rawSpecNameLen = 0;
  const char *rawSpecName = RedisModule_StringPtrLen(argv[1], &rawSpecNameLen);
  // Index lookups take the name as a C string, so a name holding a NUL could never be reached.
  // Older versions accepted such names, so a replay of their FT.CREATE must still succeed.
  if (memchr(rawSpecName, '\0', rawSpecNameLen) && !IsReplayedCommand(ctx)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                        "Index name must not contain NUL bytes");
    return NULL;
  }
  if (checkIfSpecExists(rawSpecName, rawSpecNameLen)) {
    QueryError_SetCode(status, QUERY_ERROR_CODE_INDEX_EXISTS);
    return NULL;
  }
  if (Indexes_Count() >= maxIndexes_g) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT,
                                     "Maximum number of indexes (%u) reached", maxIndexes_g);
    return NULL;
  }

  IndexSpec *sp = IndexSpec_CreateNew(ctx, argv, argc, status);
  if (sp == NULL) {
    return NULL;
  }
  // IndexSpec_CreateNew leaves the single owning reference in sp->own_ref; the
  // registry entries take over ownership of it below.
  StrongRef spec_ref = IndexSpec_GetStrongRefUnsafe(sp);

  // A spec joining the registry while a disk consistency window is open has to come under it:
  // the window's close walks the registry, so an unopened spec would reach that close
  // unpaired. Mirrors GCContext_CreateGC, which seeds the same pause into a GC context created
  // mid-window. No-op when no window is open, or for a memory-only spec.
  quiesceSpecIfWindowOpen(sp);

  // Add the spec to the global spec dictionaries (by name and by specId)
  if (dictAdd(specDict_g, (void *)sp->specName, spec_ref.rm) != DICT_OK) {
    RedisModule_Log(ctx, "warning", "Failed adding index to global dictionary");
    StrongRef_Release(spec_ref);
    RS_ABORT("dictAdd shouldn't fail here - index shouldn't exists in the dictionary");
    return NULL;
  }
  if (dictAdd(specIdDict_g, (void *)(uintptr_t)sp->specId, spec_ref.rm) != DICT_OK) {
    dictDelete(specDict_g, sp->specName);
    RedisModule_Log(ctx, "warning", "Failed adding index to global spec ID dictionary");
    StrongRef_Release(spec_ref);
    RS_ABORT("dictAdd shouldn't fail here - index shouldn't exists in the dictionary");
    return NULL;
  }

  SearchDisk_ActivateUsage(sp);

  if (!(sp->flags & Index_SkipInitialScan)) {
    IndexSpec_ScanAndReindex(ctx, spec_ref);
  }
  return sp;
}

// For testing purposes only
void Spec_AddToDict(RefManager *rm) {
  IndexSpec *spec = ((IndexSpec *)__RefManager_Get_Object(rm));
  dictAdd(specDict_g, (void *)spec->specName, (void *)rm);
  dictAdd(specIdDict_g, (void *)(uintptr_t)spec->specId, (void *)rm);
}

// Assumes this is called from the main thread with no competing threads.
// Also assumes that the spec exists in the global dictionary, so we use the
// global reference as our guard and access the spec directly.
// This function consumes the Strong reference it gets.
void Indexes_RemoveSpecFromGlobals(StrongRef spec_ref, bool removeActive) {
  IndexSpec *spec = StrongRef_Get(spec_ref);
  // The GC survives the unlink -- IndexSpec_Free deliberately does not free it -- unless a run
  // is already in flight, which frees it itself. GCContext_BeginDrop tells us which.
  GCContext *gc = spec->gc;
  const bool ownGCAfterUnlink = gc && GCContext_BeginDrop(gc);
  if (spec->diskSpec) SearchDisk_CloseIndexOnMainThread(RSDummyContext, spec);
  // Remove spec from the global index registry (by name and by specId)
  dictDelete(specDict_g, spec->specName);
  dictDelete(specIdDict_g, (void *)(uintptr_t)spec->specId);

  // Unwind the spec's remaining global state and consume the reference.
  IndexSpec_Unlink(spec_ref, removeActive);

  // Only after the unlink, so this run cannot promote the spec and mistake the drop for an
  // ordinary cycle -- below the clean threshold it would re-arm instead of terminating.
  if (ownGCAfterUnlink) {
    GCContext_FinishDrop(gc);
  }
}

// Look up a spec by name (or alias) in the global registry - the specDict_g
// access - then run the per-spec post-load bookkeeping via IndexSpec_OnAcquire.
// The call does not increase the spec's strong reference counter (the returned
// StrongRef is a borrow; NULL payload if the index does not exist).
StrongRef Indexes_LoadIndexSpecUnsafeEx(IndexLoadOptions *options) {
  const char *ixname = NULL;
  size_t ixlen = 0;
  if (options->flags & INDEXSPEC_LOAD_KEY_RSTRING) {
    ixname = RedisModule_StringPtrLen(options->nameR, &ixlen);
    if (!(options->flags & INDEXSPEC_LOAD_EXACT_NAME)) {
      ixlen = strlen(ixname);
    }
  } else {
    ixname = options->nameC;
    ixlen = strlen(ixname);
  }

  HiddenString *specNameOrAlias = NewHiddenString(ixname, ixlen, false);
  StrongRef spec_ref = {dictFetchValue(specDict_g, specNameOrAlias)};
  IndexSpec *sp = StrongRef_Get(spec_ref);
  if (!sp && !(options->flags & INDEXSPEC_LOAD_NOALIAS)) {
    spec_ref = IndexAlias_Get(specNameOrAlias);
    sp = StrongRef_Get(spec_ref);
  }
  HiddenString_Free(specNameOrAlias, false);
  if (!sp) {
    return spec_ref;
  }

  IndexSpec_OnAcquire(spec_ref, options);
  return spec_ref;
}

StrongRef Indexes_LoadIndexSpecUnsafe(const char *name) {
  IndexLoadOptions lopts = {.nameC = name};
  return Indexes_LoadIndexSpecUnsafeEx(&lopts);
}

// Assuming the GIL is locked before calling this function.
void Indexes_SetTempSpecsTimers(TimerOp op) {
  dictIterator *iter = dictGetIterator(specDict_g);
  dictEntry *entry = NULL;
  while ((entry = dictNext(iter))) {
    StrongRef spec_ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(spec_ref);
    if (sp->flags & Index_Temporary) {
      switch (op) {
        case TimerOp_Add: IndexSpec_SetTimeoutTimer(sp, StrongRef_Demote(spec_ref)); break;
        case TimerOp_Del: IndexSpec_ResetTimeoutTimer(sp);    break;
      }
    }
  }
  dictReleaseIterator(iter);
}

void Indexes_Free(RedisModuleCtx *ctx, dict *d, bool deleteDiskData) {
  // free the schema dictionary this way avoid iterating over it for each combination of
  // spec<-->prefix
  SchemaPrefixes_Free(SchemaPrefixes_g);
  SchemaPrefixes_g = NULL;
  SchemaPrefixes_Create();

  CursorList_Empty(&g_CursorsListCoord);
  // cursor list is iterating through the list as well and consuming a lot of CPU
  CursorList_Empty(&g_CursorsList);

  arrayof(StrongRef) specs = array_new(StrongRef, dictSize(d));
  dictIterator *iter = dictGetIterator(d);
  dictEntry *entry = NULL;
  while ((entry = dictNext(iter))) {
    StrongRef spec_ref = dictGetRef(entry);
    array_append(specs, spec_ref);
  }
  dictReleaseIterator(iter);

  for (size_t i = 0; i < array_len(specs); ++i) {
    IndexSpec *spec = StrongRef_Get(specs[i]);
    if (spec && spec->diskSpec) {
      // Main-thread teardown must always precede close (which may run on a
      // background thread when Indexes_RemoveSpecFromGlobals triggers the
      // StrongRef destructor).
      SearchDisk_CloseIndexOnMainThread(ctx, spec);
      if (deleteDiskData) {
        SearchDisk_MarkIndexForDeletion(spec->diskSpec);
      }
    }
    Indexes_RemoveSpecFromGlobals(specs[i], false);
  }
  array_free(specs);
}

// Load one spec from the RDB stream and resolve its registry-dependent state:
// parse it (IndexSpec core), detect a duplicate against the registry, then open
// its on-disk index if appropriate. Returns the spec (not yet registered - the
// caller passes it to Indexes_StoreSpecAfterRdbLoad), or NULL on failure.
static IndexSpec *Indexes_LoadSpecFromRdb(RedisModuleIO *rdb, int encver, bool useSst, QueryError *status) {
  IndexSpec *sp = IndexSpec_RdbLoad(rdb, encver, useSst, status);
  if (!sp) {
    return NULL;
  }
  // Duplicate detection is a registry read, so it lives here rather than in the
  // IndexSpec core. It also gates the non-SST on-disk index open below.
  sp->isDuplicate = dictFetchValue(specDict_g, sp->specName) != NULL;
  // An SST load adopts the saved specId. The load drops every spec first and one
  // process never saves two specs under the same id, so a clash means a corrupt
  // RDB. Loading anyway would point the keys' DocIdMeta at the wrong index.
  if (!sp->isDuplicate && dictFetchValue(specIdDict_g, (void *)(uintptr_t)sp->specId) != NULL) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Saved index id is already in use");
    IndexSpec_RdbLoadDiscard(sp->own_ref);
    return NULL;
  }
  if (SearchDisk_IsEnabled() && !sp->isDuplicate && !SearchDisk_CanRestoreIndex(status)) {
    IndexSpec_RdbLoadDiscard(sp->own_ref);
    return NULL;
  }
  if (IndexSpec_RdbLoadOpenDisk(RedisModule_GetContextFromIO(rdb), sp, useSst, status) != REDISMODULE_OK) {
    IndexSpec_RdbLoadDiscard(sp->own_ref);
    return NULL;
  }
  return sp;
}

int Indexes_RdbLoad(RedisModuleIO *rdb, int encver, int when) {
  const bool useSst = CheckRdbSstPersistence(RedisModule_GetContextFromIO(rdb), "RDB Load");
  size_t nIndexes = 0;
  QueryError status = QueryError_Default();

  if (encver < INDEX_MIN_COMPAT_VERSION) {
    return REDISMODULE_ERR;
  }

  nIndexes = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR);

  if (unlikely(nIndexes > maxIndexes_g)) {
    RedisModule_LogIOError(
        rdb, "warning",
        "RDB Load: Number of indexes (%zu) exceeds maximum allowed (%u)",
        nIndexes, maxIndexes_g);
    return REDISMODULE_ERR;
  }
  for (size_t i = 0; i < nIndexes; ++i) {
    // Load one spec (parse + duplicate detection + disk open), then publish it
    // into the registry.
    IndexSpec *sp = Indexes_LoadSpecFromRdb(rdb, encver, useSst, &status);
    if (Indexes_StoreSpecAfterRdbLoad(sp) != REDISMODULE_OK) {
      RedisModule_LogIOError(rdb, "warning", "RDB Load: %s", QueryError_GetDisplayableError(&status, RSGlobalConfig.hideUserDataFromLog));
      QueryError_ClearError(&status);
      return REDISMODULE_ERR;
    }
  }

  // If we have indexes in the auxiliary data, we need to subscribe to the
  // keyspace notifications
  Initialize_KeyspaceNotifications();

  return REDISMODULE_OK;
}

// Finalize a spec loaded from RDB: detect a name collision against the registry,
// then either discard the duplicate or publish the spec into specDict_g/
// specIdDict_g and start its GC. Owns the registry writes for the load path.
int Indexes_StoreSpecAfterRdbLoad(IndexSpec *sp) {
  if (!sp) {
    addPendingIndexDrop();
    return REDISMODULE_ERR;
  }

  StrongRef spec_ref = sp->own_ref;

  // Initialize the spec's cursor-related fields.
  sp->activeCursors = 0;
  sp->activeCoordCursors = 0;

  // setting isDuplicate to true will make sure index will not be removed from aliases container.
  // It may have already been set.
  if (!sp->isDuplicate && dictFetchValue(specDict_g, sp->specName) != NULL) {
    sp->isDuplicate = true;
  }

  if (sp->isDuplicate) {
    // spec already exists, however we need to finish consuming the rdb so redis won't issue an error(expecting an eof but seeing remaining data)
    // right now this can cause nasty side effects, to avoid them we will set isDuplicate to true
    RedisModule_Log(RSDummyContext, "notice", "Loading an already existing index, will just ignore.");

    // spec already exists lets just free this one
    // Remove the new spec from the global prefixes dictionary.
    // This is the only global structure that we added the new spec to at this point
    SchemaPrefixes_RemoveSpec(spec_ref);
    addPendingIndexDrop();
    StrongRef_Release(spec_ref);
  } else {
    // In the SST replication path diskSpec is still NULL here — it's opened
    // later by Indexes_FinishSSTReplication, which also starts the Disk GC.
    // Start GC eagerly only when the spec is fully ready: memory mode, or a
    // disk spec whose diskSpec was opened during IndexSpec_RdbLoad (non-SST
    // RDB path).
    if (!SearchDisk_IsEnabled()) {
      IndexSpec_StartGC(spec_ref, sp, GCPolicy_Fork);
    } else if (sp->diskSpec) {
      RS_ASSERT(!IS_SST_RDB_IN_PROCESS(RSDummyContext));
      IndexSpec_StartGC(spec_ref, sp, GCPolicy_Disk);
      IndexSpec_ResumeDiskSlotTrims(sp);
    }
    // See the call in the create path above.
    quiesceSpecIfWindowOpen(sp);
    dictAdd(specDict_g, (void *)sp->specName, spec_ref.rm);
    dictAdd(specIdDict_g, (void *)(uintptr_t)sp->specId, spec_ref.rm);
    SearchDisk_ActivateUsage(sp);

    for (int i = 0; i < sp->numFields; i++) {
      FieldsGlobalStats_UpdateStats(sp->fields + i, 1);
    }
  }
  return REDISMODULE_OK;
}

static void Indexes_RdbSave(RedisModuleIO *rdb, int when) {
  RedisModuleCtx *ctx = RedisModule_GetContextFromIO(rdb);
  const int contextFlags = RedisModule_GetContextFlags(ctx);

  RedisModule_SaveUnsigned(rdb, dictSize(specDict_g));

  dictIterator *iter = dictGetIterator(specDict_g);
  dictEntry *entry = NULL;
  while ((entry = dictNext(iter))) {
    StrongRef spec_ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(spec_ref);
    IndexSpec_RdbSave(rdb, sp, contextFlags);
  }

  dictReleaseIterator(iter);
}

static void Indexes_RdbSave2(RedisModuleIO *rdb, int when) {
  if (dictSize(specDict_g)) {
    Indexes_RdbSave(rdb, when);
  }
}

// Per-key rdb_load callback for the IndexSpecType module type: load a single
// spec (legacy or current) and resolve its registry-dependent state. Used for
// serialization/deserialization and ASM migration; does not register the spec
// (that is the caller's job, e.g. via Indexes_StoreSpecAfterRdbLoad).
static void *IndexSpecType_RdbLoad(RedisModuleIO *rdb, int encver) {
  const bool useSst = CheckRdbSstPersistence(RedisModule_GetContextFromIO(rdb), "RDB Load Logic");
  if (encver <= LEGACY_INDEX_MAX_VERSION) {
    // Legacy index, loaded in order to upgrade from an old version
    return IndexSpec_LegacyRdbLoad(rdb, encver);
  }
  // New index, loaded normally. Even though we don't store the index spec in the
  // key space, this is useful for clean serialize/deserialize (and ASM migration).
  RS_ASSERT(encver >= INDEX_ASM_PROPAGATE_DEFINITIONS_VERSION);
  if (encver < INDEX_ASM_PROPAGATE_DEFINITIONS_VERSION) {
    RedisModule_LogIOError(rdb, "warning", "RDB Load: Unexpected encver %d found in RDB_Load, encver not expected to be lower than %d", encver, INDEX_ASM_PROPAGATE_DEFINITIONS_VERSION);
    return NULL;
  }
  QueryError status = QueryError_Default();
  IndexSpec *sp = Indexes_LoadSpecFromRdb(rdb, encver, useSst, &status);
  if (!sp) {
    RedisModule_LogIOError(rdb, "warning", "RDB Load: %s", QueryError_GetDisplayableError(&status, RSGlobalConfig.hideUserDataFromLog));
    QueryError_ClearError(&status);
  }
  return sp;
}

// Register the IndexSpecType module type. Its aux callbacks serialize the whole
// registry (Indexes_RdbLoad/Save), while its per-key callbacks serialize a single
// spec (defined in spec.c); wiring them together is a registry-layer concern.
int Indexes_RegisterType(RedisModuleCtx *ctx) {
  RedisModuleTypeMethods tm = {
      .version = REDISMODULE_TYPE_METHOD_VERSION,
      .rdb_load = IndexSpecType_RdbLoad,       // We don't store the index spec in the key space,
      .rdb_save = IndexSpec_RdbSave_Wrapper,  // but these are useful for serialization/deserialization (and legacy loading)
      .aux_load = Indexes_RdbLoad,
      .aux_save = Indexes_RdbSave,
      .free = IndexSpec_LegacyFree,
      .aof_rewrite = GenericAofRewrite_DisabledHandler,
      .aux_save_triggers = REDISMODULE_AUX_BEFORE_RDB,
      .aux_save2 = Indexes_RdbSave2,
  };

  IndexSpecType = RedisModule_CreateDataType(ctx, "ft_index0", INDEX_CURRENT_VERSION, &tm);
  if (IndexSpecType == NULL) {
    RedisModule_Log(ctx, "warning", "Could not create index spec type");
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

void Indexes_Propagate(RedisModuleCtx *ctx) {
  dictIterator *iter = dictGetIterator(specDict_g);
  dictEntry *entry;
  while ((entry = dictNext(iter))) {
    StrongRef spec_ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(spec_ref);
    RS_ASSERT(sp != NULL);
    RedisModuleString *serialized = IndexSpec_Serialize(sp);
    RS_ASSERT(serialized != NULL);
    int rc = RedisModule_ClusterPropagateForSlotMigration(ctx, CMD_FOR_COORDINATOR(RS_RESTORE_IF_NX), "cls", SPEC_SCHEMA_STR, INDEX_CURRENT_VERSION, serialized);
    if (rc != REDISMODULE_OK) {
      RedisModule_Log(ctx, "warning", "Failed to propagate index '%s' during slot migration. errno: %d", IndexSpec_FormatName(sp, RSGlobalConfig.hideUserDataFromLog), errno);
    }
    RedisModule_FreeString(NULL, serialized);
  }
  dictReleaseIterator(iter);
}

static void onFlush(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  if (subevent != REDISMODULE_SUBEVENT_FLUSHDB_START) {
    return;
  }
  if (specDict_g) {
    Indexes_Free(ctx, specDict_g, true);
    // specDict_g itself is not actually freed
  }
  Dictionary_Clear();
  RSGlobalStats.totalStats.used_dialects = 0;
}

void Indexes_Init(RedisModuleCtx *ctx) {
  if (!specDict_g) {
    specDict_g = dictCreate(&dictTypeHeapHiddenStrings, NULL);
  }
  if (!specIdDict_g) {
    specIdDict_g = dictCreate(&dictTypeUint64, NULL);
  }
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_FlushDB, onFlush);
  SchemaPrefixes_Create();
}

size_t Indexes_Count() {
  return dictSize(specDict_g);
}

SpecOpIndexingCtx *Indexes_FindMatchingSchemaRules(RedisModuleCtx *ctx, RedisModuleString *key,
                                                   DocumentType type, bool runFilters,
                                                   RedisModuleString *keyToReadData) {
  if (!keyToReadData) {
    keyToReadData = key;
  }
  SpecOpIndexingCtx *res = rm_malloc(sizeof(*res));
  res->specs = dictCreate(&dictTypeHeapHiddenStrings, NULL);
  res->specsOps = array_new(SpecOpCtx, 10);
  if (dictSize(specDict_g) == 0) {
    return res;
  }
  dict *specs = res->specs;

#if defined(_DEBUG) && 0
  RLookupKey *k = RLookup_GetKey_LoadEx(&r->lk, UNDERSCORE_KEY, strlen(UNDERSCORE_KEY), UNDERSCORE_KEY, RLOOKUP_F_NOFLAGS);
  RSValue *v = RLookup_GetItem(k, &r->row);
  const char *x = RSValue_StringPtrLen(v, NULL);
  RedisModule_Log(RSDummyContext, "notice", "Indexes_FindMatchingSchemaRules: x=%s", x);
  const char *f = "name";
  k = RLookup_GetKey_ReadEx(&r->lk, f, strlen(f), RLOOKUP_F_NOFLAGS);
  if (k) {
    v = RLookup_GetItem(k, &r->row);
    x = RSValue_StringPtrLen(v, NULL);
  }
#endif  // _DEBUG

  size_t n;
  const char *key_p = RedisModule_StringPtrLen(key, &n);
  // collect specs that their name is prefixed by the key name
  // `prefixes` includes list of arrays of specs, one for each prefix of key name
  TrieMapResultBuf prefixes = TrieMap_FindPrefixes(SchemaPrefixes_g, key_p, n);
  for (int i = 0; i < TrieMapResultBuf_Len(&prefixes); ++i) {
    SchemaPrefixNode *node = TrieMapResultBuf_GetByIndex(&prefixes, i);
    for (int j = 0; j < array_len(node->index_specs); ++j) {
      StrongRef global = node->index_specs[j];
      IndexSpec *spec = StrongRef_Get(global);
      if (spec && !dictFind(specs, spec->specName)) {
        // skip if document type does not match the index type
        // The unsupported type is needed for crdt empty keys (deleted)
        if (type != DocumentType_Unsupported && type != spec->rule->type) {
          continue;
        }

        SpecOpCtx specOp = {
            .spec = spec,
            .op = SpecOp_Add,
        };
        array_append(res->specsOps, specOp);
        dictEntry *entry = dictAddRaw(specs, (void*)spec->specName, NULL);
        // put the location on the specsOps array so we can get it
        // fast using index name
        entry->v.u64 = array_len(res->specsOps) - 1;
      }
    }
  }
  TrieMapResultBuf_Free(prefixes);

  if (runFilters) {
    // We load the data from the `keyToReadData` key, which is the key the old
    // key was changed to, since the old key is already deleted.
    key_p = RedisModule_StringPtrLen(keyToReadData, NULL);

    EvalCtx *r = NULL;
    for (size_t i = 0; i < array_len(res->specsOps); ++i) {
      SpecOpCtx *specOp = res->specsOps + i;
      IndexSpec *spec = specOp->spec;
      if (!spec->rule->filter_exp) {
        continue;
      }

      // load document only if required
      if (!r) {
        r = EvalCtx_Create(EVAL_MODE_INDEX);
      }

      RedisSearchCtx sctx = { .redisCtx = ctx };
      QueryError status = QueryError_Default();
      RLookup_LoadRuleFields(&sctx, &r->lk, &r->row, spec, key_p, NULL, &status);
      QueryError_ClearError(&status); // TODO: report errors

      if (!SchemaRule_FilterPasses(r, spec->rule->filter_exp)) {
        if (dictFind(specs, spec->specName)) {
          specOp->op = SpecOp_Del;
        }
      }
      // Clean up state between iterations (indexes)
      QueryError_ClearError(&r->status);
      RLookup_Cleanup(&r->lk);
      r->lk = RLookup_New();
      RLookupRow_Reset(&r->row);
    }

    if (r) {
      EvalCtx_Destroy(r);
    }
  }
  return res;
}

static bool ruleFieldEquals(const char *ruleField, const char *field, size_t length) {
  return ruleField && strlen(ruleField) == length && !memcmp(ruleField, field, length);
}

typedef enum {
  IndexUpdate_Skip = 0,
  IndexUpdate_Score = 1 << 0,
  IndexUpdate_Payload = 1 << 1,
  IndexUpdate_MetadataMask = IndexUpdate_Score | IndexUpdate_Payload,
  // Every schema field the change set named is a VECTOR field: the label can be updated via
  // VecSimIndex_UpdateVectors, keeping the doc's id, instead of a full reindex.
  IndexUpdate_VectorOnly = 1 << 2,
  IndexUpdate_SortOnly = 1 << 4,
  IndexUpdate_Full = 1 << 3,
} IndexUpdateAction;

// FILTER expressions may depend on fields outside the schema. Unknown changes and disk
// bookkeeping likewise cannot establish that the existing index entries can be retained.
static IndexUpdateAction getHashUpdateAction(IndexSpec *spec, RedisModuleCtx *ctx,
                                             RedisModuleString *key,
                                             RedisModuleString **changedFields,
                                             size_t numChangedFields) {
  if (!changedFields || spec->diskSpec || spec->rule->filter_exp) {
    return IndexUpdate_Full;
  }

  IndexUpdateAction action = IndexUpdate_Skip;
  // TODO: improve implementation to avoid O(n^2)
  //
  // The change set is the outer loop deliberately: it holds the fields one command wrote,
  // normally one or two, against a schema that can hold many more. Nesting it this way also
  // fetches each name once instead of once per schema field.
  for (size_t i = 0; i < numChangedFields; ++i) {
    size_t length = 0;
    const char *field = RedisModule_StringPtrLen(changedFields[i], &length);

    // Check every alias before deciding which index updates this write requires.
    for (size_t j = 0; j < spec->numFields; ++j) {
      if (!FieldSpec_PathEquals(&spec->fields[j], field, length)) {
        continue;
      }
      const FieldSpec *fs = &spec->fields[j];
      if (RSGlobalConfig.optimizePartialUpdate && spec->originalHashSchema && !spec->smap &&
          (fs->types == INDEXFLD_T_NUMERIC || fs->types == INDEXFLD_T_TAG ||
           fs->types == INDEXFLD_T_FULLTEXT || fs->types == INDEXFLD_T_GEO) &&
          FieldSpec_IsSortable(fs) && !FieldSpec_IsIndexable(fs) && !FieldSpec_IndexesMissing(fs)) {
        action |= IndexUpdate_SortOnly;
        continue;
      }

      if (!RSGlobalConfig.optimizePartialUpdate ||
          !FIELD_IS(&spec->fields[j], INDEXFLD_T_VECTOR) ||
          FieldSpec_IndexesMissing(&spec->fields[j])) {
        return IndexUpdate_Full;
      }
      action |= IndexUpdate_VectorOnly;
    }
    // LANGUAGE_FIELD can name a path that is *also* a vector schema field: language affects
    // TEXT tokenization independently of whether this path is a vector, so it must still force
    // a full reindex even when every schema mapping above was vector-only.
    if (ruleFieldEquals(spec->rule->lang_field, field, length)) {
      return IndexUpdate_Full;
    }
    // SCORE_FIELD/PAYLOAD_FIELD can likewise name a path that is also a vector schema field:
    // both bits compose, so a shared path takes the metadata-update fast path AND the
    // vector-only fast path for the same write, instead of one silently shadowing the other.
    if (ruleFieldEquals(spec->rule->score_field, field, length)) {
      action |= IndexUpdate_Score;
    }
    if (ruleFieldEquals(spec->rule->payload_field, field, length)) {
      action |= IndexUpdate_Payload;
    }
  }

  if (action & IndexUpdate_SortOnly) {
    return action == IndexUpdate_SortOnly ? action : IndexUpdate_Full;
  }
  if (action & IndexUpdate_MetadataMask) {
    // The metadata writer (and the vector-field writer, if IndexUpdate_VectorOnly also rode
    // along) checks existence under its own write lock.
    return action;
  }

  // Last, because it is the only check that takes a lock. A read lock protects the
  // document-table chain traversal.
  RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, spec);
  IndexSpec_LockRead(sctx.spec);
  t_docId docId = IndexSpec_GetDocIdByKeyR(spec, ctx, key);
  const bool alreadyIndexed = DocTable_Exists(&spec->docs, docId);
  IndexSpec_Unlock(sctx.spec);
  // Even a hash with no schema fields must be registered for counts, * and ismissing(). A
  // vector-only change on a key that isn't indexed yet must still take the full path to create
  // that registration -- `action` (Skip or VectorOnly) is only correct once already indexed.
  return alreadyIndexed ? action : IndexUpdate_Full;
}

// Checks whether an opened Hash key is eligible for the metadata/vector-only fast paths.
// Returns false (nothing to do but goto cleanup) if not; fills *docId on success.
static bool checkKeyUpdateHash(const IndexSpec *spec, RedisModuleKey *key, uint64_t *docId) {
  // HDEL removes the key before notifying us when it deletes the last field.
  if (!key) {
    return false;
  }
  RS_ASSERT(RedisModule_KeyType(key) == REDISMODULE_KEYTYPE_HASH);

  // Expiration can change indexed content independently of the fields named by this write.
  if (RedisModule_GetAbsExpire(key) != REDISMODULE_NO_EXPIRE ||
      RedisModule_HashFieldMinExpire(key) != REDISMODULE_NO_EXPIRE ||
      DocIdMeta_GetWithOpenKey(key, spec->specId, docId) != REDISMODULE_OK) {
    return false;
  }

  return true;
}

// Checks whether a borrowed DMD is eligible for the metadata/vector-only fast paths.
static bool checkDmdUpdateHash(const IndexSpec *spec, uint64_t docId, RSDocumentMetadata *dmd) {
  if (!dmd || __atomic_load_n(&dmd->ref_count, __ATOMIC_ACQUIRE) != 2) {
    return false;
  }
  RS_ASSERT(dmd->type == DocumentType_Hash);
  if ((dmd->flags & Document_FailedToOpen) ||
      __atomic_load_n(&dmd->expirationTimeNs, __ATOMIC_RELAXED) ||
      DocTable_GetFieldExpirations(&spec->docs, docId).len) {
    return false;
  }
  return true;
}

static bool stageHashSortValue(RSSortingVector *staged, const FieldSpec *fs,
                               RedisModuleString *value, QueryError *status) {
  double number;
  if (fs->types == INDEXFLD_T_NUMERIC) {
    if (RedisModule_StringToDouble(value, &number) != REDISMODULE_OK) return false;
    RSSortingVector_PutNum(staged, fs->sortIdx, number);
    return true;
  }
  size_t len;
  const char *str = RedisModule_StringPtrLen(value, &len);
  if (fs->types == INDEXFLD_T_GEO &&
      Document_ParseGeoHash(str, len, &number, status) != REDISMODULE_OK)
    return false;
  return Document_PutSortString(staged, fs, str, status);
}

static bool updateHashSortValues(IndexSpec *spec, RedisModuleCtx *ctx, RedisModuleString *keyName,
                                 RedisModuleString **fields, size_t count) {
  if (RS_AtomicBoolLoadRelaxed(&spec->scan_failed_OOM)) return false;
  RedisModuleKey *key = RedisModule_OpenKey(ctx, keyName, DOCUMENT_OPEN_KEY_INDEXING_FLAGS);
  uint64_t docId;
  if (!checkKeyUpdateHash(spec, key, &docId)) {
    if (key) RedisModule_CloseKey(key);
    return false;
  }

  bool updated = false;
  QueryError status = QueryError_Default();
  RSSortingVector staged = RSSortingVector_Empty();
  IndexSpec_LockWrite(spec);
  RSDocumentMetadata *dmd = (RSDocumentMetadata *)DocTable_Borrow(&spec->docs, docId);
  if (!checkDmdUpdateHash(spec, docId, dmd) || !dmd->sortVector.ptr) goto cleanup;
  staged = RSSortingVector_New(spec->numSortableFields);
  for (size_t i = 0; i < count; ++i) {
    size_t len;
    const char *path = RedisModule_StringPtrLen(fields[i], &len);
    RedisModuleString *value = NULL;
    for (size_t j = 0; j < spec->numFields; ++j) {
      const FieldSpec *fs = &spec->fields[j];
      if (!FieldSpec_PathEquals(fs, path, len)) continue;
      if (!value) RedisModule_HashGet(key, 0, fields[i], &value, NULL);
      RSValue *old = (size_t)fs->sortIdx < RSSortingVector_Length(&dmd->sortVector)
                         ? RSSortingVector_Get(&dmd->sortVector, fs->sortIdx)
                         : NULL;
      if (!value || !old ||
          !(fs->types == INDEXFLD_T_NUMERIC ? RSValue_IsNumber(old) : RSValue_IsString(old)) ||
          !stageHashSortValue(&staged, fs, value, &status)) {
        if (value) RedisModule_FreeString(ctx, value);
        goto cleanup;
      }
    }
    if (value) RedisModule_FreeString(ctx, value);
  }

  // Every changed slot has passed validation. Publish all replacements under the same lock.
  IndexSpec_IncrActiveWrites(spec);
  for (size_t i = 0; i < RSSortingVector_Length(&staged); ++i) {
    RSValue *next = RSSortingVector_Get(&staged, i);
    if (RSValue_IsNull(next)) continue;
    if (RSValue_IsString(next)) {
      size_t before, after;
      RSValue_StringPtrLen(RSSortingVector_Get(&dmd->sortVector, i), &before);
      RSValue_StringPtrLen(next, &after);
      spec->docs.sortablesSize = spec->docs.sortablesSize - before + after;
    }
    RSSortingVector_PutRSVal(&dmd->sortVector, i, RSValue_IncrRef(next));
  }
  IndexSpec_DecrActiveWrites(spec);
  updated = true;
cleanup:
  RSSortingVector_ClearAndDeAlloc(&staged);
  DMD_Return(dmd);
  IndexSpec_Unlock(spec);
  QueryError_ClearError(&status);
  RedisModule_CloseKey(key);
  return updated;
}

// Attempts a score/payload update for a Hash change classified as metadata-only.
// Returns true if handled without reindexing; false requires the caller's full update path.
static bool updateHashMetadata(IndexSpec *spec, RedisModuleCtx *ctx, RedisModuleString *keyName,
                               IndexUpdateAction action) {
  if (RS_AtomicBoolLoadRelaxed(&spec->scan_failed_OOM)) {
    return false;
  }

  RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, spec);
  RedisModuleKey *key = RedisModule_OpenKey(ctx, keyName, DOCUMENT_OPEN_KEY_INDEXING_FLAGS);
  RedisModuleString *payload = NULL;
  RSDocumentMetadata *dmd = NULL;
  bool success = false;
  uint64_t docId = 0;
  const char *keyname = NULL;
  double score = 0;
  size_t payloadSize = 0;
  const char *payloadData = NULL;

  if (!checkKeyUpdateHash(spec, key, &docId)) {
    goto cleanup;
  }

  keyname = RedisModule_StringPtrLen(keyName, NULL);
  if (action & IndexUpdate_Score) {
    score = SchemaRule_HashScore(ctx, spec->rule, key, keyname);
  }
  if (action & IndexUpdate_Payload) {
    payload = SchemaRule_HashPayload(ctx, spec->rule, key, keyname);
    payloadData = payload ? RedisModule_StringPtrLen(payload, &payloadSize) : NULL;
  }

  IndexSpec_LockWrite(sctx.spec);
  dmd = (RSDocumentMetadata *)DocTable_Borrow(&spec->docs, docId);
  // Readers may retain metadata after releasing the spec lock.
  if (!checkDmdUpdateHash(spec, docId, dmd) ||
      ((action & IndexUpdate_Payload) && !(dmd->flags & Document_HasPayloadSlot))) {
    goto cleanup;
  }

  IndexSpec_IncrActiveWrites(spec);
  success = true;
  if (action & IndexUpdate_Payload) {
    if (payloadSize) {
      success = DocTable_SetPayload(&spec->docs, dmd, payloadData, payloadSize);
    } else {
      // Full indexing treats an empty payload as absent too.
      DocTable_ClearPayload(&spec->docs, dmd);
    }
  }
  if (success && (action & IndexUpdate_Score)) {
    dmd->score = score;
  }
  IndexSpec_DecrActiveWrites(spec);

cleanup:
  DMD_Return(dmd);
  IndexSpec_Unlock(sctx.spec);
  if (payload) {
    RedisModule_FreeString(ctx, payload);
  }
  if (key) {
    RedisModule_CloseKey(key);
  }
  return success;
}

// Attempts a vector update for a Hash change classified as vector-only (every schema
// field the change set named is INDEXFLD_T_VECTOR, per getHashUpdateAction). Updates each named
// vector field via VecSimIndex_UpdateVectors under the document's existing doc-id.
// Returns true if every named vector field was updated without reindexing; false requires the
// caller's full update path. A field this already updated before a later one fails is not
// undone: the fallback's full replace deletes the old doc-id's entries (including whatever this
// touched) and rebuilds everything fresh, so a partial update followed by the fallback still
// lands on the correct final state.
static bool updateHashVectorFields(IndexSpec *spec, RedisModuleCtx *ctx, RedisModuleString *keyName,
                                   RedisModuleString **changedFields, size_t numChangedFields) {
  if (RS_AtomicBoolLoadRelaxed(&spec->scan_failed_OOM)) {
    return false;
  }

  rs_wall_clock startTime;
  rs_wall_clock_init(&startTime);

  RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, spec);
  RedisModuleKey *key = RedisModule_OpenKey(ctx, keyName, DOCUMENT_OPEN_KEY_INDEXING_FLAGS);
  RSDocumentMetadata *dmd = NULL;
  bool success = false;
  uint64_t docId = 0;
  int fieldsUpdated = 0;

  if (!checkKeyUpdateHash(spec, key, &docId)) {
    goto cleanup;
  }

  IndexSpec_LockWrite(sctx.spec);
  dmd = (RSDocumentMetadata *)DocTable_Borrow(&spec->docs, docId);
  // Readers may retain metadata after releasing the spec lock.
  if (!checkDmdUpdateHash(spec, docId, dmd)) {
    goto cleanup;
  }

  IndexSpec_IncrActiveWrites(spec);
  success = true;
  for (int i = 0; i < spec->numFields && success; ++i) {
    FieldSpec *fs = &spec->fields[i];
    if (!FIELD_IS(fs, INDEXFLD_T_VECTOR) ||
        !FieldSpec_IsInChangeSet(fs, changedFields, numChangedFields)) {
      continue;
    }
    RedisModuleString *v = NULL;
    RedisModule_HashGet(key, REDISMODULE_HASH_CFIELDS,
                        HiddenString_GetUnsafe(fs->fieldPath, NULL), &v, NULL);
    size_t vecLen = 0;
    const char *blob = v ? RedisModule_StringPtrLen(v, &vecLen) : NULL;
    VecSimIndex *vecsim = NULL;
    if (!blob || vecLen != fs->vectorOpts.expBlobSize ||
        !(vecsim = openVectorIndex(ctx, fs, CREATE_INDEX)) ||
        VecSimIndex_UpdateVectors(vecsim, docId, blob, 1) != VecSimUpdate_OK) {
      success = false;
    } else {
      ++fieldsUpdated;
    }
    if (v) {
      RedisModule_FreeString(ctx, v);
    }
  }
  if (success && fieldsUpdated) {
    // Counted the same way a normal delete-then-add would be: there is no separate
    // "updated in place" bucket, only the existing add-side counter.
    FieldsGlobalStats_UpdateFieldDocsIndexed(INDEXFLD_T_VECTOR, fieldsUpdated);
    spec->stats.totalIndexTime += rs_wall_clock_elapsed_ns(&startTime);
  }
  IndexSpec_DecrActiveWrites(spec);

cleanup:
  DMD_Return(dmd);
  IndexSpec_Unlock(sctx.spec);
  if (key) {
    RedisModule_CloseKey(key);
  }
  return success;
}

void Indexes_SpecOpsIndexingCtxFree(SpecOpIndexingCtx *specs) {
  dictRelease(specs->specs);
  array_free(specs->specsOps);
  rm_free(specs);
}

void Indexes_UpdateMatchingWithSchemaRules(RedisModuleCtx *ctx, RedisModuleString *key,
                                           DocumentType type, RedisModuleString **changedFields,
                                           size_t numChangedFields) {
  if (type == DocumentType_Unsupported) {
    // COPY could overwrite a hash/json with other types so we must try and remove old doc.
    Indexes_DeleteMatchingWithSchemaRules(ctx, key, type);
    return;
  }

  SpecOpIndexingCtx *specs = Indexes_FindMatchingSchemaRules(ctx, key, type, true, NULL);

  for (size_t i = 0; i < array_len(specs->specsOps); ++i) {
    SpecOpCtx *specOp = specs->specsOps + i;

    if (specOp->op == SpecOp_Add) {
      IndexUpdateAction action =
          getHashUpdateAction(specOp->spec, ctx, key, changedFields, numChangedFields);
      if (action == IndexUpdate_SortOnly &&
          updateHashSortValues(specOp->spec, ctx, key, changedFields, numChangedFields))
        continue;
      if (action == IndexUpdate_Skip) {
        continue;
      }
      //no indexing needed - just change metadata
      bool metadataDone = !(action & IndexUpdate_MetadataMask) ||
                          updateHashMetadata(specOp->spec, ctx, key, action);
      //no indexing needed - just change the vector/s under same doc id
      bool onlyVectorDone = !(action & IndexUpdate_VectorOnly) ||
                            updateHashVectorFields(specOp->spec, ctx, key, changedFields,
                                                   numChangedFields);
      if (metadataDone && onlyVectorDone &&
          (action & (IndexUpdate_MetadataMask | IndexUpdate_VectorOnly))) {
        continue;
      }
      //continue to indexing
      IndexSpec_UpdateDoc(specOp->spec, ctx, key, type, NULL, changedFields, numChangedFields);
    } else {
      // specOp->op is SpecOp_Del when the key matches the index prefix but
      // the filter expression fails (e.g. a field value changed so the filter
      // no longer passes, or a required field is missing). If the document was
      // previously indexed, it must be removed now.
      IndexSpec_DeleteDoc(specOp->spec, ctx, key, NULL);
    }
  }

  Indexes_SpecOpsIndexingCtxFree(specs);
}

void Indexes_UpdateMatchingDocExpiration(RedisModuleCtx *ctx, RedisModuleString *key, DocumentType type) {
  if (type == DocumentType_Unsupported || !RSGlobalConfig.monitorExpiration) {
    return;
  }

  // Find all indexes that match the key's name prefix. runFilters=false:
  // EXPIRE/PERSIST do not change field values, so a doc's schema-rule FILTER
  // outcome cannot have flipped since the last write. The DocTable lookup
  // below (IndexSpec_BorrowDocByKeyR) is the only discriminator we need — it
  // returns the existing DMD when the doc is currently indexed, and NULL
  // otherwise. Re-evaluating the filter here would re-read hash/JSON fields
  // on the main thread for a result the loop would ignore.
  SpecOpIndexingCtx *specs = Indexes_FindMatchingSchemaRules(ctx, key, type, false, NULL);

  // EXPIRE/PERSIST notifications fire for every key in the keyspace. When no
  // spec prefix matches we have nothing to update, so skip the OpenKey/TTL
  // read entirely — that overhead would otherwise be paid on every event.
  if (array_len(specs->specsOps) == 0) {
    Indexes_SpecOpsIndexingCtxFree(specs);
    return;
  }

  RedisModuleKey *kp = RedisModule_OpenKey(ctx, key, DOCUMENT_OPEN_KEY_INDEXING_FLAGS);
  RS_ASSERT(kp);
  t_expirationTimePoint ttl = GetKeyExpirationTime(kp);
  RedisModule_CloseKey(kp);

  for (size_t i = 0; i < array_len(specs->specsOps); ++i) {
    SpecOpCtx *specOp = &specs->specsOps[i];
    IndexSpec *spec = specOp->spec;
    // Skip TTL update for specs that opted out of doc-level TTL tracking,
    // matching the gate in Document_LoadSchemaFieldHash/Json. Otherwise
    // DocTable_IsDocExpired could drop rows for an index that doesn't
    // monitor TTLs.
    //
    // No spec lock needed: monitorDocumentExpiration is only written from
    // main-thread callbacks (spec init, FT.CONFIG SET, FT.DEBUG
    // MONITOR_EXPIRATION), and this keyspace-notification callback also
    // runs on the main thread, so the Redis event loop serializes them.
    // The spec write lock guards index data against background workers,
    // not main-thread config flags (same pattern as the load path).
    if (!spec->monitorDocumentExpiration) {
      continue;
    }
    RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, spec);
    // Read lock is sufficient: the only mutation is the relaxed atomic store on
    // `dmd->expirationTimeNs` inside DocTable_SetDocExpiration (paired with a
    // relaxed atomic load in DocTable_IsDocExpired). The DMD chain traversal
    // and refcount manipulation in IndexSpec_BorrowDocByKeyR / DMD_Return are
    // explicitly documented as safe under either lock mode (doc_table.c, near
    // DocTable_GetOwn). Concurrent writers cannot race here because keyspace
    // notifications all dispatch on the Redis main thread, so this callback is
    // serialized against itself and against other notification-driven writers
    // by the event loop, not by the spec lock.
    IndexSpec_LockRead(sctx.spec);
    const RSDocumentMetadata *cdmd = IndexSpec_BorrowDocByKeyR(spec, ctx, key);
    if (cdmd) {
      // Only the doc-level TTL changes here. EXPIRE/PERSIST do not affect
      // HEXPIRE state, and the per-field TTL table must be left untouched —
      // mutating it would also require the spec write lock, which we do not
      // hold on this fast path.
      DocTable_SetDocExpiration((RSDocumentMetadata *)cdmd, ttl);
      DMD_Return(cdmd);
    }
    IndexSpec_Unlock(sctx.spec);
  }

  Indexes_SpecOpsIndexingCtxFree(specs);
}

void Indexes_DeleteMatchingWithSchemaRules(RedisModuleCtx *ctx, RedisModuleString *key,
                                           DocumentType type) {
  SpecOpIndexingCtx *specs = Indexes_FindMatchingSchemaRules(ctx, key, type, false, NULL);

  for (size_t i = 0; i < array_len(specs->specsOps); ++i) {
    SpecOpCtx *specOp = specs->specsOps + i;
    IndexSpec_DeleteDoc(specOp->spec, ctx, key, NULL);
  }

  Indexes_SpecOpsIndexingCtxFree(specs);
}

// Called from the HEXPIRE fast path on the main thread without the spec lock,
// which is safe because missing.fields is only mutated by FT.CREATE /
// FT.ALTER / RDB load on the same thread.
static bool specHasIndexMissing(const IndexSpec *spec) {
  return IndexSpec_HasIndexMissing(spec);
}

// Returns true if `after` contains a field index that is not present in
// `before` — i.e. some field was given a field-level expiration. Both arrays are
// sorted ascending by field index; either may be NULL (treated as empty). Used
// to decide whether an HEXPIRE/HPERSIST must reindex the document so the inline
// per-field expiration bit on that field's postings flips from 0 to 1.
static bool fieldExpirationAdded(const struct FieldExpirationSlice before,
                                 const FieldExpirations *after) {
  const struct FieldExpirationSlice afterSlice = FieldExpirations_AsSlice(after);
  size_t bi = 0;
  for (size_t ai = 0; ai < afterSlice.len; ++ai) {
    const t_fieldIndex idx = afterSlice.ptr[ai].index;
    while (bi < before.len && before.ptr[bi].index < idx) {
      ++bi;
    }
    if (bi >= before.len || before.ptr[bi].index != idx) {
      return true;  // `idx` is in `after` but not in `before`
    }
  }
  return false;
}

// `openKey` is the caller's live handle, borrowed so we do not reopen an open key.
static void reindexDocAfterFieldExpirationAdded(RedisModuleCtx *ctx, IndexSpec *spec,
                                                RedisModuleString *key, DocumentType type,
                                                RedisModuleKey *openKey) {
  // IndexSpec_UpdateDoc manages its own locking and re-reads the hash's field
  // TTLs, so it rewrites the postings (with the bit set) and refreshes the TTL
  // table in one pass. If the schema FILTER no longer accepts the doc, delete it
  // instead — otherwise the stale entry (with a clear inline bit) keeps being
  // returned. Mirrors the INDEXMISSING path and the slow path's SpecOp_Del.
  if (SchemaRule_ShouldIndex(spec, key, type, openKey)) {
    IndexSpec_UpdateDoc(spec, ctx, key, type, openKey, NULL, 0);
  } else {
    IndexSpec_DeleteDoc(spec, ctx, key, openKey);
  }
}

void Indexes_UpdateMatchingHashFieldExpiration(RedisModuleCtx *ctx, RedisModuleString *key,
                                               DocumentType type) {

  if (type == DocumentType_Unsupported) {
    return;
  }
  RS_ASSERT(type == DocumentType_Hash);

  SpecOpIndexingCtx *specs = Indexes_FindMatchingSchemaRules(ctx, key, DocumentType_Hash, false, NULL);

  // HEXPIRE/HPERSIST notifications fire for every hash in the keyspace. When
  // no spec prefix matches we have nothing to update, so skip the OpenKey /
  // HashFieldMinExpire read entirely — that overhead would otherwise be paid
  // on every event on non-indexed hashes.
  if (array_len(specs->specsOps) == 0) {
    Indexes_SpecOpsIndexingCtxFree(specs);
    return;
  }

  // Write access, not just the usual indexing flags: the INDEXMISSING and
  // first-field-TTL branches below hand this handle to IndexSpec_UpdateDoc, which
  // publishes DocIdMeta through it. A document with no entry yet takes a first
  // metadata attach via RM_SetKeyMeta, which requires REDISMODULE_WRITE and would
  // otherwise fail the publish assert in newDocumentId and abort the server.
  RedisModuleKey *k =
      RedisModule_OpenKey(ctx, key, DOCUMENT_OPEN_KEY_INDEXING_FLAGS | REDISMODULE_WRITE);
  RS_ASSERT(k);

  // Hash-level gate: if no field on this hash has a TTL, every per-spec
  // FieldExpiration array is empty, so we can skip the per-field HashGet
  // pass entirely. The Redis hash is owned by the main thread, so this read
  // is safe without the spec lock.
  const bool hashHasAnyFieldExpire =
      (RedisModule_HashFieldMinExpire(k) != REDISMODULE_NO_EXPIRE);

  for (size_t i = 0; i < array_len(specs->specsOps); ++i) {
    SpecOpCtx *specOp = &specs->specsOps[i];
    IndexSpec *spec = specOp->spec;
    // Specs that opted out of HFE tracking have no TTL table state to refresh
    // and HEXPIRE cannot otherwise affect their indexed view of the doc.
    //
    // No spec lock needed for the read: monitorFieldExpiration is only
    // written from main-thread callbacks, and this keyspace-notification
    // callback also runs on the main thread, so the Redis event loop
    // serializes them. The spec write lock guards index data against
    // background workers, not main-thread config flags.
    if (!spec->monitorFieldExpiration) {
      continue;
    }

    // INDEXMISSING relies on reindexing: the missing-docs iterator walks
    // an inverted index that requires monotonically increasing docIds, so
    // we cannot patch it from the fast path. Fall back to full reindex.
    //
    // Indexes_FindMatchingSchemaRules was called with runFilters=false, so
    // the schema FILTER was not evaluated. Re-evaluate it here via
    // SchemaRule_ShouldIndex so an HEXPIRE on a hash whose PREFIX matches
    // but whose FILTER rejects it does not incorrectly add the doc to the
    // index. Matches the SpecOp_Add / SpecOp_Del split the slow path
    // produces in Indexes_UpdateMatchingWithSchemaRules.
    if (specHasIndexMissing(spec)) {
      if (SchemaRule_ShouldIndex(spec, key, type, k)) {
        IndexSpec_UpdateDoc(spec, ctx, key, type, k, NULL, 0);
      } else {
        IndexSpec_DeleteDoc(spec, ctx, key, k);
      }
      continue;
    }

    // Build the FieldExpiration array lock-free. Two reads happen outside
    // the spec write lock here:
    //   1. spec->fields / spec->numFields — only mutated by FT.CREATE,
    //      FT.ALTER, and RDB load, all of which run on the main thread.
    //      This keyspace-notification callback also runs on the main
    //      thread, so the Redis event loop serializes them; the schema
    //      cannot change between iterations here. (Same invariant as
    //      specHasIndexMissing above.)
    //   2. The Redis hash — owned by the main thread and not guarded by
    //      the spec lock at all; the spec rwlock protects index state,
    //      not the Redis keyspace.
    FieldExpirations sorted = FieldExpirations_Empty();
    if (hashHasAnyFieldExpire) {
      for (size_t ii = 0; ii < spec->numFields; ++ii) {
        Document_LoadHashFieldExpiration(k, &spec->fields[ii], ii, &sorted);
      }
    }

    RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, spec);
    IndexSpec_LockWrite(sctx.spec);

    const RSDocumentMetadata *cdmd = IndexSpec_BorrowDocByKeyR(spec, ctx, key);
    if (cdmd) {
      // Each inverted-index posting carries a per-field "this field has a TTL"
      // bit, baked at index time, that expiration-aware iterators use to skip
      // the TTL-table lookup when it is clear. A field that gains its *first*
      // field-level expiration (presence 0->1 for that field) therefore needs a
      // reindex: that field's postings still hold bit=0, so iterators would skip
      // the check and wrongly return the now-expiring field. The reverse 1->0
      // transition and value-only 1->1 changes stay correct under the cheap
      // metadata-only refresh below — a stale set bit only costs a harmless extra
      // TTL lookup that resolves to "not expired" — so only a field gaining its
      // first expiration falls back to a full reindex.
      const struct FieldExpirationSlice before =
          DocTable_GetFieldExpirations(&spec->docs, cdmd->id);

      if (fieldExpirationAdded(before, &sorted)) {
        DMD_Return(cdmd);
        IndexSpec_Unlock(sctx.spec);
        FieldExpirations_Free(&sorted);
        reindexDocAfterFieldExpirationAdded(ctx, spec, key, type, k);
        continue;
      }

      // Hands ownership of `sorted` to the doc table (or frees it if empty).
      DocTable_UpdateFieldExpiration(&spec->docs, (RSDocumentMetadata *)cdmd,
                                     DocTable_TakeFieldExpirations(&sorted));
      DMD_Return(cdmd);
    }

    IndexSpec_Unlock(sctx.spec);

    // Doc not in this index (filter failed or never indexed): free the list
    // we built speculatively. FieldExpirations_Free handles the empty sentinel.
    FieldExpirations_Free(&sorted);
  }

  RedisModule_CloseKey(k);
  Indexes_SpecOpsIndexingCtxFree(specs);
}

void Indexes_ReplaceMatchingWithSchemaRules(RedisModuleCtx *ctx, RedisModuleString *from_key,
                                            RedisModuleString *to_key) {
  // Redis keeps DocIdMeta on RENAME because the key-meta rename callback is NULL.
  // Before live rename handling reads to_key, prune entries for specs already
  // dropped with KEEPDOCS so they cannot escape DocTable-based background cleanup
  // by moving away from their old key name.
  DocIdMeta_PruneDeletedSpecs(ctx, to_key);

  DocumentType type = getDocTypeFromString(to_key);
  if (type == DocumentType_Unsupported) {
    return;
  }

  SpecOpIndexingCtx *from_specs = Indexes_FindMatchingSchemaRules(ctx, from_key, type, true, to_key);
  SpecOpIndexingCtx *to_specs = Indexes_FindMatchingSchemaRules(ctx, to_key, type, true, NULL);

  size_t to_len;
  const char *to_str = RedisModule_StringPtrLen(to_key, &to_len);

  // Handle specs that match the old key (whether they match the new key or not)
  for (size_t i = 0; i < array_len(from_specs->specsOps); ++i) {
    SpecOpCtx *specOp = from_specs->specsOps + i;
    IndexSpec *spec = specOp->spec;
    if (specOp->op == SpecOp_Del) {
      // the document is not in the index from the first place
      continue;
    }
    dictEntry *entry = dictFind(to_specs->specs, spec->specName);
    if (entry) {
      // The document should be indexed by the new key as well, so we need to update the key name in the index.
      RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, spec);
      IndexSpec_LockWrite(sctx.spec);

      // After RENAME the docId metadata rides to to_key (Redis keeps key-meta
      // on rename when no rename callback is registered), so look it up there
      // and just update the stored key name.
      uint64_t docId;
      if (DocIdMeta_Get(ctx, to_key, spec->specId, &docId) == REDISMODULE_OK) {
        if (SearchDisk_IsEnabled()) {
          SearchDisk_ReplaceKey(spec->diskSpec, docId, to_str, to_len);
        } else {
          DocTable_SetKeyById(&spec->docs, (t_docId)docId, to_str, to_len);
        }
      }

      IndexSpec_Unlock(sctx.spec);
      size_t index = entry->v.u64;
      dictDelete(to_specs->specs, spec->specName);
      array_del_fast(to_specs->specsOps, index);
    } else {
      // Not indexed by the new key: delete it. After RENAME the metadata lives
      // on to_key, so look up the docId there, delete by id, and drop the mapping.
      uint64_t docId;
      uint32_t docLen;
      if (DocIdMeta_GetEntry(ctx, to_key, spec->specId, &docId, &docLen) == REDISMODULE_OK) {
        IndexSpec_DeleteDocById(spec, to_key, (t_docId)docId, docLen);
        DocIdMeta_Delete(ctx, to_key, spec->specId);
      }
    }
  }

  // Handle specs that didn't match the old key but match the new key
  for (size_t i = 0; i < array_len(to_specs->specsOps); ++i) {
    SpecOpCtx *specOp = to_specs->specsOps + i;
    if (specOp->op == SpecOp_Del) {
      // not need to index
      // also no need to delete because we know that the document is
      // not in the index because if it was there we would handle it
      // on the spec from section.
      continue;
    }
    IndexSpec_UpdateDoc(specOp->spec, ctx, to_key, type, NULL, NULL, 0);
  }
  Indexes_SpecOpsIndexingCtxFree(from_specs);
  Indexes_SpecOpsIndexingCtxFree(to_specs);
}

void Indexes_ForEachSpec(IndexesSpecVisitor visit, void *ud) {
  dictIterator *iter = dictGetIterator(specDict_g);
  dictEntry *entry = NULL;
  while ((entry = dictNext(iter))) {
    StrongRef ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(ref);
    CurrentThread_SetIndexSpec(ref);
    visit(sp, ud);
    CurrentThread_ClearIndexSpec();
  }
  dictReleaseIterator(iter);
}

typedef struct {
  RedisModule_Reply *reply;
  bool obfuscate;
} SpecNameReplyCtx;

static void replySpecName(IndexSpec *sp, void *ud) {
  SpecNameReplyCtx *nameCtx = ud;
  RedisModule_Reply *reply = nameCtx->reply;
  const char *specName = IndexSpec_FormatName(sp, nameCtx->obfuscate);
  REPLY_SIMPLE_SAFE(specName);
}

void Indexes_List(RedisModule_Reply* reply, bool obfuscate) {
  RedisModule_Reply_Set(reply);
  SpecNameReplyCtx nameCtx = {.reply = reply, .obfuscate = obfuscate};
  Indexes_ForEachSpec(replySpecName, &nameCtx);
  RedisModule_Reply_SetEnd(reply);
  RedisModule_EndReply(reply);
}

static void replySpecNameAndFingerprint(IndexSpec *sp, RedisModule_Reply *reply) {
  RedisModule_Reply_Array(reply);
  size_t nameLen;
  const char *specName = HiddenString_GetUnsafe(sp->specName, &nameLen);
  RedisModule_Reply_StringBuffer(reply, specName, nameLen);
  RedisModule_Reply_LongLong(reply, (long long)IndexSpec_SchemaFingerprint(sp));
  RedisModule_Reply_ArrayEnd(reply);
}

static void replySpecNameAndFingerprintVisitor(IndexSpec *sp, void *ud) {
  replySpecNameAndFingerprint(sp, ud);
}

// Wire format of the internal _FT._LIST WITHCLUSTERSTATE payload; the FT._LIST
// reducer in index_list_command.c decodes it, so the two must change together.
//   [node_id, fingerprint recipe, index encoding version,
//    [[index name, fingerprint or nil], ...]]
// node_id is empty when the shard's identity is unknown. The reducer accepts
// nil fingerprints as unavailable; this producer always emits an integer.
void Indexes_ReplyWithClusterStatePayload(RedisModule_Reply *reply, const char *node_id) {
  RedisModule_Reply_Array(reply);

  RedisModule_Reply_SimpleString(reply, node_id ? node_id : "");

  RedisModule_Reply_LongLong(reply, SCHEMA_FINGERPRINT_VERSION);
  RedisModule_Reply_LongLong(reply, INDEX_CURRENT_VERSION);

  RedisModule_Reply_Array(reply);
  Indexes_ForEachSpec(replySpecNameAndFingerprintVisitor, reply);
  RedisModule_Reply_ArrayEnd(reply);

  RedisModule_Reply_ArrayEnd(reply);
  RedisModule_EndReply(reply);
}

void Indexes_StartRDBLoadingEvent(RedisModuleCtx* ctx) {
  Indexes_Free(ctx, specDict_g, false);
  if (!SearchDisk_IsEnabled()) {
    if (legacySpecDict) {
      dictEmpty(legacySpecDict, NULL);
    } else {
      legacySpecDict = dictCreate(&dictTypeHeapHiddenStrings, NULL);
    }
  }
  g_isLoading = true;
}

void Indexes_EndRDBLoadingEvent(RedisModuleCtx *ctx) {
  int hasLegacyIndexes = dictSize(legacySpecDict);
  Indexes_UpgradeLegacyIndexes();

  // we do not need the legacy dict specs anymore
  dictRelease(legacySpecDict);
  legacySpecDict = NULL;

  LegacySchemaRulesArgs_Free(ctx);

  if (hasLegacyIndexes) {
    Indexes_ScanAndReindex();
  }
}

void Indexes_EndLoading() {
  g_isLoading = false;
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
    if (spec->diskSpec) {
      SearchDisk_CloseIndexOnMainThread(ctx, spec);
    }
    // pendingDiskRdbState and diskSpec are freed by IndexSpec_FreeUnlinkedData
    // once the last StrongRef is dropped below.
    Indexes_RemoveSpecFromGlobals(specs[i], false);
  }
  array_free(specs);
}

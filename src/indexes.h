/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef __INDEXES_H__
#define __INDEXES_H__

// indexes.h -- the global index registry and keyspace dispatch API.
//
// Owns the global index registry: specDict_g, defined in indexes.c and declared
// here, and the spec-id registry. The shared SpecOp* / TimerOp types live in
// spec.h, which this header includes.

#include "spec.h"

#ifdef __cplusplus
extern "C" {
#endif

// The global index registry by name (defined in indexes.c). The spec-id registry
// (spec_id_registry_ffi.h) maps each specId to the same RefManager*.
extern dict *specDict_g;

// Definition registration works without local index storage. The registry
// retains the definition and copies the alias keys. These operations require the GIL.
bool Indexes_RegisterDefinition(IndexSpecCache *definition,
                               const HiddenString *const *aliases, size_t numAliases);
// Use Indexes_RemoveSpecFromGlobals for a definition attached to a local spec.
void Indexes_RemoveDefinition(const HiddenString *name);
IndexSpecCache *Indexes_GetDefinition(const HiddenString *name);
// Retrieve the definition and optionally borrow its entry while holding the GIL.
IndexSpecCache *Indexes_GetDefinitionWithEntry(const HiddenString *name, IndexDefEntry **entry);
// Invalidate all entries under the GIL after local specs have been unlinked.
void Indexes_ClearDefinitions(void);

//---------------------------------------------------------------------------------------------

// Create a new index from FT.CREATE arguments, register it in the global
// registry, and (unless SKIPINITIALSCAN was given) schedule its initial
// background scan. This is the registry-level entry point that composes the
// IndexSpec core (IndexSpec_CreateNew) with the scanner (IndexSpec_ScanAndReindex);
// callers should use it rather than IndexSpec_CreateNew directly so the initial
// scan is not silently skipped.
// Returns the new spec, or NULL on error (with `status` set).
IndexSpec *Indexes_CreateNewSpec(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                             QueryError *status);

/**
 * Add the spec to the global registry (specDict_g and the spec-id registry), or to neither:
 * returns false, leaving both unchanged, if its name or spec id is already registered. On
 * success the registry owns the reference passed in, until Indexes_RemoveSpecFromGlobals.
 */
bool Indexes_RegisterSpec(StrongRef spec_ref);

/**
 * Add an already-built spec to the global registry directly. For testing only.
 */
void Spec_AddToDict(RefManager *w_spec);

/**
 * @brief Remove the spec from the global registry (specDict_g and the spec-id registry) and
 * tear down its remaining global state. Delegates the non-registry teardown to
 * IndexSpec_Unlink. This function consumes the strong reference it gets.
 *
 * @param ref a strong reference to the spec
 * @param removeActive - should we call CurrentThread_ClearIndexSpec on the released spec
 */
void Indexes_RemoveSpecFromGlobals(StrongRef spec_ref, bool removeActive);

/**
 * Find and load an index from the global registry, by name
 * (Indexes_LoadIndexSpecUnsafe) or by IndexLoadOptions (Indexes_LoadIndexSpecUnsafeEx).
 * Performs the specDict_g lookup (with alias fallback unless INDEXSPEC_LOAD_NOALIAS)
 * then runs the per-spec post-load bookkeeping (IndexSpec_OnAcquire). The call
 * does not increase the spec's strong reference counter.
 * @return a borrowed strong reference to the spec, or NULL if it does not exist.
 */
StrongRef Indexes_LoadIndexSpecUnsafe(const char *name);
StrongRef Indexes_LoadIndexSpecUnsafeEx(IndexLoadOptions *options);

// Register the IndexSpecType module type (wires the registry-wide RDB aux
// callbacks together with the per-spec callbacks defined in spec.c).
int Indexes_RegisterType(RedisModuleCtx *ctx);

// Subscribe to FLUSHDB for shared dictionaries and any initialized index storage.
void Indexes_SubscribeToFlush(RedisModuleCtx *ctx);
void Indexes_Init(RedisModuleCtx *ctx);
/*
 * Free all indexes.
 * @param deleteDiskData - delete the disk data
*/
void Indexes_Free(RedisModuleCtx *ctx, dict *d, bool deleteDiskData);
size_t Indexes_Count();
void Indexes_Propagate(RedisModuleCtx *ctx);

void Indexes_SetTempSpecsTimers(TimerOp op);

/**
 * Re-index `key` on every spec whose schema rules match it.
 *
 * `changedFields` / `numChangedFields` name the fields the originating command
 * modified, letting an existing RAM Hash document skip reindexing or update only
 * its score/payload when those are the only relevant fields changed. They come
 * from a hash subkey notification; pass `NULL` / `0` when the change set is
 * unknown — for JSON writes, the background scan, and any event that carries no
 * subkeys — which reindexes unconditionally.
 */
void Indexes_UpdateMatchingWithSchemaRules(RedisModuleCtx *ctx, RedisModuleString *key, DocumentType type,
                                           RedisModuleString **changedFields, size_t numChangedFields);
// Refresh the per-field TTL entries on every spec that indexes `key`: reads
// the hash's current per-field expiration timestamps and writes them onto
// the matching specs' TTL tables, without re-tokenizing the document or
// rebuilding inverted indexes. In-memory flow only; callers must use
// Indexes_UpdateMatchingWithSchemaRules for disk-backed indexes.
void Indexes_UpdateMatchingHashFieldExpiration(RedisModuleCtx *ctx, RedisModuleString *key,
                                               DocumentType type);
// Fast path for keyspace events that only change the document-level TTL
// (EXPIRE/PERSIST): re-reads the key's absolute expiration and writes it
// directly onto the matching DMDs, without re-running schema-rule filters or
// re-indexing the document. In-memory flow only; callers must fall back to
// Indexes_UpdateMatchingWithSchemaRules for disk-backed indexes.
void Indexes_UpdateMatchingDocExpiration(RedisModuleCtx *ctx, RedisModuleString *key, DocumentType type);
void Indexes_DeleteMatchingWithSchemaRules(RedisModuleCtx *ctx, RedisModuleString *key,
                                           DocumentType type);
void Indexes_ReplaceMatchingWithSchemaRules(RedisModuleCtx *ctx, RedisModuleString *from_key,
                                            RedisModuleString *to_key);
// Callback for Indexes_ForEachSpec: one spec, plus the caller's opaque user data.
typedef void (*IndexesSpecVisitor)(IndexSpec *sp, void *ud);

// Visit every spec in the global registry, in registry order. Sets and clears
// the crash-report thread-local (CurrentThread_SetIndexSpec) around each call,
// so callbacks must not.
void Indexes_ForEachSpec(IndexesSpecVisitor visit, void *ud);

void Indexes_List(RedisModule_Reply* reply, bool obfuscate);

// Replies with this shard's internal _FT._LIST WITHCLUSTERSTATE payload. node_id may be NULL when
// unknown. Fingerprints are compared only within matching recipe/version groups.
void Indexes_ReplyWithClusterStatePayload(RedisModule_Reply *reply, const char *node_id);

// Collect the specs whose schema rules match `key` (of document `type`) into a
// freshly allocated SpecOpIndexingCtx. `runFilters` controls whether FILTER
// expressions are evaluated; `keyToReadData` overrides the key the document
// data is read from (defaults to `key`).
SpecOpIndexingCtx *Indexes_FindMatchingSchemaRules(RedisModuleCtx *ctx, RedisModuleString *key,
                                                   DocumentType type, bool runFilters,
                                                   RedisModuleString *keyToReadData);
void Indexes_SpecOpsIndexingCtxFree(SpecOpIndexingCtx *specs);

//---------------------------------------------------------------------------------------------

int Indexes_RdbLoad(RedisModuleIO *rdb, int encver, int when);

// ft_reqcap AUX block: a bitmask of capabilities a snapshot needs. Set a bit
// only if a build without it cannot load the data: builds that predate the
// type refuse any snapshot that carries the block. Never unregister the type.
#define REQCAPS_ENCVER 1
#define REQCAP_DISK_MULTI_VECTOR (1ULL << 0)
#define REQCAPS_KNOWN REQCAP_DISK_MULTI_VECTOR

void Indexes_ReqCapsAuxSave2(RedisModuleIO *rdb, int when);
int Indexes_ReqCapsAuxLoad(RedisModuleIO *rdb, int encver, int when);

// Finalize a spec just loaded from RDB by publishing it into the global registry
// (specDict_g and the spec-id registry) and starting its GC, or discarding it if a spec with
// the same name already exists. Consumes the spec's reference on the duplicate
// path. Accepts NULL (returns REDISMODULE_ERR). Callers obtain the spec from the
// IndexSpec core (e.g. IndexSpec_RdbLoad / IndexSpec_Deserialize) and pass it here.
int Indexes_StoreSpecAfterRdbLoad(IndexSpec *sp);

// This function is called in case the server starts RDB loading.
void Indexes_StartRDBLoadingEvent(RedisModuleCtx *ctx);

// This function is called in case the server ends RDB loading.
void Indexes_EndRDBLoadingEvent(RedisModuleCtx *ctx);

// This function is to be called when loading finishes (failed or not)
void Indexes_EndLoading();

#ifdef __cplusplus
}
#endif

#endif  // __INDEXES_H__

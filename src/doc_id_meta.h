/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include <stdbool.h>
#include <stdint.h>
#include "redismodule.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * The disk row supplies the length for legacy metadata and restored pending deletions.
 * Such entries require a full update on rename because their contents may be stale.
 */
#define DOCID_META_DOCLEN_UNKNOWN UINT32_MAX

/*
 * Initialize the DocIdMeta module by registering its key metadata class.
 * @param ctx The Redis module context
 * @return true if DocIdMeta is usable, false if the Redis key metadata API is
 * missing (Redis older than 8.6.0) or the class could not be created
 */
bool DocIdMeta_Init(RedisModuleCtx *ctx);

/*
 * Set the docId and document length for the given key and index spec.
 * @param ctx The Redis module context
 * @param keyName The key name to set the docId for
 * @param specId The unique incarnation ID of the index spec
 * @param docId The docId to set
 * @param docLen The document's length (sum of its term frequencies), the value the doc-table row
 * holds for `docId`
 * @return REDISMODULE_OK if the entry was set, REDISMODULE_ERR otherwise
 */
int DocIdMeta_Set(RedisModuleCtx *ctx, RedisModuleString *keyName, uint64_t specId, uint64_t docId,
                  uint32_t docLen);

/*
 * Get the docId for the given key and index spec.
 * @param ctx The Redis module context
 * @param keyName The key name to get the docId for
 * @param specId The unique incarnation ID of the index spec
 * @param docId Output parameter for the docId
 * @return REDISMODULE_OK if the docId was found, REDISMODULE_ERR otherwise
 */
int DocIdMeta_Get(RedisModuleCtx *ctx, RedisModuleString *keyName, uint64_t specId,
                  uint64_t *docId);

/*
 * Get the docId and document length for the given key and index spec.
 * @param docLen Output parameter for the document length, DOCID_META_DOCLEN_UNKNOWN if uncached
 * @return REDISMODULE_OK if the entry was found, REDISMODULE_ERR otherwise
 */
int DocIdMeta_GetEntry(RedisModuleCtx *ctx, RedisModuleString *keyName, uint64_t specId,
                       uint64_t *docId, uint32_t *docLen);

// Preserve the old row for retry or replacement, but prevent a key-only rename.
void DocIdMeta_MarkForReindex(RedisModuleCtx *ctx, RedisModuleString *keyName,
                              RedisModuleKey *openKey, uint64_t specId);

/*
 * Delete the docId entry for the given key and index spec.
 * Unlike soft-delete, this removes the spec entry from the metadata map.
 * @param ctx The Redis module context
 * @param keyName The key name to delete the docId for
 * @param specId The unique incarnation ID of the index spec
 * @return REDISMODULE_OK if the entry was found and deleted, REDISMODULE_ERR otherwise
 */
int DocIdMeta_Delete(RedisModuleCtx *ctx, RedisModuleString *keyName, uint64_t specId);

struct IndexSpec;
typedef bool (*DocIdMetaPredicate)(struct IndexSpec *spec, uint64_t docId, uint32_t docLen,
                                   bool *needsReindex, void *data);

// Prune stale entries and retain only live memberships accepted by keep (NULL keeps all live
// entries). The predicate may set *needsReindex to request replacement on the next match.
// It must not edit the metadata dictionary or unregister specs during iteration.
int DocIdMeta_Retain(RedisModuleCtx *ctx, RedisModuleString *keyName, DocIdMetaPredicate keep,
                     void *data);

/*
 * Drop every DocIdMeta entry on the key, whatever its spec.
 * @return REDISMODULE_OK if the key had no metadata or it was dropped,
 * REDISMODULE_ERR on failure to open/update the key metadata.
 */
int DocIdMeta_Clear(RedisModuleCtx *ctx, RedisModuleString *keyName);

/*
 * Open-key variants of Set/Get/GetEntry/Delete.
 *
 * These operate on a RedisModuleKey that the caller has already opened, instead
 * of opening (and closing) the key by name internally. Use them on hot paths
 * where the key is already open and pinned - e.g. the async scan key callback,
 * where the engine hands us an open key for the duration of the call - to avoid
 * a redundant reopen of the same key.
 *
 * The caller retains ownership of `key` and is responsible for opening it with
 * appropriate flags (read for Get, read+write for Set/Delete) and closing it.
 * The name-based variants above are thin wrappers that open the key and delegate
 * to these.
 */
int DocIdMeta_SetWithOpenKey(RedisModuleKey *key, uint64_t specId, uint64_t docId,
                             uint32_t docLen);
int DocIdMeta_GetWithOpenKey(RedisModuleKey *key, uint64_t specId, uint64_t *docId);
int DocIdMeta_GetEntryWithOpenKey(RedisModuleKey *key, uint64_t specId, uint64_t *docId,
                                  uint32_t *docLen);
int DocIdMeta_DeleteWithOpenKey(RedisModuleKey *key, uint64_t specId);

// Set the persistence-in-progress flag. When true, RDB save/load callbacks
// become no-ops. Called from notifications.c during persistence events.
void DocIdMeta_SetForgetDocIdMetadata(bool inProgress);

#ifdef __cplusplus
}
#endif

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
 * Document length recorded for a key whose metadata predates length tracking (loaded from a
 * version-1 payload). Whoever needs the length then reads it from the doc-table row instead.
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
 * @param docLen Output parameter for the document length, DOCID_META_DOCLEN_UNKNOWN when the
 * entry was loaded from a version-1 payload
 * @return REDISMODULE_OK if the entry was found, REDISMODULE_ERR otherwise
 */
int DocIdMeta_GetEntry(RedisModuleCtx *ctx, RedisModuleString *keyName, uint64_t specId,
                       uint64_t *docId, uint32_t *docLen);

/*
 * Delete the docId entry for the given key and index spec.
 * Unlike soft-delete, this removes the spec entry from the metadata map.
 * @param ctx The Redis module context
 * @param keyName The key name to delete the docId for
 * @param specId The unique incarnation ID of the index spec
 * @return REDISMODULE_OK if the entry was found and deleted, REDISMODULE_ERR otherwise
 */
int DocIdMeta_Delete(RedisModuleCtx *ctx, RedisModuleString *keyName, uint64_t specId);

/*
 * Prune stale DocIdMeta entries for specs that are no longer registered.
 * Used after Redis moves key metadata during RENAME, before RediSearch handles
 * live rename updates from the keyspace notification path.
 * @return REDISMODULE_OK if the key metadata was inspected, REDISMODULE_ERR on
 * failure to open/update the key metadata.
 */
int DocIdMeta_PruneDeletedSpecs(RedisModuleCtx *ctx, RedisModuleString *keyName);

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
// Open-key variant of DocIdMeta_Clear.
int DocIdMeta_ClearWithOpenKey(RedisModuleKey *key);

/*
 * Import tags (disk_asm_import_window.h).
 *
 * The metadata of a key carries the tag of the rebuilding slot it was written in, 0 elsewhere.
 * In a rebuilding slot, metadata with another tag came from the import's source: Get, GetEntry
 * and Delete find no entry in it, Set replaces it, and the unlink deletes no document by it.
 */

// Whether the key carries metadata written under `tag`.
bool DocIdMeta_HasTagWithOpenKey(RedisModuleKey *key, uint64_t tag);

// Set the persistence-in-progress flag. When true, RDB save/load callbacks
// become no-ops. Called from notifications.c during persistence events.
void DocIdMeta_SetForgetDocIdMetadata(bool inProgress);

#ifdef __cplusplus
}
#endif

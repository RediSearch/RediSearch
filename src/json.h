/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#pragma once

#include "rejson_api.h"
#include "redismodule.h"
#include "field_spec.h"

#ifdef __cplusplus
extern "C" {
#endif

extern RedisJSONAPI *japi;
extern int japi_ver;
#define RedisJSONAPI_MIN_API_VER 7

#define JSON_ROOT "$"

struct DocumentField;

typedef enum {
  ITERABLE_ITER = 0,
  ITERABLE_ARRAY = 1
} JSONIterableType;

// An adapter for iterator operations, such as `next`, over an underlying container/collection or iterator
typedef struct {
  JSONIterableType type;
  union {
    JSONResultsIterator iter;
    struct {
      RedisJSON arr;
      size_t index;
      RedisJSONPtr value_ptr;
    } array;
  };
} JSONIterable;

RedisJSON JSONIterable_Next(JSONIterable *iterable);
void JSONIterable_Clean(JSONIterable *iterable); // Like free, but does not free the `iterable` pointer itself

int GetJSONAPIs(RedisModuleCtx *ctx, int subscribeToModuleChange);

/* Get the RedisJSON root from an already-open RedisModuleKey handle. On V8+ this
 * is `getJsonFromHandle`. On V7 the handle's module value is not always the JSON
 * root (on an Active-Active database it is the CRDT module's value), so RedisJSON
 * reopens the key by `keyName` instead.
 *
 * `ctx` and `keyName` are the caller's context and the key's name. Pass NULL for
 * both when `key` is the pinned handle of an async scan callback, which is not
 * addressable by name; on V7 the module value is then returned as the root.
 *
 * The V8-only vtable slot is only read when the acquired RedisJSON API is V8 or
 * later, so this is safe to call against a genuine V7 provider.
 *
 * Returns NULL if RedisJSON is not loaded, the key is NULL, or it does not
 * hold JSON. The caller owns the key handle and must keep it open while using
 * the returned root. */
RedisJSON JSON_GetJsonFromHandleCompat(RedisModuleCtx *ctx, RedisModuleKey *key,
                                       RedisModuleString *keyName);

int jsonIterToValue(RedisModuleCtx *ctx, JSONResultsIterator iter, unsigned int apiVersion, RSValue **rsv);

/* Creates a Redis Module String from JSONType string, int, double, bool */
int JSON_LoadDocumentField(JSONResultsIterator jsonIter, size_t len, FieldSpec *fs,
                           struct DocumentField *df, RedisModuleCtx *ctx, bool rejectMultiValue,
                           QueryError *status);

/* Stores text values from a JSON iterable into a document field */
int JSON_StoreTextInDocField(size_t len, JSONIterable *iterable, struct DocumentField *df, QueryError *status);

/* Stores multi-vector values from a JSON iterable into a document field */
int JSON_StoreMultiVectorInDocField(FieldSpec *fs, JSONIterable *itr, size_t len, struct DocumentField *df, QueryError *status);

/* Checks if JSONType fits the FieldType */
int FieldSpec_CheckJsonType(FieldType fieldType, JSONType type, QueryError *status);

JSONPath pathParse(const HiddenString* path, RedisModuleString **err_msg);

void JSONParse_error(QueryError *status, RedisModuleString *err_msg, const HiddenString *path, const HiddenString *fieldName, const HiddenString *indexName);

#ifdef __cplusplus
}
#endif

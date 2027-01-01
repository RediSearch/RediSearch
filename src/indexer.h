/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef INDEXER_H
#define INDEXER_H

#include "document.h"
#include "concurrent_ctx.h"
#include "util/arr.h"
#include "geometry_index.h"

extern bool g_isLoading;

// Preprocessors can store field data to this location
typedef struct FieldIndexerData {
  int isMulti;
  int isNull;
  struct {
    // This is a struct and not a union since when FieldSpec options is `FieldSpec_Dynamic`:
    // it can store data as several types, e.g., as numeric and as tag)

    // Single value
    double numeric;  // i.e. the numeric value of the field
    arrayof(char*) tags;
    struct {
      const void *vector;
      size_t vecLen;
      size_t numVec;
    };

    // Multi value
    arrayof(double) arrNumeric;

    struct {
      const char *str;
      size_t strlen;
      GEOMETRY_FORMAT format;
    };
    // struct {
    //   arrayof(GEOMETRY) arrGeometry;
    // };

    // A sparse vector field's value, checked and normalized; owned
    struct PreparedSparseVector *sparseVec;

    // A NESTED field's elements, taken from the document field; owned
    struct NestedRows *nestedRows;
    // A disk NESTED field's writes, staged into the batch and applied once it commits; owned
    struct NestedStagedDocument *nestedStaged;
  };

} FieldIndexerData;


/**
 * Index the document. On success, finishes the context and returns
 * REDISMODULE_OK. On failure, returns REDISMODULE_ERR with the context
 * unfinished: the caller must de-index the key and finish the context.
 */
int IndexDocument(RSAddDocumentCtx *aCtx);

/**
 * Function to preprocess field data. This should do as much stateless processing
 * as possible on the field - this means things like input validation and normalization.
 *
 * The `fdata` field is used to contain the result of the processing, which is then
 * actually written to the index at a later point in time.
 *
 * This function is called with the GIL released.
 */
typedef int (*PreprocessorFunc)(RSAddDocumentCtx *aCtx, RedisSearchCtx *sctx, DocumentField *field,
                                const FieldSpec *fs, FieldIndexerData *fdata, QueryError *status);

/**
 * Function to write the entry for the field into the actual index. This is called
 * with the GIL locked, and it should therefore only write data, and nothing more.
 */
typedef int (*IndexerFunc)(RSAddDocumentCtx *aCtx, RedisSearchCtx *ctx, const DocumentField *field,
                           const FieldSpec *fs, FieldIndexerData *fdata, QueryError *status);

int IndexerBulkAdd(RSAddDocumentCtx *cur, RedisSearchCtx *sctx,
                   const DocumentField *field, const FieldSpec *fs, FieldIndexerData *fdata,
                   QueryError *status);

/* Per-field-type apply dispatcher: run the RAM bookkeeping for a single
 * (doc, field) pair. Called inline from `bulkIndexFields` in memory mode, and
 * from `bulkApplyFields` in disk-mode Phase 3 after a successful batch commit.
 * Infallible. The spec is reachable via `aCtx->spec`. */
void IndexerBulkApply(RSAddDocumentCtx *aCtx, const DocumentField *field,
                      const FieldSpec *fs, FieldIndexerData *fdata);

/**
 * Yield to Redis after a certain number of operations during indexing while loading.
 * This helps keep Redis responsive during long indexing operations.
 * @param ctx The Redis context
 * @param numOps Tue number of operations to count in the counter before considering RSGlobalConfig.indexerYieldEveryOpsWhileLoading. These are related to the number of fields in the document
 * @param flags The flags to pass to RedisModule_Yield
 */
void IndexerYieldWhileLoading(RedisModuleCtx *ctx, unsigned int numOps, int flags);

#endif

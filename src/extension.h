/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef __REDISEARCH_EXTN_H__
#define __REDISEARCH_EXTN_H__

#include "redisearch.h"

#ifdef __cplusplus
extern "C" {
#endif
/* Initialize the extensions mechanism, create registries, etc */
void Extensions_Init();
/* clear the extensions list */
void Extensions_Free();

/* Check if the extensions have been initialized. Only used for assertions, initialization happens in main thread so no thread
synchronization is needed */
bool Extensions_InitDone();

/* Context for saving a scoring function and its private data and free */
typedef struct {
  RSScoringFunction sf;
  RSFreeFunction ff;
  void *privdata;
  // The scorer reads only the id, score, docLen and maxTermFreq of the metadata it is handed, so
  // the query root may hand it a view with only those fields set. Set only for built-in scorers.
  bool hotOnly;
} ExtScoringFunctionCtx;

/* Context for saving the a token expander and its free / privdata */
typedef struct {
  RSQueryTokenExpander exp;
  RSFreeFunction ff;
  void *privdata;
} ExtQueryExpanderCtx;

/* Get a scoring function by name. Returns NULL if no such scoring function exists */
ExtScoringFunctionCtx *Extensions_GetScoringFunction(ScoringFunctionArgs *fnargs, const char *name);

/* Whether `name` is a scorer a query selects by itself, which `SCORER` and the default-scorer
 * configuration must reject. The sparse vector scorer is the only one: a query with a sparse node
 * already uses it, and any other query would score every document 0 with it. */
bool Extensions_IsAutomaticScorer(const char *name);

#define AUTOMATIC_SCORER_ERR                                                             \
  "SPARSE is selected automatically for sparse vector queries and cannot be named as a " \
  "scorer"

/* Get a query expander function by name. Returns NULL if no such function exists */
ExtQueryExpanderCtx *Extensions_GetQueryExpander(RSQueryExpanderCtx *ctx, const char *name);

/* Load an extension explicitly with its name and an init function */
int Extension_Load(const char *name, RSExtensionInitFunc func);

/* Dynamically load a RediSearch extension by .so file path. Returns REDISMODULE_OK or ERR. errMsg
 * is set to NULL on success or an error message on failure */
int Extension_LoadDynamic(const char *path, char **errMsg);

/* Register a scoring function by its alias. privdata is an optional pointer to a user defined
 * struct. ff is a free function releasing any resources allocated at the end of query execution */
int Ext_RegisterScoringFunction(const char *alias, RSScoringFunction func, RSFreeFunction ff,
                                void *privdata);

/* Register a built-in scoring function. `hotOnly` declares that it reads only the id, score,
 * docLen and maxTermFreq of the metadata it is handed (see `ExtScoringFunctionCtx`). Extensions
 * register through Ext_RegisterScoringFunction, which is never hot-only. */
int Ext_RegisterBuiltinScoringFunction(const char *alias, RSScoringFunction func, RSFreeFunction ff,
                                       void *privdata, bool hotOnly);

#ifdef __cplusplus
}
#endif
#endif

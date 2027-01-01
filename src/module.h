/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef RS_MODULE_H_
#define RS_MODULE_H_

#include <string.h>

#include "redismodule.h"
#include <query_node.h>
#include <coord/rmr/reply.h>
#include <util/heap.h>
#include "rmutil/rm_assert.h"
#include "shard_window_ratio.h"
#include "coord/special_case_ctx.h"
#include "index_definition.h"
#include "rs_wall_clock.h"
#include "thpool/thpool.h"
#include "profile/options.h"

#include "util/stringify.h"
#include "util/rs_atomic.h"
#include "util/references.h"

// Module-level dummy context for certain dummy RM_XXX operations
extern RedisModuleCtx *RSDummyContext;

#ifdef __cplusplus
extern "C" {
#endif

// Filter from proxy listing and statistics (e.g., command-stats, latency report etc.)
#define CMD_PROXY_FILTERED "_proxy-filtered"
// Internal command - for internal use, i.e., should NOT be executed by the user
// as it may bypass ACL validations (e.g., '_FT.SEARCH`), or result in an
// unwanted situation such as an unsynchronized cluster (e.g., '_FT.CREATE').
// Thus, these commands are not exposed to the user. For more info, see redis
// docs and code.
#define CMD_INTERNAL "internal"

// Search roles are independent capabilities. Startup currently enables both.
typedef enum {
  IndexShardRole = 1 << 0,
  SearchCoordinatorRole = 1 << 1,
  SearchCombinedRoles = IndexShardRole | SearchCoordinatorRole,
} SearchRoles;

int RediSearch_Init(RedisModuleCtx *ctx, SearchRoles roles);

int RediSearch_InitModuleInternal(RedisModuleCtx *ctx, SearchRoles roles);

extern redisearch_thpool_t *depleterPool;

int IsMaster();
bool RS_IsEnterpriseServer(void);

size_t GetNumShards_UnSafe();

void GetFormattedRedisVersion(char *buf, size_t len);
void GetFormattedRedisEnterpriseVersion(char *buf, size_t len);

/** Cleans up all globals in the module */
void RediSearch_CleanupModule(RedisModuleCtx *ctx);

// Local spellcheck command
int SpellCheckCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);

// Indicates that RediSearch_Init was called
extern int RS_Initialized;

#define RS_AutoMemory(ctx)                      \
do {                                            \
  RedisModule_Assert(ctx != RSDummyContext);    \
  RedisModule_AutoMemory(ctx);                  \
} while (0)

#define RedisModule_ReplyWithLiteral(ctx, literal) \
  RedisModule_ReplyWithStringBuffer(ctx, literal, sizeof(literal) - 1)

#define SEARCH_ACL_CATEGORY "search"

#define NOPERM_ERR "NOPERM User does not have the required permissions to query the index"
#define CLUSTERDOWN_ERR "ERRCLUSTER Uninitialized cluster state, could not perform command"
#define NODEBUG_ERR "Debug commands are disabled, please follow the redis configuration guide to enable them"
#define INCONSISTENT_INDEX_STATE "Inconsistent index state"

#define RM_TRY(expr)                                                   \
  if (expr == REDISMODULE_ERR) {                                       \
    RedisModule_Log(ctx, "warning", "Could not run " STRINGIFY(expr)); \
    return REDISMODULE_ERR;                                            \
  }

static inline bool IS_SST_RDB_IN_PROCESS(RedisModuleCtx *ctx) {
  return (RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_SST_RDB) != 0;
}

static inline bool IS_SST_RDB_LOADING(RedisModuleCtx *ctx) {
  // Fetch the context flags once and test both bits, instead of calling
  // RedisModule_GetContextFlags() twice.
  int flags = RedisModule_GetContextFlags(ctx);
  return (flags & REDISMODULE_CTX_FLAGS_SST_RDB) &&
         (flags & (REDISMODULE_CTX_FLAGS_LOADING | REDISMODULE_CTX_FLAGS_ASYNC_LOADING));
}

// Forward declaration of searchReducerCtx
struct searchReducerCtx;

typedef struct {
  QueryRequest base;

  /* Owns the initial reference to the shared context. Dispatch, fanout and reducer retain it
   * separately because request cleanup after UnblockClient can precede their final release. */
  struct MRCtx *mrctx;
  IndexSpecCache *definition;  // Retained for prefix forwarding.
  WeakRef spec_ref;  // Local index lifetime, when the coordinator also owns the index.
  IndexDefEntry *definitionEntry;  // Index lifetime in coordinator-only mode.
  rs_wall_clock_ns_t coordStartTime;

  long long offset;
  long long limit;
  long long requestedResultsCount;
  rs_wall_clock initClock;
  int withScores;
  int withExplainScores;
  int withPayload;
  int withSortby;
  int sortAscending;
  int withSortingKeys;
  int noContent;
  uint32_t format; // QEXEC_FORMAT_EXPAND or QEXEC_FORMAT_DEFAULT (0 implies STRING)

  specialCaseCtx** specialCases;
  const char** requiredFields;
  // used to signal profile flag and count related args
  int profileArgs;
  int profileLimited;
  rs_wall_clock profileClock;
  rs_wall_clock_ns_t coordQueueTime;  // Time spent waiting in coordinator thread pool queue
  void *reducer;
  bool queryOOM;
  bool timedOut;
  /* Where the reply is encoded, fixed with the request's captured timeout policy.
   * True (RETURN_STRICT): in the Redis reply callback, which shares the reduced results with
   * the timeout callback. False (FAIL, RETURN): on the worker, into the blocked client's
   * reply buffer; the reply callback then only accounts for the query. */
  bool serializeInReplyCallback;

  struct searchReducerCtx *rctx;
} searchRequestCtx;

/* Borrows the query from QueryRequest's held arguments. */
static inline const char *searchRequestCtx_Query(const searchRequestCtx *req, size_t *len) {
  RS_ASSERT(req->base.args.queryOffset < req->base.args.parseArgc);
  const char *query =
      RedisModule_StringPtrLen(req->base.args.argv[req->base.args.queryOffset], NULL);
  // Keep this in sync with the transitional handling in AREQ_Query() (aggregate/aggregate.h).
  if (len) *len = strlen(query);
  return query;
}

#ifdef __cplusplus
static_assert(offsetof(searchRequestCtx, base) == 0,
              "QueryRequest must be the first searchRequestCtx field");
#else
_Static_assert(offsetof(searchRequestCtx, base) == 0,
               "QueryRequest must be the first searchRequestCtx field");
#endif

static inline searchRequestCtx *QueryRequest_GetSearch(QueryRequest *request) {
  RS_ASSERT(request != NULL);
  RS_ASSERT(request->kind == QUERY_REQUEST_KIND_COORD_SEARCH);
  return (searchRequestCtx *)request;
}

void searchRequestCtx_Free(searchRequestCtx *r);

bool debugCommandsEnabled(RedisModuleCtx *ctx);

// `params` is the request's parsed PARAMS dict (NULL if none); it is only read.
specialCaseCtx *prepareOptionalTopKCase(const char *query_string, size_t query_len, dict *params, uint dialectVersion, QueryError *status);

void SpecialCaseCtx_Free(specialCaseCtx* ctx);

void processResultFormat(uint32_t *flags, MRReply *map);

int SpellCheckCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int DistAggregateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
// A supplied definition must already be authorized under the GIL.
int DistAggregateCommandImpl(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug,
                             IndexSpecCache *profileDefinition, StrongRef spec_ref,
                             IndexDefEntry *definitionEntry);
int DistSearchCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int DistSearchCommandImp(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug);
int DistHybridCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int DistHybridCommandInternal(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug, bool isProfile);
int RSSearchCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int RSClientHybridCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int RSProfileCommandImp(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug);
int ProfileCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int ProfileCommandHandlerImp(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug);

bool QueryMemoryGuard(RedisModuleCtx *ctx);

int QueryMemoryGuardFailure_WithReply(RedisModuleCtx *ctx);

void sendSearchResults_EmptyResults(RedisModule_Reply *reply, searchRequestCtx *req);

int rscParseProfile(searchRequestCtx *req, RedisModuleString **argv);

int RSExecuteAggregateOrSearch(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                              CommandType type, ProfileOptions profileOptions);

typedef int (*execCommandCommonHandler)(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                             CommandType type, ProfileOptions profileOptions);

#ifdef __cplusplus
}
#endif
#endif

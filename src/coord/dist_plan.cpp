/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <vector>
#include <string>
#include <algorithm>

#include "aggregate/aggregate.h"
#include "aggregate/aggregate_plan.h"
#include "aggregate/reducer.h"
#include "aggregate/reducers/collect_parse.h"
#include "util/stringify.h"
#include "dist_plan.h"
#include "config.h"
#include "aggregate/expr/expression.h"
#include "obfuscation/hidden.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "redismodule.h"
#include "result_processor.h"
#include "rlookup_ffi.h"
#include "rmalloc.h"
#include "rmutil/args.h"
#include "rmutil/rm_assert.h"
#include "search_disk_types.h"
#include "spec.h"
#include "util/dllist.h"
#include "util/references.h"

// Minimum block size for the reducer-rewriter scratch allocator
// (`ReducerDistCtx::alloc`).
#define DIST_REDUCER_BLOCK_SIZE ((size_t)128)

static const char *getLastAlias(const PLN_GroupStep *gstp) {
  return gstp->reducers[array_len(gstp->reducers) - 1].alias;
}

static const char *stripAtPrefix(const char *s) {
  while (*s && *s == '@') {
    s++;
  }
  return s;
}

static const char *distAllocU64Str(BlkAlloc *alloc, uint64_t v) {
  char buf[32];
  int n = snprintf(buf, sizeof(buf), "%llu", (unsigned long long)v);
  // `%llu` for a `uint64_t` is at most 20 chars + NUL, so the result always
  // fits in `buf` and `snprintf` cannot truncate or return a negative value.
  RS_ASSERT(n > 0 && (size_t)n < sizeof(buf));
  size_t len = (size_t)n + 1;
  auto p = (char *)BlkAlloc_Alloc(alloc, len, std::max(len, DIST_REDUCER_BLOCK_SIZE));
  memcpy(p, buf, len);
  return p;
}

// Copy `s` into the distribute step's allocator, which outlives the plan steps that borrow from it.
static const char *distAllocStr(BlkAlloc *alloc, const char *s, size_t len) {
  auto p = (char *)BlkAlloc_Alloc(alloc, len + 1, std::max(len + 1, DIST_REDUCER_BLOCK_SIZE));
  memcpy(p, s, len);
  p[len] = '\0';
  return p;
}

// A LOAD step for the remote plan; the step owns its argv.
static PLN_LoadStep *newLoadStep(const std::vector<std::string> &names) {
  PLN_LoadStep *load = (PLN_LoadStep *)rm_calloc(1, sizeof(*load));
  load->base.type = PLN_T_LOAD;
  load->base.dtor = [](PLN_BaseStep *stp) {
    PLN_LoadStep *load = (PLN_LoadStep *)stp;
    for (size_t ii = 0; ii < load->args.argc; ++ii) {
      rm_free(load->args.objs[ii]);
    }
    rm_free(load->args.objs);
    rm_free(stp);
  };
  const char **argv = (const char **)rm_malloc(sizeof(*argv) * names.size());
  for (size_t ii = 0; ii < names.size(); ++ii) {
    argv[ii] = rm_strndup(names[ii].c_str(), names[ii].size());
  }
  ArgsCursor_InitCString(&load->args, argv, names.size());
  return load;
}

// Whether a step already in the remote plan writes `name` into the shard's row. `LOAD *`
// does not count: it neither synthesizes `__key` nor, on JSON, exposes individual paths, so
// the shard still needs an explicit LOAD for those; a redundant one is skipped there.
static bool remotePlanProduces(AGGPlan *remote, const char *name) {
  for (DLLIST_node *nn = remote->steps.next; nn != &remote->steps; nn = nn->next) {
    const PLN_BaseStep *stp = DLLIST_ITEM(nn, PLN_BaseStep, llnodePln);
    switch (stp->type) {
      case PLN_T_LOAD: {
        auto lstp = (const PLN_LoadStep *)stp;
        ArgsCursor ac = lstp->args;
        while (!AC_IsAtEnd(&ac)) {
          const char *s = AC_GetStringNC(&ac, NULL);
          if (AC_NumRemaining(&ac) >= 2 && AC_AdvanceIfMatch(&ac, SPEC_AS_STR)) {
            s = AC_GetStringNC(&ac, NULL);
          }
          if (strcmp(stripAtPrefix(s), name) == 0) {
            return true;
          }
        }
        break;
      }
      case PLN_T_APPLY:
        if (stp->alias && strcmp(stp->alias, name) == 0) {
          return true;
        }
        break;
      case PLN_T_VECTOR_NORMALIZER:
        if (strcmp(((const PLN_VectorNormalizerStep *)stp)->distanceFieldAlias, name) == 0) {
          return true;
        }
        break;
      default:
        break;
    }
  }
  return false;
}

struct ReducerDistCtx {
  AGGPlan *localPlan;
  AGGPlan *remotePlan;
  PLN_GroupStep *localGroup;
  PLN_GroupStep *remoteGroup;
  PLN_Reducer *srcReducer;

  /**
   * If a reduce distributor needs to add another step, place it here so we
   * can skip this step as not being an old local step
   */
  PLN_BaseStep *currentLocal;

  // Keep a list of steps added; so they can be removed upon error
  std::vector<PLN_BaseStep *> addedLocalSteps;   // To pop from local plan..
  std::vector<PLN_BaseStep *> addedRemoteSteps;  // To pop from remote plan
  BlkAlloc *alloc;

  ArgsCursor *copyArgs(ArgsCursor *args) {
    // Because args are only in temporary storage
    size_t allocsz = sizeof(void *) * args->argc;
    auto arr = (void **)BlkAlloc_Alloc(alloc, allocsz, std::max(allocsz, DIST_REDUCER_BLOCK_SIZE));
    memcpy(arr, args->objs, args->argc * sizeof(*args->objs));
    args->objs = arr;
    return args;
  }

  bool add(PLN_GroupStep *gstp, const char *name, const char **alias, QueryError *status, ArgsCursor *cargs) {
    if (PLNGroupStep_AddReducer(gstp, name, cargs, status) != REDISMODULE_OK) {
      return false;
    }
    PLN_Reducer *added = &array_tail(gstp->reducers);
    // The arguments here are assembled from other steps' strings rather than the held argv, so
    // the reducer keeps its own copy instead of depending on their teardown order.
    if (!added->ownsAlias) {
      added->alias = rm_strdup(added->alias);
      added->ownsAlias = true;
    }
    added->isLocal = (gstp == this->localGroup);
    if (alias) {
      *alias = getLastAlias(gstp);
    }
    return true;
  }

  template <typename... T>
  bool add(PLN_GroupStep *gstp, const char *name, const char **alias, QueryError *status,
           T... uargs) {
    ArgsCursorCXX args(uargs...);
    ArgsCursor *cargs = copyArgs(&args);
    return add(gstp, name, alias, status, cargs);
  }

  template <typename... T>
  bool addLocal(const char *name, QueryError *status, T... uargs) {
    return add(localGroup, name, NULL, status, uargs...);
  }
  // Dedup-aware remote add. If an identical (name, args) reducer already lives in the remote
  // group, returns its alias via `*alias` and skips re-adding. Otherwise persists `cargs` and
  // appends a new reducer.
  //
  // The same logical reducer may legitimately appear multiple times in a single distributed plan:
  // e.g. an `AVG` rewrites to remote `COUNT` + `SUM`, so a client that asked for both `COUNT` and
  // `AVG` produces two remote `COUNT`s. Likewise two `REDUCE COLLECT` calls over the same field in
  // the same `GROUPBY` should run as a single remote COLLECT, with both local reducers reading its
  // output. Deduping here avoids redundant shard work and avoids `SEARCH_FIELD_DUP` on synthetic
  // remote aliases.
  bool addRemote(const char *name, const char **alias, QueryError *status, ArgsCursor *cargs) {
    ArgsCursor tmp = *cargs;
    auto existing = PLNGroupStep_FindReducer(remoteGroup, name, &tmp);
    if (existing) {
      if (alias) *alias = existing->alias;
      return true;
    }
    return add(remoteGroup, name, alias, status, copyArgs(cargs));
  }

  template <typename... T>
  bool addRemote(const char *name, const char **alias, QueryError *status, T... uargs) {
    ArgsCursorCXX args(uargs...);
    ArgsCursor *cargs = &args;
    return addRemote(name, alias, status, cargs);
  }

  const char *srcarg(size_t n) const {
    // Type-aware: hybrid tail plans carry RString-backed arg cursors.
    const char *s = AC_StringArg(&srcReducer->args, n, NULL);
    return stripAtPrefix(s);
  }
};

typedef int (*reducerDistributionFunc)(ReducerDistCtx *rdctx, QueryError *status);
reducerDistributionFunc getDistributionFunc(const char *key);

static void distributeGroupStep(AGGPlan *origPlan, AGGPlan *remote, PLN_BaseStep *step,
                                PLN_DistributeStep *dstp, QueryError *status) {
  PLN_GroupStep *gr = (PLN_GroupStep *)step;
  PLN_GroupStep *grLocal = PLNGroupStep_New(StrongRef_Clone(gr->properties_ref), gr->strictPrefix);
  PLN_GroupStep *grRemote = PLNGroupStep_New(StrongRef_Clone(gr->properties_ref), gr->strictPrefix);

  size_t nreducers = array_len(gr->reducers);
  grLocal->reducers = array_new(PLN_Reducer, nreducers);
  grRemote->reducers = array_new(PLN_Reducer, nreducers);

  // Add new local step
  AGPLN_AddAfter(origPlan, step, &grLocal->base);  // Add the new local step
  AGPLN_PopStep(step);

  ReducerDistCtx rdctx;
  rdctx.alloc = &dstp->alloc;
  rdctx.localPlan = origPlan;
  rdctx.remotePlan = remote;
  rdctx.localGroup = grLocal;
  rdctx.remoteGroup = grRemote;
  rdctx.currentLocal = &grLocal->base;

  for (size_t ii = 0; ii < nreducers; ii++) {
    rdctx.srcReducer = gr->reducers + ii;
    reducerDistributionFunc fn = getDistributionFunc(gr->reducers[ii].name);
    if (!fn || fn(&rdctx, status) != REDISMODULE_OK) {
      goto cleanup;
    }
  }

  // Once we're sure we want to discard the local group step and replace it with
  // our own
  array_ensure_append(dstp->oldSteps, &step, 1, PLN_GroupStep *);

  // Add remote step
  AGPLN_AddStep(remote, &grRemote->base);
  return;

cleanup:
    AGPLN_AddBefore(origPlan, &grLocal->base, step);
    AGPLN_PopStep(&grLocal->base);
    grLocal->base.dtor(&grLocal->base);
    grRemote->base.dtor(&grRemote->base);

    // Clear any added steps..
    for (auto stp : rdctx.addedRemoteSteps) {
      AGPLN_PopStep(stp);
      stp->dtor(stp);
    }

    for (auto stp : rdctx.addedLocalSteps) {
      AGPLN_PopStep(stp);
      stp->dtor(stp);
    }
}

/**
 * Moves a step from the source to the destination; returns the next step in the
 * source
 */
static PLN_BaseStep *moveStep(AGGPlan *dst, AGGPlan *src, PLN_BaseStep *step) {
  PLN_BaseStep *next = PLN_NEXT_STEP(step);
  RS_ASSERT(next != step);
  AGPLN_PopStep(step);
  AGPLN_AddStep(dst, step);
  return next;
}

static void freeDistStep(PLN_BaseStep *bstp) {
  PLN_DistributeStep *dstp = (PLN_DistributeStep *)bstp;
  if (dstp->plan) {
    AGPLN_FreeSteps(dstp->plan);
    rm_free(dstp->plan);
    dstp->plan = NULL;
  }
  if (dstp->serialized) {
    array_free_ex(dstp->serialized, rm_free(*(char **)ptr));
  }
  if (dstp->oldSteps) {
    for (size_t ii = 0; ii < array_len(dstp->oldSteps); ++ii) {
      dstp->oldSteps[ii]->base.dtor(&dstp->oldSteps[ii]->base);
    }
    array_free(dstp->oldSteps);
  }
  BlkAlloc_FreeAll(&dstp->alloc, NULL, NULL, 0);
  RLookup_Cleanup(&dstp->lk);
  rm_free(dstp);
}

static RLookup *distStepGetLookup(PLN_BaseStep *bstp) {
  return &((PLN_DistributeStep *)bstp)->lk;
}

#define CHECK_ARG_COUNT(N)                                                               \
  if (src->args.argc != N) {                                                             \
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Invalid arguments for reducer %s", \
                           src->name);                                                   \
    return REDISMODULE_ERR;                                                              \
  }

/* Distribute COUNT into remote count and local SUM */
static int distributeCount(ReducerDistCtx *rdctx, QueryError *status) {
  if (rdctx->srcReducer->args.argc != 0) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Count accepts 0 values only");
    return REDISMODULE_ERR;
  }
  const char *countAlias;
  if (!rdctx->addRemote("COUNT", &countAlias, status, "0")) {
    return REDISMODULE_ERR;
  }
  if (!rdctx->addLocal("SUM", status, "1", countAlias, "AS", rdctx->srcReducer->alias)) {
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

/* Generic function to distribute an aggregator with a single argument as itself. This is the most
 * common case */
static int distributeSingleArgSelf(ReducerDistCtx *rdctx, QueryError *status) {
  // MAX must have a single argument
  PLN_Reducer *src = rdctx->srcReducer;
  CHECK_ARG_COUNT(1);

  const char *alias;
  if (!rdctx->addRemote(src->name, &alias, status, "1", rdctx->srcarg(0))) {
    return REDISMODULE_ERR;
  }
  if (!rdctx->addLocal(src->name, status, "1", alias, "AS", src->alias)) {
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

#define RANDOM_SAMPLE_SIZE 500

#define RANDOM_SAMPLE_SIZE_STR STRINGIFY(RANDOM_SAMPLE_SIZE)

/* Distribute QUANTILE into remote RANDOM_SAMPLE and local QUANTILE. The optional third
 * argument, the resolution, only tunes the estimator, so it travels to the local reducer. */
static int distributeQuantile(ReducerDistCtx *rdctx, QueryError *status) {
  PLN_Reducer *src = rdctx->srcReducer;
  const size_t argc = src->args.argc;
  if (argc != 2 && argc != 3) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS,
                                     "Invalid arguments for reducer %s", src->name);
    return REDISMODULE_ERR;
  }
  const char *alias = NULL;

  if (!rdctx->addRemote("RANDOM_SAMPLE", &alias, status, "2", rdctx->srcarg(0),
                        RANDOM_SAMPLE_SIZE_STR)) {
    return REDISMODULE_ERR;
  }

  const bool added =
      argc == 3 ? rdctx->addLocal("QUANTILE", status, "3", alias, rdctx->srcarg(1),
                                  rdctx->srcarg(2), "AS", src->alias)
                : rdctx->addLocal("QUANTILE", status, "2", alias, rdctx->srcarg(1), "AS",
                                  src->alias);
  return added ? REDISMODULE_OK : REDISMODULE_ERR;
}

/* Distribute STDDEV into remote RANDOM_SAMPLE and local STDDEV */
static int distributeStdDev(ReducerDistCtx *rdctx, QueryError *status) {
  PLN_Reducer *src = rdctx->srcReducer;
  const char *alias = NULL;
  CHECK_ARG_COUNT(1);
  if (!rdctx->addRemote("RANDOM_SAMPLE", &alias, status, "2", rdctx->srcarg(0),
                        RANDOM_SAMPLE_SIZE_STR)) {
    return REDISMODULE_ERR;
  }
  if (!rdctx->addLocal("STDDEV", status, "1", alias, "AS", src->alias)) {
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

/* Distribute COUNT_DISTINCTISH into HLL and MERGE_HLL */
static int distributeCountDistinctish(ReducerDistCtx *rdctx, QueryError *status) {
  PLN_Reducer *src = rdctx->srcReducer;
  CHECK_ARG_COUNT(1);
  const char *alias;
  if (!rdctx->addRemote("HLL", &alias, status, "1", rdctx->srcarg(0))) {
    return REDISMODULE_ERR;
  }
  if (!rdctx->addLocal("HLL_SUM", status, "1", alias, "AS", src->alias)) {
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

static int distributeAvg(ReducerDistCtx *rdctx, QueryError *status) {
  PLN_Reducer *src = rdctx->srcReducer;
  PLN_GroupStep *local = rdctx->localGroup, *remote = rdctx->remoteGroup;
  CHECK_ARG_COUNT(1);

  // COUNT to know how many results
  const char *remoteCountAlias;
  if (!rdctx->addRemote("COUNT", &remoteCountAlias, status, "0")) {
    return REDISMODULE_ERR;
  }

  const char *remoteSumAlias;
  if (!rdctx->addRemote("SUM", &remoteSumAlias, status, "1", rdctx->srcarg(0))) {
    return REDISMODULE_ERR;
  }

  // These are the two numbers, the sum and the count...
  const char *localCountSumAlias;
  const char *localSumSumAlias;
  if (!rdctx->add(local, "SUM", &localCountSumAlias, status, "1", remoteCountAlias)) {
    return REDISMODULE_ERR;
  }
  array_tail(rdctx->localGroup->reducers).isHidden = 1; // Don't show this in the output
  if (!rdctx->add(local, "SUM", &localSumSumAlias, status, "1", remoteSumAlias)) {
    return REDISMODULE_ERR;
  }
  array_tail(rdctx->localGroup->reducers).isHidden = 1; // Don't show this in the output
  std::string ss = std::string("(@") + localSumSumAlias + "/@" + localCountSumAlias + ")";
  PLN_MapFilterStep *applyStep =
      PLNMapFilterStep_New(distAllocStr(rdctx->alloc, ss.c_str(), ss.length()), ss.length(), PLN_T_APPLY);
  applyStep->noOverride = 1; // Don't override the alias. Usually we do, but in this case we don't because reducers
                             // are not allowed to override aliases
  // `src` belongs to the original group step, which the distribute step keeps until the plan is freed.
  applyStep->base.alias = src->alias;

  RS_ASSERT(rdctx->currentLocal);
  AGPLN_AddAfter(rdctx->localPlan, rdctx->currentLocal, &applyStep->base);
  rdctx->currentLocal = PLN_NEXT_STEP(rdctx->currentLocal);
  rdctx->addedLocalSteps.push_back(&applyStep->base);
  return REDISMODULE_OK;
}

/* Distribute COLLECT.
 *
 * Both halves of the split GROUPBY forward the original COLLECT argv pointers
 * verbatim; only what actually differs between the two sides is synthesized.
 * FIELDS / SORTBY tokens reuse the source tokens' own string buffers — no
 * per-token duplication.
 *
 * Limited path: whenever the user supplied `LIMIT offset count`, the remote
 * `LIMIT` is rewritten to `0 (offset+count)` so each shard returns enough rows
 * for the coordinator to perform the final offset/count trim. The local
 * COLLECT keeps the original offset/count. This mirrors `serializeArrange`'s
 * behavior for top-level LIMIT and concentrates offset semantics at the
 * coordinator — internal shards never see a non-zero offset.
 */
static int distributeCollect(ReducerDistCtx *rdctx, QueryError *status) {
  const PLN_Reducer *src = rdctx->srcReducer;
  RS_ASSERT(src->alias);

  // Parse the original COLLECT args into a pure data struct. No keys are
  // opened; the parse cursor uses a synthesized lookup-less `ReducerOptions`.
  ArgsCursor parseAc = src->args;
  ReducerOptions opts = REDUCEROPTS_INIT(src->name, &parseAc, /*srclookup*/nullptr,
                                         /*loadKeys*/nullptr, status, /*strictPrefix*/false,
                                         /*is_local*/false, /*input_key*/nullptr,
                                         /*reqflags*/0);
  CollectArgs args = {0};
  if (!CollectArgs_Parse(&opts, &args)) {
    CollectArgs_Free(&args);
    return REDISMODULE_ERR;
  }

  const size_t srcArgc = src->args.argc;  // reducer args (no leading <nargs>)
  // Source tokens are read type-aware (the plan cursor may be RString-backed);
  // each returned buffer is owned by the request for its whole lifetime.

  // Locate the LIMIT offset slot in the original argv.
  size_t limitValIdx = SIZE_MAX;  // index of the LIMIT offset token
  if (args.has_limit) {
    for (size_t i = 0; i + 2 < srcArgc; i++) {
      if (!strcasecmp(AC_StringArg(&src->args, i, NULL), "LIMIT")) {
        limitValIdx = i + 1;
        break;
      }
    }
    RS_ASSERT(limitValIdx != SIZE_MAX);
  }

  // ---- Remote argv: [<nargs>] [forwarded args, LIMIT rewritten to 0/(off+cnt)]
  size_t remoteTotal = srcArgc + 1;  // +1 for the leading <nargs>
  auto remoteObjs = (const char **)BlkAlloc_Alloc(
      rdctx->alloc, sizeof(char *) * remoteTotal,
      std::max(sizeof(char *) * remoteTotal, DIST_REDUCER_BLOCK_SIZE));
  remoteObjs[0] = distAllocU64Str(rdctx->alloc, srcArgc);  // <nargs> = reducer args only
  // Shallow copy: only pointers are copied; the strings stay owned by src->args
  // (or are static). Option keywords are normalized so that case-variant
  // duplicate reducers dedup. User data is never normalized: in the (already
  // validated) COLLECT grammar it only appears `@`-prefixed, as a number, or as
  // `*`, so a bare alphabetic token can only be an option keyword.
  for (size_t i = 0; i < srcArgc; i++) {
    const char *tok = AC_StringArg(&src->args, i, NULL);
    const char *normalized = CollectArgs_NormalizedKeyword(tok);
    remoteObjs[1 + i] = normalized ? normalized : tok;
  }
  if (args.has_limit) {
    remoteObjs[1 + limitValIdx] = distAllocU64Str(rdctx->alloc, 0);
    remoteObjs[1 + limitValIdx + 1] =
        distAllocU64Str(rdctx->alloc, args.limit_offset + args.limit_count);
  }
  ArgsCursor remoteArgs;
  ArgsCursor_InitCString(&remoteArgs, remoteObjs, (int)remoteTotal);

  const char *alias = nullptr;
  if (!rdctx->addRemote("COLLECT", &alias, status, &remoteArgs)) {
    CollectArgs_Free(&args);
    return REDISMODULE_ERR;
  }
  RS_ASSERT(alias)

  // ---- Local argv: [<nargs>] [forwarded args] AS <user_alias>
  //      `<nargs>` still counts ONLY the reducer args; `AS`/alias sit outside
  //      it. LIMIT is forwarded unchanged (the coordinator applies offset).
  size_t localTotal = srcArgc + 1 + 2;  // +<nargs> +"AS" +alias
  auto localObjs = (const char **)BlkAlloc_Alloc(
      rdctx->alloc, sizeof(char *) * localTotal,
      std::max(sizeof(char *) * localTotal, DIST_REDUCER_BLOCK_SIZE));
  localObjs[0] = distAllocU64Str(rdctx->alloc, srcArgc);  // unchanged count
  for (size_t i = 0; i < srcArgc; i++) {
    localObjs[1 + i] = AC_StringArg(&src->args, i, NULL);
  }
  localObjs[srcArgc + 1] = "AS";          // static literal, outside <nargs>
  localObjs[srcArgc + 2] = src->alias;    // owned by src; outlives this call
  ArgsCursor localArgs;
  ArgsCursor_InitCString(&localArgs, localObjs, (int)localTotal);

  if (!rdctx->add(rdctx->localGroup, "COLLECT", nullptr, status, &localArgs)) {
    CollectArgs_Free(&args);
    return REDISMODULE_ERR;
  }
  array_tail(rdctx->localGroup->reducers).inputAlias = rm_strdup(alias);

  CollectArgs_Free(&args);
  return REDISMODULE_OK;
}

// `@ret [BY @sort [ASC|DESC]]`; any other shape returns false. `*sort` is null without
// BY. `*dir` is spelled out even when omitted so that case and omitted-direction variants
// of one request dedup to a single remote reducer.
static bool parseFirstValueArgs(const ReducerDistCtx *rdctx, const char **sort,
                                const char **dir) {
  const ArgsCursor *args = &rdctx->srcReducer->args;
  *sort = nullptr;
  *dir = "ASC";
  if (args->argc == 1) {
    return true;
  }
  if ((args->argc != 3 && args->argc != 4) ||
      strcasecmp(AC_StringArg(args, 1, NULL), "BY") != 0) {
    return false;
  }
  *sort = rdctx->srcarg(2);
  if (args->argc == 4) {
    const char *d = AC_StringArg(args, 3, NULL);
    if (!strcasecmp(d, "DESC")) {
      *dir = "DESC";
    } else if (strcasecmp(d, "ASC") != 0) {
      return false;
    }
  }
  return true;
}

// The output name for the next remote reducer: its position in the remote group. A name
// derived from the arguments would either lowercase them, as the generated alias does and so
// collide for `@Price BY @price`, or be forgeable by a field name containing the separator.
// Dedup happens before the name is used, so the position is stable for a given query.
static const char *firstValueRemoteAlias(ReducerDistCtx *rdctx) {
  std::string s = "__first_value_" + std::to_string(array_len(rdctx->remoteGroup->reducers));
  return distAllocStr(rdctx->alloc, s.c_str(), s.size());
}

// The coordinator-side GROUPBY had the shards LOAD every property it named. Keep doing that
// for the ones FIRST_VALUE names, so moving the reducer to the shards does not change its
// answer for `@__key`, for a field outside the schema, or for a SORTABLE field, which the
// sort vector would hand over normalized. Properties an earlier remote step produces are
// left to that step.
static void loadFirstValueProperties(ReducerDistCtx *rdctx, const char *ret, const char *sort) {
  std::vector<std::string> names;
  for (const char *prop : {ret, sort}) {
    if (!prop || remotePlanProduces(rdctx->remotePlan, prop)) {
      continue;
    }
    // LOAD takes `@field` or a JSON `$` path.
    std::string arg = prop[0] == '$' ? std::string(prop) : std::string("@") + prop;
    if (std::find(names.begin(), names.end(), arg) == names.end()) {
      names.push_back(std::move(arg));
    }
  }
  if (names.empty()) {
    return;
  }
  PLN_LoadStep *load = newLoadStep(names);
  AGPLN_AddStep(rdctx->remotePlan, &load->base);
  rdctx->addedRemoteSteps.push_back(&load->base);
}

/* Distribute FIRST_VALUE.
 *
 * The properties it names are LOADed on the shards (`loadFirstValueProperties`).
 * Each shard reduces its rows to one pick per group and the local FIRST_VALUE picks among
 * the shards' picks. With BY, ranking the picks needs the sort value each one won with, so
 * the remote side also emits `FIRST_VALUE @sort BY @sort <dir>` and the local reducer sorts
 * by that alias. Both remote reducers see the same rows with the same tie-break, so the two
 * values come from the same row. A shard whose group has no non-null sort value ships a null
 * one and loses to any shard that has one, as a null-sort-key row does within a group.
 * Without BY, "first" is first-seen on both sides, which is all the non-distributed plan
 * promises too: shard replies arrive in no particular order.
 */
static int distributeFirstValue(ReducerDistCtx *rdctx, QueryError *status) {
  PLN_Reducer *src = rdctx->srcReducer;
  const char *sort, *dir;
  if (!parseFirstValueArgs(rdctx, &sort, &dir)) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS,
                                     "Invalid arguments for reducer %s", src->name);
    return REDISMODULE_ERR;
  }
  const char *ret = rdctx->srcarg(0);
  loadFirstValueProperties(rdctx, ret, sort);
  const char *retAlias;
  if (!sort) {
    if (!rdctx->addRemote("FIRST_VALUE", &retAlias, status, "1", ret, "AS",
                          firstValueRemoteAlias(rdctx))) {
      return REDISMODULE_ERR;
    }
    if (!rdctx->addLocal("FIRST_VALUE", status, "1", retAlias, "AS", src->alias)) {
      return REDISMODULE_ERR;
    }
    return REDISMODULE_OK;
  }
  const char *sortAlias;
  if (!rdctx->addRemote("FIRST_VALUE", &retAlias, status, "4", ret, "BY", sort, dir, "AS",
                        firstValueRemoteAlias(rdctx))) {
    return REDISMODULE_ERR;
  }
  if (!rdctx->addRemote("FIRST_VALUE", &sortAlias, status, "4", sort, "BY", sort, dir, "AS",
                        firstValueRemoteAlias(rdctx))) {
    return REDISMODULE_ERR;
  }
  if (!rdctx->addLocal("FIRST_VALUE", status, "4", retAlias, "BY", sortAlias, dir, "AS",
                       src->alias)) {
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

// Registry of available distribution functions
static struct {
  const char *key;
  reducerDistributionFunc func;
} reducerDistributors_g[] = {
    {"COUNT", distributeCount},
    {"SUM", distributeSingleArgSelf},
    {"MAX", distributeSingleArgSelf},
    {"MIN", distributeSingleArgSelf},
    {"AVG", distributeAvg},
    {"TOLIST", distributeSingleArgSelf},
    {"STDDEV", distributeStdDev},
    {"COUNT_DISTINCTISH", distributeCountDistinctish},
    {"QUANTILE", distributeQuantile},
    {"COLLECT", distributeCollect},
    {"FIRST_VALUE", distributeFirstValue},

    {NULL, NULL}  // sentinel value

};

reducerDistributionFunc getDistributionFunc(const char *key) {
  for (int i = 0; reducerDistributors_g[i].key != NULL; i++) {
    if (!strcasecmp(key, reducerDistributors_g[i].key)) {
      return reducerDistributors_g[i].func;
    }
  }

  return NULL;
}

static void finalize_distribution(AGGPlan *src, AGGPlan *remote, PLN_DistributeStep *dstp);

int AGGPLN_Distribute(AGGPlan *src, QueryError *status) {
  return AGGPLN_DistributeWithMaxResults(src, RSGlobalConfig.maxAggregateResults, status);
}

int AGGPLN_DistributeWithMaxResults(AGGPlan *src, size_t maxResults, QueryError *status) {
  AGGPlan *remote = (AGGPlan *)rm_malloc(sizeof(*remote));
  AGPLN_Init(remote);

  auto current = const_cast<PLN_BaseStep *>(AGPLN_FindStep(src, NULL, NULL, PLN_T_ROOT));
  bool hadArrange = false;

  PLN_DistributeStep *dstp = (PLN_DistributeStep *)rm_calloc(1, sizeof(*dstp));
  dstp->base.type = PLN_T_DISTRIBUTE;
  dstp->plan = remote;
  dstp->serialized = array_new(char *, 1);
  dstp->base.dtor = freeDistStep;
  dstp->base.getLookup = distStepGetLookup;
  BlkAlloc_Init(&dstp->alloc);

  // TODO: The while condition is buggy, since it returns the `AGGPlan`, not the `PLN_BaseStep` that is actually needed
  // Should be fixed to `DLLIST_FOREACH(it, ll) {}`.
  while (current != PLN_END_STEP(src)) {
    switch (current->type) {
      case PLN_T_ROOT:
        current = PLN_NEXT_STEP(current);
        break;
      case PLN_T_FILTER:
        ///////////////// Part of non-breaking solution for MOD-5267. ///////////////////////////////
        // TODO: remove, and enable (or verify that) a FILTER step can implicitly load missing keys
        //       that are part of the index schema.
        if (!hadArrange) {
          // Step 1: parse the filter expression and extract the required keys
          PLN_MapFilterStep *fstp = (PLN_MapFilterStep *)current;
          RSExpr *tmpExpr = ExprAST_Parse(fstp->expr, status);
          if (tmpExpr == NULL) {
            goto error;
          }
          RLookup filter_keys = RLookup_New();
          RLookup_EnableOptions(&filter_keys, RLOOKUP_OPT_ALLOWUNRESOLVED);
          ExprAST_GetLookupKeys(tmpExpr, &filter_keys, status);
          if (QueryError_HasError(status)) {
            RLookup_Cleanup(&filter_keys);
            ExprAST_Free(tmpExpr);
            goto error;
          }
          // Step 2: generate a LOAD step for the keys. If the keys are already loaded (or sortable),
          //         this step will be optimized out.
          if (RLookup_GetRowLen(&filter_keys)) {
            std::vector<std::string> names;
            RLOOKUP_FOREACH(kk, &filter_keys, {
              names.emplace_back(RLookupKey_GetName(kk), RLookupKey_GetNameLen(kk));
            });
            AGPLN_AddStep(remote, &newLoadStep(names)->base);
          }
          // Step 3: cleanup
          RLookup_Cleanup(&filter_keys);
          ExprAST_Free(tmpExpr);
        }
        ///////////////// End of non-breaking MOD-5267 solution /////////////////////////////////////
        // If we had an arrange step, it was split into a remote and local steps, and we must
        // have the filter step locally, otherwise we will move the filter step into in between
        // the remote and local arrange steps, which is logically incorrect.
        // Otherwise (if there was no arrange step), we can move the filter step from local to remote
        current = hadArrange ? PLN_NEXT_STEP(current) : moveStep(remote, src, current);
        break;
      case PLN_T_VECTOR_NORMALIZER:
      case PLN_T_LOAD:
      case PLN_T_APPLY:
        current = moveStep(remote, src, current);
        break;
      case PLN_T_ARRANGE: {
        PLN_ArrangeStep *astp = (PLN_ArrangeStep *)current;
        // If we already had an arrange step, or this arrange step should only run local,
        // we shouldn't distribute the next arrange steps.
        if (!hadArrange && !astp->runLocal) {
          RS_ASSERT(astp->ownedSortKey == NULL);
          PLN_ArrangeStep *newStp = (PLN_ArrangeStep *)rm_calloc(1, sizeof(*newStp));

          *newStp = *astp;
          // For LIMIT <offset> -1, clamp the distributed LIMIT 0 (offset + limit) at maxResults
          // so shards never reject offset + cap and older shards never see -1 on the wire.
          if (newStp->limitUnlimited && (newStp->limit || newStp->offset)) {
            uint64_t remoteLimit = newStp->offset > UINT64_MAX - newStp->limit
                                       ? UINT64_MAX
                                       : newStp->offset + newStp->limit;
            if (remoteLimit > maxResults) {
              remoteLimit = maxResults;
            }
            newStp->offset = 0;
            newStp->limit = remoteLimit;
          }
          AGPLN_AddStep(remote, &newStp->base);
          if (astp->sortKeys) {
            newStp->sortKeys = array_new(const char *, array_len(astp->sortKeys));
            for (size_t ii = 0; ii < array_len(astp->sortKeys); ++ii) {
              array_append(newStp->sortKeys, astp->sortKeys[ii]);
            }
          }
        }
        hadArrange = true;
        // whether we pushed an arrange step to the remote or not, we still need to move on
        current = PLN_NEXT_STEP(current);
        break;
      }
      case PLN_T_GROUP:
        // If we had an arrange step, we must have the group step locally
        if (!hadArrange) {
          distributeGroupStep(src, remote, current, dstp, status);
          if (QueryError_HasError(status)) {
            goto error;
          }
        }
        // After the group step, the rest of the steps are local only.
      default:
        goto loop_break;
    }
  }
loop_break:

  finalize_distribution(src, remote, dstp);
  return REDISMODULE_OK;

error:
  freeDistStep((PLN_BaseStep *)dstp);
  return REDISMODULE_ERR;
}

// We have split the logic plan into a remote and local plans. Now we need to make final
// preparations and setups for the plans and the distributed step.
static void finalize_distribution(AGGPlan *local, AGGPlan *remote, PLN_DistributeStep *dstp) {
  RLookup_SetCache(&dstp->lk, nullptr);

  // Find the bottom-most step with the current lookup and progress onwards
  PLN_BaseStep *lastLkStep = DLLIST_ITEM(remote->steps.prev, PLN_BaseStep, llnodePln);

  while (&lastLkStep->llnodePln != &remote->steps) {
    if (lastLkStep->getLookup && lastLkStep->getLookup(lastLkStep)) {
      break;
    }
    lastLkStep = PLN_PREV_STEP(lastLkStep);
  }

  /**
   * Start iterating over the remote steps, beginning from the most recent
   * lookup-containing step. Gather the names of aliases that this step will
   * produce and place inside the result set. This is later used to associate
   * it with the "missing" keys in the local step.
   */
  RLookup *lookup = &dstp->lk;
  for (DLLIST_node *nn = &lastLkStep->llnodePln; nn != &remote->steps; nn = nn->next) {
    PLN_BaseStep *cur = DLLIST_ITEM(nn, PLN_BaseStep, llnodePln);
    switch (cur->type) {
      case PLN_T_VECTOR_NORMALIZER: {
        PLN_VectorNormalizerStep *vnStep = (PLN_VectorNormalizerStep *)cur;
        RLookup_GetKey_Write(lookup, vnStep->distanceFieldAlias, RLOOKUP_F_NOFLAGS);
        break;
      }
      case PLN_T_LOAD: {
        PLN_LoadStep *lstp = (PLN_LoadStep *)cur;
        // Use the original ArgsCursor directly
        ArgsCursor ac = lstp->args;

        // Process all arguments in the ArgsCursor
        while (!AC_IsAtEnd(&ac)) {
          const char *name = AC_GetStringNC(&ac, NULL);

          if (AC_NumRemaining(&ac) >= 2 && AC_AdvanceIfMatch(&ac, SPEC_AS_STR)) {
            name = AC_GetStringNC(&ac, NULL);
          }
          name = stripAtPrefix(name);
          RLookup_GetKey_Write(lookup, name, RLOOKUP_F_NOFLAGS);
        }
        break;
      }
      case PLN_T_GROUP: {
        PLN_GroupStep *gstp = (PLN_GroupStep *)cur;
        arrayof(const char*) properties = PLNGroupStep_GetProperties(gstp);
        for (size_t ii = 0; ii < array_len(properties); ++ii) {
          const char *propname = stripAtPrefix(properties[ii]);
          RLookup_GetKey_Write(lookup, propname, RLOOKUP_F_NOFLAGS);
        }
        for (size_t ii = 0; ii < array_len(gstp->reducers); ++ii) {
          PLN_Reducer *r = gstp->reducers + ii;
          // Register the aliases they are registered under as well
          RLookup_GetKey_Write(lookup, r->alias, RLOOKUP_F_NOFLAGS);
        }
        break;
      }
      case PLN_T_APPLY: {
        PLN_MapFilterStep *mstp = (PLN_MapFilterStep *)cur;
        RLookup_GetKey_Write(lookup, mstp->base.alias, RLOOKUP_F_NOFLAGS);
        break;
      }
      case PLN_T_FILTER:
      case PLN_T_DISTRIBUTE:
      case PLN_T_ARRANGE:
      default:
        break;
    }
  }

  AGPLN_PopStep(&local->firstStep_s.base);
  AGPLN_Prepend(local, &dstp->base);
  AGPLN_Serialize(dstp->plan, &dstp->serialized);
}

int AREQ_BuildDistributedPipeline(AREQ *r, AREQDIST_UpstreamInfo *us,
                                  const AggregationPipelineParams *aggregationParams,
                                  QueryError *status) {

  auto dstp = (PLN_DistributeStep *)AGPLN_FindStep(AREQ_AGGPlan(r), NULL, NULL, PLN_T_DISTRIBUTE);
  RS_ASSERT(dstp);

  RLookup_EnableOptions(&dstp->lk, RLOOKUP_OPT_ALLOWUNRESOLVED);

  AggregationPipelineParams defaultAggregationParams = {};
  if (!aggregationParams) {
    defaultAggregationParams = AREQ_MakeAggregationPipelineParams(
        r, GroupByLimits_Default(RSGlobalConfig.maxAggregateGroups));
    aggregationParams = &defaultAggregationParams;
  }

  int rc = AREQ_BuildPipelineWithAggregationParams(r, aggregationParams, status);
  RLookup_DisableOptions(&dstp->lk, RLOOKUP_OPT_ALLOWUNRESOLVED);

  if (rc != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }

  std::vector<const RLookupKey *> loadFields;
  RLOOKUP_FOREACH(kk, &dstp->lk, {
    if (RLookupKey_GetFlags(kk) & RLOOKUP_F_UNRESOLVED) {
      loadFields.push_back(kk);
    }
  });

  if (!loadFields.empty()) {
    array_append(dstp->serialized, rm_strndup("LOAD", 4));
    char *ldsze;
    rm_asprintf(&ldsze, "%lu", (unsigned long)loadFields.size());
    array_append(dstp->serialized, ldsze);
    for (auto kk : loadFields) {
      array_append(dstp->serialized, rm_strndup(RLookupKey_GetName(kk), RLookupKey_GetNameLen(kk)));
    }
  }

  us->lookup = &dstp->lk;
  us->serialized = dstp->serialized;
  return REDISMODULE_OK;
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef RS_REDUCER_H_
#define RS_REDUCER_H_

#include "redisearch.h"
#include "result_processor.h"
#include "util/block_alloc.h"

typedef struct QueryError QueryError;

#ifdef __cplusplus
extern "C" {
#endif

typedef enum {
  REDUCER_T_COUNT = 0,
  REDUCER_T_SUM,
  REDUCER_T_MIN,
  REDUCER_T_MAX,
  REDUCER_T_AVG,
  REDUCER_T_QUANTILE,
  REDUCER_T_STDDEV,
  REDUCER_T_DISTINCT,
  REDUCER_T_DISTINCTISH,
  REDUCER_T_HLL,
  REDUCER_T_HLLSUM,
  REDUCER_T_SAMPLE,

  /** Not a reducer, but a marker of the end of the list */
  REDUCER_T__END
} ReducerType;

/* Maximum possible value to random sample group size */
#define MAX_SAMPLE_SIZE 1000

typedef struct Reducer {
  /**
   * Most reducers only operate on a single source key. This can be used to
   * store the key. This value is not read by the grouper system.
   */
  const RLookupKey *srckey;

  RLookupKey *dstkey;  // Destination key where the reducer output is placed

  /**
   * Common allocator for all groups. Used to reduce fragmentation when allocating
   * like-sized objects for different groups.
   */
  BlkAlloc alloc;

  /** Numeric ID identifying this reducer */
  uint32_t reducerId;

  /**
   * Creates a new per-group instance of this reducer. This is used to create
   * actual data. The reducer structure itself, on the other hand, may be
   * used to retain settings common to all group.s
   */
  void *(*NewInstance)(struct Reducer *r);

  /**
   * Passes a result through the reducer. The reducer can then store the
   * results internally until it can be outputted in `dstrow`.
   *
   * The function should return 1 if added successfully, or nonzero if an error
   * occurred
   */
  int (*Add)(struct Reducer *parent, void *instance, const RLookupRow *srcrow);

  /**
   * Optional Add variant for reducers that need the upstream document id as
   * out-of-band metadata. Reducers that do not set this callback use Add().
   */
  int (*AddWithDocId)(struct Reducer *parent, void *instance, const RLookupRow *srcrow,
                      t_docId docId);

  /**
   * Called when Add() has been invoked for the last time. This is used to
   * populate the result of the reduce function.
   */
  RSValue *(*Finalize)(struct Reducer *parent, void *instance);

  /** Frees the object created by NewInstance() */
  void (*FreeInstance)(struct Reducer *parent, void *instance);

  /**
   * Frees the global reducer struct (this object)
   */
  void (*Free)(struct Reducer *r);

} Reducer;

static inline void Reducer_GenericFree(Reducer *r) {
  BlkAlloc_FreeAll(&r->alloc, NULL, 0, 0);
  rm_free(r);
}

// Format a function name in the form of s(arg). Returns a pointer for use with 'free'
static inline char *FormatAggAlias(const char *alias, const char *fname, const char *propname) {
  if (alias) {
    return rm_strdup(alias);
  }

  if (!propname || *propname == 0) {
    return rm_strdup(fname);
  }

  char *s = NULL;
  rm_asprintf(&s, "%s(%s)", fname, propname);
  return s;
}

typedef struct {
  const char *name;    // Name the reducer was called as
  ArgsCursor *args;    // Raw reducer arguments
  RLookup *srclookup;  // Lookup to used for locating fields

  // Pointer to a list of keys that need to be loaded from the document.
  // If a source key is missing for read, create it for load and add it to this array.
  // If this is NULL, loading is not available.
  const RLookupKey ***loadKeys;

  /**
   * OUT parameter. If the return value is NULL, AND this value on input is
   * NOT NULL, then the error information will be set here.
   */
  QueryError *status;

  // Whether to enforce strict parsing of arguments
  bool strictPrefix;

  // Whether this reducer runs locally (set via PLN_Reducer.isLocal)
  bool is_local;

  // Optional planner-provided input key for reducers whose input is not part
  // of their public argument syntax.
  const RLookupKey *input_key;

  // Full request flag bitmask forwarded from `AREQ->reqflags` (semantically a
  // `QEFlags`, stored as `uint32_t` to avoid a circular include with
  // `aggregate.h`). Canonical source of truth for request-level state such as
  // internal dispatch, hybrid subqueries, profiling, etc. Do NOT mirror
  // individual bits into new booleans on this struct — query them via the
  // dedicated helpers below (e.g. `ReducerOpts_IsInternal`).
  uint32_t reqflags;
} ReducerOptions;

/**
 * Macro to ensure that we don't skip important initialization steps
 */
#define REDUCEROPTS_INIT(name_, args_, lk_, lkl_, statusp_, strict_, is_local_, \
                         input_key_, reqflags_)                                 \
  { name_, args_, lk_, lkl_, statusp_, strict_, is_local_, input_key_, reqflags_ }

/**
 * Utility function to read the next argument as a lookup key.
 * This advances the args variable (ReducerOptions::options) by one.
 *
 * If the lookup fails, the appropriate error code is stored in the status
 * within the options
 *
 * @return boolean - 0=fail, !0=success
 */
int ReducerOpts_GetKey(const ReducerOptions *options, const RLookupKey **kout);
#define ReducerOptions_GetKey ReducerOpts_GetKey

/**
 * Like ReducerOpts_GetKey, but a multi-value JSON field resolves to its all-values
 * key (see Aggregate_GetAllValuesKey), whose value is an array of every value.
 */
int ReducerOpts_GetValuesKey(const ReducerOptions *options, const RLookupKey **kout);

/**
 * Resolves an already-extracted (stripped) field name to an RLookupKey against
 * `options->srclookup`.
 *
 * Resolution order:
 *   1. Look the name up as a key already available for read in `srclookup`.
 *   2. If not found and `options->loadKeys` is non-NULL (implicit loading is
 *      enabled), open a load slot for the name, append it to `*options->loadKeys`,
 *      and accept it only if it is a schema field (RLOOKUP_F_SCHEMASRC).
 *
 * Fails (returns false, sets QUERY_ERROR_CODE_NO_PROP_KEY on `options->status`)
 * when the name is neither already available nor an implicitly-loadable schema
 * field. See `ReducerOptions::loadKeys` for the loading contract.
 *
 * @return true on success (`*out` set to the resolved key), false on failure.
 */
bool ReducerOpts_ResolveKey(const ReducerOptions *options, const char *keyName,
                            const RLookupKey **out);

/**
 * Whether a request (`reqflags`) aggregates every value of a multi-value field:
 * only FT.AGGREGATE, not FT.HYBRID.
 */
bool Aggregate_UsesEveryValue(uint32_t reqflags);

/**
 * The all-values key through which FT.AGGREGATE reads every value of the
 * multi-value field `name` (see RLookup_GetKey_AllValues), added to `*loadKeys`
 * when new. NULL when `name` resolves as usual: in any other command
 * (Aggregate_UsesEveryValue), or when `name` is not such a field. Without
 * `loadKeys` only a coordinator gets the key, and its shards load it.
 */
const RLookupKey *Aggregate_GetAllValuesKey(RLookup *lookup, const char *name,
                                            const RLookupKey ***loadKeys, uint32_t reqflags);

/**
 * This helper function ensures that all of a reducer's arguments are consumed.
 * Otherwise, an error is raised to the user.
 */
int ReducerOpts_EnsureArgsConsumed(const ReducerOptions *options);

/**
 * True iff the current request is an internal continuation of a
 * coordinator-dispatched command (`QEXEC_F_INTERNAL` is set on
 * `ReducerOptions::reqflags`). Orthogonal to `is_local`: the
 * coordinator itself never has `QEXEC_F_INTERNAL` set.
 */
bool ReducerOpts_IsInternal(const ReducerOptions *options);

void *Reducer_BlkAlloc(Reducer *r, size_t elemsz, size_t absBlkSize);

Reducer *RDCRCount_New(const ReducerOptions *);
Reducer *RDCRSum_New(const ReducerOptions *);
Reducer *RDCRToList_New(const ReducerOptions *);
Reducer *RDCRMin_New(const ReducerOptions *);
Reducer *RDCRMax_New(const ReducerOptions *);
Reducer *RDCRAvg_New(const ReducerOptions *);
Reducer *RDCRCountNumbers_New(const ReducerOptions *);
Reducer *RDCRCountDistinct_New(const ReducerOptions *);
Reducer *RDCRCountDistinctish_New(const ReducerOptions *);
Reducer *RDCRQuantile_New(const ReducerOptions *);
Reducer *RDCRStdDev_New(const ReducerOptions *);
Reducer *RDCRFirstValue_New(const ReducerOptions *);
Reducer *RDCRRandomSample_New(const ReducerOptions *);
Reducer *RDCRHLL_New(const ReducerOptions *);
Reducer *RDCRHLLSum_New(const ReducerOptions *);
Reducer *RDCRCollect_New(const ReducerOptions *);

typedef Reducer *(*ReducerFactory)(const ReducerOptions *);
ReducerFactory RDCR_GetFactory(const char *name);

#ifdef __cplusplus
}
#endif
#endif

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include <result_processor.h>
#include <util/block_alloc.h>
#include <util/khash.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>

#include "value_ffi.h"
#include "search_result_ffi.h"
#include "pipeline/pipeline.h"
#include "query_memory.h"
#include "reducer.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "rlookup.h"
#include "rlookup_ffi.h"
#include "rmalloc.h"
#include "rqe_core.h"
#include "search_result.h"
#include "util/arr/arr.h"

/**
 * A group represents the allocated context of all reducers in a group, and the
 * selected values of that group.
 *
 * Because one of these is created for every single group (i.e. every single
 * unique key) we want to keep this quite small!
 */
typedef struct {
  /** Contains the selected 'out' values used by the reducers output functions */
  RLookupRow rowdata;

  /**
   * Contains the actual per-reducer data for the group, in an accumulating
   * fashion (e.g. how many records seen, and so on). This is created by
   * Reducer::NewInstance()
   */
  void *accumdata[0];
} Group;

#define kh_set(kname, hash, key, val)   \
  ({                                    \
    int ret;                            \
    k = kh_put(kname, hash, key, &ret); \
    kh_value(hash, k) = val;            \
    ret;                                \
  })

static const int khid = 33;
KHASH_MAP_INIT_INT64(khid, Group *);

#define GROUPER_NREDUCERS(g) (array_len((g)->reducers))
#define GROUP_BYTESIZE(parent) (sizeof(Group) + (sizeof(void *) * GROUPER_NREDUCERS(parent)))
#define GROUPS_PER_BLOCK 1024
#define GROUPER_NSRCKEYS(g) ((g)->nkeys)

/**
 * Per-key state while a row is added to its groups. An array value with more
 * than one element contributes each of its elements in turn; any other value
 * contributes itself, with an empty array standing for null and a single-element
 * array for its element.
 *
 * The array of an all-values key (RLOOKUP_F_ALLVALUES) holds every value of a
 * multi-value field, and contributes each distinct one once, so a document joins
 * each of its values' groups once.
 */
typedef struct {
  const RSValue *value;  // the value this key contributes, or its array
  const RSValue *deref;  // `value` dereferenced, except a single-element array's element (as-is)
  size_t fanout;         // how many values this key contributes; > 1 only for arrays
  size_t idx;            // which of them is currently selected
  uint64_t hash;         // hash of the selected values up to and including this key

  // For an all-values key: the distinct elements of its array, which the cursor
  // contributes instead of the array's own elements. Reused across rows.
  bool allValues;
  const RSValue **distinct;
  size_t distinctCap;
} GroupKeyCursor;

typedef struct Grouper {
  // Result processor base, for use in row processing
  ResultProcessor base;

  // Map of group_name => `Group` structure
  khash_t(khid) * groups;

  // Backing store for the groups themselves
  BlkAlloc groupsAlloc;

  /**
   * Keys to group by. Both srckeys and dstkeys are used because different lookups
   * are employed. The srckeys are the lookup keys for the properties as they
   * appear in the row received from the upstream processor, and the dstkeys are
   * the keys as they are expected in the output row.
   */
  const RLookupKey **srckeys;
  const RLookupKey **dstkeys;
  size_t nkeys;

  // Per-row scratch, one entry per key. Allocated once so that adding a row
  // needs no stack or allocations proportional to the number of keys.
  const RSValue **groupvals;
  GroupKeyCursor *cursors;

  // array of reducers
  Reducer **reducers;

  GroupByLimits groupByLimits;

  // Used for maintaining state when yielding groups
  khiter_t iter;
} Grouper;

static void setAggregateGroupLimitError(const Grouper *g) {
  QueryError_SetWithoutUserDataFmt(
      g->base.parent->err, QUERY_ERROR_CODE_LIMIT,
      "Aggregate GROUPBY exceeded MAX_AGGREGATE_GROUPS limit of %zu groups",
      g->groupByLimits.maxGroups);
}

/**
 * Create a new group. groupvals is the key of the group. This will be the
 * number of field arguments passed to GROUPBY, e.g.
 * GROUPBY 2 @foo @bar will have a `groupvals` of `{"foo", "bar"}`.
 *
 * These will be placed in the output row.
 */
static Group *createGroup(Grouper *g, const RSValue **groupvals, size_t ngrpvals) {
  size_t numReducers = array_len(g->reducers);
  size_t elemSize = GROUP_BYTESIZE(g);
  Group *group = BlkAlloc_Alloc(&g->groupsAlloc, elemSize, GROUPS_PER_BLOCK * elemSize);
  memset(group, 0, elemSize);
  group->rowdata = RLookupRow_New();

  for (size_t ii = 0; ii < numReducers; ++ii) {
    group->accumdata[ii] = g->reducers[ii]->NewInstance(g->reducers[ii]);
  }

  /** Initialize the row data! */
  for (size_t ii = 0; ii < ngrpvals; ++ii) {
    const RLookupKey *dstkey = g->dstkeys[ii];
    RLookup_WriteKey(dstkey, &group->rowdata, (RSValue *)groupvals[ii]);
  }
  return group;
}

static void moveGroupValues(const Grouper *g, Group *gr, SearchResult *r) {
  for (size_t ii = 0; ii < g->nkeys; ++ii) {
    const RLookupKey *dstkey = g->dstkeys[ii];
    RLookupRow_MoveDynamicKey(dstkey, &gr->rowdata, SearchResult_GetRowDataMut(r));
  }
}

static void cleanupGroup(Grouper *g, Group *gr) {
  RLookupRow_Reset(&gr->rowdata);
  for (size_t ii = 0; ii < GROUPER_NREDUCERS(g); ++ii) {
    Reducer *reducer = g->reducers[ii];
    if (reducer->FreeInstance) {
      reducer->FreeInstance(reducer, gr->accumdata[ii]);
    }
  }
}

static int Grouper_rpYield(ResultProcessor *base, SearchResult *r) {
  Grouper *g = (Grouper *)base;

  while (g->iter != kh_end(g->groups)) {
    if (!kh_exist(g->groups, g->iter)) {
      g->iter++;
      continue;
    }

    Group *gr = kh_value(g->groups, g->iter);
    moveGroupValues(g, gr, r);
    for (size_t ii = 0; ii < GROUPER_NREDUCERS(g); ++ii) {
      Reducer *rd = g->reducers[ii];
      RSValue *v = rd->Finalize(rd, gr->accumdata[ii]);
      RLookup_WriteOwnKey(rd->dstkey, SearchResult_GetRowDataMut(r), v);
    }
    cleanupGroup(g, gr);
    kh_del(khid, g->groups, g->iter);
    ++g->iter;
    return RS_RESULT_OK;
  }

  return RS_RESULT_EOF;
}

static void invokeReducers(Grouper *g, Group *gr, RLookupRow *srcrow, t_docId docId) {
  size_t nreducers = GROUPER_NREDUCERS(g);
  for (size_t ii = 0; ii < nreducers; ii++) {
    Reducer *r = g->reducers[ii];
    if (r->AddWithDocId) {
      r->AddWithDocId(r, gr->accumdata[ii], srcrow, docId);
    } else {
      r->Add(r, gr->accumdata[ii], srcrow);
    }
  }
}

/** Add the row to the group of the currently selected key values. */
static int addToGroup(Grouper *g, uint64_t hval, RLookupRow *res, t_docId docId) {
  Group *group = NULL;

  // Get or create the group
  khiter_t k = kh_get(khid, g->groups, hval);  // first have to get ieter
  if (k == kh_end(g->groups)) {                // k will be equal to kh_end if key not present
    if (kh_size(g->groups) >= g->groupByLimits.maxGroups) {
      setAggregateGroupLimitError(g);
      return RS_RESULT_ERROR;
    }
    group = createGroup(g, g->groupvals, GROUPER_NSRCKEYS(g));
    kh_set(khid, g->groups, hval, group);
  } else {
    group = kh_value(g->groups, k);
  }

  // send the result to the group and its reducers
  invokeReducers(g, group, res, docId);
  return RS_RESULT_OK;
}

/** The `idx`th value the array of key cursor `c` contributes. */
static const RSValue *cursorElement(const GroupKeyCursor *c, size_t idx) {
  return c->allValues ? c->distinct[idx] : RSValue_ArrayItem(c->deref, idx);
}

/**
 * The number of values the array of an all-values key cursor `c` contributes:
 * its distinct elements, collected into `c->distinct`.
 */
static size_t collectDistinct(GroupKeyCursor *c) {
  size_t len = RSValue_ArrayLen(c->deref);
  if (len > c->distinctCap) {
    c->distinct = rm_realloc(c->distinct, len * sizeof(*c->distinct));
    c->distinctCap = len;
  }
  return RSValue_ArrayDistinct(c->deref, c->distinct);
}

/** Select the `idx`th value of key `pos` and extend the hash of the selection. */
static void selectGroupValue(Grouper *g, size_t pos, size_t idx) {
  GroupKeyCursor *c = &g->cursors[pos];
  const RSValue *selected = c->value;
  const RSValue *hashed = c->deref;
  if (c->fanout > 1) {
    // Elements are hashed as-is, even arrays.
    selected = hashed = cursorElement(c, idx);
  }
  c->idx = idx;
  g->groupvals[pos] = selected;
  c->hash = RSValue_Hash(hashed, pos ? g->cursors[pos - 1].hash : 0);
}

/** Step to the next combination, last key fastest. False once all have been visited. */
static bool nextCombination(Grouper *g) {
  for (size_t pos = GROUPER_NSRCKEYS(g); pos-- > 0;) {
    GroupKeyCursor *c = &g->cursors[pos];
    if (c->idx + 1 < c->fanout) {
      selectGroupValue(g, pos, c->idx + 1);
      for (size_t k = pos + 1; k < GROUPER_NSRCKEYS(g); ++k) {
        selectGroupValue(g, k, 0);
      }
      return true;
    }
  }
  return false;
}

/**
 * Add the row to a group for each combination of its key values, i.e. each
 * element of the cartesian product of its array values.
 */
static int invokeGroupReducers(Grouper *g, RLookupRow *srcrow, t_docId docId) {
  const size_t nkeys = GROUPER_NSRCKEYS(g);
  size_t combinations = 1;

  // Select the first value of every key, chaining the hash as we go.
  for (size_t pos = 0; pos < nkeys; ++pos) {
    GroupKeyCursor *c = &g->cursors[pos];
    const RSValue *v = RLookupRow_Get(g->srckeys[pos], srcrow);
    c->value = v ? v : RSValue_NullStatic();
    c->deref = RSValue_Dereference(c->value);
    c->fanout = 1;
    if (RSValue_IsArray(c->deref)) {
      size_t len = c->allValues ? collectDistinct(c) : RSValue_ArrayLen(c->deref);
      if (len > 1) {
        if (combinations > g->groupByLimits.maxGroups / len) {
          setAggregateGroupLimitError(g);
          return RS_RESULT_ERROR;
        }
        combinations *= len;
        c->fanout = len;
      } else {
        // An empty array groups as null, a single element as itself (as-is).
        c->value = c->deref = len ? cursorElement(c, 0) : RSValue_NullStatic();
      }
    }
    selectGroupValue(g, pos, 0);
  }

  // Rows without multi-valued keys belong to one group, so skip the scan for more.
  do {
    // The array values of one row can reach up to maxGroups groups, new or existing, before the
    // per-row check.
    if (combinations > 1 && g->base.parent->limits &&
        QueryMemory_Checkpoint(g->base.parent->limits)) {
      RP_EndRowSourceOnStop(g->base.parent);
      return RS_RESULT_STOPPED;
    }
    int rc = addToGroup(g, nkeys ? g->cursors[nkeys - 1].hash : 0, srcrow, docId);
    if (rc != RS_RESULT_OK) {
      return rc;
    }
  } while (combinations > 1 && nextCombination(g));
  return RS_RESULT_OK;
}

static int Grouper_rpAccum(ResultProcessor *base, SearchResult *res) {
  Grouper *g = (Grouper *)base;
  uint32_t chunkLimit = base->parent->resultLimit;
  base->parent->resultLimit = UINT32_MAX; // we want to accumulate all the results
  int rc;

  while ((rc = base->upstream->Next(base->upstream, res)) == RS_RESULT_OK) {
    rc = invokeGroupReducers(g, SearchResult_GetRowDataMut(res), SearchResult_GetDocId(res));
    SearchResult_Clear(res);
    if (rc == RS_RESULT_OK && base->parent->limits &&
        QueryMemory_Checkpoint(base->parent->limits)) {
      // No partial groups: like a timeout, the stop yields none, and Grouper_rpFree frees them.
      RP_EndRowSourceOnStop(base->parent);
      rc = RS_RESULT_STOPPED;
    }
    if (rc != RS_RESULT_OK) {
      break;
    }
  }
  base->parent->resultLimit = chunkLimit; // restore the limit
  if (rc == RS_RESULT_EOF) {
    base->Next = Grouper_rpYield;
    base->parent->totalResults = kh_size(g->groups);
    // Group count doesn't include rows the loader dropped upstream; clear the skip
    // correction so it isn't subtracted from it at reply time.
    base->parent->skippedResults = 0;
    g->iter = kh_begin(khid);
    return Grouper_rpYield(base, res);
  }
  if (rc == RS_RESULT_STOPPED && base->parent->limits &&
      QueryRequestLimits_IsMemoryStopped(base->parent->limits)) {
    // No group is replied, so none is counted either.
    base->parent->totalResults = 0;
    base->parent->skippedResults = 0;
  }
  return rc;
}

static void Grouper_rpFree(ResultProcessor *grrp) {
  Grouper *g = (Grouper *)grrp;
  if (kh_size(g->groups) > 0) {
    for (khiter_t iter = kh_begin(g->groups); iter != kh_end(g->groups); ++iter) {
      if (kh_exist(g->groups, iter)) {
        cleanupGroup(g, kh_value(g->groups, iter));
      }
    }
  }
  kh_destroy(khid, g->groups);
  BlkAlloc_FreeAll(&g->groupsAlloc, NULL, NULL, 0);

  for (size_t i = 0; i < GROUPER_NREDUCERS(g); i++) {
    g->reducers[i]->Free(g->reducers[i]);
  }
  if (g->reducers) {
    array_free(g->reducers);
  }
  rm_free(g->srckeys);
  rm_free(g->dstkeys);
  rm_free(g->groupvals);
  for (size_t i = 0; i < GROUPER_NSRCKEYS(g); i++) {
    rm_free(g->cursors[i].distinct);
  }
  rm_free(g->cursors);
  rm_free(g);
}

void Grouper_Free(Grouper *g) {
  g->base.Free(&g->base);
}

Grouper *Grouper_New(const RLookupKey **srckeys, const RLookupKey **dstkeys, size_t nkeys,
                     GroupByLimits groupByLimits) {
  Grouper *g = rm_calloc(1, sizeof(*g));
  BlkAlloc_Init(&g->groupsAlloc);
  g->groups = kh_init(khid);

  g->nkeys = nkeys;
  g->groupByLimits = groupByLimits;
  if (nkeys) {
    g->srckeys = rm_malloc(nkeys * sizeof(*g->srckeys));
    g->dstkeys = rm_malloc(nkeys * sizeof(*g->dstkeys));
    memcpy(g->srckeys, srckeys, nkeys * sizeof(*g->srckeys));
    memcpy(g->dstkeys, dstkeys, nkeys * sizeof(*g->dstkeys));
    g->groupvals = rm_malloc(nkeys * sizeof(*g->groupvals));
    g->cursors = rm_calloc(nkeys, sizeof(*g->cursors));
    for (size_t i = 0; i < nkeys; i++) {
      g->cursors[i].allValues = RLookupKey_GetFlags(srckeys[i]) & RLOOKUP_F_ALLVALUES;
    }
  }

  g->base.type = RP_GROUP;
  g->base.Next = Grouper_rpAccum;
  g->base.Free = Grouper_rpFree;
  return g;
}

void Grouper_AddReducer(Grouper *g, Reducer *r, RLookupKey *dstkey) {
  Reducer **rpp = array_ensure_tail(&g->reducers, Reducer *);
  *rpp = r;
  r->dstkey = dstkey;
}

ResultProcessor *Grouper_GetRP(Grouper *g) {
  return &g->base;
}

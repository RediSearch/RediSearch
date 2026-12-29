/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#ifndef INDEX_LOADING_H__
#define INDEX_LOADING_H__

#include <stdbool.h>

#include "query_error.h"
#include "query_node.h"

/* Index loading: the `$yield_value_as` query attribute names the value a NUMERIC or TAG
 * clause matched, so the pipeline reads it as a field of each result instead of
 * loading it from the document. An unstable feature, gated on
 * `search-enable-unstable-features`.
 *
 * A loading node carries `QueryNodeFlags_LoadsValueAs` and stores the alias on its
 * `opts.distField`; query evaluation reserves a yield request under it. A NUMERIC
 * clause's iterator is wrapped so each hit carries the value; a TAG clause marks
 * its readers' query terms, and the value is read off the hit tree. */

#define YIELD_VALUE_ATTR "yield_value_as"

/* Apply `$yield_value_as` to `qn`, taking ownership of the attribute's value on success.
 * Returns 1 on success, 0 with `status` set otherwise. */
int IndexLoading_ApplyAlias(QueryNode *qn, QueryAttribute *attr, QueryError *status);

/* Whether `qn` loads a value through `$yield_value_as`. */
static inline bool IndexLoading_NodeLoads(const QueryNode *qn) {
  return qn->opts.flags & QueryNodeFlags_LoadsValueAs;
}

/* Whether a node of the tree under `root` loads a value through `$yield_value_as`. */
bool IndexLoading_TreeLoads(QueryNode *root);

/* Whether a TAG node of the tree under `root` loads its value through `$yield_value_as`, which the
 * pipeline then reads off the hit tree. */
bool IndexLoading_TreeLoadsTag(QueryNode *root);

#endif  // INDEX_LOADING_H__

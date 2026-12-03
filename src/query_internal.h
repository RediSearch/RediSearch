/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef QUERY_INTERNAL_H
#define QUERY_INTERNAL_H

#include <stdlib.h>
#include <query_error.h>
#include <query_node.h>
#include <query_types.h>
#include "query_param.h"
#include "vector_index.h"
#include "geometry_index.h"
#include "query_ctx.h"

#ifdef __cplusplus
extern "C" {
#endif
  typedef struct QueryParseCtx {
  const char *raw;
  size_t len;

  // the token count
  size_t numTokens;

  // the param count
  size_t numParams;

  // Index spec
  RedisSearchCtx *sctx;

  // query root
  QueryNode *root;

  const RSSearchOptions *opts;

  QueryError *status;

  // Unescaped copies of escaped field names (an array), so the parser never writes into `raw`.
  // They stay valid until QueryParseCtx_Cleanup.
  char **unescapedNames;

  // The NESTED field of the `@field:( … )` group being parsed, whose sub-fields the field names
  // inside it resolve to; NULL outside a group, and without a spec.
  const FieldSpec *nestedField;
  // Whether a `@field:( … )` group is being parsed, with or without a spec.
  bool inNestedGroup;

  #ifdef PARSER_DEBUG
  FILE *trace_log;
  #endif

} QueryParseCtx;

#define QPCTX_ISOK(qpctx) (!QueryError_HasError((qpctx)->status))

/* Whether `@name`, the field name at `[name, name + len)` (still escaped) followed by the query
 * text `[after, end)`, opens a group on a NESTED field: `ENABLE_UNSTABLE_FEATURES` is on, the
 * text goes on with `:(` (spaces allowed around the colon), and the field is NESTED. Without a
 * spec, the group names a field instead, which only a NESTED group can. */
bool QueryParseCtx_OpensNestedGroup(const QueryParseCtx *q, const char *name, size_t len,
                                    const char *after, const char *end);

/* Whether `@name` (still escaped) names a COMPOUND field of the spec. False without a spec. */
bool QueryParseCtx_NamesCompoundField(const QueryParseCtx *q, const char *name, size_t len);

/* Drop the backslashes escaping punctuation or spaces in the field name `[s, s + sz)`, in place.
 * Returns the new length. */
size_t QueryParse_UnescapeFieldName(char *s, size_t sz);

// Release what the parse allocated for its own use; the resulting AST does not depend on it.
void QueryParseCtx_Cleanup(QueryParseCtx *q);

struct QueryAST;
struct NumericFilter;
struct GeoFilter;

// TODO: These APIs are helpers for the generated parser. They belong in the
// bowels of the actual parser, and should probably be a macro!

QueryNode *NewQueryNode(QueryNodeType type);
QueryNode *NewQueryNodeChildren(QueryNodeType type, QueryNode **children, size_t n);

QueryNode *NewTokenNode(QueryParseCtx *q, const char *s, size_t len);
QueryNode *NewTokenNodeExpanded(struct QueryAST *q, const char *s, size_t len, RSTokenFlags flags);
QueryNode *NewPhraseNode(int exact);

#define NewUnionNode() NewQueryNode(QN_UNION)
#define NewWildcardNode() NewQueryNode(QN_WILDCARD)
#define NewNotNode(child) NewQueryNodeChildren(QN_NOT, &child, 1)
#define NewOptionalNode(child) NewQueryNodeChildren(QN_OPTIONAL, &child, 1)

QueryNode *NewPrefixNode_WithParams(QueryParseCtx *q, QueryToken *qt, bool prefix, bool suffix);
QueryNode *NewFuzzyNode_WithParams(QueryParseCtx *q, QueryToken *qt, int maxDist);
QueryNode *NewNumericNode(QueryParam *p, const FieldSpec *fs);
/* A `@field[key]…:[min max]` condition on a COMPOSITE field: `numKeys` bracket tokens and the
 * range `p`, which this takes over. `fs` is NULL when parsing without a spec. */
QueryNode *NewCompositeNode_WithParams(QueryParseCtx *q, QueryToken *keys, size_t numKeys,
                                       QueryParam *p, const FieldSpec *fs);
QueryNode *NewGeometryNode_FromWkt_WithParams(struct QueryParseCtx *q, const char *predicate, size_t len, QueryToken *wkt);
QueryNode *NewGeofilterNode(QueryParam *p);
QueryNode *NewVectorNode_WithParams(struct QueryParseCtx *q, VectorQueryType type, QueryToken *value, QueryToken *vec);
QueryNode *NewTagNode(const FieldSpec *fs);
/* A group on the NESTED field `fs`, `NULL` without a spec, around `inner`. */
QueryNode *NewNestedNode(const FieldSpec *fs, QueryNode *inner);
QueryNode *NewWildcardNode_WithParams(QueryParseCtx *q, QueryToken *qt);
QueryNode *NewMissingNode(const FieldSpec *fs);
QueryNode *NewSparseVectorNode_WithParams(QueryParseCtx *q, const FieldSpec *field,
                                          QueryToken *vec);

/* Build a `QN_LEXRANGE` node bounded on exactly one side.
 *
 * `lower` selects which side `bound` bounds - the range's beginning when true,
 * its end when false - and `inclusive` whether the bound itself is in range.
 * `bound` may be a literal or a query parameter (`QT_PARAM_TERM_CASE`), in which
 * case the node carries a parameter resolved before evaluation. */
QueryNode *NewLexRangeNode_WithParams(QueryParseCtx *q, QueryToken *bound, bool lower,
                                      bool inclusive);

QueryNode *NewTokenNode_WithParams(QueryParseCtx *q, QueryToken *qt);
void QueryNode_InitParams(QueryNode *n, size_t num);
bool QueryNode_SetParam(QueryParseCtx *q, Param *target_param, void *target_value,
                        size_t *target_len, QueryToken *source);

void QueryNode_SetFieldMask(QueryNode *n, t_fieldMask mask);

/* Free the query node and its children recursively */
void QueryNode_Free(QueryNode *n);

#ifdef __cplusplus
}
#endif

#endif

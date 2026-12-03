/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#pragma once

#include <stdlib.h>
#include "query_types.h"
#include "redisearch.h"
#include "redismodule.h"
#include "hiredis/sds.h"
#include "param.h"

typedef struct QueryError QueryError;

struct FieldSpec; // forward declaration


struct RSQueryNode;
struct numericFilter;
struct geoFilter;
struct idFilter;


/* A phrase node represents a list of nodes with intersection between them, or a phrase in the case
 * of several token nodes. */
typedef struct {
  int exact;
} QueryPhraseNode;

/**
 * Query node used when the query is effectively null but not invalid. This
 * might happen as a result of a query containing only stopwords.
 */
typedef struct {
  int dummy;
} QueryNullNode;

/* The `subField` of a tag or numeric node outside a NESTED group. */
#define NESTED_NO_SUB_FIELD UINT8_MAX

typedef struct {
  t_fieldIndex fieldIndex;      // stable index of the tag field into IndexSpec.fields; re-derive
                                 // the FieldSpec* from this at evaluation time - a pointer captured
                                 // at parse time may already be freed by then
  uint8_t subField;  // under a QN_NESTED node, where `fieldIndex` names the NESTED
                     // field: the sub-field read, as a position in its definition;
                     // NESTED_NO_SUB_FIELD elsewhere
} QueryTagNode;

/* A token node is a terminal, single term/token node. An expansion of synonyms is represented by a
 * Union node with several token nodes. A token can have private metadata written by expanders or
 * tokenizers. Later this gets passed to scoring functions in a Term object. See RSIndexRecord */
typedef RSToken QueryTokenNode;

typedef struct {
  RSToken tok;
  bool prefix;
  bool suffix;
} QueryPrefixNode;

typedef struct {
  RSToken tok;
  int maxDist;
} QueryFuzzyNode;

/* A node with a numeric filter */
typedef struct {
  struct NumericFilter *nf;
  uint8_t subField;  // under a QN_NESTED node, as in QueryTagNode
} QueryNumericNode;

/* One bracket of a `@field[tag]...:[min max]` condition: a TAG value, as typed (still escaped) or as
 * a parameter resolved to. NUL-terminated, owned by the node. */
typedef struct {
  char *str;
  size_t len;
} QueryCompositeTag;

/* A `@field[tag][tag]:[min max]` node: the records of a COMPOSITE field whose TAG attributes equal
 * `tags`, in schema order, and whose number is in the filter's range. The tags are kept small and on
 * the heap so that the node union does not grow. */
typedef struct {
  struct NumericFilter *nf;  // the range; `nf->fieldIndex` is the COMPOSITE field
  QueryCompositeTag *tags;
  uint8_t numTags;
} QueryCompositeNode;
/* A `@field:( … )` group on a NESTED field: its only child is the inner expression, whose
 * QN_TAG and QN_NUMERIC leaves read the field's sub-fields. A document matches when one element
 * matches the whole inner expression. */
typedef struct {
  t_fieldIndex fieldIndex;  // the NESTED field, as in QueryTagNode
  bool hasTagTerminal;
  // The numeric filters evaluation builds for the group's terminals, an `arr`. They belong to the
  // node, and so live as long as the AST, which outlives the iterators reading them.
  struct NumericFilter **filters;
} QueryNestedNode;

typedef struct {
  struct GeoFilter *gf;
} QueryGeofilterNode;

typedef struct {
  struct GeometryQuery *geomq;
} QueryGeometryNode;

typedef struct {
  struct VectorQuery *vq;
} QueryVectorNode;

typedef struct {
  /* The key names: a borrowed window into the request's held argv (see
   * QueryRequestArgs.argv), which outlives the AST. Not owned. */
  RedisModuleString **keys;
  // Pre-resolved document IDs (for SearchDisk, resolved on main thread)
  t_docId *docIds;
  size_t len;
} QueryIdFilterNode;

/* Bounds are NUL-terminated, which is the whole of them: the indexer files a
 * value under its up-to-NUL prefix, so a bound cannot usefully outlast one. */
typedef struct {
  char *begin;
  bool includeBegin;
  char *end;
  bool includeEnd;
} QueryLexRangeNode;

typedef struct {
  RSToken tok;
} QueryVerbatimNode;

typedef struct {
  t_fieldIndex fieldIndex;  // stable index of the field being tested into IndexSpec.fields;
                            // re-derive the FieldSpec* from this at evaluation time - a
                            // pointer captured at parse time may already be freed by then
} QueryMissingNode;

/* A `@field:[SPARSE $param]` node: the query vector of a sparse vector field. */
typedef struct {
  t_fieldIndex fieldIndex;  // stable index of the sparse vector field into IndexSpec.fields;
                            // re-derive the FieldSpec* from this at evaluation time
  const char *blob;         // the query vector, as the HASH value encoding; borrowed from the
                            // request's PARAMS, which outlive the AST
  size_t blobLen;
} QuerySparseVectorNode;

/* Query attribute is a dynamic attribute that can be applied to any query node.
 * Currently supported are `weight`, `slop`, and `inorder`.
 */
typedef struct {
  const char *name;
  size_t namelen;
  const char *value;
  size_t vallen;
} QueryAttribute;

/* Define the attributes' names */
#define YIELD_DISTANCE_ATTR "yield_distance_as"
#define YIELD_SCORE_ATTR "yield_score_as"
#define SLOP_ATTR "slop"
#define INORDER_ATTR "inorder"
#define WEIGHT_ATTR "weight"
#define PHONETIC_ATTR "phonetic"
#define SHARD_K_RATIO_ATTR "shard_k_ratio"


typedef QueryNullNode QueryUnionNode, QueryNotNode, QueryOptionalNode;

/* QueryNode represents any query node in the query tree. It has a type to resolve which node it
 * is, and a union of all possible nodes  */
typedef struct RSQueryNode {
  union {
    QueryVectorNode vn;
    QueryPhraseNode pn;
    QueryTokenNode tn;
    QueryUnionNode un;
    QueryNumericNode nn;
    QueryCompositeNode cn;
    QueryGeofilterNode gn;
    QueryGeometryNode gmn;
    QueryIdFilterNode fn;
    QueryNotNode inverted;
    QueryOptionalNode opt;
    QueryPrefixNode pfx;
    QueryTagNode tag;
    QueryFuzzyNode fz;
    QueryLexRangeNode lxrng;
    QueryVerbatimNode verb;
    QueryMissingNode miss;
    QuerySparseVectorNode svn;
    QueryNestedNode nested;
  };

  /* The node type, for resolving the union access */
  QueryNodeType type;
  QueryNodeOptions opts;

  /* Parameters data, also pointing to the target fields in the appropriate struct in the union above */
  Param *params;

  struct RSQueryNode **children;
} QueryNode;

int QueryNode_ApplyAttributes(QueryNode *qn, QueryAttribute *attr, size_t len, QueryError *status);

/* Hand `nf`, allocated with `NewNumericFilter`, to the QN_NESTED node `qn`, which frees it. */
void QueryNestedNode_AddFilter(QueryNode *qn, struct NumericFilter *nf);

void QueryNode_AddChildren(QueryNode *parent, QueryNode **children, size_t n);
void QueryNode_AddChild(QueryNode *parent, QueryNode *child);
void QueryNode_ClearChildren(QueryNode *parent, int shouldFree);

/*
 * Substitute parameters with actual values
 * If a parameters is missing, has wrong kind, or the resulting value is invalid
 * Returns REDISMODULE_ERR
 * Otherwise, returns REDISMODULE_OK
 */
int QueryNode_EvalParamsCommon(dict *params, QueryNode *node, unsigned int dialectVersion, QueryError *status);

#define QueryNode_NumChildren(qn) ((qn)->children ? array_len((qn)->children) : 0)
#define QueryNode_GetChild(qn, ix) (QueryNode_NumChildren(qn) > ix ? (qn)->children[ix] : NULL)

#define QueryNode_NumParams(qn) ((qn)->params ? array_len((qn)->params) : 0)
#define QueryNode_GetParam(qn, ix) (QueryNode_NumParams(qn) > ix ? (qn)->params[ix] : NULL)

typedef int (*QueryNode_ForEachCallback)(QueryNode *node, QueryNode *q, void *ctx);
int QueryNode_ForEach(QueryNode *q, QueryNode_ForEachCallback callback, void *ctx, int reverse);

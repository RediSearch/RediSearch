/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <ctype.h>
#include <limits.h>
#include <strings.h>

#ifdef ENABLE_ASSERT
#include "debug_commands.h" // IWYU pragma: keep
#endif

#include "geo_index.h"
#include "query.h"
#include "doc_id_meta.h"
#include "config.h"
#include "query_error_ffi.h"
#include "redis_index.h"
#include "iterators_ffi.h"
#include "query_eval_ffi.h"
#include "trie/trie.h"
#include "triemap_ffi.h"
#include "extension.h"
#include "hiredis/sds.h"
#include "tag_index.h"
#include "numeric_filter.h"
#include "util/strconv.h"
#include "rmutil/rm_assert.h"
#include "query_internal.h"
#include "index_loading.h"
#include "aggregate/aggregate.h"
#include "suffix.h"
#include "search_disk.h"
#include "shard_window_ratio.h"
#include "vecsim/query_results.h"
#include "vecsim/vec_sim_common.h"
#include "aggregate/reducer.h"
#include "doc_table.h"
#include "field_spec.h"
#include "geometry/geometry_types.h"
#include "geometry_index.h"
#include "obfuscation/hidden.h"
#include "param.h"
#include "query_flags.h"
#include "query_param.h"
#include "query_parser/tokenizer.h"
#include "redisearch.h"
#include "redismodule.h"
#include "rmalloc.h"
#include "rqe_iterator_type.h"
#include "trie/levenshtein.h"
#include "trie/rune_util.h"
#include "trie/trie_node.h"
#include "types_ffi.h"
#include "util/arr/arr.h"
#include "util/stringify.h"
#include "vector_index.h"
#include "wildcard/wildcard.h"

#define EFFECTIVE_FIELDMASK(q_, qn_) ((qn_)->opts.fieldMask & (q)->opts->fieldmask)

static void QueryTokenNode_Free(QueryTokenNode *tn) {
  if (tn->str) rm_free(tn->str);
}

static void QueryGeometryNode_Free(QueryGeometryNode *geom) {
  if (geom->geomq) {
    GeometryQuery_Free(geom->geomq);
    geom->geomq = NULL;
  }
}

static void QueryLexRangeNode_Free(QueryLexRangeNode *lx) {
  if (lx->begin) rm_free(lx->begin);
  if (lx->end) rm_free(lx->end);
}

static void QueryVectorNode_Free(QueryVectorNode *vn) {
  if (vn->vq) {
    VectorQuery_Free(vn->vq);
    vn->vq = NULL;
  }
}

void QueryNode_Free(QueryNode *n) {
  if (!n) return;

  if (n->children) {
    for (size_t ii = 0; ii < QueryNode_NumChildren(n); ++ii) {
      QueryNode_Free(n->children[ii]);
    }
    array_free(n->children);
    n->children = NULL;
  }

  if (n->params) {
    array_free(n->params);
    n->params = NULL;
  }
  if (n->opts.distField) {
    rm_free(n->opts.distField);
  }

  switch (n->type) {
    case QN_TOKEN:
      QueryTokenNode_Free(&n->tn);
      break;
    case QN_NUMERIC:
      NumericFilter_Free((void *)n->nn.nf);
      break;
    case QN_COMPOSITE:
      NumericFilter_Free((void *)n->cn.nf);
      for (size_t i = 0; i < n->cn.numTags; i++) {
        rm_free(n->cn.tags[i].str);
      }
      rm_free(n->cn.tags);
      break;
    case QN_PREFIX:
      QueryTokenNode_Free(&n->pfx.tok);
      break;
    case QN_GEO:
      if (n->gn.gf) {
        GeoFilter_Free((void *)n->gn.gf);
      }
      break;
    case QN_FUZZY:
      QueryTokenNode_Free(&n->fz.tok);
      break;
    case QN_LEXRANGE:
      QueryLexRangeNode_Free(&n->lxrng);
      break;
    case QN_VECTOR:
      QueryVectorNode_Free(&n->vn);
      break;
    case QN_WILDCARD_QUERY:
      QueryTokenNode_Free(&n->verb.tok);
      break;
    case QN_GEOMETRY:
      QueryGeometryNode_Free(&n->gmn);
      break;
    case QN_IDS:
      // fn.keys is a borrowed window into the request's held argv; not freed here
      if (n->fn.docIds) {
        rm_free(n->fn.docIds);
        n->fn.docIds = NULL;
      }
      break;
    case QN_NESTED:
      for (uint32_t i = 0; i < array_len(n->nested.filters); i++) {
        NumericFilter_Free(n->nested.filters[i]);
      }
      array_free(n->nested.filters);
      break;
    case QN_SPARSE_VECTOR:  // the blob is borrowed from the request's PARAMS
    case QN_MISSING:
    case QN_WILDCARD:
    case QN_TAG:
    case QN_UNION:
    case QN_NOT:
    case QN_OPTIONAL:
    case QN_NULL:
    case QN_PHRASE:
      break;
    case QN_MAX: // LCOV_EXCL_LINE — exhaustive switch: all valid QN types handled above
      RS_ABORT("Invalid query node type"); // LCOV_EXCL_LINE
  }
  rm_free(n);
}

QueryNode *NewQueryNode(QueryNodeType type) {
  QueryNode *s = rm_calloc(1, sizeof(QueryNode));
  s->type = type;
  s->opts = (QueryNodeOptions){
    .fieldMask = RS_FIELDMASK_ALL,
    .flags = 0,
    .maxSlop = -1,
    .inOrder = 0,
    .weight = 1,
    .explicitWeight = false,
    .distField = NULL,
  };
  return s;
}

QueryNode *NewQueryNodeChildren(QueryNodeType type, QueryNode **children, size_t n) {
  QueryNode *ret = NewQueryNode(type);
  ret->children = array_ensure_append(ret->children, children, n, QueryNode *);
  return ret;
}

QueryNode *NewTokenNodeExpanded(QueryAST *q, const char *s, size_t len, RSTokenFlags flags) {
  QueryNode *ret = NewQueryNode(QN_TOKEN);
  q->numTokens++;
  ret->tn = (QueryTokenNode){
    .str = (char *)s,
    .len = len,
    .expanded = 1,
    .flags = flags,
  };
  return ret;
}

QueryNode *NewTokenNode(QueryParseCtx *q, const char *s, size_t len) {
  if (len == (size_t)-1) {
    len = strlen(s);
  }

  QueryNode *ret = NewQueryNode(QN_TOKEN);
  q->numTokens++;

  ret->tn = (QueryTokenNode){.str = (char *)s, .len = len, .expanded = 0, .flags = 0};
  return ret;
}

QueryNode *NewTokenNode_WithParams(QueryParseCtx *q, QueryToken *qt) {
  QueryNode *ret = NewQueryNode(QN_TOKEN);
  q->numTokens++;

  if (qt->type == QT_TERM || qt->type == QT_TERM_CASE || qt->type == QT_NUMERIC
      || qt->type == QT_SIZE) {
    char *s;
    size_t len;
    if (qt->type == QT_TERM) {
      s = rm_normalize(qt->s, qt->len);
      len = strlen(s);
    } else {
      s = rm_strndup(qt->s, qt->len);
      len = qt->len;
    }
    ret->tn = (QueryTokenNode){.str = s, .len = len, .expanded = 0, .flags = 0};
    // Do not expand numbers
    if(qt->type == QT_NUMERIC || qt->type == QT_SIZE) {
        ret->opts.flags |= QueryNode_Verbatim;
    }
  } else {
    ret->tn = (QueryTokenNode){.str = NULL, .len = 0, .expanded = 0, .flags = 0};
    QueryNode_InitParams(ret, 1);
    QueryNode_SetParam(q, &ret->params[0], &ret->tn.str, &ret->tn.len, qt);
  }
  return ret;
}

void QueryNode_InitParams(QueryNode *n, size_t num) {
  n->params = array_newlen(Param, num);
  memset(n->params, 0, sizeof(*n->params) * num);
}

bool QueryNode_SetParam(QueryParseCtx *q, Param *target_param, void *target_value,
                        size_t *target_len, QueryToken *source) {
  return QueryParam_SetParam(
    q, target_param, target_value, target_len,
    source); //FIXME: Move to a common location for QueryNode and QueryParam
}

QueryNode *NewPrefixNode_WithParams(QueryParseCtx *q, QueryToken *qt, bool prefix, bool suffix) {
  QueryNode *ret = NewQueryNode(QN_PREFIX);
  ret->pfx.prefix = prefix;
  ret->pfx.suffix = suffix;
  q->numTokens++;
  if (qt->type == QT_TERM) {
    char *s = rm_strndup_unescape(qt->s, qt->len);
    ret->pfx.tok = (RSToken){.str = s, .len = strlen(s), .expanded = 0, .flags = 0};
  } else {
    assert (qt->type == QT_PARAM_TERM);
    QueryNode_InitParams(ret, 1);
    QueryNode_SetParam(q, &ret->params[0], &ret->pfx.tok.str, &ret->pfx.tok.len, qt);
  }
  return ret;
}

QueryNode *NewWildcardNode_WithParams(QueryParseCtx *q, QueryToken *qt) {
  QueryNode *ret = NewQueryNode(QN_WILDCARD_QUERY);
  q->numTokens++;
  if (qt->type == QT_WILDCARD) {
    // ensure str is NULL terminated
    char *s = rm_malloc(qt->len + 1);
    memcpy(s, qt->s, qt->len);
    s[qt->len] = '\0';
    ret->verb.tok = (RSToken){.str = s, .len = qt->len, .expanded = 0, .flags = 0};
  } else {
    RS_ASSERT(qt->type == QT_PARAM_WILDCARD);
    QueryNode_InitParams(ret, 1);
    QueryNode_SetParam(q, &ret->params[0], &ret->verb.tok.str, &ret->verb.tok.len, qt);
    ret->params[0].type = PARAM_WILDCARD;
  }
  return ret;
}

QueryNode *NewFuzzyNode_WithParams(QueryParseCtx *q, QueryToken *qt, int maxDist) {
  // The distance sizes a stack array in the edit-distance automaton
  // (`SparseAutomaton_Start`), so an out-of-range one is undefined behaviour
  // rather than an empty expansion. The grammar only ever spells 1, 2 or 3.
  RS_ASSERT(maxDist >= 0 && maxDist <= MAX_LEV_DISTANCE);
  QueryNode *ret = NewQueryNode(QN_FUZZY);
  q->numTokens++;

  if (qt->type == QT_TERM || qt->type == QT_NUMERIC || qt->type == QT_SIZE) {
    char *s = rm_normalize(qt->s, qt->len);
    ret->fz = (QueryFuzzyNode){
      .tok =
          (RSToken){
            .str = (char *)s,
            .len = strlen(s),
            .expanded = 0,
            .flags = 0,
            },
      .maxDist = maxDist,
    };
  } else {
    ret->fz.maxDist = maxDist;
    RS_ASSERT(qt->type == QT_PARAM_TERM);
    QueryNode_InitParams(ret, 1);
    QueryNode_SetParam(q, &ret->params[0], &ret->fz.tok.str, &ret->fz.tok.len, qt);
  }
  return ret;
}

QueryNode *NewPhraseNode(int exact) {
  QueryNode *ret = NewQueryNode(QN_PHRASE);
  ret->pn.exact = exact;
  return ret;
}

QueryNode *NewTagNode(const FieldSpec *field) {
  QueryNode *ret = NewQueryNode(QN_TAG);
  // The legacy (v1) grammar creates a placeholder node with `field == NULL` and
  // fills in `tag.fieldIndex` once it resolves the field itself.
  ret->tag.fieldIndex = field ? field->index : RS_INVALID_FIELD_INDEX;
  ret->tag.subField = NESTED_NO_SUB_FIELD;
  return ret;
}

/* The name of the field a leaf reads: `items.color` for the sub-field of a NESTED field. */
static sds appendFieldName(sds s, const FieldSpec *fs, uint8_t subField) {
  s = sdscat(s, HiddenString_GetUnsafe(fs->fieldName, NULL));
  if (FIELD_IS(fs, INDEXFLD_T_NESTED) && subField < fs->nestedOpts.def->numSubFields) {
    s = sdscatprintf(s, ".%s", fs->nestedOpts.def->subFields[subField].name);
  }
  return s;
}

size_t QueryParse_UnescapeFieldName(char *s, size_t sz) {
  char *dst = s;
  const char *src = s;
  const char *end = s + sz;
  while (src < end) {
    if (*src == '\\' && src + 1 < end &&
        (ispunct((unsigned char)src[1]) || isspace((unsigned char)src[1]))) {
      ++src;
      continue;
    }
    *dst++ = *src++;
  }
  return (size_t)(dst - s);
}

/* Whether the group whose text starts at `p`, just after its `(`, names a field before its `)`,
 * outside quotes and escapes. A text group never does, so a group that does can only be a NESTED
 * one. */
static bool groupNamesAField(const char *p, const char *end) {
  int depth = 1;
  while (p < end) {
    char c = *p++;
    if (c == '\\') {
      if (p < end) p++;
    } else if (c == '"' || c == '\'') {
      while (p < end && *p != c) {
        p += (*p == '\\' && p + 1 < end) ? 2 : 1;
      }
      if (p < end) p++;
    } else if (c == '(') {
      depth++;
    } else if (c == ')') {
      if (--depth == 0) return false;
    } else if (c == '@') {
      return true;
    }
  }
  return false;
}

bool QueryParseCtx_OpensNestedGroup(const QueryParseCtx *q, const char *name, size_t len,
                                    const char *after, const char *end) {
  if (!RSGlobalConfig.enableUnstableFeatures) {
    return false;
  }
  // `:(`, as the lexer would read it: spaces between the tokens are skipped. Checked first, as it
  // rules out most field names without a lookup.
  const char *p = after;
  while (p < end && isspace((unsigned char)*p)) p++;
  if (p == end || *p++ != ':') return false;
  while (p < end && isspace((unsigned char)*p)) p++;
  if (p == end || *p++ != '(') return false;
  if (!q->sctx || !q->sctx->spec) {
    // The coordinator parses some queries without a spec, so it cannot look the field up.
    return groupNamesAField(p, end);
  }
  return QueryParseCtx_NamesCompoundField(q, name, len);
}

bool QueryParseCtx_NamesCompoundField(const QueryParseCtx *q, const char *name, size_t len) {
  if (!q->sctx || !q->sctx->spec) {
    return false;
  }
  const FieldSpec *fs;
  if (memchr(name, '\\', len)) {
    char *unescaped = rm_strndup(name, len);
    size_t unescapedLen = QueryParse_UnescapeFieldName(unescaped, len);
    fs = IndexSpec_GetFieldWithLength(q->sctx->spec, unescaped, unescapedLen);
    rm_free(unescaped);
  } else {
    fs = IndexSpec_GetFieldWithLength(q->sctx->spec, name, len);
  }
  return fs && FIELD_IS(fs, INDEXFLD_T_NESTED);
}

QueryNode *NewNestedNode(const FieldSpec *fs, QueryNode *inner) {
  QueryNode *ret = NewQueryNode(QN_NESTED);
  ret->nested.fieldIndex = fs ? fs->index : RS_INVALID_FIELD_INDEX;
  if (fs) {
    const NestedDef *def = fs->nestedOpts.def;
    ret->nested.hasTagTerminal =
        def->subFields[def->levels[def->numLevels - 1]].type == INDEXFLD_T_TAG;
  }
  QueryNode_AddChild(ret, inner);
  return ret;
}

void QueryNestedNode_AddFilter(QueryNode *qn, struct NumericFilter *nf) {
  RS_ASSERT(qn->type == QN_NESTED);
  if (!qn->nested.filters) {
    qn->nested.filters = array_new(struct NumericFilter *, 1);
  }
  array_append(qn->nested.filters, nf);
}

QueryNode *NewNumericNode(QueryParam *p, const FieldSpec *fs) {
  QueryNode *ret = NewQueryNode(QN_NUMERIC);
  ret->nn.nf = p->nf;
  ret->params = p->params;
  ret->nn.nf->fieldIndex = fs ? fs->index : RS_INVALID_FIELD_INDEX;
  ret->nn.subField = NESTED_NO_SUB_FIELD;
  p->nf = NULL;
  p->params = NULL;
  rm_free(p);
  return ret;
}

QueryNode *NewCompositeNode_WithParams(QueryParseCtx *q, QueryToken *keys, size_t numKeys,
                                       QueryParam *p, const FieldSpec *fs) {
  RS_ASSERT(p->type == QP_NUMERIC_FILTER);
  RS_ASSERT(numKeys <= COMPOSITE_MAX_TAGS);
  QueryNode *ret = NewQueryNode(QN_COMPOSITE);
  ret->cn.nf = p->nf;
  ret->cn.nf->fieldIndex = fs ? fs->index : RS_INVALID_FIELD_INDEX;
  ret->cn.numTags = numKeys;
  ret->cn.tags = rm_calloc(numKeys ? numKeys : 1, sizeof(*ret->cn.tags));

  // The range's two params, then one per bracket. A bracket is kept as typed, escapes included,
  // like a TAG value: the evaluator unescapes and case-folds it for its attribute.
  const size_t numRangeParams = array_len(p->params);
  QueryNode_InitParams(ret, numRangeParams + numKeys);
  memcpy(ret->params, p->params, numRangeParams * sizeof(*ret->params));
  for (size_t i = 0; i < numKeys; i++) {
    QueryNode_SetParam(q, &ret->params[numRangeParams + i], &ret->cn.tags[i].str,
                       &ret->cn.tags[i].len, &keys[i]);
  }
  array_free(p->params);
  p->params = NULL;
  p->nf = NULL;
  rm_free(p);
  return ret;
}

QueryNode *NewGeofilterNode(QueryParam *p) {
  RS_ASSERT(p->type == QP_GEO_FILTER);
  QueryNode *ret = NewQueryNode(QN_GEO);
  // Move data and params pointers
  ret->gn.gf = p->gf;
  ret->params = p->params;
  p->gf = NULL;
  p->params = NULL;
  rm_free(p);
  return ret;
}

QueryNode *NewSparseVectorNode_WithParams(QueryParseCtx *q, const FieldSpec *field,
                                          QueryToken *vec) {
  QueryNode *ret = NewQueryNode(QN_SPARSE_VECTOR);
  ret->svn.fieldIndex = field ? field->index : RS_INVALID_FIELD_INDEX;
  vec->type = QT_PARAM_VEC;
  QueryNode_InitParams(ret, 1);
  QueryNode_SetParam(q, &ret->params[0], &ret->svn.blob, &ret->svn.blobLen, vec);
  return ret;
}

QueryNode *NewMissingNode(const FieldSpec *field) {
  QueryNode *ret = NewQueryNode(QN_MISSING);
  ret->miss.fieldIndex = field ? field->index : RS_INVALID_FIELD_INDEX;
  return ret;
}

/* The lex-range payload is gated behind ENABLE_UNSTABLE_FEATURES, so it must not
 * grow the node that every ordinary query allocates. Keep it within the largest
 * union member that predates it. */
_Static_assert(sizeof(QueryLexRangeNode) <= sizeof(QueryPrefixNode),
               "QueryLexRangeNode must not enlarge the query-node union");

QueryNode *NewLexRangeNode_WithParams(QueryParseCtx *q, QueryToken *bound, bool lower,
                                      bool inclusive) {
  QueryNode *ret = NewQueryNode(QN_LEXRANGE);
  // The other side stays NULL, which the evaluator reads as "no limit".
  char **target = lower ? &ret->lxrng.begin : &ret->lxrng.end;
  if (lower) {
    ret->lxrng.includeBegin = inclusive;
  } else {
    ret->lxrng.includeEnd = inclusive;
  }

  // The bound keeps the case-preserving type the grammar gave it, for the tag
  // evaluator to normalize at evaluation. `QueryParam_SetParam` resolves a
  // literal in place and returns false, leaving an unused PARAM_NONE slot that
  // must not survive: `QueryNode_AddChildren` retags every slot of a tag child
  // as PARAM_TERM_CASE, and resolving one with no name dereferences NULL.
  QueryNode_InitParams(ret, 1);
  if (!QueryNode_SetParam(q, &ret->params[0], target, NULL, bound)) {
    array_free(ret->params);
    ret->params = NULL;
  }
  return ret;
}

static enum QueryType parseGeometryPredicate(const char *predicate, size_t len) {
  enum QueryType query_type;
  // length is insufficient to uniquely identify predicates. CONTAINS, DISJOINT, and DISTANCE all have 8 chars.
  // first letter is insufficient. DISJOINT and DISTANCE both start with DIS.
  // last letter is insufficient. CONTAINS and INTERSECTS both end with S, DISJOINT and NEAREST both end with T.
  // TODO: consider comparing 8-byte values instead of 2-byte
  const int cmp = ((len << CHAR_BIT) | toupper(predicate[len-1]));
#define CASE(s) (((sizeof(s)-1) << CHAR_BIT) | s[sizeof(s)-2])  // two bytes: len | last char
#define COND(s) ((cmp == CASE(s)) && !strncasecmp(predicate, s, len))
  if COND("WITHIN") {  // 0x06'4E
    return WITHIN;
  }
  if COND("CONTAINS") { // 0x08'53
    return CONTAINS;
  }
  if COND("DISJOINT") { // 0x08'54
    return DISJOINT;
  }
  if COND("INTERSECTS") { // 0x0A'53
    return INTERSECTS;
  }
  COND("DISTANCE"); // 0x08'45
  COND("NEAREST"); // 0x07'54
  return UNKNOWN_QUERY;
}

QueryNode *NewGeometryNode_FromWkt_WithParams(struct QueryParseCtx *q, const char *predicate, size_t len, QueryToken *wkt) {
  enum QueryType query_type = parseGeometryPredicate(predicate, len);
  if (query_type == UNKNOWN_QUERY) {
    return NULL;
  }
  QueryNode *ret = NewQueryNode(QN_GEOMETRY);
  GeometryQuery *geomq = rm_calloc(1, sizeof(*geomq));
  geomq->fieldIndex = RS_INVALID_FIELD_INDEX;
  geomq->format = GEOMETRY_FORMAT_WKT;
  geomq->query_type = query_type;
  QueryNode_InitParams(ret, 1);
  QueryNode_SetParam(q, &ret->params[0], &geomq->str, &geomq->str_len, wkt);
  ret->gmn.geomq = geomq;
  return ret;
}

// TODO: to be more generic, consider using variadic function, or use different functions for each command
QueryNode *NewVectorNode_WithParams(struct QueryParseCtx *q, VectorQueryType type, QueryToken *value, QueryToken *vec) {
  QueryNode *ret = NewQueryNode(QN_VECTOR);
  VectorQuery *vq = rm_calloc(1, sizeof(*vq));
  vq->fieldIndex = RS_INVALID_FIELD_INDEX;
  ret->vn.vq = vq;
  vq->type = type;
  ret->opts.flags |= QueryNode_YieldsDistance;
  switch (type) {
    case VECSIM_QT_KNN:
      QueryNode_InitParams(ret, 2);
      QueryNode_SetParam(q, &ret->params[0], &vq->knn.vector, &vq->knn.vecLen, vec);
      QueryNode_SetParam(q, &ret->params[1], &vq->knn.k, NULL, value);
      vq->knn.shardWindowRatio = DEFAULT_SHARD_WINDOW_RATIO;

      // Save K position so it can be modified later in the shard command.
      // NOTE: If k is given as a *parameter*:
      // 1. value->pos: position of "$"
      vq->knn.k_token_pos = value->pos;
      // 2. value->len: length of the parameter name (e.g. $k -> len=1, $k_meow -> len=6)
      // So we need to include the '$' in the token length.
      if (value->type == QT_PARAM_SIZE) {
        vq->knn.k_token_len = value->len + 1;
      } else { // k is literal
        vq->knn.k_token_len = value->len;
      }
      break;
    case VECSIM_QT_RANGE:
      QueryNode_InitParams(ret, 2);
      QueryNode_SetParam(q, &ret->params[0], &vq->range.vector, &vq->range.vecLen, vec);
      QueryNode_SetParam(q, &ret->params[1], &vq->range.radius, NULL, value);
      vq->range.order = BY_ID;
      break;
    default: // LCOV_EXCL_START — exhaustive switch: only KNN and RANGE vector query types exist
      RS_ABORT("Invalid vector query type");
      return NULL;
  } // LCOV_EXCL_STOP
  return ret;
}

void SetFilterNode(QueryAST *q, QueryNode *filterNode) {
  if (filterNode == NULL) return;
  // parser always produces a root node before filters are added
  RS_ASSERT(q->root != NULL);

  // for a simple phrase node we just add the numeric node
  if (q->root->type == QN_PHRASE) {
    // we usually want the numeric range as the "leader" iterator.
    q->root->children = array_ensure_prepend(q->root->children, &filterNode, 1, QueryNode *);
    q->numTokens++;
  // vector node of type KNN should always be in the root, so we have a special case here.
  } else if (q->root->type == QN_VECTOR && q->root->vn.vq->type == VECSIM_QT_KNN) {
    // for non-hybrid - add the filter node as the child of the vector node.
    if (QueryNode_NumChildren(q->root) == 0) {
      QueryNode_AddChild(q->root, filterNode);
    // otherwise, add a new phrase node as the parent of the current child of the hybrid vector node,
    // and set its children to be the previous child and the new filter node.
    } else {
      RS_LOG_ASSERT(QueryNode_NumChildren(q->root) == 1, "Vector query node can have at most one child");
      QueryNode *nr = NewPhraseNode(0);
      QueryNode_AddChild(nr, filterNode);
      QueryNode_AddChild(nr, q->root->children[0]);
      q->root->children[0] = nr;
    }
  } else {  // for other types, we need to create a new phrase node
    QueryNode *nr = NewPhraseNode(0);
    QueryNode_AddChild(nr, filterNode);
    QueryNode_AddChild(nr, q->root);
    q->numTokens++;
    q->root = nr;
  }
}

void QAST_SetGlobalFilters(QueryAST *ast, QAST_GlobalFilterOptions *options) {
  if (options->empty) {
    SetFilterNode(ast, NewQueryNode(QN_NULL));
  }
  if (options->numeric) {
    QueryNode *n = NewQueryNode(QN_NUMERIC);
    n->nn.nf = options->numeric;
    n->nn.subField = NESTED_NO_SUB_FIELD;
    SetFilterNode(ast, n);
  }
  if (options->geo) {
    QueryNode *n = NewQueryNode(QN_GEO);
    n->gn.gf = options->geo;
    SetFilterNode(ast, n);
  }
  if (options->keys) {
    QueryNode *n = NewQueryNode(QN_IDS);
    n->fn.keys = options->keys;  // borrowed from the request's held argv
    n->fn.len = options->nkeys;
    // Transfer ownership of the docIds to the QueryNode (freed in QueryNode_Free)
    n->fn.docIds = options->docIds;
    options->docIds = NULL;
    SetFilterNode(ast, n);
  }
}

static void QueryNode_Expand(RSQueryTokenExpander expander, RSQueryExpanderCtx *expCtx,
                             QueryNode **pqn) {

  QueryNode *qn = *pqn;
  if ((qn->opts.flags & QueryNode_Verbatim) ||    // Do not expand verbatim nodes
      (qn->type == QN_PHRASE && qn->pn.exact) ||  // Do not expand exact phrases
      (qn->type == QN_TAG) ||                     // Tag nodes are handles by their node evaluator
      (qn->type == QN_NESTED)) {                  // as are a group's tags and ranges
    return;
  }

  // Check that there is at least one stemmable field in the query
  if (expCtx->handle && expCtx->handle->spec) {
    const IndexSpec *spec = expCtx->handle->spec;
    t_fieldMask fm = qn->opts.fieldMask;
    if ( fm != RS_FIELDMASK_ALL) {
      int expand = 0;
      t_fieldMask bit_mask = 1;
      while (fm) {
        if (fm & bit_mask) {
          const FieldSpec *fs = IndexSpec_GetFieldByBit(spec, bit_mask);
          if (fs && !FieldSpec_IsNoStem(fs)) {
            expand = 1;
            break;
          }
        }
        fm &= ~bit_mask;
        bit_mask <<= 1;
      }
      if (!expand) {
        return;
      }
    }
  }

  if (qn->type == QN_TOKEN && qn->tn.len > 0) {
    expCtx->currentNode = pqn;
    expander(expCtx, &qn->tn);
  } else {
    for (size_t ii = 0; ii < QueryNode_NumChildren(qn); ++ii) {
      QueryNode_Expand(expander, expCtx, &qn->children[ii]);
    }
  }
}

static const char *PrefixNode_GetTypeString(const QueryPrefixNode *pfx) {
  if (pfx->prefix && pfx->suffix) {
    return "INFIX";
  } else if (pfx->prefix) {
    return "PREFIX";
  } else {
    return "SUFFIX";
  }
}

// Keep the query-iterator sync point out of the source-neutral timeout API.
#ifdef ENABLE_ASSERT
static bool queryIteratorTimedOut(void *arg) {
  const QueryRequestLimits *timeout = arg;
  return QueryRequestLimits_IsBlockedClientTimedOut(timeout);
}
#endif

bool QueryIterator_IsBlockedClientTimedOut(const QueryRequestLimits *timeout) {
  RS_LOG_ASSERT(timeout, "QueryIterator_IsBlockedClientTimedOut called with NULL timeout");
#ifdef ENABLE_ASSERT
  SyncPoint_WaitUntil(SYNC_POINT_BEFORE_QI_TIMEOUT_CHECK, queryIteratorTimedOut, (void *)timeout);
#endif
  return QueryRequestLimits_IsBlockedClientTimedOut(timeout);
}

// Appends the words of `phrase` joined by single spaces, writing the `emptyWord` argument in
// place of any zero-length word.
static sds tagPhraseAppendValue(sds buf, const QueryNode *phrase, const char *emptyWord) {
  for (size_t i = 0; i < QueryNode_NumChildren(phrase); ++i) {
    const QueryNode *word = phrase->children[i];
    RS_ASSERT(word->type == QN_TOKEN);
    if (i > 0) buf = sdscatlen(buf, " ", 1);
    buf = word->tn.len ? sdscatlen(buf, word->tn.str, word->tn.len) : sdscat(buf, emptyWord);
  }
  return buf;
}

void QueryParseCtx_Cleanup(QueryParseCtx *q) {
  array_free_ex(q->unescapedNames, rm_free(*(char **)ptr));
  q->unescapedNames = NULL;
}

int QAST_Parse(QueryAST *dst, const RedisSearchCtx *sctx, const RSSearchOptions *sopts,
               const char *qstr, size_t len, unsigned int dialectVersion, QueryError *status) {
  if (dialectVersion < 2) {
    if (!dst->query) {
      dst->query = rm_strndup(qstr, len);
      dst->nquery = len;
    }
    qstr = dst->query;
    len = dst->nquery;
  }
  QueryParseCtx qpCtx = {// force multiline
                         .raw = qstr,
                         .len = len,
                         .sctx = (RedisSearchCtx *)sctx,
                         .opts = sopts,
                         .status = status,
#ifdef PARSER_DEBUG
                         .trace_log = NULL
#endif
  };
  if (dialectVersion >= 2)
    dst->root = RSQuery_ParseRaw_v2(&qpCtx);
  else
    dst->root = RSQuery_ParseRaw_v1(&qpCtx);
  QueryParseCtx_Cleanup(&qpCtx);

#ifdef PARSER_DEBUG
  if (qpCtx.trace_log != NULL) {
    fclose(qpCtx.trace_log);
  }
#endif
  if (!dst->root) {
    if (QueryError_HasError(status)) {
      return REDISMODULE_ERR;
    } else {
      dst->root = NewQueryNode(QN_NULL);
    }
  }
  // lexer breaks on error before query rule reduces, so root+error is unreachable
  RS_ASSERT(!QueryError_HasError(status));
  dst->numTokens = qpCtx.numTokens;
  dst->numParams = qpCtx.numParams;
  return REDISMODULE_OK;
}

void QAST_Destroy(QueryAST *q) {
  QueryNode_Free(q->root);
  q->root = NULL;

  // Free the key handles in metric requests
  if (q->metricRequests) {
    for (size_t i = 0; i < array_len(q->metricRequests); i++) {
      if (q->metricRequests[i].key_handle) {
        rm_free(q->metricRequests[i].key_handle);
      }
    }
  }

  array_free(q->metricRequests);
  q->metricRequests = NULL;
  q->numTokens = 0;
  q->numParams = 0;
  rm_free(q->query);
  q->nquery = 0;
  q->query = NULL;
}

int QAST_Expand(QueryAST *q, const char *expander, RSSearchOptions *opts, RedisSearchCtx *sctx,
                QueryError *status) {
  if (!q->root) {
    return REDISMODULE_OK;
  }
  RSQueryExpanderCtx expCtx = {
      .qast = q, .language = opts->language, .handle = sctx, .status = status};

  ExtQueryExpanderCtx *xpc =
      Extensions_GetQueryExpander(&expCtx, expander ? expander : DEFAULT_EXPANDER_NAME);
  if (xpc && xpc->exp) {
    QueryNode_Expand(xpc->exp, &expCtx, &q->root);
    if (xpc->ff) {
      xpc->ff(expCtx.privdata);
    }
  }
  if (QueryError_HasError(status)) {
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

int QAST_EvalParams(QueryAST *q, RSSearchOptions *opts, unsigned int dialectVersion, QueryError *status) {
  if (!q || !q->root || q->numParams == 0)
    return REDISMODULE_OK;
  return QueryNode_EvalParams(opts->params, q->root, dialectVersion, status);
}

int QueryNode_EvalParams(dict *params, QueryNode *n, unsigned int dialectVersion, QueryError *status) {
  int withChildren = 1;
  int res = REDISMODULE_OK;
  switch(n->type) {
    case QN_VECTOR:
      res = VectorQuery_EvalParams(params, n, dialectVersion, status);
      break;
    case QN_GEO:
    case QN_TOKEN:
    case QN_NUMERIC:
    case QN_COMPOSITE:
    case QN_TAG:
    case QN_PHRASE:
    case QN_NOT:
    case QN_PREFIX:
    case QN_LEXRANGE:
    case QN_FUZZY:
    case QN_OPTIONAL:
    case QN_IDS:
    case QN_WILDCARD:
    case QN_WILDCARD_QUERY:
    case QN_GEOMETRY:
    case QN_SPARSE_VECTOR:
      res = QueryNode_EvalParamsCommon(params, n, dialectVersion, status);
      break;
    case QN_UNION:
    case QN_NESTED:
      // no immediately owned params to resolve
      RS_ASSERT(n->params == NULL);
      break;
    case QN_NULL:
    case QN_MISSING:
      withChildren = 0;
      break;
    case QN_MAX: // LCOV_EXCL_LINE — exhaustive switch: all valid QN types handled above
      RS_ABORT("Invalid query node type"); // LCOV_EXCL_LINE
  }
  // Handle children
  if (withChildren && res == REDISMODULE_OK) {
    for (size_t ii = 0; ii < QueryNode_NumChildren(n); ++ii) {
      res = QueryNode_EvalParams(params, n->children[ii], dialectVersion, status);
      if (res == REDISMODULE_ERR)
        break;
    }
  }
  return res;
}

static int QueryNode_CheckAllowSlopAndInorder(QueryNode *qn, const IndexSpec *spec, bool atTopLevel, QueryError *status) {
  // Need to check when slop/inorder are locally overridden at query node level, or at query top-level
  if(atTopLevel || qn->opts.maxSlop >= 0 || (qn->opts.flags & QueryNode_OverriddenInOrder)) {
    // Check only fields that are used in this query node (either specific fields or all fields)
    return IndexSpec_CheckAllowSlopAndInorder(spec, qn->opts.fieldMask, status);
  } else {
    return 1;
  }
}

static inline bool QueryNode_DoesIndexEmpty(QueryNode *n, IndexSpec *spec, RSSearchOptions *opts) {
  if (opts->flags & QueryNode_IsTag) {
    return opts->flags & QueryNode_IndexesEmpty;
  }

  // TEXT field (probably)
  bool empty_text = n->opts.fieldMask == RS_FIELDMASK_ALL;
  if (!empty_text) {
    // Check if there is a field from the field mask that indexes empty. If not,
    // we throw an error.
    arrayof(FieldSpec *) fields = IndexSpec_GetFieldsByMask(spec, n->opts.fieldMask);
    if (array_len(fields) == 0) {
      // Not a TEXT field. We don't want to throw an error, for backward compatibility.
      array_free(fields);
      return true;
    }
    array_foreach(fields, fs, {
      if (FieldSpec_IndexesEmpty(fs)) {
        empty_text = true;
        break;
      }
    });
    array_free(fields);
  }
  return empty_text;
}

// If the token is of an empty string, and the searched field doesn't index
// empty strings, we should return an error
static inline bool QueryNode_ValidateToken(QueryNode *n, IndexSpec *spec, RSSearchOptions *opts, QueryError *status) {
  if (n->tn.len == 0 && n->tn.str && !strcmp(n->tn.str, "") && !QueryNode_DoesIndexEmpty(n, spec, opts)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Use `" SPEC_INDEXEMPTY_STR "` in field creation in order to index and query for empty strings");
    return false;
  }
  return true;
}

static int QueryNode_CheckIsValid(QueryNode *n, IndexSpec *spec, RSSearchOptions *opts,
  QueryError *status, QASTValidationFlagsSet validationFlags) {
  // Check if this is the main vector node in a hybrid vector subquery
  QASTValidationFlagsSet effectiveFlags = validationFlags;
  if ((n->opts.flags & QueryNode_HybridVectorSubqueryNode) && (n->type == QN_VECTOR)) {
    // This is the main vector node in hybrid vector subquery - allow it despite restrictions
    effectiveFlags &= ~(QAST_NO_WEIGHT | QAST_NO_VECTOR);
  }

  // Check for weight attribute restrictions
  if ((effectiveFlags & QAST_NO_WEIGHT) && n->opts.explicitWeight) {
    QueryError_SetError(status, QUERY_ERROR_CODE_WEIGHT_NOT_ALLOWED, NULL);
    return REDISMODULE_ERR;
  }

  bool withChildren = true;
  int res = REDISMODULE_OK;
  switch(n->type) {
    case QN_PHRASE:
      {
        if (isSpecJson(spec) && (spec->flags & Index_HasUndefinedOrder)){
          bool atTopLevel = opts->slop >=0 || (opts->flags & Search_InOrder);
          if (!QueryNode_CheckAllowSlopAndInorder(n, spec, atTopLevel, status)) {
            res = REDISMODULE_ERR;
          }
        }
      }
      break;
    case QN_NULL:
    case QN_MISSING:
      withChildren = false;
      break;
    case QN_TAG:
      {
        opts->flags |= QueryNode_IsTag;
        RS_ASSERT(n->tag.fieldIndex < spec->numFields);
        const FieldSpec *fs = spec->fields + n->tag.fieldIndex;
        if (FieldSpec_IndexesEmpty(fs)) {
          opts->flags |= QueryNode_IndexesEmpty;
        }
        if (FIELD_IS(fs, INDEXFLD_T_NESTED)) {
          // Inside a group the field is NESTED, whose sub-fields index empty values as any
          // other. The exemption covers this tag's values only, so a tag later in the query is
          // still checked.
          const uint32_t saved = opts->flags;
          opts->flags |= QueryNode_IndexesEmpty;
          for (size_t ii = 0; ii < QueryNode_NumChildren(n) && res == REDISMODULE_OK; ++ii) {
            res = QueryNode_CheckIsValid(n->children[ii], spec, opts, status, validationFlags);
          }
          opts->flags = (opts->flags & ~QueryNode_IndexesEmpty) | (saved & QueryNode_IndexesEmpty);
          withChildren = false;
        }
      }
      break;
    case QN_UNION:
    case QN_TOKEN:
      {
        if (spec->flags & Index_HasNonEmpty) {
          // We don't validate this if there is no TEXT\TAG field that does not
          // index empty values.
          QueryNode_ValidateToken(n, spec, opts, status);
        }
      }
      break;
    case QN_NUMERIC: {
        if (n->nn.nf->min > n->nn.nf->max) {
          const FieldSpec *numFs = spec->fields + n->nn.nf->fieldIndex;
          sds name = appendFieldName(sdsempty(), numFs, n->nn.subField);
          QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX,
                                        "Invalid numeric range (min > max)", ": @%s:[%f %f]", name,
                                        n->nn.nf->min, n->nn.nf->max);
          sdsfree(name);
          res = REDISMODULE_ERR;
        }
      }
      break;
    case QN_COMPOSITE: {
        // As for a NUMERIC range, which is also only checked when validation runs.
        if (n->cn.nf->min > n->cn.nf->max) {
          const FieldSpec *compFs = spec->fields + n->cn.nf->fieldIndex;
          QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, "Invalid numeric range (min > max)", ": @%s[...]:[%f %f]",
                                 HiddenString_GetUnsafe(compFs->fieldName, NULL), n->cn.nf->min, n->cn.nf->max);
          res = REDISMODULE_ERR;
        }
      }
      break;
    case QN_VECTOR:
      if (effectiveFlags & QAST_NO_VECTOR) {
        QueryError_SetError(status, QUERY_ERROR_CODE_VECTOR_NOT_ALLOWED, NULL);
        res = REDISMODULE_ERR;
      }
      break;
    case QN_PREFIX:
    case QN_WILDCARD_QUERY:
    case QN_FUZZY:
    case QN_LEXRANGE:
    case QN_NOT:
    case QN_OPTIONAL:
    case QN_GEO:
    case QN_IDS:
    case QN_WILDCARD:
    case QN_GEOMETRY:
    case QN_NESTED:
      break;
    case QN_SPARSE_VECTOR:
      withChildren = false;
      break;
    case QN_MAX: // LCOV_EXCL_LINE — exhaustive switch: all valid QN types handled above
      RS_ABORT("Invalid query node type"); // LCOV_EXCL_LINE
  }

  // Handle children
  if (withChildren && res == REDISMODULE_OK) {
    for (size_t ii = 0; ii < QueryNode_NumChildren(n); ++ii) {
      res = QueryNode_CheckIsValid(n->children[ii], spec, opts, status, validationFlags);
      if (res == REDISMODULE_ERR)
        break;
    }
  }
  return res;
}

// Checks whether query nodes are valid
// Currently Phrase nodes are checked whether slop/inorder are allowed
int QAST_CheckIsValid(QueryAST *q, IndexSpec *spec, RSSearchOptions *opts, QueryError *status) {
  // callers always pass a parsed AST with a root node
  RS_ASSERT(q && q->root);

  // Always validate disk indexes (for unsupported query types like prefix/fuzzy/wildcard/lexrange)
  // For non-disk indexes, skip validation if there's no TEXT/TAG field that doesn't index empty
  // and no JSON spec with undefined order
  if (!SearchDisk_IsEnabledForValidation() &&
      !(spec->flags & Index_HasNonEmpty) &&
      (!isSpecJson(spec) || !(spec->flags & Index_HasUndefinedOrder))
  ) {
    return REDISMODULE_OK;
  }

  return QueryNode_CheckIsValid(q->root, spec, opts, status, q->validationFlags);
}


/* Set the field mask recursively on a query node. This is called by the parser to handle
 * situations like @foo:(bar baz|gaz), where a complex tree is being applied a field mask */
void QueryNode_SetFieldMask(QueryNode *n, t_fieldMask mask) {
  if (!n) return;
  n->opts.fieldMask &= mask;
  for (size_t ii = 0; ii < QueryNode_NumChildren(n); ++ii) {
    QueryNode_SetFieldMask(n->children[ii], mask);
  }
}

void QueryNode_AddChildren(QueryNode *n, QueryNode **children, size_t nchildren) {
  if (n->type == QN_TAG) {
    for (size_t ii = 0; ii < nchildren; ++ii) {
      QueryNode *child = children[ii];
      if (child->type == QN_TOKEN || child->type == QN_PHRASE || child->type == QN_PREFIX ||
          child->type == QN_LEXRANGE || child->type == QN_WILDCARD_QUERY) {
        n->children = array_ensure_append(n->children, children + ii, 1, QueryNode *);
        for(size_t jj = 0; jj < QueryNode_NumParams(child); ++jj) {
          Param *p = child->params + jj;
          p->type = PARAM_TERM_CASE;
        }
      }
    }
  } else {
    array_ensure_append(n->children, children, nchildren, QueryNode *);
  }
}

void QueryNode_AddChild(QueryNode *n, QueryNode *ch) {
  QueryNode_AddChildren(n, &ch, 1);
}

void QueryNode_ClearChildren(QueryNode *n, int shouldFree) {
  if (shouldFree) {
    for (size_t ii = 0; ii < QueryNode_NumChildren(n); ++ii) {
      QueryNode_Free(n->children[ii]);
    }
  }
  if (QueryNode_NumChildren(n)) {
    array_clear(n->children);
  }
}

int QueryNode_EvalParamsCommon(dict *params, QueryNode *node, unsigned int dialectVersion, QueryError *status) {
  if (node->params) {
    for (size_t i = 0; i < QueryNode_NumParams(node); i++) {
      int res = QueryParam_Resolve(&node->params[i], params, dialectVersion, status);
      if (res < 0)
        return REDISMODULE_ERR;
      // If parameter's value is a number, don't expand the node.
      if (res == 2) {
        node->opts.flags |= QueryNode_Verbatim;
      }
    }
  }
  return REDISMODULE_OK;
}

static sds doPad(sds s, int len) {
  if (!len) return s;

  char buf[len * 2 + 1];
  memset(buf, ' ', len * 2);
  buf[len * 2] = 0;
  return sdscat(s, buf);
}

static sds QueryNode_DumpSds(sds s, const IndexSpec *spec, const QueryNode *qs, int depth);

static sds QueryNode_DumpChildren(sds s, const IndexSpec *spec, const QueryNode *qs, int depth);

static sds QueryNode_DumpSds(sds s, const IndexSpec *spec, const QueryNode *qs, int depth) {
  s = doPad(s, depth);

  if (qs->opts.fieldMask == 0) {
    s = sdscat(s, "@NULL:");
  }

  if (qs->opts.fieldMask && qs->opts.fieldMask != RS_FIELDMASK_ALL && qs->type != QN_NUMERIC &&
      qs->type != QN_COMPOSITE && qs->type != QN_GEO && qs->type != QN_IDS) {
    // QAST_DumpExplain always passes a valid spec
    RS_ASSERT(spec);
    s = sdscat(s, "@");
    t_fieldMask fm = qs->opts.fieldMask;
    int i = 0, n = 0;
    while (fm) {
      t_fieldMask bit = (fm & 1) << i;
      if (bit) {
        const char *f = IndexSpec_GetFieldNameByBit(spec, bit);
        s = sdscatprintf(s, "%s%s", n ? "|" : "", f ? f : "n/a");
        n++;
      }
      fm = fm >> 1;
      i++;
    }
    s = sdscat(s, ":");
  }

  switch (qs->type) {
    case QN_PHRASE:
      s = sdscatprintf(s, "%s {\n", qs->pn.exact ? "EXACT" : "INTERSECT");
      for (size_t ii = 0; ii < QueryNode_NumChildren(qs); ++ii) {
        s = QueryNode_DumpSds(s, spec, qs->children[ii], depth + 1);
      }
      s = doPad(s, depth);
      s = sdscat(s, "}");
      break;
    case QN_TOKEN:
      s = sdscatprintf(s, "%s%s", (qs->tn.len > 0) ? qs->tn.str : "\"\"", qs->tn.expanded ? "(expanded)" : "");
      if (qs->opts.weight != 1) {
        s = sdscatprintf(s, " => {$weight: %g;}", qs->opts.weight);
      }
      s = sdscat(s, "\n");
      return s;

    case QN_PREFIX:
      s = sdscatprintf(s, "%s{%s%s%s}", PrefixNode_GetTypeString(&qs->pfx),
                                        qs->pfx.suffix ? "*" : "",
                                        qs->pfx.tok.str,
                                        qs->pfx.prefix ? "*" : "");
      break;

    case QN_LEXRANGE:
      // Bracket for inclusive, parenthesis for exclusive, as in numeric ranges.
      s = sdscatprintf(s, "LEXRANGE{%s%s...%s%s}",
                       qs->lxrng.begin ? (qs->lxrng.includeBegin ? "[" : "(") : "",
                       qs->lxrng.begin ? qs->lxrng.begin : "-inf",
                       qs->lxrng.end ? (qs->lxrng.includeEnd ? "[" : "(") : "",
                       qs->lxrng.end ? qs->lxrng.end : "+inf");
      break;

    case QN_NOT:
      s = sdscat(s, "NOT{\n");
      s = QueryNode_DumpChildren(s, spec, qs, depth + 1);
      s = doPad(s, depth);
      s = sdscat(s, "}");
      break;

    case QN_OPTIONAL:
      s = sdscat(s, "OPTIONAL{\n");
      s = QueryNode_DumpChildren(s, spec, qs, depth + 1);
      s = doPad(s, depth);
      s = sdscat(s, "}");
      break;

    case QN_NUMERIC: {
      const NumericFilter *f = qs->nn.nf;
      const FieldSpec *nfFs = spec->fields + f->fieldIndex;
      s = sdscatprintf(s, "NUMERIC {%f %s @", f->min, f->minInclusive ? "<=" : "<");
      s = appendFieldName(s, nfFs, qs->nn.subField);
      s = sdscatprintf(s, " %s %f}", f->maxInclusive ? "<=" : "<", f->max);
      if (IndexLoading_NodeLoads(qs)) {
        s = sdscatprintf(s, " => {$as: %s}", qs->opts.distField);
      }
    } break;
    case QN_COMPOSITE: {
      const QueryCompositeNode *c = &qs->cn;
      const NumericFilter *f = c->nf;
      const FieldSpec *cFs = spec->fields + f->fieldIndex;
      s = sdscatprintf(s, "COMPOSITE {@%s", HiddenString_GetUnsafe(cFs->fieldName, NULL));
      for (size_t i = 0; i < c->numTags; i++) {
        s = sdscatprintf(s, "[%s]", c->tags[i].str ? c->tags[i].str : "?");
      }
      s = sdscatprintf(s, " %f %s value %s %f}", f->min, f->minInclusive ? "<=" : "<",
                       f->maxInclusive ? "<=" : "<", f->max);
      if (IndexLoading_NodeLoads(qs)) {
        s = sdscatprintf(s, " => {$as: %s}", qs->opts.distField);
      }
    } break;
    case QN_UNION:
      s = sdscat(s, "UNION {\n");
      s = QueryNode_DumpChildren(s, spec, qs, depth + 1);
      s = doPad(s, depth);
      s = sdscat(s, "}");
      break;
    case QN_TAG: {
      const FieldSpec *tagFs = spec->fields + qs->tag.fieldIndex;
      s = sdscat(s, "TAG:@");
      s = appendFieldName(s, tagFs, qs->tag.subField);
      s = sdscat(s, " {\n");
      for (size_t ii = 0; ii < QueryNode_NumChildren(qs); ++ii) {
        const QueryNode *child = qs->children[ii];
        if (child->type == QN_PHRASE) {
          s = doPad(s, depth + 1);
          s = tagPhraseAppendValue(s, child, "\"\"");
          s = sdscat(s, "\n");
        } else {
          s = QueryNode_DumpSds(s, spec, child, depth + 1);
        }
      }
      s = doPad(s, depth);
      s = sdscat(s, "}");
      break;
    }
    case QN_GEO: {
      const GeoFilter *gf = qs->gn.gf;
      const FieldSpec *geoFs = spec->fields + gf->fieldIndex;
      s = sdscatprintf(s, "GEO %s:{%f,%f --> %f %s}", HiddenString_GetUnsafe(geoFs->fieldName, NULL), gf->lon,
                       gf->lat, gf->radius, GeoDistance_ToString(gf->unitType));
    } break;
    case QN_IDS:
      s = sdscat(s, "IDS {");
      if (spec) {
        for (size_t i = 0; i < qs->fn.len; i++) {
          t_docId did;
          if (qs->fn.docIds) {
            did = qs->fn.docIds[i];
          } else if (spec->docs.keyMapState != DocKeyMap_Ready) {
            did = 0;
            DocIdMeta_Get(RSDummyContext, qs->fn.keys[i], spec->specId, &did);
          } else {
            size_t len;
            const char *key = RedisModule_StringPtrLen(qs->fn.keys[i], &len);
            did = DocTable_GetIdByKey(&spec->docs, key, len);
          }
          if (did != 0) {
            s = sdscatprintf(s, "%" PRIu64 ",", did);
          }
        }
      }
      s = sdscat(s, "}");
      break;
    case QN_VECTOR:
      s = sdscat(s, "VECTOR {");
      if (QueryNode_NumChildren(qs) > 0) {
        s = sdscat(s, "\n");
        s = QueryNode_DumpChildren(s, spec, qs, depth + 1);
        s = doPad(s, depth);
        s = sdscat(s, "} => {");
      }
      switch (qs->vn.vq->type) {
        case VECSIM_QT_KNN: {
          s = sdscatprintf(s, "K=%zu nearest vectors to ", qs->vn.vq->knn.k);
          // This loop finds the vector param name.
          for (size_t i = 0; i < array_len(qs->params); i++) {
            if (qs->params[i].type != PARAM_NONE &&
                qs->params[i].target == &qs->vn.vq->knn.vector) {
              s = sdscatprintf(s, "`$%.*s` ", (int)qs->params[i].len, qs->params[i].name);
              break;
            }
          }
          break;
        }
        case VECSIM_QT_RANGE: {
          s = sdscatprintf(s, "Vectors that are within %g distance radius from",
                           qs->vn.vq->range.radius);
          // This loop finds the vector param name.
          for (size_t i = 0; i < array_len(qs->params); i++) {
            if (qs->params[i].type != PARAM_NONE &&
                qs->params[i].target == &qs->vn.vq->range.vector) {
              s = sdscatprintf(s, " `$%.*s` ", (int)qs->params[i].len, qs->params[i].name);
              break;
            }
          }
          break;
        }
      } // switch (qs->vn.vq->type). Next is a common part for both types.
      {
        const FieldSpec *vecFs = spec->fields + qs->vn.vq->fieldIndex;
        s = sdscatprintf(s, "in vector index associated with field @%s", HiddenString_GetUnsafe(vecFs->fieldName, NULL));
      }
      for (size_t i = 0; i < array_len(qs->vn.vq->params.params); i++) {
        s = sdscatprintf(s, ", %s = ", qs->vn.vq->params.params[i].name);
        s = sdscatlen(s, qs->vn.vq->params.params[i].value, qs->vn.vq->params.params[i].valLen);
      }
      if (qs->vn.vq->scoreField) {
        s = sdscatprintf(s, ", yields distance as `%s`", qs->vn.vq->scoreField);
      }
      s = sdscat(s, "}"); // end of VECTOR
      break;
    case QN_WILDCARD:
      s = sdscat(s, "<WILDCARD>");
      break;
    case QN_FUZZY:
      s = sdscatprintf(s, "FUZZY{%s}", qs->fz.tok.str);
      break;
    case QN_WILDCARD_QUERY:
      s = sdscatprintf(s, "WILDCARD{%s}", qs->verb.tok.str);
      break;
    case QN_NULL:
      s = sdscat(s, "<empty>");
      break;
    case QN_GEOMETRY:
      s = sdscatprintf(s, "GEOSHAPE{%d %s}", qs->gmn.geomq->query_type, qs->gmn.geomq->str);
      break;
    case QN_MISSING: {
      const FieldSpec *missFs = spec->fields + qs->miss.fieldIndex;
      s = sdscatprintf(s, "ISMISSING{%s}", HiddenString_GetUnsafe(missFs->fieldName, NULL));
    } break;
    case QN_NESTED: {
      const FieldSpec *nestedFs = spec->fields + qs->nested.fieldIndex;
      s = sdscatprintf(s, "COMPOUND:@%s {\n", HiddenString_GetUnsafe(nestedFs->fieldName, NULL));
      s = QueryNode_DumpChildren(s, spec, qs, depth + 1);
      s = doPad(s, depth);
      s = sdscat(s, "}");
      if (IndexLoading_NodeLoads(qs)) {
        s = sdscatprintf(s, " => {$as: %s}", qs->opts.distField);
      }
    } break;
    case QN_SPARSE_VECTOR: {
      const FieldSpec *svFs = spec->fields + qs->svn.fieldIndex;
      s = sdscatprintf(s, "SPARSE_VECTOR{@%s: %zu dimensions}",
                       HiddenString_GetUnsafe(svFs->fieldName, NULL), qs->svn.blobLen / 8);
      if (qs->opts.distField) {
        s = sdscatprintf(s, " => {$YIELD_SCORE_AS: %s}", qs->opts.distField);
      }
    } break;
    case QN_MAX: // LCOV_EXCL_LINE — exhaustive switch: all valid QN types handled above
      RS_ABORT("Invalid query node type"); // LCOV_EXCL_LINE
  }

  // print attributes if not the default
  if (qs->opts.weight != 1 || qs->opts.maxSlop != -1 || qs->opts.inOrder) {
    s = sdscat(s, " => {");
    if (qs->opts.weight != 1) {
      s = sdscatprintf(s, " $weight: %g;", qs->opts.weight);
    }
    if (qs->opts.maxSlop != -1) {
      s = sdscatprintf(s, " $slop: %d;", qs->opts.maxSlop);
    }
    if (qs->opts.inOrder || qs->opts.maxSlop != -1) {
      s = sdscatprintf(s, " $inorder: %s;", qs->opts.inOrder ? "true" : "false");
    }
    s = sdscat(s, " }");
  }
  s = sdscat(s, "\n");
  return s;
}

static sds QueryNode_DumpChildren(sds s, const IndexSpec *spec, const QueryNode *qs, int depth) {
  for (size_t ii = 0; ii < QueryNode_NumChildren(qs); ++ii) {
    s = QueryNode_DumpSds(s, spec, qs->children[ii], depth);
  }
  return s;
}

/* Return a string representation of the query parse tree. The string should be freed by the
 * caller
 * Assumes that the spec is guarded by the GIL or its own lock (read or write)
 */
char *QAST_DumpExplain(const QueryAST *q, const IndexSpec *spec) {
  // callers always pass a parsed AST with a root node
  RS_ASSERT(q && q->root);

  sds s = QueryNode_DumpSds(sdsnew(""), spec, q->root, 0);
  char *ret = rm_strndup(s, sdslen(s));
  sdsfree(s);
  return ret;
}

// Debugging function to print the query parse tree
void QAST_Print(const QueryAST *ast, const IndexSpec *spec) {
  sds s = QueryNode_DumpSds(sdsnew(""), spec, ast->root, 0);
  sdsfree(s);
}

int QueryNode_ForEach(QueryNode *q, QueryNode_ForEachCallback callback, void *ctx, int reverse) {
#define INITIAL_ARRAY_NODE_SIZE 5
  QueryNode **nodes = array_new(QueryNode *, INITIAL_ARRAY_NODE_SIZE);
  array_append(nodes, q);
  int retVal = 1;
  while (array_len(nodes) > 0) {
    QueryNode *curr = array_pop(nodes);
    if (!callback(curr, q, ctx)) {
      retVal = 0;
      break;
    }
    if (reverse) {
      for (size_t ii = QueryNode_NumChildren(curr); ii; --ii) {
        array_append(nodes, curr->children[ii - 1]);
      }
    } else {
      for (size_t ii = 0; ii < QueryNode_NumChildren(curr); ++ii) {
        array_append(nodes, curr->children[ii]);
      }
    }
  }

  array_free(nodes);
  return retVal;
}

// Convert the query attribute into a raw vector param to be resolved by the vector iterator
// down the road. return 0 in case of an unrecognized parameter.
static int QueryVectorNode_ApplyAttribute(VectorQuery *vq, QueryAttribute *attr, QueryError *status) {
  if (STR_EQCASE(attr->name, attr->namelen, SHARD_K_RATIO_ATTR)) {
    double ratio;
    if (!validateShardKRatio(attr->value, &ratio, status)) {
      return 0;
    }
    vq->knn.shardWindowRatio = ratio;
    return 1;
  } else if (STR_EQCASE(attr->name, attr->namelen, VECSIM_EFRUNTIME) ||
             STR_EQCASE(attr->name, attr->namelen, VECSIM_EPSILON) ||
             STR_EQCASE(attr->name, attr->namelen, VECSIM_HYBRID_POLICY) ||
             STR_EQCASE(attr->name, attr->namelen, VECSIM_BATCH_SIZE) ||
             STR_EQCASE(attr->name, attr->namelen, VECSIM_RERANK)) {
    // Move ownership on the value string, so it won't get freed when releasing the QueryAttribute.
    // The name string was not copied by the parser (unlike the value) - so we copy and save it.
    VecSimRawParam param = (VecSimRawParam){ .name = rm_strndup(attr->name, attr->namelen),
                                            .nameLen = attr->namelen,
                                            .value = attr->value,
                                            .valLen = attr->vallen };
    attr->value = NULL;
    vq->params.params = array_ensure_append_1(vq->params.params, param);
    bool resolve_required = false;  // at this point, we have the actual value in hand, not the query param.
    vq->params.needResolve = array_ensure_append_1(vq->params.needResolve, resolve_required);
    return 1;
  }
  return 0;
}

static int QueryNode_ApplyAttribute(QueryNode *qn, QueryAttribute *attr, QueryError *status) {

#define MK_INVALID_VALUE()                                                             \
  QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, "Invalid value", " (%.*s) for `%.*s`", \
                         (int)attr->vallen, attr->value, (int)attr->namelen, attr->name)

  int res = 0;

  if (attr->vallen == 0) {
    MK_INVALID_VALUE();
    return res;
  }

  if (STR_EQCASE(attr->name, attr->namelen, SLOP_ATTR)) {
    long long n;
    if (!ParseInteger(attr->value, &n) || n < -1 || n > INT32_MAX) {
      MK_INVALID_VALUE();
      return res;
    }
    qn->opts.maxSlop = (int32_t)n;
    res = 1;

  } else if (STR_EQCASE(attr->name, attr->namelen, INORDER_ATTR)) {
    // Apply inorder: true|false
    int b;
    if (!ParseBoolean(attr->value, &b)) {
      MK_INVALID_VALUE();
      return res;
    }
    qn->opts.inOrder = b;
    qn->opts.flags |= QueryNode_OverriddenInOrder;
    res = 1;

  } else if (STR_EQCASE(attr->name, attr->namelen, WEIGHT_ATTR)) {
    // Apply weight: [0  ... INF]
    double d;
    if (!ParseDouble(attr->value, &d, 1) || d < 0) {
      MK_INVALID_VALUE();
      return res;
    }
    qn->opts.weight = d;
    qn->opts.explicitWeight = true;
    res = 1;

  } else if (STR_EQCASE(attr->name, attr->namelen, PHONETIC_ATTR)) {
    // Apply phonetic: true|false
    int b;
    if (!ParseBoolean(attr->value, &b)) {
      MK_INVALID_VALUE();
      return res;
    }
    if (b) {
      qn->opts.phonetic = PHONETIC_ENABLED;  // means we specifically asked for phonetic matching
    } else {
      qn->opts.phonetic =
          PHONETIC_DISABLED;  // means we specifically asked no for phonetic matching
    }
    res = 1;
    // qn->opts.noPhonetic = PHONETIC_DEFAULT -> means no special asks regarding phonetics
    //                                          will be enable if field was declared phonetic

  } else if (STR_EQCASE(attr->name, attr->namelen, YIELD_SCORE_ATTR) &&
             qn->type == QN_SPARSE_VECTOR) {
    // The sparse score is a similarity, so it is yielded as a score rather than a distance.
    rm_free(qn->opts.distField);
    qn->opts.distField = (char *)attr->value;
    attr->value = NULL;
    res = 1;

  } else if (STR_EQCASE(attr->name, attr->namelen, YIELD_DISTANCE_ATTR) &&
             qn->opts.flags & QueryNode_YieldsDistance) {
    // Move ownership on the value string, so it won't get freed when releasing the QueryAttribute.
    qn->opts.distField = (char *)attr->value;
    attr->value = NULL;
    res = 1;

  } else if (STR_EQCASE(attr->name, attr->namelen, AS_ATTR)) {
    // Reports its own error, more specific than an unknown attribute.
    return IndexLoading_ApplyAlias(qn, attr, status);

  } else if (qn->type == QN_VECTOR) {
    res = QueryVectorNode_ApplyAttribute(qn->vn.vq, attr, status);
  }

  if (!res) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_NO_OPTION, "Invalid attribute", " %.*s", (int)attr->namelen,
                           attr->name);
  }
  return res;
}

int QueryNode_ApplyAttributes(QueryNode *qn, QueryAttribute *attrs, size_t len, QueryError *status) {
  for (size_t i = 0; i < len; i++) {
    if (!QueryNode_ApplyAttribute(qn, &attrs[i], status)) {
      return 0;
    }
  }
  return 1;
}

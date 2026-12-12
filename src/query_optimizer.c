/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "query_optimizer.h"

#include <string.h>

#include "aggregate/aggregate_plan.h"
#include "field_spec.h"
#include "index_loading.h"
#include "numeric_range_tree_ffi.h"
#include "query_internal.h"
#include "query_types.h"
#include "redismodule.h"
#include "result_processor.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "spec.h"
#include "util/arr/arr.h"
#include "vector_index.h"


QOptimizer *QOptimizer_New() {
  return rm_calloc(1, sizeof(QOptimizer));
}

void QOptimizer_Free(QOptimizer *opt) {
  if (opt->sortbyNode) {
    QueryNode_Free(opt->sortbyNode);
  }
  if (opt->boundaryNode) {
    QueryNode_Free(opt->boundaryNode);
  }
  rm_free(opt->unconditionalRanges);
  rm_free(opt);
}

static bool planHasSortKeys(const AGGPlan *pln) {
  DLLIST_FOREACH(nn, &pln->steps) {
    const PLN_BaseStep *stp = DLLIST_ITEM(nn, PLN_BaseStep, llnodePln);
    if (stp->type == PLN_T_ARRANGE && array_len(((const PLN_ArrangeStep *)stp)->sortKeys)) {
      return true;
    }
  }
  return false;
}

/* Whether any indexed document may hold array or multi-value entries for `field`.
 * On HASH indexes every field holds at most one scalar value. On disk-backed JSON indexes
 * `hasNonScalarValues` is not persisted across disk reload and there is no in-memory numeric tree,
 * so treat them conservatively as multi-valued. On in-memory JSON indexes, `assignDocId` sets
 * `field->hasNonScalarValues` whenever any document stores an array (`FLD_VAR_T_ARRAY`) under the
 * field (indexed or `NOINDEX`), including arrays with a single or zero numeric postings such as
 * `[null, 10]` or `[null]`. For numeric fields we also check `field->tree`'s multivalue flag
 * directly through a const pointer under the spec read lock (never reopening it via the mutable
 * `openNumericOrGeoIndex` API). */
static bool fieldMayHoldManyValues(const IndexSpec *spec, const FieldSpec *field) {
  if (!isSpecJson(spec) || !field) {
    return false;
  }
  if (spec->diskSpec != NULL || field->hasNonScalarValues) {
    return true;
  }
  if (field->types != INDEXFLD_T_NUMERIC) {
    return false;
  }
  const NumericRangeTree *tree = field->tree;
  return tree != NULL && NumericRangeTree_HasMultivaluedDocs(tree);
}

/* Resolve the sort keys after the first to the sorting-vector slots the optimizer's heap reads
 * them from. The heap only keeps `limit` results, so among results tied on the numeric key it must
 * keep the ones the sorter would rank first; it can only do so for keys in the sorting vector.
 * Non-scalar JSON tie-break keys are excluded so mixed-type comparisons stay in the ordinary
 * sorter and preserve its `QueryError` reporting (e.g. `Error converting string`). */
static bool resolveTieBreakKeys(QOptimizer *opt, const IndexSpec *spec,
                                const PLN_ArrangeStep *arng) {
  size_t numKeys = array_len(arng->sortKeys);
  for (size_t i = 1; i < numKeys; i++) {
    const char *name = arng->sortKeys[i];
    const FieldSpec *field = IndexSpec_GetFieldWithLength(spec, name, strlen(name));
    if (!field || !FieldSpec_IsSortable(field) || fieldMayHoldManyValues(spec, field)) {
      return false;
    }
    opt->tieBreakSortIdx[i - 1] = field->sortIdx;
  }
  opt->numTieBreakKeys = numKeys - 1;
  return true;
}

static bool sortKeysContain(const PLN_ArrangeStep *arng, const IndexSpec *spec, size_t startIdx,
                            const char *name, size_t len, bool skipNumeric) {
  if (len > 0 && name[0] == '@') {
    name++;
    len--;
  }
  for (size_t i = startIdx; i < array_len(arng->sortKeys); i++) {
    if (strlen(arng->sortKeys[i]) == len && memcmp(arng->sortKeys[i], name, len) == 0) {
      if (skipNumeric) {
        const FieldSpec *fs = IndexSpec_GetFieldWithLength(spec, name, len);
        if (fs && fs->types == INDEXFLD_T_NUMERIC) {
          return false;
        }
      }
      return true;
    }
  }
  return false;
}

/* Whether a LOAD step can change how any sort key is ranked relative to the sorting vector:
 * - `LOAD ... AS <sort key>` overwrites that key's value for any sort.
 * - For multi-key sorts, `LOAD *` loads raw strings into the row (breaking TEXT/TAG case and
 *   NUMERIC ordering), and a named `LOAD` of a later non-NUMERIC sort key brings its raw
 *   (un-lowercased) value. A named `LOAD` of a NUMERIC tie-break key matches plain, so it stays
 *   optimized. Single-key behavior is left unchanged to match master. */
static bool loadStepOverwritesSortKey(const PLN_LoadStep *lstp, const IndexSpec *spec,
                                      const PLN_ArrangeStep *arng) {
  bool isMultiKey = array_len(arng->sortKeys) > 1;
  if (isMultiKey && (lstp->base.flags & PLN_F_LOAD_ALL)) {
    return true;
  }
  ArgsCursor ac = lstp->args;
  while (!AC_IsAtEnd(&ac)) {
    const char *field = NULL;
    size_t fieldLen = 0;
    if (AC_GetString(&ac, &field, &fieldLen, 0) != AC_OK) {
      break;
    }
    if (AC_AdvanceIfMatch(&ac, SPEC_AS_STR) && !AC_IsAtEnd(&ac)) {
      const char *alias = NULL;
      size_t aliasLen = 0;
      if (AC_GetString(&ac, &alias, &aliasLen, 0) == AC_OK &&
          sortKeysContain(arng, spec, 0, alias, aliasLen, false)) {
        return true;
      }
      continue;
    }
    if (isMultiKey && sortKeysContain(arng, spec, 1, field, fieldLen, true)) {
      return true;
    }
  }
  return false;
}

/* Whether a step before the arrange step can drop rows or change their sort values. The optimizer
 * prunes documents while collecting them, before any later step runs, so such a step would act on
 * the rows the optimizer kept rather than on every match. Only LOAD without a sort-key alias
 * leaves rows and sort values as they are. */
static bool stepsBeforeCanReshapeRows(const AGGPlan *pln, const IndexSpec *spec,
                                      const PLN_ArrangeStep *arng) {
  DLLIST_FOREACH(nn, &pln->steps) {
    const PLN_BaseStep *stp = DLLIST_ITEM(nn, PLN_BaseStep, llnodePln);
    if (stp == &arng->base) {
      return false;
    }
    if (stp->type == PLN_T_LOAD) {
      if (loadStepOverwritesSortKey((const PLN_LoadStep *)stp, spec, arng)) {
        return true;
      }
      continue;
    }
    if (stp->type != PLN_T_ROOT) {
      return true;
    }
  }
  return false;
}

void QOptimizer_Parse(AREQ *req) {
  QOptimizer *opt = req->optimizer;
  RedisSearchCtx *sctx = AREQ_SearchCtx(req);
  opt->sctx = sctx;
  opt->hasPositionalConstraints =
      ((req->searchopts.flags & Search_InOrder) != 0) || (req->searchopts.slop >= 0);

  // get FieldSpec of sortby field and results limit
  PLN_ArrangeStep *arng = AGPLN_GetArrangeStep(AREQ_AGGPlan(req));
  if (arng) {
    opt->limit = arng->limit + arng->offset;
    if (!opt->limit) {
      opt->limit = DEFAULT_LIMIT;
    }
    if (array_len(arng->sortKeys)) {
      const char *name = arng->sortKeys[0];
      const FieldSpec *field = IndexSpec_GetFieldWithLength(sctx->spec, name, strlen(name));
      bool isMultiKey = array_len(arng->sortKeys) > 1;
      bool isDisk = sctx->spec->diskSpec != NULL;
      bool isNumericField = field && field->types == INDEXFLD_T_NUMERIC;
      bool mayHoldMany = isNumericField && fieldMayHoldManyValues(sctx->spec, field);
      if (isNumericField &&
          !(isMultiKey && (mayHoldMany || isDisk)) &&
          !stepsBeforeCanReshapeRows(AREQ_AGGPlan(req), sctx->spec, arng) &&
          resolveTieBreakKeys(opt, sctx->spec, arng)) {
        opt->field = field;
        opt->fieldName = name;
        opt->asc = arng->sortAscMap & 0x01;
        opt->sortAscMap = arng->sortAscMap;
        opt->sortFieldMayHoldManyValues = mayHoldMany;
      } else {
        // sortby a non-numeric field first, or by a later key the heap cannot read, no optimization
        opt->type = Q_OPT_NONE;
      }
    }
  }

  // Q_OPT_NO_SORTER drops every sorter in the pipeline, but AGPLN_GetArrangeStep
  // only sees the arrange step after the last GROUPBY. A SORTBY anywhere earlier
  // must still be sorted, so rule NO_SORTER out.
  if (!opt->field && opt->type != Q_OPT_NONE && planHasSortKeys(AREQ_AGGPlan(req))) {
    opt->type = Q_OPT_NONE;
  }

  // get scorer function if there is no sortby
  if (opt->field) {
    opt->scorerType = SCORER_TYPE_NONE;
  } else {
    const char *scorer = req->searchopts.scorerName;
    // Scorers reading only document metadata, never term data.
    if (scorer && (!strcmp(scorer, DOCSCORE_SCORER) ||
                   !strcmp(scorer, HAMMINGDISTANCE_SCORER))) {
      opt->scorerType = SCORER_TYPE_DOC;
    } else {
      // Every other scorer, including the default and any extension-provided
      // one, needs scoring. Claiming otherwise drops the scorer and sorter from
      // the pipeline, so results come back unranked.
      opt->scorerType = SCORER_TYPE_TERM;
    }
  }
}

#define INVALID_PTR ((void *)0xcafecafe) // Replace with BAD_POINTER

/* the function receives the QueryNode tree root and attempts to:
 * 1. find TEXT fields that need to be scored for some scorers
 * 2. find the numeric field used as SORTBY field  */
static QueryNode *checkQueryTypes(QueryNode *node, t_fieldIndex targetFieldIndex,
                                  QueryNode **parent, bool *reqScore) {
  QueryNode *ret = NULL;
  switch (node->type) {
    case QN_NUMERIC:
      // add support for multiple ranges on field
      if (targetFieldIndex != RS_INVALID_FIELD_INDEX && node->nn.nf->fieldIndex == targetFieldIndex) {
        ret = node;
      }
      break;

    case QN_PHRASE:  // INTERSECT
      // weight is different than 1
      if (node->opts.weight != 1) {
        break;
      }
      for (int i = 0; i < QueryNode_NumChildren(node); ++i) {
        QueryNode *cur = checkQueryTypes(node->children[i], targetFieldIndex, parent, reqScore);
        if (cur == INVALID_PTR) {
          return INVALID_PTR;
        }
        // we want to return numeric node and have its parent so we can remove it later.
        if (cur && cur->type == QN_NUMERIC && *parent == NULL) {
          if (ret != NULL) {
            return INVALID_PTR;
          }
          ret = cur;
        }
      }
      if (ret && parent) *parent = node;
      break;

    case QN_TOKEN:           // TEXT
    case QN_FUZZY:           // TEXT
    case QN_PREFIX:          // TEXT
    case QN_WILDCARD_QUERY:  // TEXT
    case QN_SPARSE_VECTOR:   // ranked by its dot product
      *reqScore = true;
      break;

    case QN_OPTIONAL:  // can't score optional ??
    case QN_NOT:       // can't score not      ??
    case QN_UNION:     // TODO
      for (int i = 0; i < QueryNode_NumChildren(node); ++i) {
        // ignore return value from a union since sortby optimization cannot be achieved.
        // check if it contains TEXT fields.
        checkQueryTypes(node->children[i], RS_INVALID_FIELD_INDEX, NULL, reqScore);
      }
      break;

    case QN_GEO:       // TODO: ADD GEO support
    case QN_GEOMETRY:
    case QN_NESTED:  // its numeric leaves are on elements, so never the SORTBY field
    case QN_IDS:       // NO SCORE
    case QN_TAG:       // NO SCORE
    case QN_LEXRANGE:  // NO SCORE, always a tag child
    case QN_VECTOR:    // NO SCORE
    case QN_WILDCARD:  // No SCORE
    case QN_NULL:
    case QN_MISSING:
      break;
  }
  return ret;
}

/* Widen `hull` to also cover `range`. */
static void widenToInclude(SortFieldBounds *hull, const SortFieldBounds *range) {
  if (range->min < hull->min) {
    hull->min = range->min;
    hull->minInclusive = range->minInclusive;
  } else if (range->min == hull->min) {
    hull->minInclusive |= range->minInclusive;
  }
  if (range->max > hull->max) {
    hull->max = range->max;
    hull->maxInclusive = range->maxInclusive;
  } else if (range->max == hull->max) {
    hull->maxInclusive |= range->maxInclusive;
  }
}

/* Tighten `acc` to the intersection of `acc` and `range`. */
static void narrowToIntersection(SortFieldBounds *acc, const SortFieldBounds *range) {
  if (range->min > acc->min) {
    acc->min = range->min;
    acc->minInclusive = range->minInclusive;
  } else if (range->min == acc->min) {
    acc->minInclusive &= range->minInclusive;
  }
  if (range->max < acc->max) {
    acc->max = range->max;
    acc->maxInclusive = range->maxInclusive;
  } else if (range->max == acc->max) {
    acc->maxInclusive &= range->maxInclusive;
  }
}

/* Whether every document matching `node` has its sort field inside some range, and if so, which.
 * The node stays in the tree as the exact filter; the range only bounds the optimizer's walk, so
 * it may be wider than the matches but never narrower. A range on the field bounds itself, an
 * intersection is bounded by the intersection of any ranges it contains on the field, and a union
 * by the hull of its branches when each of them is bounded. A union with an unbounded branch, and
 * every other node, bounds nothing. */
static bool impliedSortFieldBounds(const QueryNode *node, t_fieldIndex fieldIndex,
                                   SortFieldBounds *bounds) {
  switch (node->type) {
    case QN_NUMERIC: {
      const NumericFilter *nf = node->nn.nf;
      if (nf->fieldIndex != fieldIndex) {
        return false;
      }
      *bounds = (SortFieldBounds){.min = nf->min,
                                  .max = nf->max,
                                  .minInclusive = nf->minInclusive,
                                  .maxInclusive = nf->maxInclusive};
      return true;
    }

    case QN_PHRASE: {  // INTERSECT
      bool found = false;
      for (int i = 0; i < QueryNode_NumChildren(node); ++i) {
        SortFieldBounds childBounds;
        if (impliedSortFieldBounds(node->children[i], fieldIndex, &childBounds)) {
          if (!found) {
            *bounds = childBounds;
            found = true;
          } else {
            narrowToIntersection(bounds, &childBounds);
          }
        }
      }
      return found;
    }

    case QN_UNION: {
      if (QueryNode_NumChildren(node) == 0 ||
          !impliedSortFieldBounds(node->children[0], fieldIndex, bounds)) {
        return false;
      }
      for (int i = 1; i < QueryNode_NumChildren(node); ++i) {
        SortFieldBounds branch;
        if (!impliedSortFieldBounds(node->children[i], fieldIndex, &branch)) {
          return false;
        }
        widenToInclude(bounds, &branch);
      }
      return true;
    }

    default:
      return false;
  }
}

static bool isPureSortFieldRange(const QueryNode *node, t_fieldIndex fieldIndex) {
  return node->type == QN_NUMERIC && node->opts.weight == 1 &&
         node->nn.nf->fieldIndex == fieldIndex;
}

static int cmpSortFieldBoundsByMin(const void *a, const void *b) {
  const SortFieldBounds *ba = a;
  const SortFieldBounds *bb = b;
  if (ba->min < bb->min) return -1;
  if (ba->min > bb->min) return 1;
  if (ba->minInclusive != bb->minInclusive) return ba->minInclusive ? -1 : 1;
  return 0;
}

static bool isEmptySortFieldBounds(const SortFieldBounds *b) {
  // Reject NaN bounds as well as inverted (`min > max`) or open-point intervals.
  return !(b->min <= b->max) || (b->min == b->max && (!b->minInclusive || !b->maxInclusive));
}

/* Whether the union's branch intervals cover their hull contiguously without gaps.
 * Disjoint branches such as `@n:[0 0] | @n:[999999 999999]` leave a gap whose values would all
 * be scanned and rejected if lifted into a single hull walk; keeping the index union lets the
 * union seek directly across the gap. Empty or inverted branches are also rejected so `qsort`
 * never sees NaN and an empty pure branch cannot trigger a useless hull scan. */
static bool unionBranchesAreContiguous(const QueryNode *unionNode, t_fieldIndex targetFieldIndex,
                                       SortFieldBounds *hullOut) {
  int n = QueryNode_NumChildren(unionNode);
  if (n == 0) {
    return false;
  }
  SortFieldBounds stackBuf[8];
  SortFieldBounds *branches = n <= 8 ? stackBuf : rm_malloc((size_t)n * sizeof(*branches));
  bool ok = true;
  for (int i = 0; i < n; ++i) {
    if (!impliedSortFieldBounds(unionNode->children[i], targetFieldIndex, &branches[i]) ||
        isEmptySortFieldBounds(&branches[i])) {
      ok = false;
      break;
    }
  }
  if (ok) {
    qsort(branches, (size_t)n, sizeof(*branches), cmpSortFieldBoundsByMin);
    double reachMax = branches[0].max;
    bool reachMaxInc = branches[0].maxInclusive;
    for (int i = 1; i < n; ++i) {
      if (branches[i].min > reachMax ||
          (branches[i].min == reachMax && !branches[i].minInclusive && !reachMaxInc)) {
        ok = false;
        break;
      }
      if (branches[i].max > reachMax) {
        reachMax = branches[i].max;
        reachMaxInc = branches[i].maxInclusive;
      } else if (branches[i].max == reachMax) {
        reachMaxInc = reachMaxInc || branches[i].maxInclusive;
      }
    }
    if (ok) {
      hullOut->min = branches[0].min;
      hullOut->minInclusive = branches[0].minInclusive;
      hullOut->max = reachMax;
      hullOut->maxInclusive = reachMaxInc;
    }
  }
  if (branches != stackBuf) {
    rm_free(branches);
  }
  return ok;
}

/* Lift a keyset/lexicographic union whose every branch bounds the sort field contiguously (no
 * gaps) and at least one branch is a pure numeric range on it (such as
 * `@n:[(c +inf] | (@n:[c c] @m:[(k +inf])`). The pure numeric branches move into
 * `opt->unconditionalRanges` (checked in O(1) against each walked value), the remaining
 * conditional branches detach into `opt->boundaryNode`, and the union is removed from the main
 * query tree so `child` never builds an iterator over the full tail `@n:[(c +inf]`. */
static bool tryLiftUnion(QueryNode *unionNode, QueryNode *parent, int unionIdx, QueryNode **rootPtr,
                         t_fieldIndex targetFieldIndex, QOptimizer *opt) {
  if (unionNode->type != QN_UNION || unionNode->opts.weight != 1) {
    return false;
  }
  SortFieldBounds bounds;
  if (!unionBranchesAreContiguous(unionNode, targetFieldIndex, &bounds)) {
    return false;
  }

  size_t numChildren = (size_t)QueryNode_NumChildren(unionNode);
  size_t numPure = 0;
  for (int i = 0; i < QueryNode_NumChildren(unionNode); ++i) {
    if (isPureSortFieldRange(unionNode->children[i], targetFieldIndex)) {
      numPure++;
    }
  }
  if (numPure == 0) {
    return false;
  }

  // Preserve any field mask narrowing carried by the union or its enclosing intersection before
  // detaching or unwrapping `unionNode`.
  t_fieldMask inheritedMask = unionNode->opts.fieldMask;
  if (parent) {
    inheritedMask &= parent->opts.fieldMask;
  }

  // Detach the union from the main query tree.
  if (parent) {
    array_del_fast(parent->children, unionIdx);
    if (QueryNode_NumChildren(parent) == 0) {
      QueryNode_Free(parent);
      *rootPtr = NewWildcardNode();
    }
  } else {
    *rootPtr = NewWildcardNode();
  }

  if (numPure == numChildren) {
    // Every branch is a pure numeric range and `unionBranchesAreContiguous` proved their union
    // equals `bounds` without gaps, so walking `bounds` alone is exact with no residual filter.
    QueryNode_Free(unionNode);
    opt->boundaryNode = NULL;
  } else {
    opt->unconditionalRanges = rm_malloc(numPure * sizeof(*opt->unconditionalRanges));
    opt->numUnconditionalRanges = 0;
    for (int i = QueryNode_NumChildren(unionNode) - 1;
         i >= 0 && opt->numUnconditionalRanges < numPure; --i) {
      QueryNode *child = unionNode->children[i];
      if (isPureSortFieldRange(child, targetFieldIndex)) {
        const NumericFilter *nf = child->nn.nf;
        opt->unconditionalRanges[opt->numUnconditionalRanges++] =
            (SortFieldBounds){.min = nf->min,
                              .max = nf->max,
                              .minInclusive = nf->minInclusive,
                              .maxInclusive = nf->maxInclusive};
        array_del_fast(unionNode->children, i);
        QueryNode_Free(child);
      }
    }
    RS_ASSERT(opt->numUnconditionalRanges == numPure);

    // Keep only the remaining conditional branches in `opt->boundaryNode`.
    int remaining = QueryNode_NumChildren(unionNode);
    if (remaining == 1) {
      opt->boundaryNode = unionNode->children[0];
      array_clear(unionNode->children);
      QueryNode_Free(unionNode);
    } else {
      opt->boundaryNode = unionNode;
    }
    opt->boundaryNode->opts.fieldMask &= inheritedMask;
  }

  // Intersect with any remaining sort-field bounds in `*rootPtr` (e.g. a second keyset union in
  // the same intersection) so walks in either direction start at the tightest implied bound.
  SortFieldBounds remainingBounds;
  if (impliedSortFieldBounds(*rootPtr, targetFieldIndex, &remainingBounds)) {
    narrowToIntersection(&bounds, &remainingBounds);
  }

  opt->hasImpliedBounds = true;
  opt->impliedBounds = bounds;
  return true;
}

static bool liftUnionSortRanges(QueryNode **rootPtr, t_fieldIndex targetFieldIndex,
                                QOptimizer *opt) {
  QueryNode *root = *rootPtr;
  if (root->type == QN_UNION) {
    return tryLiftUnion(root, NULL, -1, rootPtr, targetFieldIndex, opt);
  }
  if (root->type == QN_PHRASE && root->opts.weight == 1 && !root->pn.exact &&
      !opt->hasPositionalConstraints && !root->opts.inOrder && root->opts.maxSlop == -1) {
    for (int i = 0; i < QueryNode_NumChildren(root); ++i) {
      if (tryLiftUnion(root->children[i], root, i, rootPtr, targetFieldIndex, opt)) {
        return true;
      }
    }
  }
  return false;
}

void QOptimizer_QueryNodes(QueryNode **rootPtr, QOptimizer *opt) {
  QueryNode *root = *rootPtr;
  const FieldSpec *field = opt->field;
  bool isSortby = !!field;
  t_fieldIndex targetFieldIndex = field ? field->index : RS_INVALID_FIELD_INDEX;
  bool hasOther = false;

  // Every rewrite a numeric SORTBY enables drops the values a loading clause attaches: the numeric
  // top-k yields results of its own. Without SORTBY the optimizer only picks the scorer.
  if (isSortby && IndexLoading_TreeLoads(root)) {
    opt->type = Q_OPT_NONE;
    return;
  }

  if (root->type == QN_WILDCARD) {
    opt->scorerType = SCORER_TYPE_NONE;
  }

  // find the sortby numeric node and remove it from query node tree
  QueryNode *parentNode = NULL;
  QueryNode *numSortbyNode = checkQueryTypes(root, targetFieldIndex, &parentNode, &opt->scorerReq);
  if (numSortbyNode && numSortbyNode != INVALID_PTR) {
    RS_LOG_ASSERT(numSortbyNode->type == QN_NUMERIC, "found it");
    // numeric is part of an intersect. remove it for optimizer reader
    if (parentNode) {
      for (int i = 0; i < QueryNode_NumChildren(parentNode); ++i) {
        if (parentNode->children[i] == numSortbyNode) {
          array_del_fast(parentNode->children, i);
          break;
        }
      }
      numSortbyNode->nn.nf->limit = opt->limit;
      numSortbyNode->nn.nf->ascending = opt->asc;
      opt->sortbyNode = numSortbyNode;
      opt->nf = numSortbyNode->nn.nf;
    } else {
      // tree has only numeric range. scan range large enough for requested limit
      if (opt->type == Q_OPT_UNDECIDED) {
        opt->type = Q_OPT_PARTIAL_RANGE;
      }
      return;
    }
  }

  // No single range on the sort field could be lifted out of the tree, but the query may still
  // confine the field to one, such as a keyset cursor's `@n:[(c +inf] | (@n:[c c] ...)`.
  // On a field with several values per document the predicates constrain any of them, not the
  // value the document sorts by, so they bound nothing the walk could start from.
  if (isSortby && !opt->nf && !opt->sortFieldMayHoldManyValues &&
      !liftUnionSortRanges(rootPtr, targetFieldIndex, opt)) {
    opt->hasImpliedBounds = impliedSortFieldBounds(*rootPtr, targetFieldIndex, &opt->impliedBounds);
  }
  root = *rootPtr;

  // there is no sorting field and scorer is required - we must check all results
  if ((!isSortby && opt->scorerReq) || (root->type == QN_VECTOR && root->vn.vq->type == VECSIM_QT_KNN)) {
    if (opt->type == Q_OPT_UNDECIDED) {
      opt->type = Q_OPT_NONE;
    }
    return;
  }

  // there are no other filter except for our numeric
  // if has sortby, use limited range
  // else, return after enough result found
  if (!opt->scorerReq) {
    if (isSortby) {
      if (opt->type == Q_OPT_UNDECIDED) {
        opt->type = Q_OPT_PARTIAL_RANGE;
      }
      return;
    } else {
      if (opt->type == Q_OPT_UNDECIDED) {
        opt->type = Q_OPT_NO_SORTER;
      }
      // No need for scorer, and there is no sorter. we can avoid calculating scores
      opt->scorerType = SCORER_TYPE_NONE;
      return;
    }
  }
}

void QOptimizer_UpdateTotalResults(AREQ *req) {
    PLN_ArrangeStep *arng = AGPLN_GetArrangeStep(AREQ_AGGPlan(req));
    size_t reqLimit = arng && arng->isLimited ? arng->limit : DEFAULT_LIMIT;
    size_t reqOffset = arng && arng->isLimited ? arng->offset : 0;
    QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(req);
    // Fold the loader-drop correction into the total before offset/limit rewrites it,
    // then clear it so it isn't subtracted again at reply time. This keeps the
    // skippedResults <= totalResults invariant that QITR_ReportedTotal asserts.
    qctx->totalResults = QITR_ReportedTotal(qctx);
    qctx->skippedResults = 0;
    qctx->totalResults = qctx->totalResults > reqOffset ?
                              qctx->totalResults - reqOffset : 0;
    if(qctx->totalResults > reqLimit) {
      qctx->totalResults = reqLimit;
    }
}

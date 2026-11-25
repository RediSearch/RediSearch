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
#include <math.h>

#include "iterators_ffi.h"
#include "query_eval_ffi.h"
#include "aggregate/aggregate_plan.h"
#include "field.h"
#include "field_spec.h"
#include "numeric_range_tree_ffi.h"
#include "numeric_score_source.h"
#include "obfuscation/hidden.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "query_internal.h"
#include "query_types.h"
#include "redismodule.h"
#include "result_processor.h"
#include "result_processor_ffi.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "rqe_iterator_type.h"
#include "spec.h"
#include "util/arr/arr.h"
#include "vector_index.h"
#include "numeric_filter.h"
#include "redis_index.h"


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

/* Resolve the sort keys after the first to the sorting-vector slots the optimizer's heap reads
 * them from. The heap only keeps `limit` results, so among results tied on the numeric key it must
 * keep the ones the sorter would rank first; it can only do so for keys in the sorting vector. */
static bool resolveTieBreakKeys(QOptimizer *opt, const IndexSpec *spec,
                                const PLN_ArrangeStep *arng) {
  size_t numKeys = array_len(arng->sortKeys);
  for (size_t i = 1; i < numKeys; i++) {
    const char *name = arng->sortKeys[i];
    const FieldSpec *field = IndexSpec_GetFieldWithLength(spec, name, strlen(name));
    if (!field || !FieldSpec_IsSortable(field)) {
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

/* Whether any indexed document holds multiple numeric values for `field`.
 * On HASH indexes every numeric field holds at most one value. On JSON indexes any path
 * (including `$.n`) can select an array for some doc, so we check the field's numeric range tree
 * directly: `NumericRangeTree_HasMultivaluedDocs` is set whenever any doc was indexed under more
 * than one value, keeping scalar JSON indexes optimized while avoiding multi-value mismatches. */
static bool fieldMayHoldManyValues(const IndexSpec *spec, const FieldSpec *field) {
  if (!isSpecJson(spec) || !field || field->types != INDEXFLD_T_NUMERIC) {
    return false;
  }
  const NumericRangeTree *tree =
      openNumericOrGeoIndex((IndexSpec *)spec, (FieldSpec *)field, DONT_CREATE_INDEX);
  return tree != NULL && NumericRangeTree_HasMultivaluedDocs(tree);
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
      bool isNumericField = field && field->types == INDEXFLD_T_NUMERIC;
      bool mayHoldMany = isNumericField && fieldMayHoldManyValues(sctx->spec, field);
      if (isNumericField &&
          !(isMultiKey && mayHoldMany) &&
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

#define INVALUD_PTR ((void *)0xcafecafe) // Replace with BAD_POINTER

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
        // we want to return numeric node and have its parent so we can remove it later.
        if (cur && cur->type == QN_NUMERIC && *parent == NULL) {
          if (ret != NULL || cur == INVALUD_PTR) {
            return INVALUD_PTR;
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

/* Whether the union's branch intervals cover their hull contiguously without gaps.
 * Disjoint branches such as `@n:[0 0] | @n:[999999 999999]` leave a gap whose values would all
 * be scanned and rejected if lifted into a single hull walk; keeping the indexed OR lets the
 * union seek directly across the gap. */
static bool unionBranchesAreContiguous(const QueryNode *unionNode, t_fieldIndex targetFieldIndex,
                                       SortFieldBounds *hullOut) {
  int n = QueryNode_NumChildren(unionNode);
  if (n == 0) {
    return false;
  }
  SortFieldBounds stackBuf[8];
  SortFieldBounds *branches =
      n <= 8 ? stackBuf : rm_malloc((size_t)n * sizeof(*branches));
  bool ok = true;
  for (int i = 0; i < n; ++i) {
    if (!impliedSortFieldBounds(unionNode->children[i], targetFieldIndex, &branches[i])) {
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
static bool tryLiftUnion(QueryNode *unionNode, QueryNode *parent, int unionIdx,
                         QueryNode **rootPtr, t_fieldIndex targetFieldIndex, QOptimizer *opt) {
  if (unionNode->type != QN_UNION || unionNode->opts.weight != 1) {
    return false;
  }
  SortFieldBounds bounds;
  if (!unionBranchesAreContiguous(unionNode, targetFieldIndex, &bounds)) {
    return false;
  }

  size_t numPure = 0;
  for (int i = 0; i < QueryNode_NumChildren(unionNode); ++i) {
    if (isPureSortFieldRange(unionNode->children[i], targetFieldIndex)) {
      numPure++;
    }
  }
  if (numPure == 0) {
    return false;
  }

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

  // Keep only the remaining conditional branches in `opt->boundaryNode`.
  int remaining = QueryNode_NumChildren(unionNode);
  if (remaining == 0) {
    QueryNode_Free(unionNode);
    opt->boundaryNode = NULL;
  } else if (remaining == 1) {
    opt->boundaryNode = unionNode->children[0];
    array_clear(unionNode->children);
    QueryNode_Free(unionNode);
  } else {
    opt->boundaryNode = unionNode;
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

  if (root->type == QN_WILDCARD) {
    opt->scorerType = SCORER_TYPE_NONE;
  }

  // find the sortby numeric node and remove it from query node tree
  QueryNode *parentNode = NULL;
  QueryNode *numSortbyNode = checkQueryTypes(root, targetFieldIndex, &parentNode, &opt->scorerReq);
  if (numSortbyNode && numSortbyNode != INVALUD_PTR) {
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

// creates an intersect from root and numeric
static void updateRootIter(AREQ *req, QueryIterator *root, QueryIterator *new) {
  if (root->type == INTERSECT_ITERATOR) {
    AddIntersectionIteratorChild(root, new);
  } else {
    QueryIterator **its = rm_malloc(2 * sizeof(*its));
    its[0] = root;
    its[1] = new;
    // use slop==-1 and inOrder==0 since not applicable
    // use weight 1 since we checked at `checkQueryTypes`
    QueryIteratorTree_SetRoot(req->iteratorTree, NewIntersectionIterator(its, 2, -1, 0, 1));
  }
}

// The strategy the profile reports for `qOpt`. Only the two strategies that
// reach the numeric top-k iterator are representable; every other optimizer type
// builds a different plan and never gets here.
static NumericOptimizerMode numericOptimizerMode(const QOptimizer *qOpt) {
  return qOpt->type == Q_OPT_HYBRID ? NUMERIC_OPTIMIZER_MODE_HYBRID
                                    : NUMERIC_OPTIMIZER_MODE_PARTIAL_RANGE;
}

// Build a Rust numeric top-k iterator for the sort field. Opens the field's
// numeric range tree and hands the residual query (`root`) to the Rust reducer as
// the filter child. Returns NULL when the heap for OFFSET/LIMIT cannot be
// reserved, leaving `root` with the caller.
static QueryIterator *newNumericTopKFromOptimizer(AREQ *req, QOptimizer *qOpt, QueryIterator *root,
                                                  QueryError *status) {
  IndexSpec *spec = qOpt->sctx->spec;
  const FieldSpec *field =
      IndexSpec_GetFieldWithLength(spec, qOpt->fieldName, strlen(qOpt->fieldName));
  const NumericRangeTree *tree = openNumericOrGeoIndex(spec, (FieldSpec *)field, DONT_CREATE_INDEX);
  if (!tree) {
    // No numeric index for the field, so no document has a value for it. A range lifted out of
    // the query (or implied by a union) matches nothing; otherwise the query alone decides the
    // matches, which all tie on the field, so it runs unoptimized.
    bool requiresValue = (qOpt->nf != NULL) || qOpt->hasImpliedBounds;
    if (!requiresValue) {
      return root;
    }
    root->Free(root);
    return NewEmptyIterator();
  }

  QueryIterator *boundaryIter = NULL;
  if (qOpt->boundaryNode) {
    QueryNode *savedRoot = req->ast.root;
    req->ast.root = qOpt->boundaryNode;
    QueryIteratorTree *boundaryTree = QAST_Iterate(&req->ast, &req->searchopts,
                                                   AREQ_SearchCtx(req), AREQ_RequestFlags(req),
                                                   status);
    req->ast.root = savedRoot;
    if (QueryError_HasError(status)) {
      QueryIteratorTree_Free(boundaryTree);
      return NULL;
    }
    boundaryIter = QueryIteratorTree_Root(boundaryTree);
    QueryIteratorTree_SetRoot(boundaryTree, NewEmptyIterator());
    QueryIteratorTree_Free(boundaryTree);
  }

  // With no explicit numeric range, scan either the range the query implies (e.g. a keyset union)
  // or the whole field.
  NumericFilter syntheticRange =
      qOpt->hasImpliedBounds
          ? (NumericFilter){.fieldIndex = field->index,
                            .min = qOpt->impliedBounds.min,
                            .max = qOpt->impliedBounds.max,
                            .minInclusive = qOpt->impliedBounds.minInclusive,
                            .maxInclusive = qOpt->impliedBounds.maxInclusive,
                            .ascending = qOpt->asc}
          : (NumericFilter){.fieldIndex = field->index,
                            .min = -INFINITY,
                            .max = INFINITY,
                            .minInclusive = true,
                            .maxInclusive = true,
                            .ascending = qOpt->asc};
  const NumericFilter *nf = qOpt->nf ? qOpt->nf : &syntheticRange;
  FieldFilterContext filterCtx = {
      .field = {.index_tag = FieldMaskOrIndex_Index, .index = field->index},
      .predicate = FIELD_EXPIRATION_PREDICATE_DEFAULT};
  // Only an unbounded walk over the whole field can leave matches without a sort value unvisited.
  NumericTopKRangeBound *uncondBounds = NULL;
  if (qOpt->numUnconditionalRanges > 0) {
    uncondBounds = rm_malloc(qOpt->numUnconditionalRanges * sizeof(*uncondBounds));
    for (size_t i = 0; i < qOpt->numUnconditionalRanges; i++) {
      uncondBounds[i] = (NumericTopKRangeBound){
          .min = qOpt->unconditionalRanges[i].min,
          .max = qOpt->unconditionalRanges[i].max,
          .min_inclusive = qOpt->unconditionalRanges[i].minInclusive,
          .max_inclusive = qOpt->unconditionalRanges[i].maxInclusive,
      };
    }
  }
  NumericTopKSortSpec sortSpec = {
      .sort_asc_map = qOpt->sortAscMap,
      .tie_break_sort_idx = qOpt->numTieBreakKeys ? qOpt->tieBreakSortIdx : NULL,
      .num_tie_break_keys = qOpt->numTieBreakKeys,
      .collect_missing = (qOpt->nf == NULL) && !qOpt->hasImpliedBounds,
      .unconditional_ranges = uncondBounds,
      .num_unconditional_ranges = qOpt->numUnconditionalRanges,
      .boundary_iter = boundaryIter,
  };
  QueryIterator *res = NewNumericTopKIterator(tree, nf, qOpt->limit, spec->docs.size,
                                              numericOptimizerMode(qOpt), root, qOpt->sctx,
                                              &filterCtx, &sortSpec);
  rm_free(uncondBounds);
  return res;
}

// wraps root with a numeric top-k iterator, leaving root in place if that fails
static int setOptimizerRoot(AREQ *req, QOptimizer *opt, QueryIterator *root, QueryError *status) {
  QueryIterator *optimized = newNumericTopKFromOptimizer(req, opt, root, status);
  if (!optimized) {
    if (!QueryError_HasError(status)) {
      QueryError_SetError(status, QUERY_ERROR_CODE_LIMIT, "OFFSET/LIMIT too large for optimizer allocation");
    }
    return REDISMODULE_ERR;
  }
  QueryIteratorTree_SetRoot(req->iteratorTree, optimized);
  return REDISMODULE_OK;
}

int QOptimizer_Iterators(AREQ *req, QOptimizer *opt, QueryError *status) {
  IndexSpec *spec = AREQ_SearchCtx(req)->spec;
  QueryIterator *root = QueryIteratorTree_Root(req->iteratorTree);

  // The numeric top-k iterator and the Q_OPT_UNDECIDED numeric fallback both rely on
  // the RAM DocTable / NumericRangeTree. AREQ_Compile rejects the queries that
  // would set QEXEC_OPTIMIZE on disk specs (DIALECT 4 and WITHOUTCOUNT), so this
  // function should never be entered for them.
  RS_ASSERT(!spec->diskSpec);

  switch (opt->type) {
    case Q_OPT_HYBRID:
      RS_ABORT("cannot be decided earlier");

    // Nothing to do here
    case Q_OPT_NO_SORTER:
    case Q_OPT_NONE:
    case Q_OPT_FILTER:
      return REDISMODULE_OK;

    // limit range to number of required LIMIT
    case Q_OPT_PARTIAL_RANGE: {
      if (root->type == WILDCARD_ITERATOR) {
        if (setOptimizerRoot(req, opt, root, status) != REDISMODULE_OK) {
          return REDISMODULE_ERR;
        }
      } else if (req->ast.root->type == QN_NUMERIC) {
        // trim the union numeric iterator to have the minimal number of ranges
        if (root->type == UNION_ITERATOR) {
          TrimUnionIterator(root, opt->limit, opt->asc);
        }
      } else {
        if (setOptimizerRoot(req, opt, root, status) != REDISMODULE_OK) {
          return REDISMODULE_ERR;
        }
      }
      return REDISMODULE_OK;
    }
    case Q_OPT_UNDECIDED: {
      if (!opt->field) {
        // TODO: For now set to NONE. Maybe add use of FILTER
        opt->type = Q_OPT_NONE;
        // Read `fieldIndex` rather than deriving it from a FieldSpec* captured earlier,
        // which could already be freed by now.
        FieldFilterContext filterCtx = {.field = {.index_tag = FieldMaskOrIndex_Index, .index = opt->sortbyNode->nn.nf->fieldIndex}, .predicate = FIELD_EXPIRATION_PREDICATE_DEFAULT};
        QueryIterator *numericIter = NewNumericFilterIterator(AREQ_SearchCtx(req), opt->sortbyNode->nn.nf, INDEXFLD_T_NUMERIC,
                                                              &req->ast.config, &filterCtx);
        updateRootIter(req, root, numericIter);
        return REDISMODULE_OK;
      }
      opt->type = Q_OPT_HYBRID;
      // replace root with a numeric top-k iterator
      if (setOptimizerRoot(req, opt, root, status) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
      }
    }
  }
  return REDISMODULE_OK;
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

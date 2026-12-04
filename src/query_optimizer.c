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
#include "aggregate/expr/expression.h"
#include "field.h"
#include "field_spec.h"
#include "index_loading.h"
#include "numeric_score_source.h"
#include "obfuscation/hidden.h"
#include "pipeline/pipeline.h"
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

// The pipeline parses APPLY and FILTER expressions only once the optimizer has been chosen, so
// parse them here to find out whether any of them reads the index result. A parse error is left
// for the pipeline to report.
static bool planReadsIndexResult(const AGGPlan *pln) {
  DLLIST_FOREACH(nn, &pln->steps) {
    const PLN_BaseStep *stp = DLLIST_ITEM(nn, PLN_BaseStep, llnodePln);
    if (stp->type != PLN_T_APPLY && stp->type != PLN_T_FILTER) {
      continue;
    }
    QueryError status = QueryError_Default();
    RSExpr *expr = ExprAST_Parse(((const PLN_MapFilterStep *)stp)->expr, &status);
    const bool reads = ExprAST_ReadsIndexResult(expr);
    ExprAST_Free(expr);
    QueryError_ClearError(&status);
    if (reads) {
      return true;
    }
  }
  return false;
}

void QOptimizer_Parse(AREQ *req) {
  QOptimizer *opt = req->optimizer;
  RedisSearchCtx *sctx = AREQ_SearchCtx(req);
  opt->sctx = sctx;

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
      // The optimizer reader yields only each match's numeric value, dropping the term records
      // that highlighting, scoring and matched_terms() read.
      const bool needsTermRecords = QEFlags_RequireIndexResultsDownstream(AREQ_RequestFlags(req)) ||
                                    planReadsIndexResult(AREQ_AGGPlan(req));
      if (array_len(arng->sortKeys) == 1 && field && field->types == INDEXFLD_T_NUMERIC &&
          !needsTermRecords) {
        opt->field = field;
        opt->fieldName = name;
        opt->asc = arng->sortAscMap & 0x01;
      } else {
        // sortby other fields, more than one sort key, or term records needed: no optimization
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

void QOptimizer_QueryNodes(QueryNode *root, QOptimizer *opt) {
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
static QueryIterator *newNumericTopKFromOptimizer(QOptimizer *qOpt, QueryIterator *root) {
  IndexSpec *spec = qOpt->sctx->spec;
  const FieldSpec *field =
      IndexSpec_GetFieldWithLength(spec, qOpt->fieldName, strlen(qOpt->fieldName));
  const NumericRangeTree *tree = openNumericOrGeoIndex(spec, (FieldSpec *)field, DONT_CREATE_INDEX);
  if (!tree) {
    // No numeric index for the field: nothing to scan. `NewNumericTopKIterator`
    // has not adopted `root` yet, so free it here.
    root->Free(root);
    return NewEmptyIterator();
  }

  // With no explicit numeric range, scan the whole field.
  NumericFilter wholeField = {.fieldIndex = field->index,
                              .min = -INFINITY,
                              .max = INFINITY,
                              .minInclusive = true,
                              .maxInclusive = true,
                              .ascending = qOpt->asc};
  const NumericFilter *nf = qOpt->nf ? qOpt->nf : &wholeField;
  FieldFilterContext filterCtx = {
      .field = {.index_tag = FieldMaskOrIndex_Index, .index = field->index},
      .predicate = FIELD_EXPIRATION_PREDICATE_DEFAULT};
  return NewNumericTopKIterator(tree, nf, qOpt->limit, spec->docs.size, numericOptimizerMode(qOpt),
                                root, qOpt->sctx, &filterCtx);
}

// wraps root with a numeric top-k iterator, leaving root in place if that fails
static int setOptimizerRoot(AREQ *req, QOptimizer *opt, QueryIterator *root, QueryError *status) {
  QueryIterator *optimized = newNumericTopKFromOptimizer(opt, root);
  if (!optimized) {
    QueryError_SetError(status, QUERY_ERROR_CODE_LIMIT, "OFFSET/LIMIT too large for optimizer allocation");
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
        // A loading clause's decorator reports its union's type, but is not one.
        if (root->type == UNION_ITERATOR && !IndexLoading_NodeLoads(req->ast.root)) {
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

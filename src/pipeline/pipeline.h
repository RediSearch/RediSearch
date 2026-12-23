/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#pragma once

#include "aggregate/aggregate_plan.h"
#include "query.h"
#include "query_eval.h"
#include "query_flags.h"
#include "query_request.h"

#ifdef __cplusplus
extern "C" {
#endif

// Referenced only by pointer here; defined in hybrid/hybrid_search_result.h.
typedef struct HybridExplainContext HybridExplainContext;

/**
 * Whether a buffering result processor must preserve each result's
 * `RSIndexResult` past the point where it is buffered across an iterator
 * advance, by deep-copying it.
 *
 * The known downstream readers are the highlighter
 * (`QEXEC_F_SEND_HIGHLIGHT`) and the `matched_terms()` aggregate function.
 * `matched_terms()` is detected later from parsed APPLY/FILTER expressions and
 * can force preservation even without scores. At this flag-only stage we also
 * keep score-returning requests on the conservative copy path to preserve the
 * existing rich-result behavior.
 */
static inline bool QEFlags_RequireIndexResultsDownstream(QEFlags flags) {
  return (flags & QEXEC_F_SEND_HIGHLIGHT) ||
         (flags & (QEXEC_F_SEND_SCORES | QEXEC_F_SEND_SCORES_AS_FIELD));
}

/**
 * Common parameters shared across different pipeline types in RediSearch.
 * This struct contains the core components needed by all pipeline operations,
 * whether they're for indexing, aggregation, or search queries.
 */
typedef struct CommonPipelineParams {
  /** Redis search context containing index spec and Redis module context.
   *  This context is owned by the request and provides access to the index
   *  configuration, field definitions, and Redis module APIs. */
  RedisSearchCtx *sctx;

  /** Bitfield flags controlling query execution behavior and output format.
   *  Includes flags like QEXEC_F_IS_SEARCH, QEXEC_F_SEND_SCORES, QEXEC_F_PROFILE, etc.
   *  These flags determine how results are processed, formatted, and returned. */
  uint32_t reqflags;

  /** Query optimizer instance that holds optimization parameters and state.
   *  Used to apply various query optimizations like iterator reordering,
   *  early termination, and scoring optimizations. */
  struct QOptimizer *optimizer;

  /** Name to use as the score alias, used by both scorer and sorter. */
  const char* scoreAlias;
} CommonPipelineParams;

typedef struct GroupByLimits {
  /** Effective maximum number of GROUPBY groups this pipeline may materialize. */
  size_t maxGroups;
} GroupByLimits;

static inline GroupByLimits GroupByLimits_Default(size_t maxGroups) {
  GroupByLimits limits = {0};
  limits.maxGroups = maxGroups;
  return limits;
}

static inline GroupByLimits GroupByLimits_ForCoordinator(size_t maxGroups, size_t shardCount) {
  GroupByLimits limits = GroupByLimits_Default(maxGroups);
  if (shardCount == 0) {
    shardCount = 1;
  }
  limits.maxGroups *= shardCount;
  return limits;
}

/**
 * Parameters specific to result processing and output formatting pipeline construction.
 * This struct extends CommonPipelineParams with additional configuration needed for
 * processing search results through operations like filtering, sorting, grouping,
 * field loading, and output formatting. Used by both FT.SEARCH and FT.AGGREGATE
 * commands when building the result processing part of the query pipeline.
 */
typedef struct AggregationPipelineParams {
  /** Common pipeline parameters shared with other pipeline types */
  CommonPipelineParams common;

  /** List of fields to be included in the output and processed by result processors.
   *  This determines which document fields are loaded, transformed, and returned
   *  to the client. Used by RETURN, LOAD, and other field-specific operations. */
  FieldList *outFields;

  /** Maximum number of results that can be returned by this aggregation.
   *  This limit is enforced at various stages of the pipeline to prevent
   *  memory exhaustion and ensure reasonable response times. Takes precedence
   *  over individual step limits when smaller. */
  size_t maxResultsLimit;

  /** GROUPBY materialization limits for this pipeline. */
  GroupByLimits groupByLimits;

  /** Language setting for text highlighting and language-specific processing.
   *  Used by highlighting result processors to apply proper stemming,
   *  tokenization, and markup for the specified language. */
  RSLanguage language;

  /** The request's `diskScoreSkippingQuery`, taken when the request was created: whether a score
   *  sorter may pass its heap minimum upstream as a threshold. */
  bool diskScoreSkippingQuery;
} AggregationPipelineParams;

/**
 * Parameters specific to the document retrieval and scoring pipeline construction.
 * This struct extends CommonPipelineParams with components needed for the initial
 * phase of query execution, where the query is executed against the index to find
 * matching documents and calculate their relevance scores. This is the "search" part
 * that happens before aggregation, filtering, and result formatting.
 */
typedef struct QueryPipelineParams {
    /** Common pipeline parameters shared with other pipeline types */
    CommonPipelineParams common;

    /** Abstract syntax tree representing the parsed search query structure.
     *  Contains the logical query tree with search terms, boolean operators (AND/OR),
     *  and filters that will be used to create the iterator hierarchy for finding
     *  matching documents in the index. */
    const QueryAST *ast;

    /** Iterator tree that searches through the index to find matching documents.
     *  Its root is the top-level iterator, typically a union or intersection
     *  iterator that coordinates child iterators for different search terms and
     *  filters. It produces the initial set of candidate documents. */
    QueryIteratorTree *iteratorTree;

    /** Slot ranges for the root iterator, used for cluster-aware query execution. */
    const RedisModuleSlotRangeArray *querySlots;
    uint32_t keySpaceVersion;

    /** Name of the scoring function to use for document relevance calculation.
     *  Examples include "BM25", "TFIDF", or custom scorer names. This determines
     *  how documents are ranked by relevance. If NULL, the default scorer is used. */
    const char *scorerName;

    /** Request configuration containing timeout policies and execution settings.
     *  Determines how the search query behaves under timeout conditions and other
     *  execution constraints like memory limits. */
    RequestConfig *reqConfig;
} QueryPipelineParams;


/**
 * Parameters specific to hybrid search pipeline construction.
 * This struct extends the pipeline parameter system to support hybrid search operations
 * that combine multiple search requests (e.g., vector + text search) and merge their
 * results using sophisticated scoring algorithms. Used by HybridRequest_BuildPipeline.
 */
typedef struct HybridPipelineParams {
    /** Aggregation pipeline parameters for result processing and output formatting.
     *  Contains all the standard parameters needed for processing search results,
     *  including field loading, sorting, filtering, and output formatting that
     *  will be applied to the merged hybrid search results. */
    AggregationPipelineParams aggregationParams;

    /** Hybrid scoring context containing algorithms and parameters for result merging.
     *  This context defines how results from different search modalities (vector, text, etc.)
     *  are combined and scored. The pipeline takes ownership of this pointer and will
     *  free it during cleanup. Can be NULL for default scoring behavior. */
    HybridScoringContext *scoringCtx;

    /** EXPLAINSCORE wrapper context (see HybridExplainContext), built at parse
     *  time when EXPLAINSCORE is set. Ownership transfers to the hybrid merger in
     *  HybridRequest_BuildMergePipeline; freed via HybridPipelineParams_Cleanup if
     *  the merge pipeline is never built. NULL ⇒ no EXPLAINSCORE wrapping. */
    HybridExplainContext *explainCtx;

    /** Aliases the LOAD steps give `@__score` (names point into the LOAD arguments). The merged
     *  score is written under each, since the subqueries only know their own scores. Consumed by
     *  HybridRequest_BuildMergePipeline; freed via HybridPipelineParams_Cleanup otherwise. */
    arrayof(const char *) scoreAliases;
} HybridPipelineParams;

/**
 * Main query pipeline structure that orchestrates the entire query execution process.
 * This struct represents a complete query execution pipeline, combining both the
 * logical plan (what operations to perform) and the execution context (how to
 * perform them). It serves as the central coordination point for all query processing.
 */
typedef struct Pipeline {
  /** Aggregation plan containing the logical sequence of processing steps.
   *  This plan defines the operations to be performed (filtering, sorting,
   *  grouping, etc.) and their order. It's built from the parsed query and
   *  serves as the blueprint for result processor creation. */
  AGGPlan ap;

  /** Query processing context that manages the execution state and result processors.
   *  Contains the chain of result processors, error handling, timeout management,
   *  and execution statistics. This is where the actual query execution happens,
   *  with data flowing through the processor chain defined by the aggregation plan. */
  QueryProcessingCtx qctx;

  /** How many keys the query part put in the first lookup: the fields the query computes (the
   *  score, the yielded vector distances) rather than loads from the document. Zero in a hybrid
   *  subquery; `Pipeline_BuildQueryPart` says why. */
  size_t numComputedKeys;
} Pipeline;

/**
 * Initialize a query pipeline with the specified timeout policy and error handling.
 * This function sets up the basic pipeline structure, initializes the query processing
 * context, and prepares the pipeline for step addition and execution.
 *
 * @param pipeline The pipeline structure to initialize
 * @param request The owning request: its timeout and ON_OOM policies, its timeout state, and its
 *        reply error slot, which the running pipeline reports into
 */
void Pipeline_Initialize(Pipeline *pipeline, QueryRequest *request);

/**
 * Clean up and free all resources associated with a query pipeline.
 * This function releases the result processor chain, frees all aggregation plan steps.
 * Should be called when the pipeline is no longer needed.
 *
 * @param pipeline The pipeline to clean up
 */
void Pipeline_Clean(Pipeline *pipeline);

#ifdef __cplusplus
}
#endif

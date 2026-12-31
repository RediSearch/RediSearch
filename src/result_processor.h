/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#pragma once

#include "redisearch.h"
#include "sorting_vector.h"
#include "concurrent_ctx.h"
#include "search_ctx.h"
#include "iterators/iterator_api.h"
#include "search_options.h"
#include "extension.h"
#include "score_explain.h"
#include "rs_wall_clock.h"
#include "util/references.h"
#include "hybrid/hybrid_scoring.h"
#include "hybrid/hybrid_lookup_context.h"
#include "vector_normalization.h"
#include "result_processor_ffi.h"
#include "search_result.h"
#include "slots_tracker_ffi.h"
#include "rmutil/rm_assert.h"

typedef struct RLookupKey RLookupKey;
typedef struct RedisModule_Reply RedisModule_Reply;

#ifdef __cplusplus
extern "C" {
#endif

/********************************************************************************
 * Result Processor Chain
 *
 * We use a chain of result processors to sort, score, filter and page the results coming from the
 * index.
 *
 * The index iterator tree is responsible for extracting results from the index, and the processor
 * chain is responsible for processing those and preparing them for the users.
 * The processors are exposing an iterator interface, adding values to SearchResult objects.
 *
 * SearchResult objects contain all the data needed for a search result - from docId and score, to
 * the actual fields loaded from redis.
 *
 * Processors can add more fields, rewrite them, change the score, etc.
 * The query plan builds the chain based on the request, and then the chain just processes the
 * results.
 *
 ********************************************************************************/

typedef enum {
  RP_INDEX,
  RP_LOADER,
  RP_SAFE_LOADER,
  RP_SCORER,
  RP_SORTER,
  RP_COUNTER,
  RP_PAGER_LIMITER,
  RP_HIGHLIGHTER,
  RP_GROUP,
  RP_PROJECTOR,
  RP_FILTER,
  RP_PROFILE,
  RP_NETWORK,
  RP_YIELDED_VALUES_LOADER,
  RP_KEY_NAME_LOADER,
  RP_MAX_SCORE_NORMALIZER,
  RP_VECTOR_NORMALIZER,
  RP_HYBRID_MERGER,
  RP_SAFE_DEPLETER,
  RP_DEPLETER,
  RP_DISK_ASYNC_LOADER,
  RP_MAX, // Marks the last non-debug RP type
  // Debug only result processors
  RP_TIMEOUT,
  RP_CRASH,
  RP_CRASH_IN_RUST,
  RP_PAUSE,
  RP_MAX_DEBUG
} ResultProcessorType;

struct ResultProcessor;
struct RLookup;

// QueryProcessingCtx is defined in Rust (ffi crate) and generated via cbindgen
// into result_processor_rs.h which is included above.

QueryIterator *QITR_GetRootFilter(QueryProcessingCtx *it);
/**
 * Suspend the root query iterator of this pipeline before its spec lock is released. A no-op
 * when the pipeline has no `RP_INDEX` root (coordinator pipelines), reads a disk spec, or the
 * next unlock will not release the lock.
 */
void QITR_SuspendRootIterator(QueryProcessingCtx *qctx);

/**
 * Make `res` own its document metadata so it can outlive the spec read lock.
 *
 * The root hands RAM rows out with borrowed metadata, valid only while the lock is held, or
 * ID-only, with none read yet. A processor that keeps a row across a call to its upstream (a
 * buffer) or a collector that keeps it after the pipeline returns calls this first: it fetches the
 * metadata of an ID-only row from the index of `qctx`'s root, with its sorting vector, and takes
 * one reference, released when the row is cleared or destroyed. A row that already owns its
 * metadata, or has none, is left as it is, so the call is idempotent. Must run on the thread that
 * holds the lock the row was produced under. See the ownership invariant in search_result.h.
 * `qctx` is the pipeline the row came through; it may be NULL for a row that is not ID-only.
 */
void SearchResult_AdmitDocumentMetadata(SearchResult *res, const QueryProcessingCtx *qctx);

/**
 * Record, for a RAM root, what `rp` needs of the rows it gets. Pipeline construction calls this
 * for each stage, in upstream-to-downstream order, before the root reads. The first stage after
 * the root that is not transparent decides whether the root may hand on ID-only rows, rows with
 * no metadata yet; until then and by default every candidate reads its metadata:
 *
 *   transparent     the yielded values loader, the pager, profile stages, and a hot-only built-in
 *                   scorer, which reads the root's scalars through its view
 *   ID-only rows    a score sorter whose ties do not read sortables, the max score normalizer and
 *                   the depleters, which complete each row they keep; the counter, which discards
 *                   every row
 *   metadata path   any other scorer (extensions, HAMMING, SPARSE, DOCSCORE), a field sorter,
 *                   the loaders (they read every key anyway), the key name loader, the
 *                   highlighter, GROUPBY, APPLY, FILTER and any processor added later
 *
 * A pipeline with no deciding stage keeps the metadata path, since the reply serializer reads the
 * key of every row.
 */
void QITR_NoteProcessor(QueryProcessingCtx *it, struct ResultProcessor *rp);
void QITR_PushRP(QueryProcessingCtx *it, struct ResultProcessor *rp);
void QITR_FreeChain(QueryProcessingCtx *qitr);

/**
 * Makes the query's row source (an RP_INDEX root) reply RS_RESULT_STOPPED
 * instead of reading, for the rest of the request. The row source does not
 * read the stop on its own (a per-row read costs ~0.4% instructions), so every stage that requests
 * a memory stop and keeps pulling rows (ON_OOM RETURN) must call this right
 * after the request. Call it on the pipeline's thread, or before the pipeline
 * is handed to that thread; stops requested from other threads are not ended
 * at an RP_INDEX source. No-op for other roots (RPNet reads the stop itself).
 */
void RP_EndRowSourceOnStop(QueryProcessingCtx *qctx);

// Result count to report to the client: matches minus the rows a loader dropped
// (deleted/re-indexed/expired mid-load). Saturates at zero.
//
// `skippedResults <= totalResults` reads like an invariant — drops are a subset of counted
// matches, and any stage that transforms or replaces totalResults (grouper, hybrid merge,
// optimizer offset/limit) folds in and clears skippedResults first. It does not hold across a
// cursor chunk boundary. A read without WITHCOUNT resets both counters when it finishes, while
// a buffering stage upstream — `SORTBY` with `MAX`, which accumulates every row before
// yielding any — hands rows counted during one read to the loader during a later one. A
// document that vanished in between is counted in `skippedResults` for a read whose
// `totalResults` no longer includes it.
//
// Both counters are unsigned, so subtracting then wrapped: five such rows reported 4294967291
// as the result count, and the assert this used to carry aborted an assert-enabled build
// rather than catching anything a caller could act on. Same reasoning, and the same remedy, as
// the clamp in `rpevalNext_filter` — and needed alongside it, since with both a filter and
// dropped documents that clamp pins `totalResults` at zero and leaves this subtraction to wrap.
static inline uint32_t QITR_ReportedTotal(const QueryProcessingCtx *qctx) {
  if (qctx->skippedResults >= qctx->totalResults) {
    return 0;
  }
  return qctx->totalResults - qctx->skippedResults;
}

/* Result processor return codes */

/** Possible return values from Next() */
typedef enum {
  // Result is filled with valid data
  RS_RESULT_OK = 0,
  // Result is empty, and the last result has already been returned.
  RS_RESULT_EOF,
  // Execution paused due to rate limiting (or manual pause from ext. thread??)
  RS_RESULT_PAUSED,
  // Ends a read on a timeout or a requested stop; the request says which
  RS_RESULT_STOPPED,
  // Aborted because of error. The QueryState (parent->status) should have
  // more information.
  RS_RESULT_ERROR,
  // Depleting process has begun.
  RS_RESULT_DEPLETING,
  // Not a return code per se, but a marker signifying the end of the 'public'
  // return codes. Implementations can use this for extensions.
  RS_RESULT_MAX
} RPStatus;

/**
 * Result processor structure. This should be "Subclassed" by the actual
 * implementations
 */
typedef struct ResultProcessor {
  // Reference to the parent structure
  QueryProcessingCtx *parent;

  // Previous result processor in the chain
  struct ResultProcessor *upstream;

  // Type of result processor
  ResultProcessorType type;

  rs_wall_clock_ns_t rpGILTime; // Accumulated GIL time of the ResultProcessor, if applicable (e.g. RP_SAFE_LOADER)

  /**
   * Populates the result pointed to by `res`. The existing data of `res` is
   * not read, so it is the responsibility of the caller to ensure that there
   * are no refcount leaks in the structure.
   *
   * Users can use SearchResult_Clear() to reset the structure without freeing
   * it.
   *
   * The populated structure (if RS_RESULT_OK is returned) does contain references
   * to document data. Callers *MUST* ensure they are eventually freed.
   */
  int (*Next)(struct ResultProcessor *self, SearchResult *res);

  /** Frees the processor and any internal data related to it. */
  void (*Free)(struct ResultProcessor *self);
} ResultProcessor;

/** `sctx` must carry the owning request's non-NULL timeout state. `denseAscendingScan` says whether
 * `itr` visits every docId in ascending order, which a profile wrapper hides.
 * `failOnRevalidateAbort` makes a read fail with `SEARCH_SAFE_DEPLETER_FAILURE` when the index
 * changed under `itr`, instead of ending as if the index were exhausted. */
ResultProcessor *RPQueryIterator_New(QueryIterator *itr,
                                     const RedisModuleSlotRangeArray *querySlots,
                                     uint32_t slotsVersion, RedisSearchCtx *sctx, bool isProfiled,
                                     bool denseAscendingScan, bool failOnRevalidateAbort);

/** Read candidate counts from a profiled Index processor. */
void RPQueryIterator_GetCandidateCounts(ResultProcessor *rp, uint64_t *discarded,
                                        uint64_t *notDiscarded);

/**
 * Enable async metadata reads when supported and configured; otherwise keep synchronous reads.
 * Call once after attaching the processor to its query context, before execution.
 */
void RPQueryIterator_ConfigureAsyncIO(ResultProcessor *rp);

/**
 * Let the RAM root `rp` hand on ID-only rows where its pipeline allows (`QITR_NoteProcessor`):
 * `enabled` is the request's `search-_doc-table-hot-bypass`, taken on the main thread. Call it
 * before pushing the stages after the root. Disk roots never do.
 */
void RPQueryIterator_SetHotBypass(ResultProcessor *rp, bool enabled);

/**
 * Rows the RAM roots of this process have handed on ID-only, that is, answered from the page
 * store, counted when a root reaches the end of its results or is freed. Read by
 * `FT.DEBUG HOT_BYPASS_ROWS`.
 */
uint64_t RPQueryIterator_HotBypassRows(void);

#ifdef ENABLE_ASSERT
/** Number of text union drains this process committed to, including interrupted reads. */
uint64_t RPQueryIterator_DebugTextDrains(void);

/** Visible hits counted by those drains without scoring because they could not enter the heap. */
uint64_t RPQueryIterator_DebugTextSkipped(void);
#endif

/** Configure score-sorter timeout reporting and eligible text drains for standalone FT.SEARCH.
 * Called under the original spec read lock before any processor reads. */
void QITR_ConfigureStandaloneSearch(QueryProcessingCtx *qctx, uint32_t reqflags);

/**
 * For profiled queries only: write accumulated metadata completion-wait time to out_ns in
 * nanoseconds. Return false without writing when the processor has no async read pool.
 */
bool RPQueryIterator_GetAsyncWaitTime(ResultProcessor *rp, uint64_t *out_ns);

ResultProcessor *RPScorer_New(const ExtScoringFunctionCtx *funcs,
                              const ScoringFunctionArgs *fnargs,
                              const RLookupKey *rlk);

/* Write each hit's yielded values into its row. With `numYielded` > 0, `keys` and `numTagReaders`
 * hold, by yield request index, the key of every yield request and the number of tag readers of
 * each TAG clause (`YieldRequest.numTagReaders`), and the string of each query term in the hit
 * tree with a yield target (see `RSQueryTerm::yield_target`) is also written under the key at its
 * request; pass 0 when no TAG clause loads its value. */
ResultProcessor *RPYieldedValuesLoader_New(const RLookupKey **keys, const uint32_t *numTagReaders,
                                           size_t numYielded);

/** Functions abstracting the sortmap. Hides the bitwise logic */
#define SORTASCMAP_INIT 0xFFFFFFFFFFFFFFFF
#define SORTASCMAP_MAXFIELDS 8
#define SORTASCMAP_SETASC(mm, pos) ((mm) |= (1LLU << (pos)))
#define SORTASCMAP_SETDESC(mm, pos) ((mm) &= ~(1LLU << (pos)))
#define SORTASCMAP_GETASC(mm, pos) ((mm) & (1LLU << (pos)))

/**
 * Creates a sorter result processor.
 * @param keys is an array of RLookupkeys to sort by them,
 * @param nkeys is the number of keys.
 * keys will be freed by the arrange step dtor.
 */
ResultProcessor *RPSorter_NewByFields(size_t maxresults, const RLookupKey **keys, size_t nkeys, uint64_t ascendingMap);

/**
 * Let a field sorter built with the single descending key `scoreKey` publish its heap minimum as
 * the pipeline's `minCompetitiveScore`, as a score sorter does. The caller guarantees that no
 * earlier plan step writes `scoreKey`. The sorter still publishes only once the chain to the index
 * keeps the threshold valid and holds the scorer writing `scoreKey` as the row's score.
 */
void RPSorter_PublishScoreFieldThreshold(ResultProcessor *rp, const RLookupKey *scoreKey);

/**
 * Creates a sorter result processor that sorts by score.
 * @param scoreTieBreakKey if non-NULL, score ties break by this key's value, not the doc id.
 * @param scoreSkipping whether a full heap may publish its minimum as the pipeline's
 * `minCompetitiveScore`. Documents skipped under it are never counted, so it must be false when
 * the reply counts every match (WITHCOUNT).
 */
ResultProcessor *RPSorter_NewByScore(size_t maxresults, const RLookupKey *scoreTieBreakKey,
                                     bool scoreSkipping);

ResultProcessor *RPPager_New(size_t offset, size_t limit);

/*******************************************************************************************************************
 *  Loading Processor
 *
 * This processor simply takes the search results, and based on the request parameters, loads the
 * relevant fields for the results that need to be displayed to the user, from redis.
 *
 * It fills the result objects' field map with values corresponding to the requested return fields
 *
 * On thread safe mode, the loader will buffer results, in an internal phase will lock redis and load the requested
 * fields and then unlock redis, and then will yield the results to the next processor in the chain.
 * On non thread safe mode (running the query from the main thread), the loader will load the requested fields
 * for each result, one result at a time, and yield it to the next processor in the chain.
 *
 *******************************************************************************************************************/
struct AREQ;
struct QueryRequest;
ResultProcessor *RPLoader_New(RedisSearchCtx *sctx, uint32_t reqflags, RLookup *lk, const RLookupKey **keys, size_t nkeys, bool forceLoad, uint32_t *outStateflags);
void RPLoader_ReplyProfileFields(RedisModule_Reply *reply, const ResultProcessor *base);

void SetLoadersForBG(QueryProcessingCtx *qctx);
void SetLoadersForMainThread(QueryProcessingCtx *qctx);

/* Link the request sync context into every RP_SAFE_LOADER and RP_DISK_ASYNC_LOADER in the
 * pipeline so they can perform the RETURN_STRICT GIL deadlock-avoidance handshake (see
 * aggregate.h). No-op for pipelines without safe/disk loaders. */
void RPSafeLoader_SetSyncCtx(QueryProcessingCtx *qctx, struct QueryRequest *request);

/** Creates a new Highlight processor */
ResultProcessor *RPHighlighter_New(RSLanguage language, const FieldList *fields,
                                   const RLookup *lookup, bool isJson);

/*******************************************************************************************************************
 *  Profiling Processor
 *
 * This processor collects time and count info about the performance of its upstream RP.
 *
 *******************************************************************************************************************/
ResultProcessor *RPProfile_New(ResultProcessor *rp, QueryProcessingCtx *qctx);

rs_wall_clock_ns_t RPProfile_GetTime(ResultProcessor *rp);
uint64_t RPProfile_GetCount(ResultProcessor *rp);
void RPProfile_IncrementCount(ResultProcessor *rp);

void Profile_AddRPs(QueryProcessingCtx *qctx);

/*******************************************************************************************************************
 *  Normalizer Result Processor
 *
 * Normalizes search result scores to [0, 1] range by dividing each score by the maximum score.
 * First accumulates all results from the upstream, then normalizes and yields them.
 *******************************************************************************************************************/
ResultProcessor *RPMaxScoreNormalizer_New(const RLookupKey *rlk);

/*******************************************************************************************************************
 *  Vector Normalizer Result Processor
 *
 * Normalizes vector distance scores using a provided normalization function.
 * Processes results immediately without accumulation.
 * The normalization function is provided by pipeline construction logic.
 *******************************************************************************************************************/
ResultProcessor *RPVectorNormalizer_New(VectorNormFunction normFunc, const RLookupKey *scoreKey);

/*******************************************************************************
* Safe Depleter Result Processor
*
*  The RPSafeDepleter result processor offloads the task of consuming all results from
*  its upstream processor into a background thread, storing them in an internal
*  array. The launcher resolves every depleter's fate before its first Next() call:
*  it schedules the background job (RPSafeDepleter_DepleteAll or
*  RPSafeDepleter_StartDepletion) or marks the depleter timed out
*  (RPSafeDepleter_MarkTimedOut). While the background thread is running, calls to
*  Next() wait on a shared condition variable and return RS_RESULT_DEPLETING. The
*  thread can be awakened either by its own depleting thread completing or by
*  another RPSafeDepleter's thread signaling completion. Once depleting is complete
*  for this processor, Next() yields results one by one from the internal array,
*  and finally returns the last return code from the upstream.
*/

/**
* Constructs a new RPSafeDepleter processor that offloads result consumption to a background thread.
* The returned processor takes ownership of result depleting and yielding.
* @param sync_ref Reference to shared synchronization object for coordinating multiple safe depleters
* @param depletingThreadCtx Search context for the upstream processor being wrapped; used only on
*                           the depleting thread and carrying its non-NULL request timeout
* @param pool Thread pool used to run the depletion job (must be non-NULL)
*/
ResultProcessor *RPSafeDepleter_New(StrongRef sync_ref, RedisSearchCtx *depletingThreadCtx, redisearch_thpool_t *pool);

/**
* Submit a safe depleter's depletion job to its thread pool. The caller decides
* whether to deplete at all: a query that already timed out should be marked
* with RPSafeDepleter_MarkTimedOut instead. Used to enqueue depleters ahead of
* a tail continuation on the same pool.
*/
void RPSafeDepleter_StartDepletion(ResultProcessor *base);

/**
* Resolve a safe depleter as timed out without scheduling its depletion job:
* Next() yields RS_RESULT_STOPPED and RPSafeDepleter_WaitForCompletion has
* nothing to wait for. The launcher's alternative to
* RPSafeDepleter_StartDepletion for a query that already timed out.
*/
void RPSafeDepleter_MarkTimedOut(ResultProcessor *base);

/**
* Block until this depleter's background depletion job (if any) has completed.
* Idempotent on never-started or already-completed depleters. Does not advance
* the depleter's state. Used to ensure no background depletion is still in
* flight before tearing down resources the depleter may be touching.
*/
void RPSafeDepleter_WaitForCompletion(ResultProcessor *base);

/**
* Get the depletion time for RPSafeDepleter.
* This is the time spent in the background thread depleting upstream results.
* @param rp The RPSafeDepleter result processor
* @return Time in nanoseconds spent depleting
*/
rs_wall_clock_ns_t RPSafeDepleter_GetDepletionTime(const ResultProcessor *rp);

/**
* Constructs a new depleter processor that runs in the current thread.
*/
ResultProcessor *RPDepleter_New();

/** Marks a depleter whose pipeline root preloads the total (coordinator WITHCOUNT). */
void RPDepleter_SetTotalPreloaded(ResultProcessor *base);

/**
* Consumes and buffers all upstream results without yielding any to the caller.
* This is used for foreground depletion in WORKERS == 0 mode to pre-fill
* the buffer while the spec lock is held.
* @param base The depleter processor (must be RP_DEPLETER type)
*/
void RPDepleter_StartDepletion(ResultProcessor *depleter);

/**
* Get the depletion time for RPDepleter.
* This is the time spent depleting upstream results synchronously.
* @param depleter The depleter processor (must be RP_DEPLETER type)
* @return The depletion time in nanoseconds
*/
rs_wall_clock_ns_t RPDepleter_GetDepletionTime(const ResultProcessor *depleter);

/**
 * The upstream's final return code for a depleter (RP_DEPLETER or RP_SAFE_DEPLETER). Valid once
 * its depletion is over and before its rows are first read.
 */
RPStatus RPDepleter_GetReturnCode(const ResultProcessor *depleter);

/**
 * Triggers depletion for all depleters in the array.
 * Stops on first error and returns the error code.
 * @param depleters Array of depleter processors (must be RP_DEPLETER type)
 * @return RS_RESULT_OK if all depleters completed successfully,
 *         or the error code from the first depleter that failed
 */
int RPDepleter_DepleteAll(arrayof(ResultProcessor*) depleters);

/**
* Launches all the safe depleters in the array, without waiting for depletion to finish: on
* RS_RESULT_OK, depletion is still in flight, and each depleter's Next waits for its own
* completion, so consumers observe results in completion order.
* @param safeDepleters Array of safe depleter processors
* @param status Query error object to populate in case of error
* @return RS_RESULT_OK if all safe depleters launched successfully, otherwise an error code
*/
int RPSafeDepleter_StartAll(arrayof(ResultProcessor*) safeDepleters, QueryError *status);

/**
* Blocks until every safe depleter's background job has finished (successfully or not); after it
* returns, no background thread touches the group's buffers. Safe to call in any state, including
* after the depleters were consumed — a no-op when everything already finished. Callers that
* launched via RPSafeDepleter_StartAll must join before tearing the pipelines down.
*/
void RPSafeDepleter_JoinAll(arrayof(ResultProcessor*) safeDepleters);

/**
* RPSafeDepleter_StartAll, then wait until all the safe depleters finished depleting.
* @return RS_RESULT_OK if all safe depleters completed successfully, otherwise an error code
*         (errors take priority over timeouts)
*/
int RPSafeDepleter_DepleteAll(arrayof(ResultProcessor*) safeDepleters, QueryError *status);

/**
* Creates a new shared synchronization object for coordinating multiple RPSafeDepleter processors.
* This is used during pipeline construction to create sync objects that allow multiple
* safe depleters to coordinate their background threads and wake each other when depleting completes.
* @param num_depleters Number of RPSafeDepleter processors that will share this sync object
*/
StrongRef DepleterSync_New(unsigned int num_depleters);

/*******************************************************************************************************************
 *  Hybrid Merger Result Processor
 *
 * Merges results from multiple upstream processors using a hybrid scoring function.
 * Takes results from all upstreams and applies the provided function to combine their scores.
 *******************************************************************************************************************/
// Forward declaration; full type is in hybrid/hybrid_search_result.h
typedef struct HybridExplainContext HybridExplainContext;

/*
 * Creates a new Hybrid Merger processor.
 * Note: RPHybridMerger takes ownership of hybridScoringCtx and is responsible for freeing it.
 * `explainCtx` is optional: pass NULL to disable EXPLAINSCORE wrapping. When
 * non-NULL, RPHybridMerger takes ownership of the struct (frees it on Free).
 * @param sctx Search context carrying the hybrid request's non-NULL timeout
 * @param scoreKey Optional key for writing scores as fields when no LOAD step is provided
 */
ResultProcessor *RPHybridMerger_New(RedisSearchCtx *sctx,
                                    HybridScoringContext *hybridScoringCtx,
                                    ResultProcessor **upstreams,
                                    size_t numUpstreams,
                                    const RLookupKey *docKey,
                                    const RLookupKey *scoreKey,
                                    RPStatus *subqueriesReturnCodes,
                                    HybridLookupContext *lookupCtx,
                                    HybridExplainContext *explainCtx);

/*
 * Returns NULL if the processor is not a HybridMerger or if scoreKey is NULL.
 */
const RLookupKey *RPHybridMerger_GetScoreKey(ResultProcessor *rp);

// Return string for RPType
const char *RPTypeToString(ResultProcessorType type);

// Return RPType for string
ResultProcessorType StringToRPType(const char *str);


/*******************************************************************************************************************
 *  Debug only result processors
 *
 * *******************************************************************************************************************/

/*******************************************************************************************************************
 *  Timeout Processor - DEBUG ONLY
 *
 * returns timeout after N results, N >= 0.
 *******************************************************************************************************************/
void PipelineAddTimeoutAfterCount(QueryProcessingCtx *qctx, RedisSearchCtx *sctx, size_t results_count);
// Aggregate debug requires the legacy clock source even when the production timeout is disabled.
void PipelineAddTimeoutAfterCountClock(QueryProcessingCtx *qctx, RedisSearchCtx *sctx, size_t results_count);

/*******************************************************************************************************************
 *  Crash Processor - DEBUG ONLY
 *
 * crash the at the start of the query
 *******************************************************************************************************************/
enum CrashLocation {
    CRASH_IN_C,
    CRASH_IN_RUST,
};
ResultProcessor *RPCrash_New(enum CrashLocation location);
void PipelineAddCrash(struct AREQ *r, enum CrashLocation location);

/**
 * Memory checkpoint of a processor that buffers rows or grows per row: true when it must end now
 * with RS_RESULT_STOPPED. Under a RETURN stop policy it goes on instead: the stop ends the row
 * source (RP_EndRowSourceOnStop), so upstream reads nothing new, and it ends on upstream's
 * RS_RESULT_STOPPED and keeps the rows buffering stages upstream already held. Always false for
 * a pipeline without a timeout state.
 */
bool RP_FillShouldStop(ResultProcessor *rp);

/**
 * Memory checkpoint of a processor that cuts its own output at its stop: true when it must end now
 * with RS_RESULT_STOPPED, also under a RETURN stop policy. Rows it already emitted are kept, and
 * rows a buffering stage upstream still holds are not drained through it. A stop that an upstream
 * stage already holds rows for (see RP_FillShouldStop) is not its own: this returns false and the
 * held rows pass.
 */
bool RP_FillShouldCut(ResultProcessor *rp);

/*******************************************************************************************************************
 *  Pause Processor - DEBUG ONLY
 *
 * Pauses the query after N results, N >= 0.
 *******************************************************************************************************************/
ResultProcessor *RPPauseAfterCount_New(size_t count);

// Adds a pause processor after N results, before/after a specific RP type
bool PipelineAddPauseRPcount(QueryProcessingCtx *qctx, size_t results_count, bool before, ResultProcessorType rp_type, QueryError *status);

#ifdef __cplusplus
}
#endif

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#pragma once

#include <assert.h>
#include <stdint.h>

#include "redismodule.h"
#include "hiredis/sds.h"
#include "rmutil/args.h"
#include "reply.h"
#include "rqe_iterators.h"
#include "util/config_macros.h"
#include "ext/default.h"

typedef struct QueryError QueryError;

typedef enum {
  TimeoutPolicy_Return,       // Return what we have on timeout
  TimeoutPolicy_Fail,         // Just fail without returning anything
  TimeoutPolicy_ReturnStrict, // Return what we have on timeout, using block-client timeout if available
  TimeoutPolicy_Invalid       // Not a real value
} RSTimeoutPolicy;

static const int on_timeout_enums[3] = {
  TimeoutPolicy_Return,
  TimeoutPolicy_Fail,
  TimeoutPolicy_ReturnStrict
};
static const char *on_timeout_vals[3] = {
  "return",
  "fail",
  "return-strict"
};

typedef enum {
  OomPolicy_Return,       // Return what we have on OOM
  OomPolicy_Fail,         // Just fail without returning anything
  OomPolicy_Ignore,       // Ignore OOM and continue
  OomPolicy_Invalid       // Not a real value
} RSOomPolicy;

static const int on_oom_enums[3] = {
  OomPolicy_Return,
  OomPolicy_Fail,
  OomPolicy_Ignore
};
static const char *on_oom_vals[3] = {
  "return",
  "fail",
  "ignore"
};


// GCPolicy_Fork collects in a forked child, GCPolicy_Thread on the GC thread pool under the spec
// lock. Load-time: the policy is fixed from module load on.
typedef enum { GCPolicy_Fork = 0, GCPolicy_Disk = 1, GCPolicy_Thread = 2 } GCPolicy;

const char *TimeoutPolicy_ToString(RSTimeoutPolicy);
const char *OomPolicy_ToString(RSOomPolicy);

/**
 * Returns TimeoutPolicy_Invalid if the string could not be parsed
 */
RSTimeoutPolicy TimeoutPolicy_Parse(const char *s, size_t n);
RSOomPolicy OomPolicy_Parse(const char *s, size_t n);

// The values `search-gc-policy` accepts; GCPolicy_Disk is chosen by the disk mode, not by name.
static const int gc_policy_enums[2] = {GCPolicy_Fork, GCPolicy_Thread};
static const char *gc_policy_vals[2] = {"fork", "thread"};

static inline const char *GCPolicy_ToString(GCPolicy policy) {
  switch (policy) {
    case GCPolicy_Fork:
      return "fork";
    case GCPolicy_Thread:
      return "thread";
    case GCPolicy_Disk: // LCOV_EXCL_LINE cannot be reached
    default:            // LCOV_EXCL_LINE cannot be reached
      return "huh?";    // LCOV_EXCL_LINE cannot be reached
  }
}

typedef struct {
  size_t forkGcRunIntervalSec;
  size_t forkGcCleanThreshold;
  // GCPolicy_Thread's own, so settings tuned for the fork's cost do not carry over to it.
  size_t threadGcRunIntervalSec;
  size_t threadGcCleanThreshold;
  // Under GCPolicy_Thread, the clean threshold also grows with the index: a cycle waits for this
  // many deletions per million live documents, and for at least threadGcCleanThreshold. The share
  // is of the live documents, so its maximum waits until as many are deleted as remain.
  size_t gcCleanRatioPpm;
  size_t forkGcRetryInterval;
  size_t forkGcSleepBeforeExit;
  int forkGCCleanNumericEmptyNodes;
} GCSettings;

typedef struct {
  // If this is set, GC is enabled on all indexes (default: 1, disable with NOGC)
  bool enableGC;
  // GC pool threads under GCPolicy_Thread, at most MAX_GC_THREADS; other policies always use one.
  uint8_t gcThreads;
  GCPolicy gcPolicy;
  size_t gcScanSize;
  GCSettings gcSettings;
} GCConfig;

// Configuration parameters related to aggregate request.
typedef struct {
  // Default dialect level used throughout database lifetime.
  unsigned int dialectVersion;
  // Snapshot enablement before worker dispatch; internal opt-in is parsed separately.
  bool internalRespSchemaEnabled;
  // reply with time on profile
  bool printProfileClock;
  // BM25STD.TANH factor
  unsigned int BM25STD_TanhFactor;
  // OOM policy
  RSOomPolicy oomPolicy;
  // Query-side kill switch for score-bound candidate filtering on disk indexes. Ignoring the
  // bounds is always correct, so it can be flipped at any time; a query keeps the value it was
  // created with, and it affects reads only.
  bool diskScoreSkippingQuery;
} RequestConfig;

typedef struct {
  // The maximal amount of time a single query can take before timing out, in milliseconds.
  // 0 means unlimited
  long long queryTimeoutMS;
  RSTimeoutPolicy timeoutPolicy;
} TimeoutConfig;

// Configuration parameters for cursor behavior
typedef struct {
  uint32_t maxIdle;    // Maximum idle time for the cursor (from MAXIDLE parameter)
  uint32_t chunkSize;  // Number of results per cursor read (from COUNT parameter)
} CursorConfig;

/* RSConfig is a global configuration struct for the module, it can be included from each file,
 * and is initialized with user config options during module startup */
typedef struct {
  // Version of Redis server
  int serverVersion;
  // If not null, this points at a .so file of an extension we try to load (default: NULL)
  const char *extLoad;
  // Path to friso.ini for chinese dictionary file
  const char *frisoIni;
  // Default scorer name to use when no scorer is specified (default: BM25STD)
  const char *defaultScorer;

  IteratorsConfig iteratorsConfigParams;

  RequestConfig requestConfigParams;
  TimeoutConfig timeoutConfigParams;

  CursorConfig cursorConfigParams;

  size_t maxDocTableSize;
  size_t maxSearchResults;
  size_t maxAggregateResults;
  size_t maxAggregateGroups;

  // Maximum allowed value (in ms) for the global search-timeout and per-query
  // TIMEOUT argument when numWorkerThreads == 0 (foreground execution). When
  // workers are enabled this limit is not enforced. 0 means unlimited.
  long long maxForegroundTimeoutLimitMS;

  // MT configuration
  size_t numWorkerThreads;
  size_t minOperationWorkers;
  size_t minMaintenanceWorkers;
  size_t tieredVecSimIndexBufferLimit;
  size_t highPriorityBiasNum;

  size_t minPhoneticTermLen;

  GCConfig gcConfigParams;

  // Chained configuration data
  void *chainedConfig;

  bool noMemPool;

  /** Deprecated
   *
   * Once gated a command filter that captured hash field names before execution,
   * which subkey notifications replaced
   * Retained only so the surface it is bound to keeps working: `PARTIAL_INDEXED_DOCS`
   * and, more importantly, the `search-partial-indexed-docs` module config. Dropping
   * the latter's registration makes a server whose config file sets it refuse to
   * start ("Module Configuration detected without loadmodule directive"), so it can
   * only be removed at a major version. */
  bool filterCommands;

  // free resource on shutdown
  bool freeResourcesThread;
  // compress double to float
  bool numericCompress;
  // keep numeric ranges in parents of leafs
  size_t numericTreeMaxDepthRange;
  // disable compression for inverted index DocIdsOnly
  bool invertedIndexRawDocidEncoding;

  // sets the memory limit for vector indexes to resize by (in bytes).
  // 0 indicates no limit. Default value is 0.
  unsigned int vssMaxResize;
  // The delta used to increase positional offsets between array slots for multi text values.
  // Can allow to control the separation between phrases in different array slots (related to the SLOP parameter in ft.search command)
  // Default value is 100. 0 will not increment (as if all text is a continuous phrase).
  unsigned int multiTextOffsetDelta;
  // The number of iterations to run while performing background indexing
  // before we call usleep(1) (sleep for 1 micro-second) and make sure that
  // we allow redis process other commands.
  unsigned int numBGIndexingIterationsBeforeSleep;
  // If set, we use an optimization that sorts the children of an intersection iterator in a way
  // where union iterators are being factorize by the number of their own children.
  bool prioritizeIntersectUnionChildren;
    // The number of indexing operations per field to perform before yielding to Redis during indexing while loading (so redis can be responsive)
  unsigned int indexerYieldEveryOpsWhileLoading;
  // Sleep duration in microseconds during background indexing. We sleep periodically
  // (every `numBGIndexingIterationsBeforeSleep` iterations) to allow the main thread
  // to acquire the GIL and process commands.
  // Max is 999999 because usleep() requires values < 1,000,000 per POSIX specification.
  uint32_t bgIndexingSleepDurationMicroseconds;
  // Limit the number of cursors that can be created for a single index
  long long indexCursorLimit;
  // The maximum ratio between current memory and max memory for which background indexing is allowed.
  // Percent, 0-100.
  uint8_t indexingMemoryLimit;
  // Enable to execute unstable features
  bool enableUnstableFeatures;
  // When enabled (default), using new relabel API instead of deleting and
  // re-adding to index.
  bool optimizePartialUpdate;
  // Control user data obfuscation in logs
  bool hideUserDataFromLog;
  // Set how much time after OOM is detected we should wait to enable the resource manager to
  // allocate more memory. In Flex, how much time after OOM is detected to enable some RAM to be recovered
  uint32_t bgIndexingOomPauseTimeBeforeRetry;
  // Minimum delay before checking trimming state after slot migration (in milliseconds)
  uint32_t minTrimDelayMS;
  // Maximum delay before enabling trimming after slot migration (in milliseconds)
  uint32_t maxTrimDelayMS;
  // Delay between trimming state checks (in milliseconds)
  uint32_t trimmingStateCheckDelayMS;
  // If false, suppress emitting RediSearch INFO metrics when there are no indexes.
  // (We still emit the "version" section, and we never suppress crash-report info.)
  bool infoEmitOnZeroIndexes;
  // Simulate working under Flex conditions. This is used for testing only.
  bool simulateInFlex;
  // If true, monitor document and field expiration for new indexes.
  bool monitorExpiration;
  // Maximum memory available to Search disk resources, as a percentage of the memory limit.
  uint8_t diskMaxMemoryPercentage;
  // Minimum shared WBM capacity, as a percentage of the memory limit.
  uint8_t diskMinMemoryBudgetPercentage;
  // Per-index contribution to the shared WBM target for current live logical indexes.
  size_t diskWbmBudgetPerIndexMB;
  // Controls SpeedB OS page-cache behaviour for disk indexes (MOD-15866).
  // Both default to false; users opt in via search-disk-drop-read-cache and
  // search-disk-use-direct-reads at load time.  These are RSE-only knobs and
  // are intentionally not coupled to any Flex bigredis-driver settings.
  bool diskDropReadCache;
  bool diskUseDirectReads;
  // Collect storage-engine statistics for disk indexes, reported by FT.DEBUG DISK_STATS.
  // Load-time only: statistics must be attached before each index database opens.
  bool diskStatistics;
  // Admit new disk SQ8 fields only after every node has upgraded; existing indexes still load.
  bool diskSq8Enabled;
  bool diskFloat64Enabled;
  // Per-DB SpeedB open-file cap, and the per-index cost charged against the process-wide file-descriptor reservation
  // (see SearchDisk_CanCreateIndex). Immutable, so a deployment with few, very large indexes must set this at startup
  // rather than raising it later.
  int diskMaxOpenFiles;
  // Concurrent async document-metadata reads a single query iterator keeps in flight.
  unsigned int diskAsyncReadPoolSize;
  // Index results a query queues ahead of submission, as a multiple of
  // diskAsyncReadPoolSize. Must be at least 1.
  unsigned int diskAsyncReadQueueFactor;
  // If true, fallback to main thread when BlockClient is unavailable.
  bool fallbackToMainThreadWhenBlockClientUnavailable;
} RSConfig;

typedef enum {
  RSCONFIGVAR_F_IMMUTABLE = 0x01,
  RSCONFIGVAR_F_MODIFIED = 0x02,
  RSCONFIGVAR_F_FLAG = 0x04,
} RSConfigVarFlags;

typedef struct {
  const char *name;
  const char *helpText;
  uint32_t flags;
  uint32_t triggerId;
  // Whether this configuration option can be modified after initial loading
  int (*setValue)(RSConfig *, ArgsCursor *, uint32_t, QueryError *);
  sds (*getValue)(const RSConfig *);
} RSConfigVar;

#define RS_MAX_CONFIG_VARS 255
typedef struct RSConfigOptions {
  RSConfigVar vars[RS_MAX_CONFIG_VARS];
  struct RSConfigOptions *next;
} RSConfigOptions;

typedef int (*RSConfigExternalTrigger)(RSConfig *);

// global config extern references
extern RSConfig RSGlobalConfig;
extern RSConfigOptions RSGlobalConfigOptions;
extern RedisModuleString *config_ext_load;
extern RedisModuleString *config_friso_ini;
extern RedisModuleString *config_default_scorer;

/**
 * Add new configuration options to the chain of already recognized options
 */
void RSConfigOptions_AddConfigs(RSConfigOptions *src, RSConfigOptions *dst);

/**
 * Register a new external trigger for configuration changes.
 * This function should be called on the module load time, before we start reading
 * any configuration.
 * @param trigger the trigger function
 * @param configs an array of configuration names that trigger the function.
 *                The array must be NULL-terminated.
 */
void RSConfigExternalTrigger_Register(RSConfigExternalTrigger trigger, const char **configs);

/* Read configuration from redis module arguments into the global config object. Return
 * REDISMODULE_ERR and sets an error message if something is invalid */
int ReadConfig(RedisModuleString **argv, int argc, char **err);

/* Returns the dynamic default number of worker threads:
 * min(MAX_WORKER_THREADS, number of CPU cores).
 * Falls back to MAX_WORKER_THREADS if CPU count cannot be determined. */
size_t GetDefaultWorkerThreads(void);

/* Register module configuration parameters using Module Configuration API */
int RegisterModuleConfig_Local(RedisModuleCtx *ctx);

/* Marks whether RedisModule_LoadConfigs is currently running. Some numeric config setters
 * consult this to fall back to their current value with a warning instead of returning
 * REDISMODULE_ERR, which would abort module init. */
void RSConfig_SetLoadingStartupConfig(bool loading);

/**
 * Writes the retrieval of the configuration value to the network.
 * isHelp will use a more dict-like pattern, which should be a bit friendlier
 * on the eyes
 */
void RSConfig_DumpProto(const RSConfig *cfg, const RSConfigOptions *options, const char *name,
                        RedisModule_Reply *reply, bool isHelp);

/**
 * Sets a configuration variable. The argv, argc, and offset variables should
 * point to the global argv array. You can also make argv point at the specific
 * (after-the-option-name) arguments and set offset to 0, and argc to the number
 * of remaining arguments. offset is advanced to the next unread argument (which
 * can be == argc)
 */
int RSConfig_SetOption(RSConfig *config, RSConfigOptions *options, const char *name,
                       RedisModuleString **argv, int argc, size_t *offset, QueryError *status);

sds RSConfig_GetInfoString(const RSConfig *config);

void UpgradeDeprecatedMTConfigs();

/*
 * Get the value of a Redis config as a `RedisModuleString`. Returns NULL if the
 * config does not exist. The caller is responsible for freeing the returned
 * string using `RedisModule_FreeString`.
 */
RedisModuleString *getRedisConfigValue(RedisModuleCtx *ctx, const char *confName);

/*
 * Get the boolean value of a Redis config. Returns `defaultValue` if the
 * config does not exist or isn't a boolean config.
 */
bool getRedisConfigBool(RedisModuleCtx *ctx, const char *confName, bool defaultValue);

/*
 * Get the numeric value of a Redis config. Returns `defaultValue` if the
 * config does not exist or isn't a numeric config.
 */
long long getRedisConfigNumeric(RedisModuleCtx *ctx, const char *confName, long long defaultValue);

// We limit the number of worker threads to limit the amount of memory used by the thread pool
// and to prevent the system from running out of resources.
// The number of worker threads should be proportional to the number of cores in the system at most,
// otherwise no performance improvement will be achieved.
// Keep build-time overrides (-DMAX_WORKER_THREADS, injected from the build environment;
// set to 24 for enterprise builds) on the order of the core count (MOD-16610): the shared
// SVS vector-indexing thread pool is sized to WORKERS and physically resized synchronously
// on the Redis main thread by CONFIG SET, and each new SVS thread boots through a busy-spin
// handshake, so the resize cost grows superlinearly with the thread count — tens of seconds
// at WORKERS=2000, long enough to time out cluster-management operations, versus
// milliseconds at 24. SVS threads are compute-bound, so worker counts beyond the core count
// add no throughput to begin with.
#ifndef MAX_WORKER_THREADS
#define MAX_WORKER_THREADS (1 << 4)
#endif
#define DEFAULT_BG_INDEX_SLEEP_GAP 100
#define DEFAULT_DIALECT_VERSION 1
#define DEFAULT_DOC_TABLE_SIZE 1000000
#define DEFAULT_GC_SCANSIZE 100
#define DEFAULT_MIN_PHONETIC_TERM_LEN 3
#define DEFAULT_FORK_GC_CLEAN_THRESHOLD 100
#define DEFAULT_FORK_GC_RETRY_INTERVAL 5
#define DEFAULT_FORK_GC_RUN_INTERVAL 30
// A THREAD cycle needs no fork, so it can run more often.
#define DEFAULT_THREAD_GC_RUN_INTERVAL 7
#define DEFAULT_THREAD_GC_CLEAN_THRESHOLD 100
#define MAX_THREAD_GC_RUN_INTERVAL GC_MAX_INTERVAL_SEC  // gc/gc.h
#define DEFAULT_GC_CLEAN_RATIO_PPM 1000
// search-gc-clean-ratio-ppm is in parts per million of the live documents.
#define GC_CLEAN_RATIO_PPM_SCALE 1000000
#define MAX_GC_CLEAN_RATIO_PPM GC_CLEAN_RATIO_PPM_SCALE
#define MAX_GC_THREADS 64
static_assert(MAX_GC_THREADS <= UINT8_MAX, "search-gc-threads is kept in a byte");
#define DEFAULT_DISK_GC_RUN_INTERVAL 300
#define DEFAULT_DISK_GC_CLEAN_THRESHOLD 10000
#define DEFAULT_INDEX_CURSOR_LIMIT 128
#define MAX_AGGREGATE_REQUEST_RESULTS (1ULL << 31)
#define DEFAULT_MAX_AGGREGATE_REQUEST_RESULTS MAX_AGGREGATE_REQUEST_RESULTS
#define MAX_AGGREGATE_GROUPS (1ULL << 26)
#define DEFAULT_MAX_AGGREGATE_GROUPS 1000000
#define MAX_GROUPBY_PROPERTIES UINT16_MAX
// Lower aggregate caps used as the registration-time defaults in flex (disk)
// mode: bound result materialization and the per-shard group count to reduce
// OOM risk (the coordinator multiplies the group cap by the shard count).
// Explicitly-set values (module args / CONFIG SET) override them as usual.
#define DEFAULT_MAX_AGGREGATE_REQUEST_RESULTS_FLEX 1000000
#define DEFAULT_MAX_AGGREGATE_GROUPS_FLEX 100000
#define DEFAULT_MAX_CURSOR_IDLE 300000
#define DEFAULT_MAX_PREFIX_EXPANSIONS 200
#define DEFAULT_MAX_SEARCH_REQUEST_RESULTS 1000000
#define MAX_SEARCH_REQUEST_RESULTS (1ULL << 31)
#define MAX_KNN_K (1ULL << 58)
#define DEFAULT_MIN_TERM_PREFIX 2
#define DEFAULT_MIN_STEM_LENGTH 4
#define DEFAULT_MULTI_TEXT_SLOP 100
#define DEFAULT_QUERY_TIMEOUT_MS 500
// Flex (disk-based indexes) defaults: disk queries are expected to take
// longer, so they get a higher timeout, and time out, or stop for memory
// pressure, with an error instead of returning partial results.
#define DEFAULT_QUERY_TIMEOUT_MS_FLEX 5000
#define DEFAULT_TIMEOUT_POLICY TimeoutPolicy_Return
#define DEFAULT_TIMEOUT_POLICY_FLEX TimeoutPolicy_Fail
#define DEFAULT_OOM_POLICY OomPolicy_Return
#define DEFAULT_OOM_POLICY_FLEX OomPolicy_Fail
#define DEFAULT_MAX_FOREGROUND_TIMEOUT_LIMIT_MS 60000
#define DEFAULT_UNION_ITERATOR_HEAP 20
#define DEFAULT_VSS_MAX_RESIZE 0

#define MIN_WORKER_THREADS_FLEX 1
#define DEFAULT_WORKER_THREADS_FLEX MIN_WORKER_THREADS_FLEX
#define MAX_DOC_TABLE_SIZE 100000000
#define NR_MAX_DEPTH_BALANCE 2
#define VECSIM_DEFAULT_BLOCK_SIZE   1024
#define MIN_MIN_STEM_LENGTH 2 // Minimum value for minStemLength
#define MIN_OPERATION_WORKERS 4
#define MIN_MAINTENANCE_WORKERS 1
#define DEFAULT_INDEXING_MEMORY_LIMIT 100
#define DEFAULT_BM25STD_TANH_FACTOR 4
#define BM25STD_TANH_FACTOR_MAX 10000
#define BM25STD_TANH_FACTOR_MIN 1
#define DEFAULT_BG_OOM_PAUSE_TIME_BEFOR_RETRY 5
#define DEFAULT_INDEXER_YIELD_EVERY_OPS 1000
#define DEFAULT_BG_INDEX_SLEEP_DURATION_US 1
#define DEFAULT_SHARD_WINDOW_RATIO 1.0
#define MIN_SHARD_WINDOW_RATIO 0.0  // Exclusive minimum (must be > 0.0)
#define MAX_SHARD_WINDOW_RATIO 1.0
#define DEFAULT_MIN_TRIM_DELAY 2000  // 2 seconds in milliseconds
#define DEFAULT_MAX_TRIM_DELAY 5000  // 5 seconds in milliseconds
#define DEFAULT_TRIMMING_STATE_CHECK_DELAY 100 // 0.1 seconds in milliseconds (We check the trimming state every 0.1 seconds, between MIN_TRIM_DELAY and MAX_TRIM_DELAY)
#define DEFAULT_DISK_MAX_MEMORY_PERCENTAGE 60
#define DISK_MAX_MEMORY_PERCENTAGE_MIN 1
#define DISK_MAX_MEMORY_PERCENTAGE_MAX 100
#define DEFAULT_DISK_MIN_MEMORY_BUDGET_PERCENTAGE 20
#define DISK_MIN_MEMORY_BUDGET_PERCENTAGE_MIN 1
#define DISK_MIN_MEMORY_BUDGET_PERCENTAGE_MAX 100
#define DEFAULT_DISK_WBM_BUDGET_PER_INDEX_MB 3
#define DISK_WBM_BUDGET_PER_INDEX_MAX_MB (SIZE_MAX / (1024 * 1024))
#define DEFAULT_DISK_MAX_OPEN_FILES 200
// Smallest accepted positive cap. Admission reserves the cap per index, but SpeedB keeps more open: its table cache
// (cap - 10 readers) is split into 64 shards that each round up to whole readers, so caps 20-74 keep up to 64 SSTs open
// and caps 75-138 up to 128, plus fixed files and a directory handle per column family. 138 is the top of a rounding
// step, where the reservation is closest to what an index can hold.
#define DISK_MAX_OPEN_FILES_MIN 138
#define DEFAULT_DISK_ASYNC_READ_POOL_SIZE 16
#define DISK_ASYNC_READ_POOL_SIZE_MAX 1024
#define DEFAULT_DISK_ASYNC_READ_QUEUE_FACTOR 1
#define DISK_ASYNC_READ_QUEUE_FACTOR_MAX 16
static_assert(DISK_ASYNC_READ_POOL_SIZE_MAX * DISK_ASYNC_READ_QUEUE_FACTOR_MAX <= UINT16_MAX,
              "queue depth must fit IndexResultAsyncReadState's uint16_t queueSize");
#define DEFAULT_MAX_INDEXES 200000

// default configuration
#define RS_DEFAULT_CONFIG {                                                    \
    .extLoad = NULL,                                                           \
    .frisoIni = NULL,                                                          \
    .defaultScorer = NULL,                                                     \
    .gcConfigParams.enableGC = 1,                                              \
    .iteratorsConfigParams.minTermPrefix = DEFAULT_MIN_TERM_PREFIX,            \
    .iteratorsConfigParams.minStemLength = DEFAULT_MIN_STEM_LENGTH,            \
    .iteratorsConfigParams.maxPrefixExpansions = DEFAULT_MAX_PREFIX_EXPANSIONS,\
    .timeoutConfigParams.queryTimeoutMS = DEFAULT_QUERY_TIMEOUT_MS,            \
    .timeoutConfigParams.timeoutPolicy = DEFAULT_TIMEOUT_POLICY,               \
    .maxForegroundTimeoutLimitMS = DEFAULT_MAX_FOREGROUND_TIMEOUT_LIMIT_MS,    \
    .cursorConfigParams.chunkSize = 1000,                                      \
    .cursorConfigParams.maxIdle = DEFAULT_MAX_CURSOR_IDLE,                     \
    .maxDocTableSize = DEFAULT_DOC_TABLE_SIZE,                                 \
    .numWorkerThreads = 0, /* overwritten at runtime by GetDefaultWorkerThreads() */ \
    .minOperationWorkers = MIN_OPERATION_WORKERS,                              \
    .minMaintenanceWorkers = MIN_MAINTENANCE_WORKERS,                          \
    .tieredVecSimIndexBufferLimit = DEFAULT_BLOCK_SIZE,                        \
    .highPriorityBiasNum = DEFAULT_HIGH_PRIORITY_BIAS_THRESHOLD,               \
    .gcConfigParams.gcScanSize = DEFAULT_GC_SCANSIZE,                          \
    .minPhoneticTermLen = DEFAULT_MIN_PHONETIC_TERM_LEN,                       \
    .gcConfigParams.gcPolicy = GCPolicy_Thread,                                \
    .gcConfigParams.gcThreads = 1,                                             \
    .gcConfigParams.gcSettings.forkGcRunIntervalSec = DEFAULT_FORK_GC_RUN_INTERVAL,\
    .gcConfigParams.gcSettings.threadGcRunIntervalSec = DEFAULT_THREAD_GC_RUN_INTERVAL,\
    .gcConfigParams.gcSettings.threadGcCleanThreshold = DEFAULT_THREAD_GC_CLEAN_THRESHOLD,\
    .gcConfigParams.gcSettings.forkGcSleepBeforeExit = 0,                      \
    .gcConfigParams.gcSettings.forkGcRetryInterval = DEFAULT_FORK_GC_RETRY_INTERVAL,\
    .gcConfigParams.gcSettings.forkGcCleanThreshold = DEFAULT_FORK_GC_CLEAN_THRESHOLD,\
    .gcConfigParams.gcSettings.gcCleanRatioPpm = DEFAULT_GC_CLEAN_RATIO_PPM,   \
    .noMemPool = 0,                                                            \
    .filterCommands = 0,                                                       \
    .maxSearchResults = DEFAULT_MAX_SEARCH_REQUEST_RESULTS,                    \
    .maxAggregateResults = DEFAULT_MAX_AGGREGATE_REQUEST_RESULTS,              \
    .maxAggregateGroups = DEFAULT_MAX_AGGREGATE_GROUPS,                        \
    .iteratorsConfigParams.minUnionIterHeap = DEFAULT_UNION_ITERATOR_HEAP,     \
    .numericCompress = false,                                                  \
    .numericTreeMaxDepthRange = 0,                                             \
    .requestConfigParams.printProfileClock = 1,                                \
    .invertedIndexRawDocidEncoding = false,                                    \
    .gcConfigParams.gcSettings.forkGCCleanNumericEmptyNodes = true,            \
    .freeResourcesThread = true,                                               \
    .requestConfigParams.dialectVersion = DEFAULT_DIALECT_VERSION,             \
    .vssMaxResize = DEFAULT_VSS_MAX_RESIZE,                                    \
    .multiTextOffsetDelta = DEFAULT_MULTI_TEXT_SLOP,                           \
    .numBGIndexingIterationsBeforeSleep = DEFAULT_BG_INDEX_SLEEP_GAP,          \
    .prioritizeIntersectUnionChildren = false,                                 \
    .indexCursorLimit = DEFAULT_INDEX_CURSOR_LIMIT,                            \
    .enableUnstableFeatures = DEFAULT_UNSTABLE_FEATURES_ENABLE,                \
    .optimizePartialUpdate = DEFAULT_OPTIMIZE_PARTIAL_UPDATE,                  \
    .hideUserDataFromLog = false,                                              \
    .indexingMemoryLimit = DEFAULT_INDEXING_MEMORY_LIMIT,                      \
    .requestConfigParams.BM25STD_TanhFactor = DEFAULT_BM25STD_TANH_FACTOR,     \
    .bgIndexingOomPauseTimeBeforeRetry = DEFAULT_BG_OOM_PAUSE_TIME_BEFOR_RETRY,\
    .indexerYieldEveryOpsWhileLoading = DEFAULT_INDEXER_YIELD_EVERY_OPS,       \
    .bgIndexingSleepDurationMicroseconds = DEFAULT_BG_INDEX_SLEEP_DURATION_US, \
    .requestConfigParams.oomPolicy = DEFAULT_OOM_POLICY,                       \
    .minTrimDelayMS = DEFAULT_MIN_TRIM_DELAY,                                  \
    .maxTrimDelayMS = DEFAULT_MAX_TRIM_DELAY,                                  \
    .trimmingStateCheckDelayMS = DEFAULT_TRIMMING_STATE_CHECK_DELAY,           \
    .infoEmitOnZeroIndexes = false,                                            \
    .simulateInFlex = false,                                                   \
    .monitorExpiration = true,                                                 \
    .diskMaxMemoryPercentage = DEFAULT_DISK_MAX_MEMORY_PERCENTAGE,             \
    .diskMinMemoryBudgetPercentage = DEFAULT_DISK_MIN_MEMORY_BUDGET_PERCENTAGE, \
    .diskWbmBudgetPerIndexMB = DEFAULT_DISK_WBM_BUDGET_PER_INDEX_MB,           \
    .diskDropReadCache = false,                                                \
    .diskUseDirectReads = false,                                               \
    .diskStatistics = false,                                                   \
    .requestConfigParams.diskScoreSkippingQuery = true,                        \
    .diskSq8Enabled = false,                                                   \
    .diskFloat64Enabled = false,                                               \
    .diskMaxOpenFiles = DEFAULT_DISK_MAX_OPEN_FILES,                           \
    .diskAsyncReadPoolSize = DEFAULT_DISK_ASYNC_READ_POOL_SIZE,                \
    .diskAsyncReadQueueFactor = DEFAULT_DISK_ASYNC_READ_QUEUE_FACTOR,          \
    .fallbackToMainThreadWhenBlockClientUnavailable = true,                    \
  }

#define REDIS_ARRAY_LIMIT 7
#define NO_REPLY_DEPTH_LIMIT 0x00060020
#define RM_SCAN_KEY_API_FIX 0x00060006

static inline int isFeatureSupported(int feature) {
  return feature <= RSGlobalConfig.serverVersion;
}

#ifdef __cplusplus
extern "C" {
#endif

// Gets a pointer to an empty IteratorsConfig struct and copy the current
// RSGlobalConfig.IteratorsConfig parameters values into it.
// The size of the memory @param config points to must be at least sizeof(IteratorsConfig)
void iteratorsConfig_init(IteratorsConfig *config);

void LogWarningDeprecatedFTConfig(RedisModuleCtx *ctx, const char *action,
                                  const char *name);

/* Caps `*timeoutMS` to RSGlobalConfig.maxForegroundTimeoutLimitMS when the
 * limit is active (workers disabled and limit > 0) and the current value
 * exceeds it. Returns true iff capping occurred, in which case `*timeoutMS`
 * was updated. */
bool RSConfig_CapQueryTimeoutToForegroundLimit(long long *timeoutMS);

#ifdef __cplusplus
}
#endif

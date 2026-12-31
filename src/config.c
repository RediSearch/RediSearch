/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "config.h"

#include <string.h>
#include <limits.h>
#include <unistd.h>
#include <strings.h>
#include <sys/param.h>

#include "thpool/thpool.h"
#include "rmutil/args.h"
#include "rmalloc.h"
#include "rules.h"
#include "spec.h"
#include "indexes.h"
#include "extension.h"
#include "util/workers.h"
#include "module.h"
#include "search_disk.h"
#include "aggregate/reducer.h"
#include "doc_table.h"
#include "gc/gc.h"
#include "obfuscation/hidden.h"
#include "query_error_ffi.h"
#include "query_memory.h"
#include "query_types.h"
#include "result_processor.h"
#include "rmutil/rm_assert.h"
#include "search_disk_types.h"
#include "util/config_macros.h"
#include "util/dict/dict.h"
#include "util/references.h"
#include "util/strconv.h"
#include "util/stringify.h"

#define DEFAULT_UNSTABLE_FEATURES_ENABLE false
#define DEFAULT_OPTIMIZE_PARTIAL_UPDATE true

#define RS_MAX_CONFIG_TRIGGERS 1 // Increase this if you need more triggers
RSConfigExternalTrigger RSGlobalConfigTriggers[RS_MAX_CONFIG_TRIGGERS];

bool RSConfig_CapQueryTimeoutToForegroundLimit(long long *timeoutMS) {
  if (!timeoutMS) return false;
  const long long limit = RSGlobalConfig.maxForegroundTimeoutLimitMS;
  if (limit <= 0 || RSGlobalConfig.numWorkerThreads != 0) {
    return false;
  }
  // *timeoutMS <= 0 represents "unlimited" (TIMEOUT 0) or a wrapped oversized
  // value; both are semantically above the configured maximum, so cap them.
  if (*timeoutMS > 0 && *timeoutMS <= limit) {
    return false;
  }
  *timeoutMS = limit;
  return true;
}

typedef struct {
  const char *FTConfigName;
  const char *ConfigName;
} configPair_t;

// For deprecated FTConfigName, the ConfigName is an empty string
configPair_t __configPairs[] = {
  {"_FORK_GC_CLEAN_NUMERIC_EMPTY_NODES", ""},
  {"_FREE_RESOURCE_ON_THREAD",        "search-_free-resource-on-thread"},
  {"_NUMERIC_COMPRESS",               "search-_numeric-compress"},
  {"_NUMERIC_RANGES_PARENTS",         "search-_numeric-ranges-parents"},
  {"_PRINT_PROFILE_CLOCK",            "search-_print-profile-clock"},
  {"_PRIORITIZE_INTERSECT_UNION_CHILDREN", "search-_prioritize-intersect-union-children"},
  {"_BG_INDEX_MEM_PCT_THR",           "search-_bg-index-mem-pct-thr"},
  {"BG_INDEX_SLEEP_GAP",              "search-bg-index-sleep-gap"},
  {"CONNECT_TIMEOUT",                 "search-connect-timeout"},
  {"CONN_PER_SHARD",                  "search-conn-per-shard"},
  {"CURSOR_MAX_IDLE",                 "search-cursor-max-idle"},
  {"CURSOR_REPLY_THRESHOLD",          "search-cursor-reply-threshold"},
  {"DEFAULT_DIALECT",                 "search-default-dialect"},
  {"DEFAULT_SCORER",                  "search-default-scorer"},
  {"EXTLOAD",                         "search-ext-load"},
  {"FORK_GC_CLEAN_NUMERIC_EMPTY_NODES", ""},
  {"FORK_GC_CLEAN_THRESHOLD",         "search-fork-gc-clean-threshold"},
  {"FORK_GC_RETRY_INTERVAL",          "search-fork-gc-retry-interval"},
  {"FORK_GC_RUN_INTERVAL",            "search-fork-gc-run-interval"},
  {"FORKGC_SLEEP_BEFORE_EXIT",        "search-fork-gc-sleep-before-exit"},
  {"FRISOINI",                        "search-friso-ini"},
  {"GC_POLICY",                       "search-gc-policy"},
  {"GCSCANSIZE",                      "search-gc-scan-size"},
  {"INDEX_CURSOR_LIMIT",              "search-index-cursor-limit"},
  {"MAX_AGGREGATE_GROUPS",            "search-max-aggregate-groups"},
  {"MAXAGGREGATERESULTS",             "search-max-aggregate-results"},
  {"MAXDOCTABLESIZE",                 "search-max-doctablesize"},
  {"MAXPREFIXEXPANSIONS",             "search-max-prefix-expansions"},
  {"MAXSEARCHRESULTS",                "search-max-search-results"},
  {"_MAX_FOREGROUND_TIMEOUT_LIMIT",   "search-_max-foreground-timeout-limit"},
  {"MIN_OPERATION_WORKERS",           "search-min-operation-workers"},
  {"MIN_PHONETIC_TERM_LEN",           "search-min-phonetic-term-len"},
  {"MINPREFIX",                       "search-min-prefix"},
  {"MINSTEMLEN",                      "search-min-stem-len"},
  {"MT_MODE",                         ""},
  {"NO_MEM_POOLS",                    "search-no-mem-pools"},
  {"NOGC",                            "search-no-gc"},
  {"ON_TIMEOUT",                      "search-on-timeout"},
  {"MULTI_TEXT_SLOP",                 "search-multi-text-slop"},
  {"PARTIAL_INDEXED_DOCS",            "search-partial-indexed-docs"},
  {"RAW_DOCID_ENCODING",              "search-raw-docid-encoding"},
  {"SEARCH_THREADS",                  "search-threads"},
  {"TIERED_HNSW_BUFFER_LIMIT",        "search-tiered-hnsw-buffer-limit"},
  {"TIMEOUT",                         "search-timeout"},
  {"TOPOLOGY_VALIDATION_TIMEOUT",     "search-topology-validation-timeout"},
  {"UNION_ITERATOR_HEAP",             "search-union-iterator-heap"},
  {"VSS_MAX_RESIZE",                  "search-vss-max-resize"},
  {"WORKERS",                         "search-workers"},
  {"WORKERS_PRIORITY_BIAS_THRESHOLD", "search-workers-priority-bias-threshold"},
  {"WORKER_THREADS",                  ""},
  {"ENABLE_UNSTABLE_FEATURES",        "search-enable-unstable-features"},
  {"OPTIMIZE_PARTIAL_UPDATE",         "search-optimize-partial-update"},
  {"BM25STD_TANH_FACTOR",             "search-bm25std-tanh-factor"},
  {"_BG_INDEX_OOM_PAUSE_TIME",         "search-_bg-index-oom-pause-time"},
  {"INDEXER_YIELD_EVERY_OPS",         "search-indexer-yield-every-ops"},
  {"BG_INDEX_SLEEP_DURATION_US",      "search-bg-index-sleep-duration-us"},
  {"ON_OOM",                          "search-on-oom"},
  {"_MIN_TRIM_DELAY_MS",               "search-_min-trim-delay-ms"},
  {"_MAX_TRIM_DELAY_MS",               "search-_max-trim-delay-ms"},
  {"_TRIMMING_STATE_CHECK_DELAY_MS",   "search-_trimming-state-check-delay-ms"},
  {"_SIMULATE_IN_FLEX",                "search-_simulate-in-flex"},
  {"search-disk-drop-read-cache",      "search-disk-drop-read-cache"},
  {"search-disk-use-direct-reads",     "search-disk-use-direct-reads"},
  {"search-_disk-async-read-pool-size",   "search-_disk-async-read-pool-size"},
  {"search-_disk-async-read-queue-factor", "search-_disk-async-read-queue-factor"},
};

static const char* FTConfigNameToConfigName(const char *name) {
  size_t num_configs = sizeof(__configPairs) / sizeof(configPair_t);
  for (size_t i = 0; i < num_configs; ++i) {
    if (!strcasecmp(__configPairs[i].FTConfigName, name)) {
      return __configPairs[i].ConfigName;
    }
  }
  return NULL;
}

/******************************************************************************
 * Config Callback Functions
 *
 * IMPORTANT: All config getter/setter callbacks MUST be declared as `static`.
 * This prevents symbol collisions when multiple Redis modules are loaded
 * together (e.g., RediSearch + vector-sets). Without `static`, the dynamic
 * linker may resolve these generic function names to the wrong module's
 * implementation, causing silent failures.
 *****************************************************************************/

static int set_long_numeric_config(const char *name, long long val, void *privdata,
                  RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  *(long long *)privdata = val;
  return REDISMODULE_OK;
}

static long long get_long_numeric_config(const char *name, void *privdata) {
  REDISMODULE_NOT_USED(name);
  return *(long long *)privdata;
}

static int set_size_t_numeric_config(const char *name, long long val, void *privdata,
                           RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  *(size_t *)privdata = (size_t) val;
  return REDISMODULE_OK;
}

static long long get_size_t_numeric_config(const char *name, void *privdata) {
  REDISMODULE_NOT_USED(name);
  return (long long)(*(size_t *)privdata);
}

static int set_uint_numeric_config(const char *name, long long val,
                           void *privdata, RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  *(unsigned int *)privdata = (unsigned int) val;
  return REDISMODULE_OK;
}

// search-_query-oom-headroom-pct and search-_query-oom-process-mem-pct
static int set_query_oom_pct(const char *name, long long val, void *privdata,
                             RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  // Atomic so a reader on another thread never sees a torn value.
  __atomic_store_n((uint32_t *)privdata, (uint32_t)val, __ATOMIC_RELAXED);
  // From the cached limits: the Redis limits may be mid CONFIG SET (see
  // QueryMemory_RecomputeOomThreshold).
  QueryMemory_RecomputeOomThreshold();
  return REDISMODULE_OK;
}

// Preserve the accepted range of settings whose storage narrowed from long long.
static uint32_t clampUint32Config(const char *name, long long val) {
  if (val > UINT32_MAX) {
    RedisModule_Log(RSDummyContext, "warning", "%s value %lld exceeds maximum (%u), clamping", name, val, UINT32_MAX);
    return UINT32_MAX;
  }
  return (uint32_t)val;
}

static int set_uint_clamped_numeric_config(const char *name, long long val, void *privdata, RedisModuleString **err) {
  REDISMODULE_NOT_USED(err);
  *(unsigned int *)privdata = clampUint32Config(name, val);
  return REDISMODULE_OK;
}

static int set_uint32_clamped_numeric_config(const char *name, long long val, void *privdata, RedisModuleString **err) {
  REDISMODULE_NOT_USED(err);
  *(uint32_t *)privdata = clampUint32Config(name, val);
  return REDISMODULE_OK;
}

static long long get_uint32_numeric_config(const char *name, void *privdata) {
  REDISMODULE_NOT_USED(name);
  return *(uint32_t *)privdata;
}

static long long get_uint_numeric_config(const char *name, void *privdata) {
  REDISMODULE_NOT_USED(name);
  return (long long)(*(unsigned int *)privdata);
}

// True only while RedisModule_LoadConfigs (called from RediSearch_InitModuleConfig) is running.
static bool loadingStartupConfig = false;

void RSConfig_SetLoadingStartupConfig(bool loading) {
  loadingStartupConfig = loading;
}

// Startup must never abort, so an out-of-range value keeps the config's current value with a
// warning; CONFIG SET stays strict.
static int warn_or_reject_size_t_config(const char *name, long long val, const size_t *privdata,
                                         RedisModuleString **err) {
  if (loadingStartupConfig) {
    RedisModule_Log(RSDummyContext, "warning", "%s: value %lld is out of range, keeping %zu",
                     name, val, *privdata);
    return REDISMODULE_OK;
  }
  RS_ASSERT(err);
  *err = RedisModule_CreateStringPrintf(NULL, "%s: value %lld is out of range", name, val);
  return REDISMODULE_ERR;
}

// Legacy MAXSEARCHRESULTS/MAXAGGREGATERESULTS -1 means unlimited; shared with setMaxSearchResults
// and setMaxAggregateResults so the legacy and native paths cannot drift.
static size_t translateOrClampMaxResults(long long val, size_t max) {
  if (val < 0) {
    return max;
  }
  return (size_t)MIN(val, (long long)max);
}

static int set_max_search_results_config(const char *name, long long val, void *privdata,
                                          RedisModuleString **err) {
  // Only the -1 sentinel means unlimited; any other negative is out of range.
  if (val < -1) {
    return warn_or_reject_size_t_config(name, val, (const size_t *)privdata, err);
  }
  *(size_t *)privdata = translateOrClampMaxResults(val, MAX_SEARCH_REQUEST_RESULTS);
  return REDISMODULE_OK;
}

// Like search-max-search-results, -1 translates to unlimited rather than being rejected: the
// default on Flex/SearchDisk installs is DEFAULT_MAX_AGGREGATE_REQUEST_RESULTS_FLEX (1,000,000),
// not the max, so defaulting a legacy -1 would silently impose a 1M cap.
static int set_max_aggregate_results_config(const char *name, long long val, void *privdata,
                                             RedisModuleString **err) {
  // Only the -1 sentinel means unlimited; any other negative is out of range.
  if (val < -1) {
    return warn_or_reject_size_t_config(name, val, (const size_t *)privdata, err);
  }
  *(size_t *)privdata = translateOrClampMaxResults(val, MAX_AGGREGATE_REQUEST_RESULTS);
  return REDISMODULE_OK;
}

static int set_int_numeric_config(const char *name, long long val, void *privdata,
                                  RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  *(int *)privdata = (int)val;
  return REDISMODULE_OK;
}

static long long get_int_numeric_config(const char *name, void *privdata) {
  REDISMODULE_NOT_USED(name);
  return (long long)(*(int *)privdata);
}

// Disk configs that no longer have an effect. They stay registered because the server
// does not start when its config file sets a name that no module registers.
static struct {
  const char *name;
  long long value;  // Starts at the last default.
  long long min, max;
} ignoredDiskConfigs[] = {
  {"search-disk-memory-limit-percentage", 60, 1, 100},
  {"search-disk-write-buffer-min-percentage", 20, 1, 100},
  {"search-disk-write-buffer-per-index-mb", 3, 1, SIZE_MAX / (1024 * 1024)},
  {"search-disk-max-open-files", 200, 138, INT_MAX},
};

static long long get_ignored_disk_config(const char *name, void *privdata) {
  REDISMODULE_NOT_USED(name);
  return *(long long *)privdata;
}

static int set_ignored_disk_config(const char *name, long long val, void *privdata,
                                   RedisModuleString **err) {
  REDISMODULE_NOT_USED(err);
  long long *value = privdata;
  if (val != *value) {
    RedisModule_Log(RSDummyContext, "warning", "%s is deprecated and has no effect", name);
  }
  *value = val;
  return REDISMODULE_OK;
}

// Custom setter for _MIN_TRIM_DELAY with validation
static int set_min_trim_delay_numeric_config(const char *name, long long val,
                                     void *privdata, RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  if (val >= (long long)RSGlobalConfig.maxTrimDelayMS) {
    RS_ASSERT(err);
    *err = RedisModule_CreateStringPrintf(NULL,
      "search-_min-trim-delay-ms (%lld) must be less than search-_max-trim-delay-ms (%u)",
      val, RSGlobalConfig.maxTrimDelayMS);
    return REDISMODULE_ERR;
  }

  *(uint32_t *)privdata = (uint32_t)val;
  return REDISMODULE_OK;
}

// Custom setter for _MAX_TRIM_DELAY with validation
static int set_max_trim_delay_numeric_config(const char *name, long long val,
                                     void *privdata, RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  if (val <= (long long)RSGlobalConfig.minTrimDelayMS) {
    RS_ASSERT(err);
    *err = RedisModule_CreateStringPrintf(NULL,
      "search-_max-trim-delay-ms (%lld) must be greater than search-_min-trim-delay-ms (%u)",
      val, RSGlobalConfig.minTrimDelayMS);
    return REDISMODULE_ERR;
  }

  *(uint32_t *)privdata = (uint32_t)val;
  return REDISMODULE_OK;
}

static int set_uint8_numeric_config(const char *name, long long val,
                           void *privdata, RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  *(uint8_t *)privdata = (uint8_t) val;
  return REDISMODULE_OK;
}

static long long get_uint8_numeric_config(const char *name, void *privdata) {
  REDISMODULE_NOT_USED(name);
  return (long long)(*(uint8_t *)privdata);
}

static int set_bool_config(const char *name, int val, void *privdata,
                    RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  *(bool *)privdata = val;
  return REDISMODULE_OK;
}

static void warnPartialIndexedDocsDeprecated(void) {
  RedisModule_Log(RSDummyContext, "warning",
                  "PARTIAL_INDEXED_DOCS is deprecated and has no effect. Hash field-change "
                  "detection now comes from subkey notifications when the server supports "
                  "them, and is unavailable otherwise.");
}

static int set_deprecated_partial_indexed_docs(const char *name, int val, void *privdata,
                                               RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  *(bool *)privdata = val;
  if (val) {
    warnPartialIndexedDocsDeprecated();
  }
  return REDISMODULE_OK;
}

static int set_inverted_bool_config(const char *name, int val, void *privdata,
                             RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  *(bool *)privdata = (val == 0);
  return REDISMODULE_OK;
}

static int get_bool_config(const char *name, void *privdata) {
  REDISMODULE_NOT_USED(name);
  return *(bool *)privdata;
}

static int get_inverted_bool_config(const char *name, void *privdata) {
  REDISMODULE_NOT_USED(name);
  return !*(bool *)privdata;
}

// When changing expiration monitoring, update all existing indexes.
// Disabling: clean up TTL tables. Enabling: set monitor flags (TTL table created lazily).
// This must be done with the per-spec write lock to avoid race conditions with query threads.
static int set_monitor_expiration(const char *name, int val, void *privdata,
                                  RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);

  bool *monitorExpiration = (bool *)privdata;
  bool oldVal = *monitorExpiration;
  *monitorExpiration = val;

  // Update all existing indexes if value changed
  if (oldVal != val && specDict_g) {
    dictIterator *iter = dictGetIterator(specDict_g);
    dictEntry *entry = NULL;
    while ((entry = dictNext(iter))) {
      StrongRef spec_ref = dictGetRef(entry);
      IndexSpec *sp = StrongRef_Get(spec_ref);
      if (sp) {
        IndexSpec_AcquireWriteLock(sp);
        if (val) {
          // Enabling: set flags, TTL table will be created lazily when needed
          sp->monitorDocumentExpiration = true;
          sp->monitorFieldExpiration = RedisModule_HashFieldMinExpire != NULL;
        } else {
          // Disabling: clear flags and clean up TTL data
          sp->monitorDocumentExpiration = false;
          sp->monitorFieldExpiration = false;
          DocTable_ClearExpirationData(&sp->docs);
        }
        IndexSpec_ReleaseWriteLock(sp);
      }
    }
    dictReleaseIterator(iter);
  }

  return REDISMODULE_OK;
}

static int set_immutable_string_config(const char *name, RedisModuleString *val, void *privdata,
                      RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  char **ptr = (char **)privdata;
  if (*ptr) {
    rm_free(*ptr);
  }
  size_t len;
  const char *ret = RedisModule_StringPtrLen(val, &len);
  *ptr = rm_strndup(ret, len);
  return REDISMODULE_OK;
}

static int set_default_scorer_config(const char *name, RedisModuleString *val, void *privdata, RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);

  if (RSGlobalConfig.defaultScorer == NULL) {
    RSGlobalConfig.defaultScorer = rm_strdup(DEFAULT_SCORER_NAME);
  }

  // Get the scorer name from the Redis module string
  size_t len;
  const char *newScorerName = RedisModule_StringPtrLen(val, &len);

  // If Extension is not yet initialized, we will validate the defaultScorer after initialization for validation
  if (Extensions_InitDone()) {
    // Validate the scorer name against registered scorers only when the extension system is initialized
    ExtScoringFunctionCtx *scoreCtx = Extensions_GetScoringFunction(NULL, newScorerName);
    if (scoreCtx == NULL) {
      RS_ASSERT(err);
      *err = RedisModule_CreateStringPrintf(NULL, "Invalid default scorer value");
      return REDISMODULE_ERR;
    }
    if (Extensions_IsAutomaticScorer(newScorerName)) {
      RS_ASSERT(err);
      *err = RedisModule_CreateString(NULL, AUTOMATIC_SCORER_ERR, strlen(AUTOMATIC_SCORER_ERR));
      return REDISMODULE_ERR;
    }
  }

  // Validation passed, now allocate and apply it to RSGlobalConfig
  char **ptr = (char **)privdata;
  if (*ptr) {
    rm_free(*ptr);   // Free the existing default scorer string
  }
  *ptr = rm_strndup(newScorerName, len);;  // Transfer ownership
  return REDISMODULE_OK;
}

// EXTLOAD
CONFIG_SETTER(setExtLoad) {
  if (config->extLoad) {
    rm_free((void *)config->extLoad);
    config->extLoad = NULL;
  }
  int acrc = AC_GetString(ac, &config->extLoad, NULL, 0);
  if (acrc == AC_OK) {
    config->extLoad = rm_strdup(config->extLoad);
  }
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getExtLoad) {
  if (config->extLoad && strlen(config->extLoad) > 0) {
    return sdsnew(config->extLoad);
  } else {
    return NULL;
  }
}

// ext-load
static RedisModuleString* get_ext_load(const char *name, void *privdata) {
  REDISMODULE_NOT_USED(name);
  char *str = *(char **)privdata;
  if (str == NULL) {
    return NULL;
  }
  if (config_ext_load) {
    RedisModule_FreeString(NULL, config_ext_load);
  }
  config_ext_load = RedisModule_CreateString(NULL, str, strlen(str));
  return config_ext_load;
}

// NOGC
CONFIG_SETTER(setNoGc) {
  config->gcConfigParams.enableGC = 0;
  return REDISMODULE_OK;
}

CONFIG_BOOLEAN_GETTER(getNoGc, gcConfigParams.enableGC, 1)

// NO_MEM_POOLS
CONFIG_SETTER(setNoMemPools) {
  config->noMemPool = 1;
  return REDISMODULE_OK;
}

CONFIG_BOOLEAN_GETTER(getNoMemPools, noMemPool, 0)

// MINPREFIX
CONFIG_SETTER(setMinPrefix) {
  long long val;
  int acrc = AC_GetLongLong(ac, &val, AC_F_GE1);
  if (acrc != AC_OK) {
    RETURN_STATUS(acrc);
  }
  if (val > UINT32_MAX) {
    RedisModule_Log(RSDummyContext, "warning",
                    "MINPREFIX value %lld exceeds maximum (%u), clamping",
                    val, UINT32_MAX);
    val = UINT32_MAX;
  }
  config->iteratorsConfigParams.minTermPrefix = (uint32_t) val;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getMinPrefix) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->iteratorsConfigParams.minTermPrefix);
}

// MINSTEMLEN
CONFIG_SETTER(setMinStemLen) {
  unsigned int minStemLen;
  int acrc = AC_GetUnsigned(ac, &minStemLen, AC_F_GE1);
  if (minStemLen < MIN_MIN_STEM_LENGTH) {
    QueryError_SetWithoutUserDataFmt(status, MIN_MIN_STEM_LENGTH, "Minimum stem length cannot be lower than %u", MIN_MIN_STEM_LENGTH);
    return REDISMODULE_ERR;
  }
  config->iteratorsConfigParams.minStemLength = minStemLen;
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getMinStemLen) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->iteratorsConfigParams.minStemLength);
}

// FORKGC_SLEEP_BEFORE_EXIT
CONFIG_SETTER(setForkGCSleep) {
  int acrc = AC_GetSize(ac, &config->gcConfigParams.gcSettings.forkGcSleepBeforeExit, AC_F_GE0);
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getForkGCSleep) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%zu", config->gcConfigParams.gcSettings.forkGcSleepBeforeExit);
}

// MAXDOCTABLESIZE
CONFIG_SETTER(setMaxDocTableSize) {
  size_t newsize = 0;
  int acrc = AC_GetSize(ac, &newsize, AC_F_GE1);
  CHECK_RETURN_PARSE_ERROR(acrc)
  if (newsize > MAX_DOC_TABLE_SIZE) {
    QueryError_SetError(status, QUERY_ERROR_CODE_LIMIT, "Value exceeds maximum possible document table size");
    return REDISMODULE_ERR;
  }
  config->maxDocTableSize = newsize;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getMaxDocTableSize) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lu", config->maxDocTableSize);
}

// MAXSEARCHRESULTS
CONFIG_SETTER(setMaxSearchResults) {
  long long newSize = 0;
  int acrc = AC_GetLongLong(ac, &newSize, 0);
  CHECK_RETURN_PARSE_ERROR(acrc)
  config->maxSearchResults = translateOrClampMaxResults(newSize, MAX_SEARCH_REQUEST_RESULTS);
  return REDISMODULE_OK;
}

CONFIG_GETTER(getMaxSearchResults) {
  sds ss = sdsempty();
  if (config->maxSearchResults == MAX_SEARCH_REQUEST_RESULTS) {
    return sdscatprintf(ss, "unlimited");
  }
  return sdscatprintf(ss, "%lu", config->maxSearchResults);
}

// MAXAGGREGATERESULTS
CONFIG_SETTER(setMaxAggregateResults) {
  long long newSize = 0;
  int acrc = AC_GetLongLong(ac, &newSize, 0);
  CHECK_RETURN_PARSE_ERROR(acrc)
  config->maxAggregateResults = translateOrClampMaxResults(newSize, MAX_AGGREGATE_REQUEST_RESULTS);
  return REDISMODULE_OK;
}

CONFIG_GETTER(getMaxAggregateResults) {
  sds ss = sdsempty();
  if (config->maxAggregateResults == MAX_AGGREGATE_REQUEST_RESULTS) {
    return sdscatprintf(ss, "unlimited");
  }
  return sdscatprintf(ss, "%lu", config->maxAggregateResults);
}

// MAX_AGGREGATE_GROUPS
CONFIG_SETTER(setMaxAggregateGroups) {
  long long newSize = 0;
  int acrc = AC_GetLongLong(ac, &newSize, AC_F_GE1);
  CHECK_RETURN_PARSE_ERROR(acrc)
  if (newSize > MAX_AGGREGATE_GROUPS) {
    QueryError_SetError(status, QUERY_ERROR_CODE_LIMIT,
                        "Value exceeds maximum possible aggregate groups");
    return REDISMODULE_ERR;
  }
  config->maxAggregateGroups = newSize;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getMaxAggregateGroups) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lu", config->maxAggregateGroups);
}

// MAXEXPANSIONS MAXPREFIXEXPANSIONS
CONFIG_SETTER(setMaxExpansions) {
  long long val;
  int acrc = AC_GetLongLong(ac, &val, AC_F_GE1);
  if (acrc != AC_OK) {
    RETURN_STATUS(acrc);
  }
  if (val > UINT32_MAX) {
    RedisModule_Log(RSDummyContext, "warning",
                    "MAXPREFIXEXPANSIONS value %lld exceeds maximum (%u), clamping",
                    val, UINT32_MAX);
    val = UINT32_MAX;
  }
  config->iteratorsConfigParams.maxPrefixExpansions = (uint32_t) val;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getMaxExpansions) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->iteratorsConfigParams.maxPrefixExpansions);
}

// TIMEOUT
CONFIG_SETTER(setTimeout) {
  long long newTimeoutMS;
  int acrc = AC_GetLongLong(ac, &newTimeoutMS, AC_F_GE0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  // Warn only when the new value would actually be capped at query time
  // (workers disabled and limit configured). The per-query cap is handled by
  // RSConfig_CapQueryTimeoutToForegroundLimit, which also emits the RESP3
  // MAX_TIMEOUT_CAPPED warning to the client.
  if (config->maxForegroundTimeoutLimitMS > 0 &&
      config->numWorkerThreads == 0 &&
      (newTimeoutMS == 0 || newTimeoutMS > config->maxForegroundTimeoutLimitMS)) {
    RedisModule_Log(RSDummyContext, "warning",
      "TIMEOUT %lld exceeds _MAX_FOREGROUND_TIMEOUT_LIMIT %lld and WORKERS is 0; "
      "queries timeout will be capped at %lld",
      newTimeoutMS, config->maxForegroundTimeoutLimitMS,
      config->maxForegroundTimeoutLimitMS);
  }
  config->timeoutConfigParams.queryTimeoutMS = newTimeoutMS;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getTimeout) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lld", config->timeoutConfigParams.queryTimeoutMS);
}

// _MAX_FOREGROUND_TIMEOUT_LIMIT
CONFIG_SETTER(setMaxForegroundTimeoutLimit) {
  long long newLimit;
  int acrc = AC_GetLongLong(ac, &newLimit, AC_F_GE0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  config->maxForegroundTimeoutLimitMS = newLimit;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getMaxForegroundTimeoutLimit) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lld", config->maxForegroundTimeoutLimitMS);
}

static inline int errorTooManyThreads(QueryError *status) {
  QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT, "Number of worker threads cannot exceed %d", MAX_WORKER_THREADS);
  return REDISMODULE_ERR;
}

// WORKERS
CONFIG_SETTER(setWorkThreads) {
  size_t newNumThreads;
  int acrc = AC_GetSize(ac, &newNumThreads, AC_F_GE0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  if (newNumThreads > MAX_WORKER_THREADS) {
    return errorTooManyThreads(status);
  }
  if (newNumThreads < MIN_WORKER_THREADS_FLEX && SearchDisk_IsEnabledForValidation()) {
    RedisModule_Log(RSDummyContext, "warning", "WORKERS must be at least %d in Flex mode, setting to %d", MIN_WORKER_THREADS_FLEX, MIN_WORKER_THREADS_FLEX);
    newNumThreads = MIN_WORKER_THREADS_FLEX;
  }
  config->numWorkerThreads = newNumThreads;

  workersThreadPool_SetNumWorkers();
  // Trigger the connection per shard to be updated (only if we are in coordinator mode)
  // It is safe to set it even if change in worker threads is asynchronous, only the ratio Connections/real threads may be not real for a transitional time
  COORDINATOR_TRIGGER();
  return REDISMODULE_OK;
}

CONFIG_GETTER(getWorkThreads) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lu", config->numWorkerThreads);
}

// workers
static int set_workers(const char *name, long long val, void *privdata, RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  if (val > MAX_WORKER_THREADS) {
    RS_ASSERT(err);
    *err = RedisModule_CreateStringPrintf(NULL, "Number of worker threads cannot exceed %d",
                                         MAX_WORKER_THREADS);
    return REDISMODULE_ERR;
  }
  if (val < MIN_WORKER_THREADS_FLEX && SearchDisk_IsEnabledForValidation()) {
    RedisModule_Log(RSDummyContext, "warning", "WORKERS must be at least %d in Flex mode, setting to %d", MIN_WORKER_THREADS_FLEX, MIN_WORKER_THREADS_FLEX);
    val = MIN_WORKER_THREADS_FLEX;
  }
  uint32_t externalTriggerId = 0;
  RSConfig *config = (RSConfig *)privdata;
  config->numWorkerThreads = val;
  workersThreadPool_SetNumWorkers();
  // Trigger the connection per shard to be updated (only if we are in coordinator mode)
  // It is safe to set it even if change in worker threads is asynchronous, only the ratio Connections/real threads may be not real for a transitional time
  COORDINATOR_TRIGGER();
  return REDISMODULE_OK;
}

static long long get_workers(const char *name, void *privdata) {
  RSConfig *config = (RSConfig *)privdata;
  return config->numWorkerThreads;
}

// MIN_OPERATION_WORKERS
CONFIG_SETTER(setMinOperationWorkers) {
  size_t newNumThreads;
  int acrc = AC_GetSize(ac, &newNumThreads, AC_F_GE0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  if (newNumThreads > MAX_WORKER_THREADS) {
    return errorTooManyThreads(status);
  }
  config->minOperationWorkers = newNumThreads;
  workersThreadPool_SetNumWorkers();
  return REDISMODULE_OK;
}

CONFIG_GETTER(getMinOperationWorkers) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lu", config->minOperationWorkers);
}

// search-gc-threads takes effect at once on a running GC pool. Redis bounds it to
// [1, MAX_GC_THREADS], so it fits the byte it is kept in.
static int set_gc_threads(const char *name, long long val, void *privdata,
                          RedisModuleString **err) {
  int rc = set_uint8_numeric_config(name, val, privdata, err);
  GC_ThreadPoolSetSize();
  return rc;
}

// Redis calls this on CONFIG SET only, after the set callback, and restores the previous value
// when it fails.
static int apply_disk_buffer_cache_percentage(RedisModuleCtx *ctx, void *privdata,
                                              RedisModuleString **err) {
  REDISMODULE_NOT_USED(ctx);
  REDISMODULE_NOT_USED(privdata);
  if (!SearchDisk_IsInitialized()) {
    return REDISMODULE_OK;
  }
  const char *reason = NULL;
  if (!SearchDisk_UpdateBufferCachePercentage(&reason)) {
    *err = RedisModule_CreateStringPrintf(
        NULL, "Cannot set search-disk-buffer-cache-percentage: %s", reason);
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

// Shared by search-min-operation-workers and search-min-maintenance-workers.
static int set_min_workers(const char *name,
                      long long val, void *privdata, RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  if (val > MAX_WORKER_THREADS) {
    RS_ASSERT(err);
    *err = RedisModule_CreateStringPrintf(NULL, "Number of worker threads cannot exceed %d",
                                         MAX_WORKER_THREADS);
    return REDISMODULE_ERR;
  }
  *(size_t *)privdata = (size_t) val;
  workersThreadPool_SetNumWorkers();
  return REDISMODULE_OK;
}

static long long get_min_workers(const char *name, void *privdata) {
  REDISMODULE_NOT_USED(name);
  return (long long) (*(size_t *)privdata);
}

static inline int errorMemoryLimitG100(QueryError *status) {
  QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT, "Memory limit for indexing cannot be greater then 100%%");
  return REDISMODULE_ERR;
}

// SET MEMORY LIMIT PERCENTAGE
CONFIG_SETTER(setIndexingMemoryLimit) {
  uint8_t newLimit;
  int acrc = AC_GetU8(ac, &newLimit, AC_F_GE0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  if (newLimit > 100) {
    return errorMemoryLimitG100(status);
  }
  config->indexingMemoryLimit = newLimit;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getIndexingMemoryLimit) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->indexingMemoryLimit);
}

// BM25STD_TANH_FACTOR
CONFIG_SETTER(setBM25StdTanhFactor) {
  unsigned int newFactor;
  int acrc = AC_GetUnsigned(ac, &newFactor, AC_F_GE1);
  CHECK_RETURN_PARSE_ERROR(acrc);
  if (newFactor > BM25STD_TANH_FACTOR_MAX) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT,
      "BM25STD_TANH_FACTOR must be between %d and %d inclusive",
      BM25STD_TANH_FACTOR_MIN, BM25STD_TANH_FACTOR_MAX);
    return REDISMODULE_ERR;
  }
  config->requestConfigParams.BM25STD_TanhFactor = newFactor;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getBM25StdTanhFactor) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->requestConfigParams.BM25STD_TanhFactor);
}

CONFIG_SETTER(setBgOOMpauseTimeForRetry) {
  uint32_t newPauseTime;
  int acrc = AC_GetU32(ac, &newPauseTime, AC_F_GE0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  config->bgIndexingOomPauseTimeBeforeRetry = newPauseTime;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getBgOOMpauseTimeForRetry) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->bgIndexingOomPauseTimeBeforeRetry);
}

/************************************ DEPRECATION CANDIDATES *************************************/

enum MTMode {
  MT_MODE_OFF,
  MT_MODE_ONLY_ON_OPERATIONS,
  MT_MODE_FULL,
};

// Old configuration
enum MTMode mt_mode_config = MT_MODE_OFF;
size_t numWorkerThreads_config = 0;

// WORKER_THREADS
CONFIG_SETTER(setDeprWorkThreads) {
  RedisModule_Log(RSDummyContext, "warning", "MT_MODE and WORKER_THREADS are deprecated, use WORKERS and MIN_OPERATION_WORKERS instead");
  size_t newNumThreads;
  int acrc = AC_GetSize(ac, &newNumThreads, AC_F_GE0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  if (newNumThreads > MAX_WORKER_THREADS) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT, "Number of worker threads cannot exceed %d", MAX_WORKER_THREADS);
    return REDISMODULE_ERR;
  }
  numWorkerThreads_config = newNumThreads;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getDeprWorkThreads) {
  RedisModule_Log(RSDummyContext, "warning", "MT_MODE and WORKER_THREADS are deprecated, use WORKERS and MIN_OPERATION_WORKERS instead");
  sds ss = sdsempty();
  size_t numThreads;
  switch (mt_mode_config) {
  case MT_MODE_OFF:
    numThreads = 0;
    break;
  case MT_MODE_ONLY_ON_OPERATIONS:
    numThreads = config->minOperationWorkers;
    break;
  case MT_MODE_FULL:
    numThreads = config->numWorkerThreads;
    break;
  }
  return sdscatprintf(ss, "%lu", numThreads);
}

// MT_MODE
CONFIG_SETTER(setMtMode) {
  RedisModule_Log(RSDummyContext, "warning", "MT_MODE and WORKER_THREADS are deprecated, use WORKERS and MIN_OPERATION_WORKERS instead");
  const char *mt_mode;
  int acrc = AC_GetString(ac, &mt_mode, NULL, 0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  if (!strcasecmp(mt_mode, "MT_MODE_OFF")) {
    mt_mode_config = MT_MODE_OFF;
  } else if (!strcasecmp(mt_mode, "MT_MODE_ONLY_ON_OPERATIONS")){
    mt_mode_config = MT_MODE_ONLY_ON_OPERATIONS;
  } else if (!strcasecmp(mt_mode, "MT_MODE_FULL")){
    mt_mode_config = MT_MODE_FULL;
  } else {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Invalie MT mode");
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

static inline const char *MTMode_ToString(enum MTMode mt_mode) {
  switch (mt_mode) {
    case MT_MODE_OFF:
      return "MT_MODE_OFF";
    case MT_MODE_ONLY_ON_OPERATIONS:
      return "MT_MODE_ONLY_ON_OPERATIONS";
    case MT_MODE_FULL:
      return "MT_MODE_FULL";
  }
}

CONFIG_GETTER(getMtMode) {
  RedisModule_Log(RSDummyContext, "warning", "MT_MODE and WORKER_THREADS are deprecated, use WORKERS and MIN_OPERATION_WORKERS instead");
  return sdsnew(MTMode_ToString(mt_mode_config));
}

/********************************* END OF DEPRECATION CANDIDATES *********************************/

// TIERED_HNSW_BUFFER_LIMIT
CONFIG_SETTER(setTieredIndexBufferLimit) {
  int acrc = AC_GetSize(ac, &config->tieredVecSimIndexBufferLimit, AC_F_GE0);
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getTieredIndexBufferLimit) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lu", config->tieredVecSimIndexBufferLimit);
}

// WORKERS_PRIORITY_BIAS_THRESHOLD
CONFIG_SETTER(setHighPriorityBiasNum) {
  int acrc = AC_GetSize(ac, &config->highPriorityBiasNum, AC_F_GE0);
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getHighPriorityBiasNum) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lu", config->highPriorityBiasNum);
}

// PRIVILEGED_THREADS_NUM
CONFIG_SETTER(setPrivilegedThreadsNum) {
  RedisModule_Log(RSDummyContext, "warning", "PRIVILEGED_THREADS_NUM is deprecated. Setting WORKERS_PRIORITY_BIAS_THRESHOLD instead.");
  return setHighPriorityBiasNum(config, ac, -1, status);
}

// FRISOINI
CONFIG_SETTER(setFrisoINI) {
  if(config->frisoIni) {
    rm_free((void *) config->frisoIni);
    config->frisoIni = NULL;
  }
  int acrc = AC_GetString(ac, &config->frisoIni, NULL, 0);
  if (acrc == AC_OK) {
    config->frisoIni = rm_strdup(config->frisoIni);
  }
  RETURN_STATUS(acrc);
}
CONFIG_GETTER(getFrisoINI) {
  if (config->frisoIni && strlen(config->frisoIni) > 0) {
    return sdsnew(config->frisoIni);
  } else {
    return NULL;
  }
}

// friso-ini
static RedisModuleString * get_friso_ini(const char *name, void *privdata) {
  char *str = *(char **)privdata;
  if (str == NULL) {
    return NULL;
  }
  if (config_friso_ini) {
    RedisModule_FreeString(NULL, config_friso_ini);
  }
  config_friso_ini = RedisModule_CreateString(NULL, str, strlen(str));
  return config_friso_ini;
}

static RedisModuleString *get_default_scorer_config(const char *name, void *privdata) {
  char *str = *(char **)privdata;
  RS_ASSERT(str != NULL);
  if (config_default_scorer) {
    RedisModule_FreeString(NULL, config_default_scorer);
  }
  config_default_scorer = RedisModule_CreateString(NULL, str, strlen(str));
  return config_default_scorer;
}

// DEFAULT_SCORER
CONFIG_SETTER(setDefaultScorer) {
  const char *scorerName;
  int acrc = AC_GetString(ac, &scorerName, NULL, 0);
  if (acrc == AC_OK) {
    // Validate scorer name against registered scorers
    if (Extensions_InitDone()) {
      ExtScoringFunctionCtx *scoreCtx = Extensions_GetScoringFunction(NULL, scorerName);
      if (scoreCtx == NULL) {
        QueryError_SetError(status, QUERY_ERROR_CODE_BAD_VAL, "Invalid default scorer value");
        return REDISMODULE_ERR;
      }
      if (Extensions_IsAutomaticScorer(scorerName)) {
        QueryError_SetError(status, QUERY_ERROR_CODE_BAD_VAL, AUTOMATIC_SCORER_ERR);
        return REDISMODULE_ERR;
      }
    }
    // Free the old scorer name before assigning the new one
    if (config->defaultScorer) {
      rm_free((void *)config->defaultScorer);
    }
    config->defaultScorer = rm_strdup(scorerName);
  }
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getDefaultScorer) {
  RS_ASSERT(config->defaultScorer != NULL);
  if (config->defaultScorer && strlen(config->defaultScorer) > 0) {
    return sdsnew(config->defaultScorer);
  } else {
    return NULL;
  }
}

// ON_TIMEOUT
CONFIG_SETTER(setOnTimeout) {
  size_t len;
  const char *policy;
  int acrc = AC_GetString(ac, &policy, &len, 0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  RSTimeoutPolicy top = TimeoutPolicy_Parse(policy, len);
  if (top == TimeoutPolicy_Invalid) {
    QueryError_SetError(status, QUERY_ERROR_CODE_BAD_VAL, "Invalid ON_TIMEOUT value");
    return REDISMODULE_ERR;
  }
  config->timeoutConfigParams.timeoutPolicy = top;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getOnTimeout) {
  return sdsnew(TimeoutPolicy_ToString(config->timeoutConfigParams.timeoutPolicy));
}

// on-timeout
static int set_on_timeout(const char *name, int val, void *privdata,
                   RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  *((RSTimeoutPolicy *)privdata) = (RSTimeoutPolicy)val;
  return REDISMODULE_OK;
}

static int get_on_timeout(const char *name, void *privdata){
  REDISMODULE_NOT_USED(name);
  return *((RSTimeoutPolicy *)privdata);
}

// GC_SCANSIZE
CONFIG_SETTER(setGcScanSize) {
  int acrc = AC_GetSize(ac, &config->gcConfigParams.gcScanSize, AC_F_GE1);
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getGcScanSize) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lu", config->gcConfigParams.gcScanSize);
}

// FORK_GC_RUN_INTERVAL
CONFIG_SETTER(setForkGcInterval) {
  int acrc = AC_GetSize(ac, &config->gcConfigParams.gcSettings.forkGcRunIntervalSec, AC_F_GE1);
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getForkGcInterval) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lu", config->gcConfigParams.gcSettings.forkGcRunIntervalSec);
}

// FORK_GC_CLEAN_THRESHOLD
CONFIG_SETTER(setForkGcCleanThreshold) {
  int acrc = AC_GetSize(ac, &config->gcConfigParams.gcSettings.forkGcCleanThreshold, 0);
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getForkGcCleanThreshold) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lu", config->gcConfigParams.gcSettings.forkGcCleanThreshold);
}

// FORK_GC_RETRY_INTERVAL
CONFIG_SETTER(setForkGcRetryInterval) {
  int acrc = AC_GetSize(ac, &config->gcConfigParams.gcSettings.forkGcRetryInterval, AC_F_GE1);
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getForkGcRetryInterval) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lu", config->gcConfigParams.gcSettings.forkGcRetryInterval);
}

// UNION_ITERATOR_HEAP
CONFIG_SETTER(setMinUnionIteratorHeap) {
  long long val;
  int acrc = AC_GetLongLong(ac, &val, AC_F_GE1);
  if (acrc != AC_OK) {
    RETURN_STATUS(acrc);
  }
  if (val > UINT32_MAX) {
    RedisModule_Log(RSDummyContext, "warning",
                    "UNION_ITERATOR_HEAP value %lld exceeds maximum (%u), clamping",
                    val, UINT32_MAX);
    val = UINT32_MAX;
  }
  config->iteratorsConfigParams.minUnionIterHeap = (uint32_t) val;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getMinUnionIteratorHeap) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->iteratorsConfigParams.minUnionIterHeap);
}

// CURSOR_MAX_IDLE
CONFIG_SETTER(setCursorMaxIdle) {
  long long value;
  int acrc = AC_GetLongLong(ac, &value, AC_F_GE1);
  if (acrc != AC_OK) {
    RETURN_STATUS(acrc);
  }
  config->cursorConfigParams.maxIdle = clampUint32Config("CURSOR_MAX_IDLE", value);
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getCursorMaxIdle) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->cursorConfigParams.maxIdle);
}

// FORK_GC_CLEAN_NUMERIC_EMPTY_NODES
CONFIG_SETTER(setForkGCCleanNumericEmptyNodes) {
  config->gcConfigParams.gcSettings.forkGCCleanNumericEmptyNodes = 1;
  return REDISMODULE_OK;
}

CONFIG_BOOLEAN_GETTER(getForkGCCleanNumericEmptyNodes, gcConfigParams.gcSettings.forkGCCleanNumericEmptyNodes, 0)

// _FORK_GC_CLEAN_NUMERIC_EMPTY_NODES
CONFIG_BOOLEAN_SETTER(set_ForkGCCleanNumericEmptyNodes, gcConfigParams.gcSettings.forkGCCleanNumericEmptyNodes)
CONFIG_BOOLEAN_GETTER(get_ForkGCCleanNumericEmptyNodes, gcConfigParams.gcSettings.forkGCCleanNumericEmptyNodes, 0)

// MIN_PHONETIC_TERM_LEN
CONFIG_SETTER(setMinPhoneticTermLen) {
  int acrc = AC_GetSize(ac, &config->minPhoneticTermLen, AC_F_GE1);
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getMinPhoneticTermLen) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lu", config->minPhoneticTermLen);
}

// _NUMERIC_COMPRESS
CONFIG_BOOLEAN_SETTER(setNumericCompress, numericCompress)
CONFIG_BOOLEAN_GETTER(getNumericCompress, numericCompress, 0)

// _FREE_RESOURCE_ON_THREAD
CONFIG_BOOLEAN_SETTER(setFreeResourcesThread, freeResourcesThread)
CONFIG_BOOLEAN_GETTER(getFreeResourcesThread, freeResourcesThread, 0)

// _PRINT_PROFILE_CLOCK
CONFIG_BOOLEAN_SETTER(setPrintProfileClock, requestConfigParams.printProfileClock)
CONFIG_BOOLEAN_GETTER(getPrintProfileClock, requestConfigParams.printProfileClock, 0)

// RAW_DOCID_ENCODING
CONFIG_BOOLEAN_SETTER(setRawDocIDEncoding, invertedIndexRawDocidEncoding)
CONFIG_BOOLEAN_GETTER(getRawDocIDEncoding, invertedIndexRawDocidEncoding, 0)

// _NUMERIC_RANGES_PARENTS
CONFIG_SETTER(setNumericTreeMaxDepthRange) {
  size_t maxDepthRange;
  int acrc = AC_GetSize(ac, &maxDepthRange, AC_F_GE0);
  // Prevent rebalancing/rotating of nodes with ranges since we use highest node with range.
  if (maxDepthRange > NR_MAX_DEPTH_BALANCE) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Max depth for range cannot be higher "
                                                  "than max depth for balance");
    return REDISMODULE_ERR;
  }
  config->numericTreeMaxDepthRange = maxDepthRange;
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getNumericTreeMaxDepthRange) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%zu", config->numericTreeMaxDepthRange);
}

// DEFAULT_DIALECT
CONFIG_SETTER(setDefaultDialectVersion) {
  unsigned int dialectVersion;
  int acrc = AC_GetUnsigned(ac, &dialectVersion, AC_F_GE1);
  CHECK_RETURN_PARSE_ERROR(acrc);
  if (dialectVersion > MAX_DIALECT_VERSION) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_BAD_VAL,
                                 "Default dialect version cannot be higher than ", "%u",
                                 MAX_DIALECT_VERSION);
    return REDISMODULE_ERR;
  }
  config->requestConfigParams.dialectVersion = dialectVersion;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getDefaultDialectVersion) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->requestConfigParams.dialectVersion);
}

// VSS_MAX_RESIZE
CONFIG_SETTER(setVSSMaxResize) {
  size_t resize;
  int acrc = AC_GetSize(ac, &resize, AC_F_GE0);
  config->vssMaxResize = resize;
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getVSSMaxResize) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->vssMaxResize);
}

// MULTI_TEXT_SLOP
CONFIG_SETTER(setMultiTextOffsetDelta) {
  int acrc = AC_GetUnsigned(ac, &config->multiTextOffsetDelta, AC_F_GE0);
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getMultiTextOffsetDelta) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->multiTextOffsetDelta);
}

static int set_gc_policy(const char *name, int val, void *privdata, RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  *(GCPolicy *)privdata = (GCPolicy)val;
  return REDISMODULE_OK;
}

static int get_gc_policy(const char *name, void *privdata) {
  REDISMODULE_NOT_USED(name);
  return *(GCPolicy *)privdata;
}

CONFIG_SETTER(setGcPolicy) {
  const char *policy;
  int acrc = AC_GetString(ac, &policy, NULL, 0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  if (!strcasecmp(policy, "DEFAULT")) {
    config->gcConfigParams.gcPolicy = GCPolicy_Thread;
  } else if (!strcasecmp(policy, "THREAD")) {
    config->gcConfigParams.gcPolicy = GCPolicy_Thread;
  } else if (!strcasecmp(policy, "FORK")) {
    config->gcConfigParams.gcPolicy = GCPolicy_Fork;
  } else if (!strcasecmp(policy, "LEGACY")) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Legacy GC policy is no longer supported (since 2.6.0)");
    return REDISMODULE_ERR;
  } else {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Invalid GC Policy value");
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

CONFIG_GETTER(getGcPolicy) {
  return sdsnew(GCPolicy_ToString(config->gcConfigParams.gcPolicy));
}

// PARTIAL_INDEXED_DOCS -- retained as a no-op, see the field's comment in config.h.
CONFIG_SETTER(setFilterCommand) {
  int filterCommands;
  int acrc = AC_GetInt(ac, &filterCommands, AC_F_GE0);
  config->filterCommands = (bool)filterCommands;
  if (config->filterCommands) {
    warnPartialIndexedDocsDeprecated();
  }
  RETURN_STATUS(acrc);
}

CONFIG_BOOLEAN_GETTER(getFilterCommand, filterCommands, 0)

// UPGRADE_INDEX
CONFIG_SETTER(setUpgradeIndex) {
  if (!legacySpecRules) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "UPGRADE_INDEX requires the indexer role");
    return REDISMODULE_ERR;
  }
  size_t dummy2;
  const char *rawIndexName;
  SchemaRuleArgs *rule = NULL;
  size_t len;
  int acrc = AC_GetString(ac, &rawIndexName, &len, 0);

  if (acrc != AC_OK) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Index name was not given to upgrade argument");
    return REDISMODULE_ERR;
  }

  // We aren't taking ownership on the string we got from the user, less cost memory-wise
  HiddenString *indexName = NewHiddenString(rawIndexName, len, false);
  if (dictFetchValue(legacySpecRules, indexName)) {
    HiddenString_Free(indexName, false);
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                        "Upgrade index definition was given more then once on the same index");
    return REDISMODULE_ERR;
  }

  rule = rm_calloc(1, sizeof(*rule));

  ArgsCursor rule_prefixes = {0};

  ACArgSpec argopts[] = {
      SPEC_FOLLOW_HASH_ARGS_DEF(rule, &rule_prefixes){.name = NULL},
  };

  ACArgSpec *errarg = NULL;
  int rc = AC_ParseArgSpec(ac, argopts, &errarg);
  // AC_ERR_ENOENT is OK it means that we got the next configuration element
  // and we can stop
  if (rc != AC_OK && rc != AC_ERR_ENOENT) {
    if (rc != AC_ERR_ENOENT) {
      QERR_MKBADARGS_AC(status, errarg->name, rc);
      rm_free(rule);
      HiddenString_Free(indexName, false);
      return REDISMODULE_ERR;
    }
  }

  if (rule_prefixes.argc > 0) {
    rule->nprefixes = rule_prefixes.argc;
    rule->prefixes = rm_malloc(rule->nprefixes * sizeof(char *));
    for (size_t i = 0; i < rule->nprefixes; ++i) {
      rule->prefixes[i] = rm_strdup(RedisModule_StringPtrLen(rule_prefixes.objs[i], NULL));
    }
  } else {
    rule->nprefixes = 1;
    rule->prefixes = rm_malloc(sizeof(char *));
    rule->prefixes[0] = rm_strdup("");
  }

  // duplicate all rule arguments so it will leave after this function finish
#define DUP_IF_NEEDED(arg) \
  if (arg) arg = rm_strdup(arg)
  DUP_IF_NEEDED(rule->filter_exp_str);
  DUP_IF_NEEDED(rule->lang_default);
  DUP_IF_NEEDED(rule->lang_field);
  DUP_IF_NEEDED(rule->payload_field);
  DUP_IF_NEEDED(rule->score_default);
  DUP_IF_NEEDED(rule->score_field);
  rule->type = rm_strdup(RULE_TYPE_HASH);

  // add rule to rules dictionary
  dictAdd(legacySpecRules, (void*)indexName, rule);
  HiddenString_Free(indexName, false);
  return REDISMODULE_OK;
}

CONFIG_GETTER(getUpgradeIndex) {
  return sdsnew("Upgrade config for upgrading");
}

// BG_INDEX_SLEEP_GAP
CONFIG_SETTER(setBGIndexSleepGap) {
  unsigned int sleep_gap;
  int acrc = AC_GetUnsigned(ac, &sleep_gap, AC_F_GE1);
  config->numBGIndexingIterationsBeforeSleep = sleep_gap;
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getBGIndexSleepGap) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->numBGIndexingIterationsBeforeSleep);
}

// _PRIORITIZE_INTERSECT_UNION_CHILDREN
CONFIG_BOOLEAN_SETTER(set_PrioritizeIntersectUnionChildren, prioritizeIntersectUnionChildren)
CONFIG_BOOLEAN_GETTER(get_PrioritizeIntersectUnionChildren, prioritizeIntersectUnionChildren, 0)

// INDEX_CURSOR_LIMIT
CONFIG_SETTER(setIndexCursorLimit) {
  int acrc = AC_GetLongLong(ac, &config->indexCursorLimit, AC_F_GE0);
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getIndexCursorLimit) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%lld", config->indexCursorLimit);
}

// ENABLE_UNSTABLE_FEATURES
CONFIG_BOOLEAN_SETTER(set_EnableUnstableFeatures, enableUnstableFeatures)
CONFIG_BOOLEAN_GETTER(get_EnableUnstableFeatures, enableUnstableFeatures, 0)

// OPTIMIZE_PARTIAL_UPDATE
CONFIG_BOOLEAN_SETTER(set_OptimizePartialUpdate, optimizePartialUpdate)
CONFIG_BOOLEAN_GETTER(get_OptimizePartialUpdate, optimizePartialUpdate, 0)

// INDEXER_YIELD_EVERY_OPS
CONFIG_SETTER(setIndexerYieldEveryOps) {
  unsigned int yieldEveryOps;
  int acrc = AC_GetUnsigned(ac, &yieldEveryOps, AC_F_GE1);
  CHECK_RETURN_PARSE_ERROR(acrc);
  config->indexerYieldEveryOpsWhileLoading = yieldEveryOps;
  RETURN_STATUS(acrc);
}

CONFIG_GETTER(getIndexerYieldEveryOps) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->indexerYieldEveryOpsWhileLoading);
}

// BG_INDEX_SLEEP_DURATION_US
// Max is 999999 because usleep() requires values < 1,000,000 per POSIX specification.
#define BG_INDEX_SLEEP_DURATION_US_MAX 999999
CONFIG_SETTER(setBGIndexSleepDurationUS) {
  unsigned int sleepDurationUS;
  int acrc = AC_GetUnsigned(ac, &sleepDurationUS, AC_F_GE1);
  CHECK_RETURN_PARSE_ERROR(acrc);
  if (sleepDurationUS > BG_INDEX_SLEEP_DURATION_US_MAX) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT,
      "BG_INDEX_SLEEP_DURATION_US must be between 1 and %d (usleep POSIX limit)",
      BG_INDEX_SLEEP_DURATION_US_MAX);
    return REDISMODULE_ERR;
  }
  config->bgIndexingSleepDurationMicroseconds = sleepDurationUS;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getBGIndexSleepDurationUS) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->bgIndexingSleepDurationMicroseconds);
}

// MIN_TRIM_DELAY
CONFIG_SETTER(setMinTrimDelay) {
  uint32_t minTrimDelayMS;
  int acrc = AC_GetUnsigned(ac, &minTrimDelayMS, AC_F_GE1);
  CHECK_RETURN_PARSE_ERROR(acrc);

  // Validate that minTrimDelay is less than maxTrimDelayMS
  if (minTrimDelayMS >= config->maxTrimDelayMS) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "_MIN_TRIM_DELAY_MS (%u) must be less than _MAX_TRIM_DELAY_MS (%u)",
      minTrimDelayMS, config->maxTrimDelayMS);
    return REDISMODULE_ERR;
  }

  config->minTrimDelayMS = minTrimDelayMS;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getMinTrimDelay) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->minTrimDelayMS);
}

// MAX_TRIM_DELAY
CONFIG_SETTER(setMaxTrimDelay) {
  uint32_t maxTrimDelayMS;
  int acrc = AC_GetUnsigned(ac, &maxTrimDelayMS, AC_F_GE1);
  CHECK_RETURN_PARSE_ERROR(acrc);

  // Validate that maxTrimDelay is greater than minTrimDelay
  if (maxTrimDelayMS <= config->minTrimDelayMS) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "_MAX_TRIM_DELAY_MS (%u) must be greater than _MIN_TRIM_DELAY_MS (%u)",
                                     maxTrimDelayMS, config->minTrimDelayMS);
    return REDISMODULE_ERR;
  }

  config->maxTrimDelayMS = maxTrimDelayMS;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getMaxTrimDelay) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->maxTrimDelayMS);
}

// TRIMMING_STATE_CHECK_DELAY
CONFIG_SETTER(setTrimmingStateCheckDelay) {
  uint32_t trimmingStateCheckDelayMS;
  int acrc = AC_GetUnsigned(ac, &trimmingStateCheckDelayMS, AC_F_GE1);
  CHECK_RETURN_PARSE_ERROR(acrc);
  config->trimmingStateCheckDelayMS = trimmingStateCheckDelayMS;
  return REDISMODULE_OK;
}

CONFIG_GETTER(getTrimmingStateCheckDelay) {
  sds ss = sdsempty();
  return sdscatprintf(ss, "%u", config->trimmingStateCheckDelayMS);
}

// DEBUG_SIMULATE_IN_FLEX
CONFIG_BOOLEAN_SETTER(setDebugSimulateInFlex, simulateInFlex)
CONFIG_BOOLEAN_GETTER(getDebugSimulateInFlex, simulateInFlex, 0)

// ON_OOM
CONFIG_SETTER(setOnOom) {
  size_t len;
  const char *policy;
  int acrc = AC_GetString(ac, &policy, &len, 0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  RSOomPolicy oom = OomPolicy_Parse(policy, len);
  if (oom == OomPolicy_Invalid) {
    QueryError_SetError(status, QUERY_ERROR_CODE_BAD_VAL, "Invalid ON_OOM value");
    return REDISMODULE_ERR;
  }
  // Atomic: query threads read it concurrently (QueryMemory_Checkpoint).
  __atomic_store_n(&config->requestConfigParams.oomPolicy, oom, __ATOMIC_RELAXED);
  return REDISMODULE_OK;
}

CONFIG_GETTER(getOnOom) {
  return sdsnew(OomPolicy_ToString(config->requestConfigParams.oomPolicy));
}

// on-oom
static int set_on_oom(const char *name, int val, void *privdata, RedisModuleString **err) {
  REDISMODULE_NOT_USED(name);
  REDISMODULE_NOT_USED(err);
  // Atomic: query threads read it concurrently (QueryMemory_Checkpoint).
  __atomic_store_n((RSOomPolicy *)privdata, (RSOomPolicy)val, __ATOMIC_RELAXED);
  return REDISMODULE_OK;
}

static int get_on_oom(const char *name, void *privdata){
  REDISMODULE_NOT_USED(name);
  return *((RSOomPolicy *)privdata);
}
// Legacy module-ARGS setter for search-disk-drop-read-cache.
// Handles yes/no/true/false (case-insensitive).
// TODO: remove once RLTest can emit `--<config-name> <value>` directly (see RLTest
// moduleConfigs follow-up); new immutable configs should not need a legacy ARGS entry.
CONFIG_SETTER(setDiskDropReadCache) {
  const char *tf;
  int acrc = AC_GetString(ac, &tf, NULL, 0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  if (!strcasecmp(tf, "yes") || !strcasecmp(tf, "true")) {
    config->diskDropReadCache = true;
  } else if (!strcasecmp(tf, "no") || !strcasecmp(tf, "false")) {
    config->diskDropReadCache = false;
  } else {
    acrc = AC_ERR_PARSE;
  }
  RETURN_STATUS(acrc);
}

CONFIG_BOOLEAN_GETTER(getDiskDropReadCache, diskDropReadCache, 0)

// Legacy module-ARGS setter for search-disk-use-direct-reads.
// Handles yes/no/true/false (case-insensitive).
CONFIG_SETTER(setDiskUseDirectReads) {
  const char *tf;
  int acrc = AC_GetString(ac, &tf, NULL, 0);
  CHECK_RETURN_PARSE_ERROR(acrc);
  if (!strcasecmp(tf, "yes") || !strcasecmp(tf, "true")) {
    config->diskUseDirectReads = true;
  } else if (!strcasecmp(tf, "no") || !strcasecmp(tf, "false")) {
    config->diskUseDirectReads = false;
  } else {
    acrc = AC_ERR_PARSE;
  }
  RETURN_STATUS(acrc);
}

CONFIG_BOOLEAN_GETTER(getDiskUseDirectReads, diskUseDirectReads, 0)

RSConfig RSGlobalConfig = RS_DEFAULT_CONFIG;

static RSConfigVar *findConfigVar(const RSConfigOptions *config, const char *name) {
  for (; config; config = config->next) {
    const RSConfigVar *vars = config->vars;
    for (; vars->name != NULL; vars++) {
      if (!strcasecmp(name, vars->name)) {
        return (RSConfigVar *)vars;
      }
    }
  }
  return NULL;
}

static void LogWarningDeprecatedModuleArgs(const char *name) {
  const char *configName = FTConfigNameToConfigName(name);
  if (configName != NULL && strlen(configName) > 0) {
    RedisModule_Log(RSDummyContext, "warning",
      "`%s` was set, but module arguments are deprecated, consider using CONFIG parameter `%s` instead",
      name, configName);
  } else {
    RedisModule_Log(RSDummyContext, "warning",
      "`%s` was set, but module arguments are deprecated", name);
  }
}

void LogWarningDeprecatedFTConfig(RedisModuleCtx *ctx, const char *action,
                                  const char *name) {
  const char *configName = FTConfigNameToConfigName(name);
  if (configName != NULL && strlen(configName) > 0) {
    RedisModule_Log(ctx, "warning",
      "FT.CONFIG is deprecated, please use CONFIG %s %s instead", action, configName);
  } else {
    RedisModule_Log(ctx, "warning",
      "FT.CONFIG is deprecated and its parameter `%s` is deprecated", name);
  }
}

int ReadConfig(RedisModuleString **argv, int argc, char **err) {
  *err = NULL;
  QueryError status = QueryError_Default();

  if (RedisModule_GetServerVersion) {   // for rstest
    RSGlobalConfig.serverVersion = RedisModule_GetServerVersion();
  }

  ArgsCursor ac = {0};
  ArgsCursor_InitRString(&ac, argv, argc);
  while (!AC_IsAtEnd(&ac)) {
    const char *name = AC_GetStringNC(&ac, NULL);
    RSConfigVar *curVar = findConfigVar(&RSGlobalConfigOptions, name);
    if (curVar == NULL) {
      rm_asprintf(err, "No such configuration option `%s`", name);
      return REDISMODULE_ERR;
    }
    if (curVar->setValue == NULL) {
      rm_asprintf(err, "%s: Option is read-only", name);
      return REDISMODULE_ERR;
    }

    // `triggerId` is set by the coordinator when it registers a trigger for a configuration.
    // If we don't have a coordinator or this configuration has no trigger, this value
    // is meaningless and should be ignored
    if (curVar->setValue(&RSGlobalConfig, &ac, curVar->triggerId, &status) != REDISMODULE_OK) {
      *err = rm_strdup(QueryError_GetUserError(&status));
      QueryError_ClearError(&status);
      return REDISMODULE_ERR;
    }
    // Mark the option as having been modified
    curVar->flags |= RSCONFIGVAR_F_MODIFIED;
    LogWarningDeprecatedModuleArgs(name);
  }

  return REDISMODULE_OK;
}

RSConfigOptions RSGlobalConfigOptions = {
    .vars = {
        {.name = "EXTLOAD",
         .helpText = "Load extension scoring/expansion module",
         .setValue = setExtLoad,
         .getValue = getExtLoad,
         .flags = RSCONFIGVAR_F_IMMUTABLE},
        {.name = "NOGC",
         .helpText = "Disable garbage collection (for this process)",
         .setValue = setNoGc,
         .getValue = getNoGc,
         .flags = RSCONFIGVAR_F_FLAG | RSCONFIGVAR_F_IMMUTABLE},
        {.name = "MINPREFIX",
         .helpText = "Set the minimum prefix for expansions (`*`)",
         .setValue = setMinPrefix,
         .getValue = getMinPrefix},
        {.name = "MINSTEMLEN",
         .helpText = "Set the minimum word length to stem (default 4)",
         .setValue = setMinStemLen,
         .getValue = getMinStemLen},
        {.name = "FORKGC_SLEEP_BEFORE_EXIT",
         .helpText = "set the amount of seconds for the fork GC to sleep before exists, should "
                     "always be set to 0 (other then on tests).",
         .setValue = setForkGCSleep,
         .getValue = getForkGCSleep},
        {.name = "MAXDOCTABLESIZE",
         .helpText = "Maximum runtime document table size (for this process)",
         .setValue = setMaxDocTableSize,
         .getValue = getMaxDocTableSize,
         .flags = RSCONFIGVAR_F_IMMUTABLE},
        {.name = "MAXSEARCHRESULTS",
         .helpText = "Maximum number of results from ft.search command",
         .setValue = setMaxSearchResults,
         .getValue = getMaxSearchResults},
        {.name = "MAXAGGREGATERESULTS",
         .helpText = "Maximum number of results from ft.aggregate command",
         .setValue = setMaxAggregateResults,
         .getValue = getMaxAggregateResults},
        {.name = "MAX_AGGREGATE_GROUPS",
         .helpText = "Maximum number of GROUPBY groups materialized by ft.aggregate command",
         .setValue = setMaxAggregateGroups,
         .getValue = getMaxAggregateGroups},
        {.name = "MAXEXPANSIONS",
         .helpText = "Maximum prefix expansions to be used in a query",
         .setValue = setMaxExpansions,
         .getValue = getMaxExpansions},
        {.name = "MAXPREFIXEXPANSIONS",
         .helpText = "Maximum prefix expansions to be used in a query",
         .setValue = setMaxExpansions,
         .getValue = getMaxExpansions},
        {.name = "TIMEOUT",
         .helpText = "Query (search) timeout",
         .setValue = setTimeout,
         .getValue = getTimeout},
        {.name = "_MAX_FOREGROUND_TIMEOUT_LIMIT",
         .helpText = "Maximum allowed value (ms) for search-timeout and per-query TIMEOUT when workers are disabled (0 = unlimited)",
         .setValue = setMaxForegroundTimeoutLimit,
         .getValue = getMaxForegroundTimeoutLimit},
        {.name = "WORKERS",
         .helpText = "Number of worker threads to use for query processing and background tasks. Default is 0."
                     " This configuration also affects the number of connections per shard. See CONN_PER_SHARD."
         ,
         .setValue = setWorkThreads,
         .getValue = getWorkThreads,
        },
        {.name = "MIN_OPERATION_WORKERS",
         .helpText = "Number of worker threads to use for background tasks when the server is in an operation event. "
                     "Default is " STRINGIFY(MIN_OPERATION_WORKERS),
         .setValue = setMinOperationWorkers,
         .getValue = getMinOperationWorkers,
        },
        {.name = "WORKER_THREADS",
         .helpText = "Deprecated, see WORKERS and MIN_OPERATION_WORKERS",
         .setValue = setDeprWorkThreads,
         .getValue = getDeprWorkThreads,
         .flags = RSCONFIGVAR_F_IMMUTABLE,
        },
        {.name = "MT_MODE",
         .helpText = "Deprecated, see WORKERS and MIN_OPERATION_WORKERS",
         .setValue = setMtMode,
         .getValue = getMtMode,
         .flags = RSCONFIGVAR_F_IMMUTABLE,
        },
        {.name = "TIERED_HNSW_BUFFER_LIMIT",
        .helpText = "Use for setting the buffer limit threshold for vector similarity tiered"
                    " HNSW index, so that when vectors are indexed in the background (the"
                    " workers pool is not empty), and the number of vectors waiting in the buffer"
                    " to be indexed exceeds this limit, we insert new vectors directly into HNSW",
        .setValue = setTieredIndexBufferLimit,
        .getValue = getTieredIndexBufferLimit,
        .flags = RSCONFIGVAR_F_IMMUTABLE,  // TODO: can this be mutable?
        },
        {.name = "PRIVILEGED_THREADS_NUM", // Deprecated alias of WORKERS_PRIORITY_BIAS_THRESHOLD
         .helpText = "Deprecated. See `WORKERS_PRIORITY_BIAS_THRESHOLD`",
         .setValue = setPrivilegedThreadsNum,
         .getValue = getHighPriorityBiasNum,
         .flags = RSCONFIGVAR_F_IMMUTABLE,  // TODO: can this be mutable?
        },
        {.name = "WORKERS_PRIORITY_BIAS_THRESHOLD",
         .helpText = "The number of high priority tasks to be executed at any given time by the "
                     "worker thread pool, before executing low priority tasks. After this number "
                     "of high priority tasks are being executed, the worker thread pool will execute "
                     "high and low priority tasks alternately.",
         .setValue = setHighPriorityBiasNum,
         .getValue = getHighPriorityBiasNum,
         .flags = RSCONFIGVAR_F_IMMUTABLE,  // TODO: can this be mutable?
        },
        {.name = "FRISOINI",
         .helpText = "Path to Chinese dictionary configuration file (for Chinese tokenization)",
         .setValue = setFrisoINI,
         .getValue = getFrisoINI,
         .flags = RSCONFIGVAR_F_IMMUTABLE},
        {.name = "DEFAULT_SCORER",
         .helpText = "Default scorer to use when no scorer is specified in queries",
         .setValue = setDefaultScorer,
         .getValue = getDefaultScorer},
        {.name = "ON_TIMEOUT",
         .helpText = "Action to perform when search timeout is exceeded (choose RETURN or FAIL)",
         .setValue = setOnTimeout,
         .getValue = getOnTimeout},
        {.name = "GCSCANSIZE",
         .helpText = "Scan this many documents at a time during every GC iteration",
         .setValue = setGcScanSize,
         .getValue = getGcScanSize},
        {.name = "MIN_PHONETIC_TERM_LEN",
         .helpText = "Minimum length of term to be considered for phonetic matching",
         .setValue = setMinPhoneticTermLen,
         .getValue = getMinPhoneticTermLen},
        {.name = "GC_POLICY",
         .helpText = "gc policy to use (DEFAULT/THREAD/FORK); DEFAULT is THREAD",
         .setValue = setGcPolicy,
         .getValue = getGcPolicy,
         .flags = RSCONFIGVAR_F_IMMUTABLE},
        {.name = "FORK_GC_RUN_INTERVAL",
         .helpText = "interval (in seconds) in which to run the fork gc (relevant only when fork "
                     "gc is used)",
         .setValue = setForkGcInterval,
         .getValue = getForkGcInterval},
        {.name = "FORK_GC_CLEAN_THRESHOLD",
         .helpText = "the fork gc will only start to clean when the number of not cleaned document "
                     "will exceed this threshold",
         .setValue = setForkGcCleanThreshold,
         .getValue = getForkGcCleanThreshold},
        {.name = "FORK_GC_RETRY_INTERVAL",
         .helpText = "interval (in seconds) in which to retry running the forkgc after failure.",
         .setValue = setForkGcRetryInterval,
         .getValue = getForkGcRetryInterval},
        {.name = "FORK_GC_CLEAN_NUMERIC_EMPTY_NODES",
         .helpText = "clean empty nodes from numeric tree",
         .setValue = setForkGCCleanNumericEmptyNodes,
         .getValue = getForkGCCleanNumericEmptyNodes,
         .flags = RSCONFIGVAR_F_FLAG},
        {.name = "_FORK_GC_CLEAN_NUMERIC_EMPTY_NODES",
         .helpText = "clean empty nodes from numeric tree",
         .setValue = set_ForkGCCleanNumericEmptyNodes,
         .getValue = get_ForkGCCleanNumericEmptyNodes},
        {.name = "UNION_ITERATOR_HEAP",
         .helpText = "minimum number of iterators in a union from which the iterator will"
                     "switch to heap based implementation.",
         .setValue = setMinUnionIteratorHeap,
         .getValue = getMinUnionIteratorHeap},
        {.name = "CURSOR_MAX_IDLE",
         .helpText = "max idle time allowed to be set for cursor, setting it height might cause "
                     "high memory consumption.",
         .setValue = setCursorMaxIdle,
         .getValue = getCursorMaxIdle},
        {.name = "INDEX_CURSOR_LIMIT",
         .helpText = "Max number of cursors for a given index that can be opened inside of a shard. Default is 128",
         .setValue = setIndexCursorLimit,
         .getValue = getIndexCursorLimit},
        {.name = "NO_MEM_POOLS",
         .helpText = "Set RediSearch to run without memory pools",
         .setValue = setNoMemPools,
         .getValue = getNoMemPools,
         .flags = RSCONFIGVAR_F_FLAG | RSCONFIGVAR_F_IMMUTABLE},
        {.name = "PARTIAL_INDEXED_DOCS",
         .helpText = "Deprecated, has no effect. Partial hash updates are now optimized via "
                     "subkey notifications, with no configuration",
         .setValue = setFilterCommand,
         .getValue = getFilterCommand,
         .flags = RSCONFIGVAR_F_IMMUTABLE},
        {.name = "UPGRADE_INDEX",
         .helpText =
             "Relevant only when loading an v1.x rdb, specify argument for upgrading the index.",
         .setValue = setUpgradeIndex,
         .getValue = getUpgradeIndex,
         .flags = RSCONFIGVAR_F_IMMUTABLE},
        {.name = "_NUMERIC_COMPRESS",
         .helpText = "Enable legacy compression of double to float.",
         .setValue = setNumericCompress,
         .getValue = getNumericCompress},
        {.name = "_FREE_RESOURCE_ON_THREAD",
         .helpText = "Determine whether some index resources are free on a second thread.",
         .setValue = setFreeResourcesThread,
         .getValue = getFreeResourcesThread},
        {.name = "_PRINT_PROFILE_CLOCK",
         .helpText = "Disable print of time for ft.profile. For testing only.",
         .setValue = setPrintProfileClock,
         .getValue = getPrintProfileClock},
        {.name = "RAW_DOCID_ENCODING",
         .helpText = "Disable compression for DocID inverted index. Boost CPU performance.",
         .setValue = setRawDocIDEncoding,
         .getValue = getRawDocIDEncoding,
         .flags = RSCONFIGVAR_F_IMMUTABLE},
        {.name = "_NUMERIC_RANGES_PARENTS",
         .helpText = "Keep numeric ranges in numeric tree parent nodes of leafs "
                     "for `x` generations.",
         .setValue = setNumericTreeMaxDepthRange,
         .getValue = getNumericTreeMaxDepthRange},
        {.name = "DEFAULT_DIALECT",
         .helpText = "Set RediSearch default dialect version through the lifetime of the server.",
         .setValue = setDefaultDialectVersion,
         .getValue = getDefaultDialectVersion},
        {.name = "VSS_MAX_RESIZE",
         .helpText = "Set RediSearch vector indexes max resize (in bytes).",
         .setValue = setVSSMaxResize,
         .getValue = getVSSMaxResize},
         {.name = "MULTI_TEXT_SLOP",
         .helpText = "Set RediSearch delta used to increase positional offsets between array slots for multi text values."
                      "Can control the level of separation between phrases in different array slots (related to the SLOP parameter of ft.search command)",
         .setValue = setMultiTextOffsetDelta,
         .getValue = getMultiTextOffsetDelta,
         .flags = RSCONFIGVAR_F_IMMUTABLE},
        {.name = "BG_INDEX_SLEEP_GAP",
         .helpText = "The number of iterations to run while performing background indexing"
                     " before we call usleep(1) (sleep for 1 micro-second) and make sure that we"
                     " allow redis process other commands.",
         .setValue = setBGIndexSleepGap,
         .getValue = getBGIndexSleepGap,
         .flags = RSCONFIGVAR_F_IMMUTABLE},
        {.name = "_PRIORITIZE_INTERSECT_UNION_CHILDREN",
         .helpText = "Intersection iterator orders the children iterators by their relative estimated"
                     " number of results in ascending order, so that if we see first iterators with"
                     " a lower count of results we will skip a larger number of results, which"
                     " translates into faster iteration. If this flag is set, we use this"
                     " optimization in a way where union iterators are being factorize by the number"
                     " of their own children, so that we sort by the number of children times the "
                     "overall estimated number of results instead.",
         .setValue = set_PrioritizeIntersectUnionChildren,
         .getValue = get_PrioritizeIntersectUnionChildren},
        {.name = "ENABLE_UNSTABLE_FEATURES",
         .helpText = "Enable unstable features.",
         .setValue = set_EnableUnstableFeatures,
         .getValue = get_EnableUnstableFeatures},
        {.name = "OPTIMIZE_PARTIAL_UPDATE",
         .helpText = "When enabled (default), Search can skip unrelated HASH writes or update"
                     " eligible fields in place. During reindexing it can reuse unchanged VECTOR"
                     " entries and, on FT.ALTER backfill, unchanged GEOSHAPE entries."
                     " Disabling this forces full reindexing even for unrelated HASH writes.",
         .setValue = set_OptimizePartialUpdate,
         .getValue = get_OptimizePartialUpdate},
        {.name = "_BG_INDEX_MEM_PCT_THR",
         .helpText = "Set the percentage of memory usage threshold (out of maxmemory) at which background indexing will stop. The default is 100 percent.",
         .setValue = setIndexingMemoryLimit,
         .getValue = getIndexingMemoryLimit},
        {.name = "BM25STD_TANH_FACTOR",
          .helpText = "Set the BM25STD.TANH stretch factor. This is an integer value that divides the argument"
                      " of the tanh function that is used to normalize the score computed by the BM25STD scorer."
                      "The default value is 4.",
          .setValue = setBM25StdTanhFactor,
          .getValue = getBM25StdTanhFactor},
          // replace time with ms/sec
          {.name = "_BG_INDEX_OOM_PAUSE_TIME",
            .helpText = "Set the time (in seconds) given to the background indexing thread to sleep when it reaches the memory limit, giving time to reallocate memory."
                        "The default value is 5 seconds in Redis Enterprise, 0 in Redis OS.",
            .setValue = setBgOOMpauseTimeForRetry,
            .getValue = getBgOOMpauseTimeForRetry},
        {.name = "INDEXER_YIELD_EVERY_OPS",
         .helpText = "The number of operations to perform before yielding to Redis during indexing while loading",
         .setValue = setIndexerYieldEveryOps,
         .getValue = getIndexerYieldEveryOps},
        {.name = "BG_INDEX_SLEEP_DURATION_US",
         .helpText = "Sleep duration in microseconds during background indexing periodic sleep (max 999999, usleep POSIX limit)",
         .setValue = setBGIndexSleepDurationUS,
         .getValue = getBGIndexSleepDurationUS},
        {.name = "ON_OOM",
         .helpText = "Action to perform when search OOM is exceeded (choose RETURN, FAIL or IGNORE)",
         .setValue = setOnOom,
         .getValue = getOnOom},
        {.name = "_MIN_TRIM_DELAY_MS",
         .helpText = "Minimum delay before checking trimming state after slot migration (in milliseconds)",
         .setValue = setMinTrimDelay,
         .getValue = getMinTrimDelay},
        {.name = "_MAX_TRIM_DELAY_MS",
         .helpText = "Maximum delay before enabling trimming after slot migration (in milliseconds)",
         .setValue = setMaxTrimDelay,
         .getValue = getMaxTrimDelay},
        {.name = "_TRIMMING_STATE_CHECK_DELAY_MS",
         .helpText = "Delay between trimming state checks (in milliseconds)",
         .setValue = setTrimmingStateCheckDelay,
         .getValue = getTrimmingStateCheckDelay},
        {.name = "_SIMULATE_IN_FLEX",
         .helpText = "Simulate working under Flex conditions. This is used for testing only.",
         .setValue = setDebugSimulateInFlex,
         .getValue = getDebugSimulateInFlex,
         .flags = RSCONFIGVAR_F_IMMUTABLE},
        {.name = "search-disk-drop-read-cache",
         .helpText = "Drop OS read cache after each SpeedB read (yes/no, default no)",
         .setValue = setDiskDropReadCache,
         .getValue = getDiskDropReadCache,
         .flags = RSCONFIGVAR_F_IMMUTABLE},
        {.name = "search-disk-use-direct-reads",
         .helpText = "Use O_DIRECT for SpeedB reads (yes/no, default no)",
         .setValue = setDiskUseDirectReads,
         .getValue = getDiskUseDirectReads,
         .flags = RSCONFIGVAR_F_IMMUTABLE},
        {.name = NULL}}};

void RSConfigOptions_AddConfigs(RSConfigOptions *src, RSConfigOptions *dst) {
  while (src->next != NULL) {
    src = src->next;
  }
  src->next = dst;
  dst->next = NULL;
}

void RSConfigExternalTrigger_Register(RSConfigExternalTrigger trigger, const char **configs) {
  static uint32_t numTriggers = 0;
  RS_LOG_ASSERT(numTriggers < RS_MAX_CONFIG_TRIGGERS, "Too many config triggers");
  for (const char *config = *configs; config; config = *++configs) {
    RSConfigVar *var = findConfigVar(&RSGlobalConfigOptions, config);
    var->triggerId = numTriggers;
  }
  RSGlobalConfigTriggers[numTriggers++] = trigger;
}

// Upgrade deprecated configurations if needed. A configuration set explicitly by module
// arguments always wins. No mode touches search-min-maintenance-workers: its threads run no
// queries while WORKERS is 0, so the deprecated modes keep its default.
void UpgradeDeprecatedMTConfigs() {
  RSConfigVar *mtMode = findConfigVar(&RSGlobalConfigOptions, "MT_MODE");
  RSConfigVar *workerThreads = findConfigVar(&RSGlobalConfigOptions, "WORKER_THREADS");
  if (!(mtMode->flags & RSCONFIGVAR_F_MODIFIED) && !(workerThreads->flags & RSCONFIGVAR_F_MODIFIED)) {
    return; // No deprecated configurations were set.
  }

  // We now know that deprecated configurations were set, and new configurations were not set.
  if ((mt_mode_config == MT_MODE_OFF && numWorkerThreads_config != 0) ||
      (mt_mode_config != MT_MODE_OFF && numWorkerThreads_config == 0)) {
    RedisModule_Log(RSDummyContext, "warning",
                    "Inconsistent configuration: MT_MODE `%s` and WORKER_THREADS `%lu`. Ignoring "
                    "the deprecated configurations.",
                    MTMode_ToString(mt_mode_config), numWorkerThreads_config);
    return; // Inconsistent configuration. Ignore the deprecated configurations.
  }

  RSConfigVar *workers = findConfigVar(&RSGlobalConfigOptions, "WORKERS");
  RSConfigVar *minOperationWorkers = findConfigVar(&RSGlobalConfigOptions, "MIN_OPERATION_WORKERS");
  bool explicit_workers = workers->flags & RSCONFIGVAR_F_MODIFIED;
  bool explicit_minOperationWorkers = minOperationWorkers->flags & RSCONFIGVAR_F_MODIFIED;

  // Set the new configurations based on the deprecated ones.
  // We know that at least one of the deprecated configurations was set.
  // If the new configurations were also set, ignore the deprecated ones.
  switch (mt_mode_config) {
    case MT_MODE_OFF:
      if (!explicit_workers) {
        RSGlobalConfig.numWorkerThreads = 0;
      }
      if (!explicit_minOperationWorkers) {
        RSGlobalConfig.minOperationWorkers = 0;
        RedisModule_Log(RSDummyContext, "warning",
                        "Setting `MIN_OPERATION_WORKERS` to 0 due to explicit `MT_MODE_OFF`, "
                        "overriding the default of " STRINGIFY(MIN_OPERATION_WORKERS));
      }
      break;
    case MT_MODE_FULL:
      if (!explicit_workers) {
        RSGlobalConfig.numWorkerThreads = numWorkerThreads_config;
      }
      break;
    case MT_MODE_ONLY_ON_OPERATIONS:
      if (!explicit_minOperationWorkers) {
        RSGlobalConfig.minOperationWorkers = numWorkerThreads_config;
      }
      break;
  }
}

RedisModuleString *getRedisConfigValue(RedisModuleCtx *ctx, const char *confName) {
  RedisModuleString *valueStr = NULL;
  RedisModule_ConfigGet(ctx, confName, &valueStr);
  return valueStr; // Unset on error, caller should check for NULL
}

bool getRedisConfigBool(RedisModuleCtx *ctx, const char *confName, bool defaultValue) {
  int value = 0;
  if (RedisModule_ConfigGetBool(ctx, confName, &value) != REDISMODULE_OK) {
    return defaultValue;
  }
  return value != 0;
}

long long getRedisConfigNumeric(RedisModuleCtx *ctx, const char *confName, long long defaultValue) {
  long long value = 0;
  if (RedisModule_ConfigGetNumeric(ctx, confName, &value) != REDISMODULE_OK) {
    return defaultValue;
  }
  return value;
}

sds RSConfig_GetInfoString(const RSConfig *config) {
  sds ss = sdsempty();

  ss = sdscatprintf(ss, "gc: %s, ", config->gcConfigParams.enableGC ? "ON" : "OFF");
  ss = sdscatprintf(ss, "prefix min length: %u, ", config->iteratorsConfigParams.minTermPrefix);
  ss = sdscatprintf(ss, "min word length to stem: %u, ", config->iteratorsConfigParams.minStemLength);
  ss = sdscatprintf(ss, "prefix max expansions: %u, ", config->iteratorsConfigParams.maxPrefixExpansions);
  ss = sdscatprintf(ss, "query timeout (ms): %lld, ", config->timeoutConfigParams.queryTimeoutMS);
  ss = sdscatprintf(ss, "timeout policy: %s, ", TimeoutPolicy_ToString(config->timeoutConfigParams.timeoutPolicy));
  ss = sdscatprintf(ss, "oom policy: %s, ", OomPolicy_ToString(config->requestConfigParams.oomPolicy));
  ss = sdscatprintf(ss, "cursor read size: %u, ", config->cursorConfigParams.chunkSize);
  ss = sdscatprintf(ss, "cursor max idle (ms): %u, ", config->cursorConfigParams.maxIdle);
  ss = sdscatprintf(ss, "max doctable size: %lu, ", config->maxDocTableSize);
  ss = sdscatprintf(ss, "max number of search results: ");
  ss = (config->maxSearchResults == MAX_SEARCH_REQUEST_RESULTS)
           ?  // value for MaxSearchResults
           sdscatprintf(ss, "unlimited, ")
           : sdscatprintf(ss, " %lu, ", config->maxSearchResults);

  if (config->extLoad && strlen(config->extLoad) > 0) {
    ss = sdscatprintf(ss, "ext load: %s, ", config->extLoad);
  }

  if (config->frisoIni && strlen(config->frisoIni) > 0) {
    ss = sdscatprintf(ss, "friso ini: %s, ", config->frisoIni);
  }

  if (config->defaultScorer && strlen(config->defaultScorer) > 0) {
    ss = sdscatprintf(ss, "default scorer: %s, ", config->defaultScorer);
  }
  return ss;
}

static void dumpConfigOption(const RSConfig *config, const RSConfigVar *var, RedisModule_Reply *reply,
                             bool isHelp) {
  sds currValue = var->getValue(config);

  if (!reply->resp3) {
    RedisModule_Reply_Array(reply);
  }

  RedisModule_Reply_SimpleString(reply, var->name);

  if (isHelp) {
    if (reply->resp3) {
      RedisModule_Reply_Map(reply);
    }

    RedisModule_ReplyKV_SimpleString(reply, "Description", var->helpText);
    RedisModule_Reply_SimpleString(reply, "Value");
    if (currValue) {
      RedisModule_Reply_StringBuffer(reply, currValue, sdslen(currValue));
    } else {
      RedisModule_Reply_Null(reply);
    }

    if (reply->resp3) {
      RedisModule_Reply_MapEnd(reply);
    }
  } else {
    if (currValue) {
      RedisModule_Reply_StringBuffer(reply, currValue, sdslen(currValue));
    } else {
      RedisModule_Reply_Null(reply);
    }
  }

  sdsfree(currValue);
  if (!reply->resp3) {
    RedisModule_Reply_ArrayEnd(reply);
  }
}

void RSConfig_DumpProto(const RSConfig *config, const RSConfigOptions *options, const char *name,
                        RedisModule_Reply *reply, bool isHelp) {
  RedisModule_Reply_MapOrArray(reply); // RESP2: one [name, value...] array per option
    if (!strcmp("*", name)) {
      for (const RSConfigOptions *curOpts = options; curOpts; curOpts = curOpts->next) {
        for (const RSConfigVar *cur = &curOpts->vars[0]; cur->name; cur++) {
          dumpConfigOption(config, cur, reply, isHelp);
        }
      }
    } else {
      const RSConfigVar *v = findConfigVar(options, name);
      if (v) {
        dumpConfigOption(config, v, reply, isHelp);
      }
    }
  RedisModule_Reply_MapOrArrayEnd(reply);
}

int RSConfig_SetOption(RSConfig *config, RSConfigOptions *options, const char *name,
                       RedisModuleString **argv, int argc, size_t *offset, QueryError *status) {
  RSConfigVar *var = findConfigVar(options, name);
  if (!var) {
    QueryError_SetError(status, QUERY_ERROR_CODE_NO_OPTION, NULL);
    return REDISMODULE_ERR;
  }
  if (var->flags & RSCONFIGVAR_F_IMMUTABLE) {
    QueryError_SetError(status, QUERY_ERROR_CODE_BAD_OPTION, "Not modifiable at runtime");
    return REDISMODULE_ERR;
  }
  ArgsCursor ac;
  ArgsCursor_InitRString(&ac, argv + *offset, argc - *offset);
  int rc = var->setValue(config, &ac, var->triggerId, status);
  *offset += ac.offset;
  return rc;
}

const char *TimeoutPolicy_ToString(RSTimeoutPolicy policy) {
  // Assert policy is valid
  RS_ASSERT(policy < TimeoutPolicy_Invalid);
  return on_timeout_vals[policy];
}

RSTimeoutPolicy TimeoutPolicy_Parse(const char *s, size_t n) {
  if (STR_EQCASE(s, n, on_timeout_vals[TimeoutPolicy_Return])) {
    return TimeoutPolicy_Return;
  } else if (STR_EQCASE(s, n, on_timeout_vals[TimeoutPolicy_Fail])) {
    return TimeoutPolicy_Fail;
  } else if (STR_EQCASE(s, n, on_timeout_vals[TimeoutPolicy_ReturnStrict])) {
    return TimeoutPolicy_ReturnStrict;
  } else {
    return TimeoutPolicy_Invalid;
  }
}

const char *OomPolicy_ToString(RSOomPolicy policy) {
  // Assert policy is valid
  RS_ASSERT(policy < OomPolicy_Invalid);
  return on_oom_vals[policy];
}

RSOomPolicy OomPolicy_Parse(const char *s, size_t n) {
  if (STR_EQCASE(s, n, on_oom_vals[OomPolicy_Return])) {
    return OomPolicy_Return;
  } else if (STR_EQCASE(s, n, on_oom_vals[OomPolicy_Fail])) {
    return OomPolicy_Fail;
  } else if (STR_EQCASE(s, n, on_oom_vals[OomPolicy_Ignore])) {
    return OomPolicy_Ignore;
  } else {
    return OomPolicy_Invalid;
  }
}

void iteratorsConfig_init(IteratorsConfig *config) {
  *config = RSGlobalConfig.iteratorsConfigParams;
}


size_t GetDefaultWorkerThreads(void) {
  if (RS_IsEnterpriseServer()) return 0;  // Keep default 0 for Redis Enterprise
  long nprocs = sysconf(_SC_NPROCESSORS_ONLN);
  if (nprocs <= 0) {
    RedisModule_Log(RSDummyContext, "warning",
      "sysconf(_SC_NPROCESSORS_ONLN) failed or returned %ld, falling back to MAX_WORKER_THREADS (%d)",
      nprocs, MAX_WORKER_THREADS);
    return MAX_WORKER_THREADS;
  }
  return MIN(MAX_WORKER_THREADS, (size_t)nprocs);
}

int RegisterModuleConfig_Local(RedisModuleCtx *ctx) {
  // Numeric parameters
  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-_numeric-ranges-parents", 0,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      NR_MAX_DEPTH_BALANCE, get_size_t_numeric_config,
      set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.numericTreeMaxDepthRange)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-bg-index-sleep-gap", DEFAULT_BG_INDEX_SLEEP_GAP,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED, 1,
      UINT32_MAX, get_uint_numeric_config, set_uint_numeric_config, NULL,
      (void *)&(RSGlobalConfig.numBGIndexingIterationsBeforeSleep)
  )
)

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-default-dialect", DEFAULT_DIALECT_VERSION,
      REDISMODULE_CONFIG_UNPREFIXED,
      MIN_DIALECT_VERSION, MAX_DIALECT_VERSION,
      get_uint_numeric_config, set_uint_numeric_config, NULL,
      (void *)&(RSGlobalConfig.requestConfigParams.dialectVersion)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig (
      ctx, "search-fork-gc-clean-threshold",
      SearchDisk_IsEnabledForValidation() ? DEFAULT_DISK_GC_CLEAN_THRESHOLD : DEFAULT_FORK_GC_CLEAN_THRESHOLD,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      LLONG_MAX, get_size_t_numeric_config, set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.gcConfigParams.gcSettings.forkGcCleanThreshold)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig (
      ctx, "search-thread-gc-clean-threshold",
      SearchDisk_IsEnabledForValidation() ? DEFAULT_DISK_GC_CLEAN_THRESHOLD : DEFAULT_THREAD_GC_CLEAN_THRESHOLD,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      LLONG_MAX, get_size_t_numeric_config, set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.gcConfigParams.gcSettings.threadGcCleanThreshold)
    )
  )

  RM_TRY(RedisModule_RegisterNumericConfig(
      ctx, "search-thread-gc-run-interval",
      SearchDisk_IsEnabledForValidation() ? DEFAULT_DISK_THREAD_GC_RUN_INTERVAL
                                          : DEFAULT_THREAD_GC_RUN_INTERVAL,
      REDISMODULE_CONFIG_UNPREFIXED, 1, MAX_THREAD_GC_RUN_INTERVAL, get_size_t_numeric_config,
      set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.gcConfigParams.gcSettings.threadGcRunIntervalSec)))

  RM_TRY(
    RedisModule_RegisterNumericConfig (
      ctx, "search-gc-clean-ratio-ppm", DEFAULT_GC_CLEAN_RATIO_PPM,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      MAX_GC_CLEAN_RATIO_PPM, get_size_t_numeric_config, set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.gcConfigParams.gcSettings.gcCleanRatioPpm)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig (
      ctx, "search-fork-gc-clean-ratio-ppm", DEFAULT_FORK_GC_CLEAN_RATIO_PPM,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      MAX_GC_CLEAN_RATIO_PPM, get_size_t_numeric_config, set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.gcConfigParams.gcSettings.forkGcCleanRatioPpm)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig (
      ctx, "search-fork-gc-retry-interval", DEFAULT_FORK_GC_RETRY_INTERVAL,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      LLONG_MAX, get_size_t_numeric_config, set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.gcConfigParams.gcSettings.forkGcRetryInterval)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-fork-gc-run-interval",
      SearchDisk_IsEnabledForValidation() ? DEFAULT_DISK_GC_RUN_INTERVAL : DEFAULT_FORK_GC_RUN_INTERVAL,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      LLONG_MAX, get_size_t_numeric_config, set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.gcConfigParams.gcSettings.forkGcRunIntervalSec)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-fork-gc-sleep-before-exit", 0,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      LLONG_MAX, get_size_t_numeric_config, set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.gcConfigParams.gcSettings.forkGcSleepBeforeExit)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-gc-scan-size", DEFAULT_GC_SCANSIZE,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED, 1,
      LLONG_MAX, get_size_t_numeric_config, set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.gcConfigParams.gcScanSize)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-index-cursor-limit", DEFAULT_INDEX_CURSOR_LIMIT,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      LLONG_MAX, get_long_numeric_config, set_long_numeric_config, NULL,
      (void *)&(RSGlobalConfig.indexCursorLimit)
    )
  )

  // Flex (disk) mode registers lower aggregate-cap defaults (see config.h).
  // Keyed on real disk enablement (resolved before config registration), not
  // _SIMULATE_IN_FLEX, which is itself a config applied only after registration.
  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-max-aggregate-results",
      SearchDisk_IsEnabled() ? DEFAULT_MAX_AGGREGATE_REQUEST_RESULTS_FLEX
                             : DEFAULT_MAX_AGGREGATE_REQUEST_RESULTS,
      REDISMODULE_CONFIG_UNPREFIXED, LLONG_MIN,
      // Registered max is LLONG_MAX, not MAX_AGGREGATE_REQUEST_RESULTS: an over-cap value must
      // reach set_max_aggregate_results_config(), which clamps it via translateOrClampMaxResults,
      // rather than being rejected by core before the setter runs.
      LLONG_MAX, get_size_t_numeric_config, set_max_aggregate_results_config,
      NULL, (void *)&(RSGlobalConfig.maxAggregateResults)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-max-aggregate-groups",
      SearchDisk_IsEnabled() ? DEFAULT_MAX_AGGREGATE_GROUPS_FLEX : DEFAULT_MAX_AGGREGATE_GROUPS,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      MAX_AGGREGATE_GROUPS, get_size_t_numeric_config, set_size_t_numeric_config,
      NULL, (void *)&(RSGlobalConfig.maxAggregateGroups)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-max-prefix-expansions", DEFAULT_MAX_PREFIX_EXPANSIONS,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      LLONG_MAX, get_uint_numeric_config, set_uint_clamped_numeric_config, NULL,
      (void *)&(RSGlobalConfig.iteratorsConfigParams.maxPrefixExpansions)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-max-doctablesize", DEFAULT_DOC_TABLE_SIZE,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED, 1,
      MAX_DOC_TABLE_SIZE, get_size_t_numeric_config, set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.maxDocTableSize)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-cursor-max-idle", DEFAULT_MAX_CURSOR_IDLE,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      LLONG_MAX, get_uint32_numeric_config, set_uint32_clamped_numeric_config, NULL,
      (void *)&(RSGlobalConfig.cursorConfigParams.maxIdle)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-max-search-results", DEFAULT_MAX_SEARCH_REQUEST_RESULTS,
      REDISMODULE_CONFIG_UNPREFIXED, LLONG_MIN,
      // See the matching comment on search-max-aggregate-results: registered max is LLONG_MAX so
      // an over-cap value reaches set_max_search_results_config() to be clamped, not rejected.
      LLONG_MAX, get_size_t_numeric_config, set_max_search_results_config, NULL,
      (void *)&(RSGlobalConfig.maxSearchResults)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-min-operation-workers", MIN_OPERATION_WORKERS,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      MAX_WORKER_THREADS, get_min_workers,
      set_min_workers, NULL,
      (void *)&(RSGlobalConfig.minOperationWorkers)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-gc-threads", 1,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      MAX_GC_THREADS, get_uint8_numeric_config, set_gc_threads, NULL,
      (void *)&(RSGlobalConfig.gcConfigParams.gcThreads)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-min-maintenance-workers", MIN_MAINTENANCE_WORKERS,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      MAX_WORKER_THREADS, get_min_workers,
      set_min_workers, NULL,
      (void *)&(RSGlobalConfig.minMaintenanceWorkers)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-min-phonetic-term-len", DEFAULT_MIN_PHONETIC_TERM_LEN,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      LLONG_MAX, get_size_t_numeric_config, set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.minPhoneticTermLen)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-min-prefix", DEFAULT_MIN_TERM_PREFIX,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      LLONG_MAX, get_uint_numeric_config, set_uint_clamped_numeric_config, NULL,
      (void *)&(RSGlobalConfig.iteratorsConfigParams.minTermPrefix)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-min-stem-len", DEFAULT_MIN_STEM_LENGTH,
      REDISMODULE_CONFIG_UNPREFIXED, 2,
      UINT32_MAX, get_uint_numeric_config, set_uint_numeric_config, NULL,
      (void *)&(RSGlobalConfig.iteratorsConfigParams.minStemLength)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-multi-text-slop", DEFAULT_MULTI_TEXT_SLOP,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED, 0,
      UINT32_MAX, get_uint_numeric_config, set_uint_numeric_config, NULL,
      (void *)&(RSGlobalConfig.multiTextOffsetDelta)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-tiered-hnsw-buffer-limit", DEFAULT_BLOCK_SIZE,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED, 0,
      LLONG_MAX, get_size_t_numeric_config, set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.tieredVecSimIndexBufferLimit)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-timeout",
      SearchDisk_IsEnabled() ? DEFAULT_QUERY_TIMEOUT_MS_FLEX : DEFAULT_QUERY_TIMEOUT_MS,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      LLONG_MAX, get_long_numeric_config, set_long_numeric_config, NULL,
      (void *)&(RSGlobalConfig.timeoutConfigParams.queryTimeoutMS)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-_max-foreground-timeout-limit", DEFAULT_MAX_FOREGROUND_TIMEOUT_LIMIT_MS,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      LLONG_MAX, get_long_numeric_config, set_long_numeric_config, NULL,
      (void *)&(RSGlobalConfig.maxForegroundTimeoutLimitMS)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-union-iterator-heap", DEFAULT_UNION_ITERATOR_HEAP,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      LLONG_MAX, get_uint_numeric_config, set_uint_clamped_numeric_config, NULL,
      (void *)&(RSGlobalConfig.iteratorsConfigParams.minUnionIterHeap)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-vss-max-resize", DEFAULT_VSS_MAX_RESIZE,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      UINT32_MAX, get_uint_numeric_config, set_uint_numeric_config, NULL,
      (void *)&(RSGlobalConfig.vssMaxResize)
    )
  )

  size_t defaultWorkers = GetDefaultWorkerThreads();
  RedisModule_Log(ctx, "notice",
    "search-workers default: %zu (min of MAX_WORKER_THREADS=%d and CPU cores)",
    defaultWorkers, MAX_WORKER_THREADS);
  RSGlobalConfig.numWorkerThreads = defaultWorkers;
  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-workers", (long long)defaultWorkers,
      REDISMODULE_CONFIG_UNPREFIXED, 0,
      MAX_WORKER_THREADS, get_workers, set_workers, NULL,
      (void *)&RSGlobalConfig
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-workers-priority-bias-threshold",
      DEFAULT_HIGH_PRIORITY_BIAS_THRESHOLD,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED, 0,
      LLONG_MAX, get_size_t_numeric_config, set_size_t_numeric_config, NULL,
      (void *)&(RSGlobalConfig.highPriorityBiasNum)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-_bg-index-mem-pct-thr",
      DEFAULT_INDEXING_MEMORY_LIMIT,
      REDISMODULE_CONFIG_DEFAULT | REDISMODULE_CONFIG_UNPREFIXED, 0,
      100, get_uint8_numeric_config, set_uint8_numeric_config, NULL,
      (void *)&(RSGlobalConfig.indexingMemoryLimit)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-bm25std-tanh-factor",
      DEFAULT_BM25STD_TANH_FACTOR,
      REDISMODULE_CONFIG_UNPREFIXED, BM25STD_TANH_FACTOR_MIN, BM25STD_TANH_FACTOR_MAX,
      get_uint_numeric_config, set_uint_numeric_config, NULL,
      (void *)&(RSGlobalConfig.requestConfigParams.BM25STD_TanhFactor)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-_bg-index-oom-pause-time",
      RS_IsEnterpriseServer() ? DEFAULT_BG_OOM_PAUSE_TIME_BEFOR_RETRY : 0,
      REDISMODULE_CONFIG_DEFAULT | REDISMODULE_CONFIG_UNPREFIXED, 0,
      UINT32_MAX, get_uint_numeric_config, set_uint_numeric_config, NULL,
      (void *)&(RSGlobalConfig.bgIndexingOomPauseTimeBeforeRetry)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-_query-oom-headroom-pct", DEFAULT_QUERY_OOM_HEADROOM_PCT,
      REDISMODULE_CONFIG_DEFAULT | REDISMODULE_CONFIG_HIDDEN | REDISMODULE_CONFIG_UNPREFIXED,
      0, MAX_QUERY_OOM_HEADROOM_PCT, get_uint_numeric_config, set_query_oom_pct, NULL,
      (void *)&(RSGlobalConfig.queryOomHeadroomPct)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-_query-oom-process-mem-pct", DEFAULT_QUERY_OOM_PROCESS_MEM_PCT,
      REDISMODULE_CONFIG_DEFAULT | REDISMODULE_CONFIG_HIDDEN | REDISMODULE_CONFIG_UNPREFIXED,
      1, 100, get_uint_numeric_config, set_query_oom_pct, NULL,
      (void *)&(RSGlobalConfig.queryOomProcessMemPct)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-indexer-yield-every-ops", DEFAULT_INDEXER_YIELD_EVERY_OPS,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      UINT32_MAX, get_uint_numeric_config, set_uint_numeric_config, NULL,
      (void *)&(RSGlobalConfig.indexerYieldEveryOpsWhileLoading)
    )
  )

  // Max is 999999 because usleep() requires values < 1,000,000 per POSIX specification.
  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-bg-index-sleep-duration-us", DEFAULT_BG_INDEX_SLEEP_DURATION_US,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      BG_INDEX_SLEEP_DURATION_US_MAX, get_uint_numeric_config, set_uint_numeric_config, NULL,
      (void *)&(RSGlobalConfig.bgIndexingSleepDurationMicroseconds)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-_min-trim-delay-ms", DEFAULT_MIN_TRIM_DELAY,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      UINT32_MAX, get_uint_numeric_config, set_min_trim_delay_numeric_config, NULL,
      (void *)&(RSGlobalConfig.minTrimDelayMS)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-_max-trim-delay-ms", DEFAULT_MAX_TRIM_DELAY,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      UINT32_MAX, get_uint_numeric_config, set_max_trim_delay_numeric_config, NULL,
      (void *)&(RSGlobalConfig.maxTrimDelayMS)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-_trimming-state-check-delay-ms", DEFAULT_TRIMMING_STATE_CHECK_DELAY,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      UINT32_MAX, get_uint_numeric_config, set_uint_numeric_config, NULL,
      (void *)&(RSGlobalConfig.trimmingStateCheckDelayMS)
    )
  )

  // String parameters
  RM_TRY(
    RedisModule_RegisterStringConfig(
      ctx, "search-ext-load", "",
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      get_ext_load, set_immutable_string_config, NULL,
      (void *)&(RSGlobalConfig.extLoad)
    )
  )

  RM_TRY(
    RedisModule_RegisterStringConfig(
      ctx, "search-friso-ini", "",
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      get_friso_ini, set_immutable_string_config, NULL,
      (void *)&(RSGlobalConfig.frisoIni)
    )
  )

  RM_TRY(
    RedisModule_RegisterStringConfig(
      ctx, "search-default-scorer", DEFAULT_SCORER_NAME,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_default_scorer_config, set_default_scorer_config, NULL,
      (void *)&(RSGlobalConfig.defaultScorer)
    )
  )

  // Enum parameters
  RM_TRY(
    RedisModule_RegisterEnumConfig(
      ctx, "search-on-timeout",
      SearchDisk_IsEnabled() ? DEFAULT_TIMEOUT_POLICY_FLEX : DEFAULT_TIMEOUT_POLICY,
      REDISMODULE_CONFIG_UNPREFIXED,
      on_timeout_vals, on_timeout_enums, 3,
      get_on_timeout, set_on_timeout, NULL,
      (void*)&RSGlobalConfig.timeoutConfigParams.timeoutPolicy
    )
  )

  RM_TRY(
    RedisModule_RegisterEnumConfig(
      ctx, "search-gc-policy", GCPolicy_Thread,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      gc_policy_vals, gc_policy_enums, 2,
      get_gc_policy, set_gc_policy, NULL,
      (void*)&RSGlobalConfig.gcConfigParams.gcPolicy
    )
  )

  RM_TRY(
    RedisModule_RegisterEnumConfig(
      ctx, "search-on-oom", SearchDisk_IsEnabled() ? DEFAULT_OOM_POLICY_FLEX : DEFAULT_OOM_POLICY,
      REDISMODULE_CONFIG_UNPREFIXED,
      on_oom_vals, on_oom_enums, 3,
      get_on_oom, set_on_oom, NULL,
      (void*)&RSGlobalConfig.requestConfigParams.oomPolicy
    )
  )

  // Boolean parameters
  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-_free-resource-on-thread", 1,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.freeResourcesThread)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-_numeric-compress", 0,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.numericCompress)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-_print-profile-clock", 1,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.requestConfigParams.printProfileClock)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-_prioritize-intersect-union-children", 0,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.prioritizeIntersectUnionChildren)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-no-mem-pools", 0,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.noMemPool)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-no-gc", 0,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      get_inverted_bool_config, set_inverted_bool_config, NULL,
      (void *)&(RSGlobalConfig.gcConfigParams.enableGC)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-partial-indexed-docs", 0,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_deprecated_partial_indexed_docs, NULL,
      (void *)&(RSGlobalConfig.filterCommands)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-raw-docid-encoding", 0,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.invertedIndexRawDocidEncoding)
    )
  )

  RM_TRY(RedisModule_RegisterBoolConfig(
      ctx, "search-internal-resp-schema", 0, REDISMODULE_CONFIG_UNPREFIXED, get_bool_config,
      set_bool_config, NULL,
      (void *)&(RSGlobalConfig.requestConfigParams.internalRespSchemaEnabled)))

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-enable-unstable-features", DEFAULT_UNSTABLE_FEATURES_ENABLE,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.enableUnstableFeatures)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-optimize-partial-update", DEFAULT_OPTIMIZE_PARTIAL_UPDATE,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.optimizePartialUpdate)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-_simulate-in-flex", 0,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.simulateInFlex)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-_info-on-zero-indexes", 0,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.infoEmitOnZeroIndexes)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-monitor-expiration", 1,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_monitor_expiration, NULL,
      (void *)&(RSGlobalConfig.monitorExpiration)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-disk-buffer-cache-percentage", DEFAULT_DISK_MAX_MEMORY_PERCENTAGE,
      REDISMODULE_CONFIG_UNPREFIXED,
      DISK_MAX_MEMORY_PERCENTAGE_MIN, DISK_MAX_MEMORY_PERCENTAGE_MAX, get_uint8_numeric_config,
      set_uint8_numeric_config, apply_disk_buffer_cache_percentage,
      (void *)&(RSGlobalConfig.diskMaxMemoryPercentage)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-disk-sst-reader-pool-size", DEFAULT_DISK_SST_READER_POOL_SIZE,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      DISK_SST_READER_POOL_SIZE_MIN, DISK_SST_READER_POOL_SIZE_MAX, get_int_numeric_config,
      set_int_numeric_config, NULL,
      (void *)&(RSGlobalConfig.diskSstReaderPoolSize)
    )
  )

  for (size_t i = 0; i < sizeof(ignoredDiskConfigs) / sizeof(*ignoredDiskConfigs); i++) {
    RM_TRY(
      RedisModule_RegisterNumericConfig(
        ctx, ignoredDiskConfigs[i].name, ignoredDiskConfigs[i].value,
        REDISMODULE_CONFIG_HIDDEN | REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
        ignoredDiskConfigs[i].min, ignoredDiskConfigs[i].max, get_ignored_disk_config,
        set_ignored_disk_config, NULL, (void *)&ignoredDiskConfigs[i].value
      )
    )
  }

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-_disk-async-read-pool-size", DEFAULT_DISK_ASYNC_READ_POOL_SIZE,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      DISK_ASYNC_READ_POOL_SIZE_MAX, get_uint_numeric_config, set_uint_numeric_config, NULL,
      (void *)&(RSGlobalConfig.diskAsyncReadPoolSize)
    )
  )

  RM_TRY(
    RedisModule_RegisterNumericConfig(
      ctx, "search-_disk-async-read-queue-factor", DEFAULT_DISK_ASYNC_READ_QUEUE_FACTOR,
      REDISMODULE_CONFIG_UNPREFIXED, 1,
      DISK_ASYNC_READ_QUEUE_FACTOR_MAX, get_uint_numeric_config, set_uint_numeric_config, NULL,
      (void *)&(RSGlobalConfig.diskAsyncReadQueueFactor)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-disk-drop-read-cache", 0,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.diskDropReadCache)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-disk-use-direct-reads", 0,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.diskUseDirectReads)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-disk-sq8-enabled", 0,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.diskSq8Enabled)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-disk-sq4-enabled", 0,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.diskSq4Enabled)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-disk-turboquant-enabled", 0,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.diskTurboQuantEnabled)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-disk-float64-enabled", 0,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.diskFloat64Enabled)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-_disk-statistics", 0,
      REDISMODULE_CONFIG_HIDDEN | REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.diskStatistics)
    )
  )

  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-_fallback-to-main-thread-when-block-client-unavailable", 1,
      REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.fallbackToMainThreadWhenBlockClientUnavailable)
    )
  )

  // Deliberately has no FT.CONFIG alias and no legacy module-ARGS entry: it is reachable
  // through `CONFIG` only, so there is a single spelling to document and support.
  RM_TRY(
    RedisModule_RegisterBoolConfig(
      ctx, "search-_enable-next-major-breaking-changes", 0,
      REDISMODULE_CONFIG_IMMUTABLE | REDISMODULE_CONFIG_UNPREFIXED,
      get_bool_config, set_bool_config, NULL,
      (void *)&(RSGlobalConfig.enableNextMajorBreakingChanges)
    )
  )

  return REDISMODULE_OK;
}

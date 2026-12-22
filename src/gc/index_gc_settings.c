/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "index_gc_settings.h"

#include <limits.h>
#include <stdint.h>
#include <string.h>
#include <strings.h>

#include "config.h"
#include "gc.h"  // MAX_THREAD_GC_RUN_INTERVAL
#include "module.h"
#include "query_error_ffi.h"
#include "rdb.h"
#include "reply.h"
#include "rmutil/rm_assert.h"
#include "util/strconv.h"

// The allowlist. A new setting is one more row and key; its rdbId is the next unused number.
static const IndexGCSettingDef settingDefs_g[] = {
    [INDEX_GC_FORK_RUN_INTERVAL] =
        {
            .name = "search-fork-gc-run-interval",
            .policy = GCPolicy_Fork,
            .role = INDEX_GC_ROLE_RUN_INTERVAL,
            .min = 1,
            .max = LLONG_MAX,
            .rdbId = 1,
            .global = &RSGlobalConfig.gcConfigParams.gcSettings.forkGcRunIntervalSec,
        },
    [INDEX_GC_FORK_CLEAN_THRESHOLD] =
        {
            .name = "search-fork-gc-clean-threshold",
            .policy = GCPolicy_Fork,
            .role = INDEX_GC_ROLE_CLEAN_THRESHOLD,
            .min = 0,
            .max = LLONG_MAX,
            .rdbId = 2,
            .global = &RSGlobalConfig.gcConfigParams.gcSettings.forkGcCleanThreshold,
        },
    [INDEX_GC_THREAD_RUN_INTERVAL] =
        {
            .name = "search-thread-gc-run-interval",
            .policy = GCPolicy_Thread,
            .role = INDEX_GC_ROLE_RUN_INTERVAL,
            .min = 1,
            .max = MAX_THREAD_GC_RUN_INTERVAL,
            .rdbId = 3,
            .global = &RSGlobalConfig.gcConfigParams.gcSettings.threadGcRunIntervalSec,
        },
    [INDEX_GC_THREAD_CLEAN_THRESHOLD] =
        {
            .name = "search-thread-gc-clean-threshold",
            .policy = GCPolicy_Thread,
            .role = INDEX_GC_ROLE_CLEAN_THRESHOLD,
            .min = 0,
            .max = LLONG_MAX,
            .rdbId = 4,
            .global = &RSGlobalConfig.gcConfigParams.gcSettings.threadGcCleanThreshold,
        },
    [INDEX_GC_THREAD_CLEAN_RATIO] =
        {
            .name = "search-gc-clean-ratio-ppm",
            .policy = GCPolicy_Thread,
            .role = INDEX_GC_ROLE_CLEAN_RATIO,
            .min = 0,
            .max = MAX_GC_CLEAN_RATIO_PPM,
            .rdbId = 5,
            .global = &RSGlobalConfig.gcConfigParams.gcSettings.gcCleanRatioPpm,
        },
    [INDEX_GC_FORK_CLEAN_RATIO] =
        {
            .name = "search-fork-gc-clean-ratio-ppm",
            .policy = GCPolicy_Fork,
            .role = INDEX_GC_ROLE_CLEAN_RATIO,
            .min = 0,
            .max = MAX_GC_CLEAN_RATIO_PPM,
            .rdbId = 6,
            .global = &RSGlobalConfig.gcConfigParams.gcSettings.forkGcCleanRatioPpm,
        },
};
_Static_assert(sizeof(settingDefs_g) / sizeof(settingDefs_g[0]) == INDEX_GC_SETTINGS_COUNT,
               "every IndexGCSettingKey needs a row");

void IndexGCSettings_Init(IndexGCSettings *settings) {
  *settings = (IndexGCSettings){0};
}

const IndexGCSettingDef *IndexGCSettings_Def(IndexGCSettingKey key) {
  RS_LOG_ASSERT(key < INDEX_GC_SETTINGS_COUNT, "unknown GC setting key");
  return &settingDefs_g[key];
}

bool IndexGCSettings_FindByName(const char *name, size_t len, IndexGCSettingKey *key) {
  for (size_t i = 0; i < INDEX_GC_SETTINGS_COUNT; ++i) {
    const char *candidate = settingDefs_g[i].name;
    if (strlen(candidate) == len && !strncasecmp(candidate, name, len)) {
      *key = (IndexGCSettingKey)i;
      return true;
    }
  }
  return false;
}

bool IndexGCSettings_IsValid(IndexGCSettingKey key, size_t value) {
  const IndexGCSettingDef *def = IndexGCSettings_Def(key);
  return value >= def->min && value <= def->max;
}

size_t IndexGCSettings_Effective(const IndexGCSettings *settings, IndexGCSettingKey key) {
  const IndexGCOverride *override = &settings->overrides[key];
  return override->isSet ? override->value : *IndexGCSettings_Def(key)->global;
}

// Disk GC reads its globals itself, so any policy but THREAD maps to the fork settings.
IndexGCSettingKey IndexGCSettings_ActiveKey(IndexGCSettingRole role) {
  const GCPolicy policy =
      RSGlobalConfig.gcConfigParams.gcPolicy == GCPolicy_Thread ? GCPolicy_Thread : GCPolicy_Fork;
  for (size_t i = 0; i < INDEX_GC_SETTINGS_COUNT; ++i) {
    if (settingDefs_g[i].policy == policy && settingDefs_g[i].role == role) {
      return (IndexGCSettingKey)i;
    }
  }
  // A missing row is a bug in the table, and IndexGCSettingsTest checks every pair has one.
  RS_ABORT_ALWAYS("no GC setting for this policy and role");
  return INDEX_GC_SETTINGS_COUNT;
}

size_t IndexGCSettings_GlobalRunIntervalSec(void) {
  return *IndexGCSettings_Def(IndexGCSettings_ActiveKey(INDEX_GC_ROLE_RUN_INTERVAL))->global;
}

size_t IndexGCSettings_GlobalCleanThreshold(void) {
  return *IndexGCSettings_Def(IndexGCSettings_ActiveKey(INDEX_GC_ROLE_CLEAN_THRESHOLD))->global;
}

size_t IndexGCSettings_RunIntervalSec(const IndexGCSettings *settings) {
  return IndexGCSettings_Effective(settings, IndexGCSettings_ActiveKey(INDEX_GC_ROLE_RUN_INTERVAL));
}

size_t IndexGCSettings_CleanThreshold(const IndexGCSettings *settings) {
  return IndexGCSettings_Effective(settings,
                                   IndexGCSettings_ActiveKey(INDEX_GC_ROLE_CLEAN_THRESHOLD));
}

size_t IndexGCSettings_CleanRatioPpm(const IndexGCSettings *settings) {
  return IndexGCSettings_Effective(settings, IndexGCSettings_ActiveKey(INDEX_GC_ROLE_CLEAN_RATIO));
}

// A non-negative decimal integer, digits only: no sign, fraction or exponent, so "-1" and "1.5"
// are rejected rather than wrapped or truncated.
static bool parseUnsigned(const char *str, size_t len, size_t *out) {
  if (len == 0) {
    return false;
  }
  size_t value = 0;
  for (size_t i = 0; i < len; ++i) {
    if (str[i] < '0' || str[i] > '9') {
      return false;
    }
    const size_t digit = (size_t)(str[i] - '0');
    if (value > (SIZE_MAX - digit) / 10) {
      return false;
    }
    value = value * 10 + digit;
  }
  *out = value;
  return true;
}

int IndexGCSettings_ParseSet(ArgsCursor *ac, IndexGCSettings *settings, bool *setsRunInterval,
                             QueryError *status) {
  if (AC_IsAtEnd(ac)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                        "CONFIG SET requires at least one config name and value");
    return REDISMODULE_ERR;
  }
  IndexGCSettings updated = *settings;
  bool given[INDEX_GC_SETTINGS_COUNT] = {0};
  while (!AC_IsAtEnd(ac)) {
    const char *name;
    size_t nameLen;
    AC_GetString(ac, &name, &nameLen, 0);
    IndexGCSettingKey key;
    if (!IndexGCSettings_FindByName(name, nameLen, &key)) {
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS,
                                    "Config can't be set per index", ": `%.*s`", (int)nameLen,
                                    name);
      return REDISMODULE_ERR;
    }
    const IndexGCSettingDef *def = IndexGCSettings_Def(key);
    if (given[key]) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS,
                                       "Config %s given more than once", def->name);
      return REDISMODULE_ERR;
    }
    given[key] = true;

    const char *value;
    size_t valueLen;
    if (AC_GetString(ac, &value, &valueLen, 0) != AC_OK) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS,
                                       "Missing value for config %s", def->name);
      return REDISMODULE_ERR;
    }
    if (STR_EQCASE(value, valueLen, INDEX_GC_SETTING_DEFAULT_STR)) {
      updated.overrides[key] = (IndexGCOverride){false, 0};
      continue;
    }
    size_t parsed = 0;
    if (!parseUnsigned(value, valueLen, &parsed) || !IndexGCSettings_IsValid(key, parsed)) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS,
                                       "Invalid value for config %s: expected an integer from "
                                       "%zu to %zu, or " INDEX_GC_SETTING_DEFAULT_STR,
                                       def->name, def->min, def->max);
      return REDISMODULE_ERR;
    }
    updated.overrides[key] = (IndexGCOverride){true, parsed};
  }
  *settings = updated;
  *setsRunInterval = false;
  for (size_t i = 0; i < INDEX_GC_SETTINGS_COUNT; ++i) {
    if (given[i] && settingDefs_g[i].role == INDEX_GC_ROLE_RUN_INTERVAL) {
      *setsRunInterval = true;
    }
  }
  return REDISMODULE_OK;
}

// The key whose row has `rdbId`, or false for an id this binary does not know.
static bool keyForRdbId(uint64_t rdbId, IndexGCSettingKey *key) {
  for (size_t i = 0; i < INDEX_GC_SETTINGS_COUNT; ++i) {
    if (settingDefs_g[i].rdbId == rdbId) {
      *key = (IndexGCSettingKey)i;
      return true;
    }
  }
  return false;
}

// Each value is saved as a string buffer, so a loader can skip a setting it does not know
// whatever the value holds. The numeric settings so far hold a little-endian unsigned 64-bit
// number, written byte by byte so the encoding does not depend on the host.
#define NUMERIC_VALUE_LEN 8

static void saveNumericValue(RedisModuleIO *rdb, uint64_t value) {
  char buf[NUMERIC_VALUE_LEN];
  for (size_t i = 0; i < NUMERIC_VALUE_LEN; ++i) {
    buf[i] = (char)(value >> (8 * i));
  }
  RedisModule_SaveStringBuffer(rdb, buf, NUMERIC_VALUE_LEN);
}

static bool decodeNumericValue(const char *buf, size_t len, uint64_t *value) {
  if (len != NUMERIC_VALUE_LEN) {
    return false;
  }
  *value = 0;
  for (size_t i = 0; i < NUMERIC_VALUE_LEN; ++i) {
    *value |= (uint64_t)(unsigned char)buf[i] << (8 * i);
  }
  return true;
}

void IndexGCSettings_RdbSave(RedisModuleIO *rdb, const IndexGCSettings *settings) {
  uint64_t count = 0;
  for (size_t i = 0; i < INDEX_GC_SETTINGS_COUNT; ++i) {
    count += settings->overrides[i].isSet;
  }
  RedisModule_SaveUnsigned(rdb, count);
  for (size_t i = 0; i < INDEX_GC_SETTINGS_COUNT; ++i) {
    if (settings->overrides[i].isSet) {
      RedisModule_SaveUnsigned(rdb, settingDefs_g[i].rdbId);
      saveNumericValue(rdb, settings->overrides[i].value);
    }
  }
}

// Settings skipped as unknown since the last report. Loads run on the main thread.
static uint64_t skippedSinceReport_g = 0;

int IndexGCSettings_RdbLoad(RedisModuleIO *rdb, IndexGCSettings *settings) {
  const uint64_t count = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR);
  for (uint64_t i = 0; i < count; ++i) {
    const uint64_t id = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR);
    size_t len = 0;
    char *buf = LoadStringBuffer_IOError(rdb, &len, return REDISMODULE_ERR);
    IndexGCSettingKey key;
    if (!keyForRdbId(id, &key)) {
      // Written by a newer binary. Every GC setting only tunes when garbage is collected, never
      // what a query returns, so loading without it is safe.
      RedisModule_Free(buf);
      ++skippedSinceReport_g;
      continue;
    }
    IndexGCOverride *override = &settings->overrides[key];
    uint64_t value = 0;
    const bool decoded = decodeNumericValue(buf, len, &value);
    RedisModule_Free(buf);
    if (!decoded || override->isSet || !IndexGCSettings_IsValid(key, value)) {
      RedisModule_LogIOError(rdb, "warning", "RDB Load: invalid GC setting %llu",
                             (unsigned long long)id);
      return REDISMODULE_ERR;
    }
    *override = (IndexGCOverride){.isSet = true, .value = value};
  }
  return REDISMODULE_OK;
}

void IndexGCSettings_ReportSkipped(void) {
  if (skippedSinceReport_g) {
    RedisModule_Log(RSDummyContext, "notice",
                    "RDB Load: ignored %llu GC setting(s) unknown to this version",
                    (unsigned long long)skippedSinceReport_g);
    skippedSinceReport_g = 0;
  }
}

// Disk GC reads the THREAD globals and ignores the index's values and the policy.
static bool diskReads(IndexGCSettingKey key) {
  return key == INDEX_GC_THREAD_RUN_INTERVAL || key == INDEX_GC_THREAD_CLEAN_THRESHOLD ||
         key == INDEX_GC_THREAD_CLEAN_RATIO;
}

void IndexGCSettings_RenderInfo(RedisModule_Reply *reply, const IndexGCSettings *settings,
                                bool disk) {
  RedisModule_Reply_Map(reply);
  for (size_t i = 0; i < INDEX_GC_SETTINGS_COUNT; ++i) {
    const IndexGCSettingKey key = (IndexGCSettingKey)i;
    const IndexGCSettingDef *def = IndexGCSettings_Def(key);
    const IndexGCOverride *override = &settings->overrides[key];
    const bool read = disk ? diskReads(key) : IndexGCSettings_ActiveKey(def->role) == key;
    if (!read && !override->isSet) {
      continue;
    }
    RedisModule_ReplyKV_Map(reply, def->name);
    if (override->isSet) {
      RedisModule_ReplyKV_LongLong(reply, "override", (long long)override->value);
    } else {
      RedisModule_ReplyKV_Null(reply, "override");
    }
    if (!read) {
      RedisModule_ReplyKV_Null(reply, "effective");
    } else if (disk) {
      RedisModule_ReplyKV_LongLong(reply, "effective", (long long)*def->global);
    } else {
      RedisModule_ReplyKV_LongLong(reply, "effective",
                                   (long long)IndexGCSettings_Effective(settings, key));
    }
    RedisModule_Reply_MapEnd(reply);
  }
  RedisModule_Reply_MapEnd(reply);
}

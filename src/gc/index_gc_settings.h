/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#ifndef SRC_GC_INDEX_GC_SETTINGS_H_
#define SRC_GC_INDEX_GC_SETTINGS_H_

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "config.h"
#include "redismodule.h"
#include "rmutil/args.h"

#ifdef __cplusplus
extern "C" {
#endif

struct QueryError;

// The global GC configs an index may hold its own value of, the allowlist. Each key indexes the
// table in index_gc_settings.c and IndexGCSettings.overrides; the order is not persisted.
typedef enum {
  INDEX_GC_FORK_RUN_INTERVAL,       // search-fork-gc-run-interval
  INDEX_GC_FORK_CLEAN_THRESHOLD,    // search-fork-gc-clean-threshold
  INDEX_GC_THREAD_RUN_INTERVAL,     // search-thread-gc-run-interval
  INDEX_GC_THREAD_CLEAN_THRESHOLD,  // search-thread-gc-clean-threshold
  INDEX_GC_THREAD_CLEAN_RATIO,      // search-gc-clean-ratio-ppm
  INDEX_GC_FORK_CLEAN_RATIO,        // search-fork-gc-clean-ratio-ppm
  INDEX_GC_SETTINGS_COUNT,
} IndexGCSettingKey;

// What a setting tunes. Each policy reads at most one setting of each role.
typedef enum {
  INDEX_GC_ROLE_RUN_INTERVAL,
  INDEX_GC_ROLE_CLEAN_THRESHOLD,
  INDEX_GC_ROLE_CLEAN_RATIO,
} IndexGCSettingRole;

// One row of the allowlist.
typedef struct {
  const char *name;  // the CONFIG SET name, which the index's value replaces
  GCPolicy policy;   // the policy whose GC reads it; under the other, a value is kept but unused
  IndexGCSettingRole role;
  size_t min, max;       // the range CONFIG SET accepts for `name`
  uint64_t rdbId;        // fixed: never renumber or reuse one (see IndexGCSettings_RdbSave)
  const size_t *global;  // the value an unset override inherits
} IndexGCSettingDef;

// An index's value of one setting. An unset override inherits the global value as it is when
// read, so a later CONFIG SET reaches the index. 0 is a valid value for some settings, which is
// why unset is a flag of its own. A zeroed override is unset.
typedef struct {
  bool isSet;
  size_t value;
} IndexGCOverride;

// Written only on the main thread under the GIL. The interval is read only there; the threshold
// and the ratio reach the GC thread only through the copy the GC takes when it queues a run, so
// none needs a lock.
typedef struct {
  IndexGCOverride overrides[INDEX_GC_SETTINGS_COUNT];
} IndexGCSettings;

// Leaves every setting unset.
void IndexGCSettings_Init(IndexGCSettings *settings);

const IndexGCSettingDef *IndexGCSettings_Def(IndexGCSettingKey key);

// Finds the allowlisted setting named `name`, matched without regard to case as CONFIG SET does.
// False for any other name, including the legacy FT.CONFIG names.
bool IndexGCSettings_FindByName(const char *name, size_t len, IndexGCSettingKey *key);

// Whether `value` is in the range of `key`'s row, so a value is valid per index exactly when it
// is valid globally.
bool IndexGCSettings_IsValid(IndexGCSettingKey key, size_t value);

// The value word that clears an index's value, so the setting inherits the global again.
#define INDEX_GC_SETTING_DEFAULT_STR "DEFAULT"

// Parses the pairs that follow `CONFIG SET`, `<name> <value|DEFAULT>` to the end of `ac`, and
// applies them to `settings`. All or nothing: on an error `settings` is left as it was. It takes
// at least one pair, each name at most once, in any order, and leaves the names it is not given
// as they are. `*setsRunInterval` tells whether a run-interval name was given, with a value or
// DEFAULT, since only those affect a waiting timer.
int IndexGCSettings_ParseSet(ArgsCursor *ac, IndexGCSettings *settings, bool *setsRunInterval,
                             struct QueryError *status);

// The index's value of `key` if set, otherwise the global's current value.
size_t IndexGCSettings_Effective(const IndexGCSettings *settings, IndexGCSettingKey key);

// The setting the active GC policy reads for `role`: search-thread-gc-* under THREAD,
// search-fork-gc-* otherwise. THREAD's clean ratio is search-gc-clean-ratio-ppm, which predates
// the per-policy names.
IndexGCSettingKey IndexGCSettings_ActiveKey(IndexGCSettingRole role);

// The global values the active policy reads, for an index that is gone.
size_t IndexGCSettings_GlobalRunIntervalSec(void);
size_t IndexGCSettings_GlobalCleanThreshold(void);

// IndexGCSettings_Effective of the active policy's setting.
size_t IndexGCSettings_RunIntervalSec(const IndexGCSettings *settings);
size_t IndexGCSettings_CleanThreshold(const IndexGCSettings *settings);
size_t IndexGCSettings_CleanRatioPpm(const IndexGCSettings *settings);

// The override block: a count, then one (rdbId, value) pair per set override, the value saved as
// a string buffer of any length. Load skips ids it does not know, whatever their value, so a
// later setting needs no encoding version bump; it fails on a known id whose value is malformed,
// out of range or given twice. Skipped ids are counted until the next
// IndexGCSettings_ReportSkipped.
void IndexGCSettings_RdbSave(RedisModuleIO *rdb, const IndexGCSettings *settings);
int IndexGCSettings_RdbLoad(RedisModuleIO *rdb, IndexGCSettings *settings);

// Logs once how many settings the loads since the last call skipped, if any. Called when a
// whole RDB load or a single serialized spec load ends, so a load logs one line however many
// indexes it holds.
void IndexGCSettings_ReportSkipped(void);

struct RedisModule_Reply;

// Replies with FT.INFO's gc_settings map, keyed by config name: every setting the index's GC reads
// on this node, and every other setting the index has a value for. Each is a map of its
// `override`, null when unset, and its `effective` value, null for a setting the GC doesn't read.
// Disk GC ignores the index's values and the policy, so a disk index lists the
// search-thread-gc-* run interval and clean threshold with the global values as `effective`.
void IndexGCSettings_RenderInfo(struct RedisModule_Reply *reply, const IndexGCSettings *settings,
                                bool disk);

#ifdef __cplusplus
}
#endif
#endif /* SRC_GC_INDEX_GC_SETTINGS_H_ */

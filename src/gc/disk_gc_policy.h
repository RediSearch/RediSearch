/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef RS_DISK_GC_POLICY_H
#define RS_DISK_GC_POLICY_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef struct {
  uint64_t dirtySinceMs;
  uint64_t lastAttemptEndMs;
  bool dirty;
  bool attempted;
  bool retryPending;
} DiskGCPolicyState;

typedef enum {
  DISK_GC_WAIT,
  DISK_GC_RETRY,
  DISK_GC_DELETION_PRESSURE,
  DISK_GC_FALLBACK,
  DISK_GC_L0_PRESSURE,
  DISK_GC_LEGACY,
  DISK_GC_FORCED,
} DiskGCAdmission;

static inline bool DiskGC_CountReached(size_t writes, size_t deletes, size_t updates,
                                       size_t threshold) {
  if (writes >= threshold) return true;
  threshold -= writes;
  if (deletes >= threshold) return true;
  return updates >= threshold - deletes;
}

static inline void DiskGCPolicy_Observe(DiskGCPolicyState* state, bool dirty, uint64_t nowMs) {
  dirty = dirty || state->retryPending;
  if (dirty && !state->dirty) state->dirtySinceMs = nowMs;
  state->dirty = dirty;
}

static inline bool DiskGCPolicy_CooledDown(const DiskGCPolicyState* state, uint64_t nowMs,
                                          uint64_t cooldownMs) {
  return !state->attempted ||
         (nowMs >= state->lastAttemptEndMs && nowMs - state->lastAttemptEndMs >= cooldownMs);
}

static inline DiskGCAdmission DiskGCPolicy_Admission(const DiskGCPolicyState* state, uint64_t nowMs,
                                                     uint64_t cooldownMs, uint64_t maxAgeMs,
                                                     size_t deleted, size_t threshold,
                                                     bool changeThresholdReached) {
  if (!DiskGCPolicy_CooledDown(state, nowMs, cooldownMs)) return DISK_GC_WAIT;
  if (state->retryPending) return DISK_GC_RETRY;
  if (deleted && deleted >= threshold) return DISK_GC_DELETION_PRESSURE;
  if (state->dirty && (deleted || changeThresholdReached) &&
      nowMs >= state->dirtySinceMs && nowMs - state->dirtySinceMs >= maxAgeMs) {
    return DISK_GC_FALLBACK;
  }
  return DISK_GC_WAIT;
}

static inline void DiskGCPolicy_Completed(DiskGCPolicyState* state, uint64_t nowMs, bool success,
                                         bool pressureEnabled) {
  state->lastAttemptEndMs = nowMs;
  state->attempted = true;
  state->retryPending = !success && (pressureEnabled || state->retryPending);
  if (success) state->dirty = false;
}

#endif

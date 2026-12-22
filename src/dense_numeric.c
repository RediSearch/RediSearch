/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "dense_numeric.h"
#include "util/redis_mem_info.h"

#include <stdatomic.h>

// All indexes share one budget for numeric column payloads. The counter
// publishes no column data, so the reservation needs only atomic arithmetic.
static const size_t payloadBudget = 32u << 20;
static atomic_size_t reservedBytes;

bool DenseNumeric_Reserve(size_t bytes) {
  if (RedisMemory_GetUsedMemoryRatioEstimate() >= REDIS_MEMORY_OOM_RATIO) {
    return false;
  }

  size_t used = atomic_load_explicit(&reservedBytes, memory_order_relaxed);
  while (bytes <= payloadBudget - used) {
    if (atomic_compare_exchange_weak_explicit(&reservedBytes, &used, used + bytes,
                                              memory_order_relaxed, memory_order_relaxed)) {
      return true;
    }
  }
  return false;
}

void DenseNumeric_Release(size_t bytes) {
  atomic_fetch_sub_explicit(&reservedBytes, bytes, memory_order_relaxed);
}

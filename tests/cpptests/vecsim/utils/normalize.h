/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include "vecsim/memory/vecsim_malloc.h"
#include "vecsim/spaces/spaces.h"
#include "vecsim/vec_sim.h"

// Test vectors can be normalized without an owning index.
inline void VecSim_Normalize(void *blob, size_t dim, VecSimType type) {
    spaces::Normalize(blob, dim, type, *VecSimAllocator::newVecsimAllocator());
}

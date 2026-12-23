/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include <cstddef>

/**
 * Allocation functions that replace the libc defaults of the VecSim unit-test allocation backend.
 */
struct VecSimTestAllocationBackend {
    void *(*allocate)(size_t n);
    void *(*callocate)(size_t nelem, size_t elemsz);
    void *(*reallocate)(void *p, size_t n);
    void (*release)(void *p);
};

/**
 * Replace the allocation functions, or restore libc when backend is null. Only targets that select
 * the VectorSimilarityTestAllocation backend define this.
 *
 * @return The previous replacement, or null if libc was in use.
 */
const VecSimTestAllocationBackend *
VecSim_SetTestAllocationBackend(const VecSimTestAllocationBackend *backend);

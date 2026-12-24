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
 * Counts allocations made while the probe is in scope, separately for the VecSim allocation
 * backend (vecsim_malloc and friends) and the default allocator (global operator new).
 *
 * Only the thread that created the probe is counted, so worker threads cannot disturb the
 * counters. Failure injection applies on every thread. The probe's state has static storage, so a
 * worker still inside the backend while the probe is destroyed touches no freed memory. At most one
 * probe may exist at a time. Requires the VectorSimilarityTestAllocation backend, and linking this
 * file replaces the global operator new and delete of the test executable.
 */
class AllocationProbe {
public:
    AllocationProbe();
    ~AllocationProbe();
    AllocationProbe(const AllocationProbe &) = delete;
    AllocationProbe &operator=(const AllocationProbe &) = delete;

    // Successful malloc, calloc and realloc calls through the VecSim backend.
    size_t backendAllocations() const;
    // Non-null pointers released through the VecSim backend.
    size_t backendFrees() const;
    // Calls to any global operator new.
    size_t defaultAllocations() const;

    // Make later backend requests of at least `bytes`, on any thread, fail by returning null
    // without allocating, as malloc does when memory runs out.
    void rejectBackendRequestsFrom(size_t bytes);
    // Backend requests failed by rejectBackendRequestsFrom.
    size_t rejectedBackendRequests() const;
};

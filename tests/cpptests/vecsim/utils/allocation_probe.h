/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>

/**
 * Counts allocations made while the probe is in scope, separately for the VecSim allocation
 * backend (vecsim_malloc and friends) and the default allocator (global operator new).
 *
 * Only the thread that created the probe is counted, so worker threads cannot disturb the
 * counters. Rejection applies on every thread. At most one probe may exist at a time.
 * Requires the VectorSimilarityTestAllocation backend, and linking this file replaces the global
 * operator new and delete of the test executable.
 */
class AllocationProbe {
public:
    AllocationProbe();
    ~AllocationProbe();
    AllocationProbe(const AllocationProbe &) = delete;
    AllocationProbe &operator=(const AllocationProbe &) = delete;

    // Successful malloc, calloc and realloc calls through the VecSim backend.
    size_t backendAllocations() const { return backend_allocations_; }
    // Non-null pointers released through the VecSim backend.
    size_t backendFrees() const { return backend_frees_; }
    // Calls to any global operator new.
    size_t defaultAllocations() const { return default_allocations_; }

    // Make later backend requests of at least `bytes`, on any thread, throw std::bad_alloc without
    // allocating.
    void rejectBackendRequestsFrom(size_t bytes) {
        reject_from_.store(bytes, std::memory_order_relaxed);
    }
    // Backend requests rejected by rejectBackendRequestsFrom.
    size_t rejectedBackendRequests() const { return rejected_.load(std::memory_order_relaxed); }

    // The probe counting the calling thread, or null.
    static AllocationProbe *current();

private:
    friend struct AllocationProbeAccess;

    const std::thread::id owner_;
    size_t backend_allocations_ = 0;
    size_t backend_frees_ = 0;
    size_t default_allocations_ = 0;
    std::atomic<size_t> reject_from_{SIZE_MAX};
    std::atomic<size_t> rejected_{0};
};

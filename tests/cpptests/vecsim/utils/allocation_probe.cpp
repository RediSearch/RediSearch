/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "allocation_probe.h"
#include "test_allocation_backend.h"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstdint>
#include <cstdlib>
#include <new>
#include <thread>

namespace {
// Static rather than owned by the probe: a worker that loaded the backend just before the probe
// was destroyed may still be reading this.
struct ProbeState {
    std::atomic<bool> active{false};
    std::atomic<std::thread::id> owner{};
    // Touched only by the owner thread.
    size_t backend_allocations = 0;
    size_t backend_frees = 0;
    size_t default_allocations = 0;
    std::atomic<size_t> reject_from{SIZE_MAX};
    std::atomic<size_t> rejected{0};

    bool countsThisThread() const {
        return active.load(std::memory_order_acquire) &&
               owner.load(std::memory_order_relaxed) == std::this_thread::get_id();
    }

    // Rejection applies on every thread, so a request made by a worker cannot slip past it.
    bool rejects(size_t bytes) {
        if (active.load(std::memory_order_acquire) &&
            bytes >= reject_from.load(std::memory_order_relaxed)) {
            rejected.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
        return false;
    }

    void countBackendAllocation(void *p) {
        if (p && countsThisThread()) {
            ++backend_allocations;
        }
    }
};

ProbeState state;

// The probe forwards to libc, the backend's default, so memory allocated before the probe was
// installed can be released while it is active, and the other way around.
void *probeAllocate(size_t n) {
    if (state.rejects(n)) {
        return nullptr;
    }
    void *p = std::malloc(n);
    state.countBackendAllocation(p);
    return p;
}

void *probeCallocate(size_t nelem, size_t elemsz) {
    size_t bytes;
    if (state.rejects(__builtin_mul_overflow(nelem, elemsz, &bytes) ? SIZE_MAX : bytes)) {
        return nullptr;
    }
    void *p = std::calloc(nelem, elemsz);
    state.countBackendAllocation(p);
    return p;
}

// A rejected realloc leaves p allocated, as realloc does on failure.
void *probeReallocate(void *p, size_t n) {
    if (state.rejects(n)) {
        return nullptr;
    }
    void *resized = std::realloc(p, n);
    state.countBackendAllocation(resized);
    return resized;
}

void probeRelease(void *p) {
    if (p && state.countsThisThread()) {
        ++state.backend_frees;
    }
    std::free(p);
}

constexpr VecSimTestAllocationBackend probe_backend{probeAllocate, probeCallocate, probeReallocate,
                                                    probeRelease};

void countDefaultAllocation() {
    if (state.countsThisThread()) {
        ++state.default_allocations;
    }
}

void *defaultAllocate(size_t size) {
    countDefaultAllocation();
    if (void *p = std::malloc(size ? size : 1)) {
        return p;
    }
    throw std::bad_alloc();
}

void *defaultAllocateAligned(size_t size, std::align_val_t alignment) {
    countDefaultAllocation();
    void *p = nullptr;
    const auto align = std::max(static_cast<size_t>(alignment), sizeof(void *));
    if (posix_memalign(&p, align, size ? size : 1) == 0) {
        return p;
    }
    throw std::bad_alloc();
}
} // namespace

AllocationProbe::AllocationProbe() {
    [[maybe_unused]] const bool was_active = state.active.load(std::memory_order_relaxed);
    assert(!was_active && "Only one AllocationProbe may exist at a time");
    state.backend_allocations = 0;
    state.backend_frees = 0;
    state.default_allocations = 0;
    state.reject_from.store(SIZE_MAX, std::memory_order_relaxed);
    state.rejected.store(0, std::memory_order_relaxed);
    state.owner.store(std::this_thread::get_id(), std::memory_order_relaxed);
    state.active.store(true, std::memory_order_release);
    [[maybe_unused]] auto *previous = VecSim_SetTestAllocationBackend(&probe_backend);
    assert(!previous && "The allocation backend is already replaced");
}

AllocationProbe::~AllocationProbe() {
    VecSim_SetTestAllocationBackend(nullptr);
    state.active.store(false, std::memory_order_release);
}

size_t AllocationProbe::backendAllocations() const { return state.backend_allocations; }
size_t AllocationProbe::backendFrees() const { return state.backend_frees; }
size_t AllocationProbe::defaultAllocations() const { return state.default_allocations; }
void AllocationProbe::rejectBackendRequestsFrom(size_t bytes) {
    state.reject_from.store(bytes, std::memory_order_relaxed);
}
size_t AllocationProbe::rejectedBackendRequests() const {
    return state.rejected.load(std::memory_order_relaxed);
}

// Replacing every form keeps allocation and release paired under sanitizers, which would
// otherwise pair a replaced operator new with their own operator delete.
void *operator new(size_t size) { return defaultAllocate(size); }
void *operator new[](size_t size) { return defaultAllocate(size); }
void *operator new(size_t size, const std::nothrow_t &) noexcept {
    try {
        return defaultAllocate(size);
    } catch (const std::bad_alloc &) {
        return nullptr;
    }
}
void *operator new[](size_t size, const std::nothrow_t &tag) noexcept {
    return operator new(size, tag);
}
void *operator new(size_t size, std::align_val_t alignment) {
    return defaultAllocateAligned(size, alignment);
}
void *operator new[](size_t size, std::align_val_t alignment) {
    return defaultAllocateAligned(size, alignment);
}
void *operator new(size_t size, std::align_val_t alignment, const std::nothrow_t &) noexcept {
    try {
        return defaultAllocateAligned(size, alignment);
    } catch (const std::bad_alloc &) {
        return nullptr;
    }
}
void *operator new[](size_t size, std::align_val_t alignment, const std::nothrow_t &tag) noexcept {
    return operator new(size, alignment, tag);
}

void operator delete(void *p) noexcept { std::free(p); }
void operator delete[](void *p) noexcept { std::free(p); }
void operator delete(void *p, size_t) noexcept { std::free(p); }
void operator delete[](void *p, size_t) noexcept { std::free(p); }
void operator delete(void *p, const std::nothrow_t &) noexcept { std::free(p); }
void operator delete[](void *p, const std::nothrow_t &) noexcept { std::free(p); }
void operator delete(void *p, std::align_val_t) noexcept { std::free(p); }
void operator delete[](void *p, std::align_val_t) noexcept { std::free(p); }
void operator delete(void *p, size_t, std::align_val_t) noexcept { std::free(p); }
void operator delete[](void *p, size_t, std::align_val_t) noexcept { std::free(p); }
void operator delete(void *p, std::align_val_t, const std::nothrow_t &) noexcept { std::free(p); }
void operator delete[](void *p, std::align_val_t, const std::nothrow_t &) noexcept { std::free(p); }

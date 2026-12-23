/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "allocation_probe.h"
#include "vecsim/memory/vecsim_malloc.h"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstdlib>
#include <new>

namespace {
std::atomic<AllocationProbe *> active_probe{nullptr};
} // namespace

AllocationProbe *AllocationProbe::current() {
    auto *probe = active_probe.load(std::memory_order_acquire);
    return probe && probe->owner_ == std::this_thread::get_id() ? probe : nullptr;
}

struct AllocationProbeAccess {
    static void checkRequest(AllocationProbe &probe, size_t bytes) {
        if (bytes >= probe.reject_from_) {
            ++probe.rejected_;
            throw std::bad_alloc();
        }
    }

    // The probe forwards to the build-time backend, so memory allocated before the probe was
    // installed can be released while it is active, and the other way around.
    static void *allocate(size_t n) {
        auto *probe = AllocationProbe::current();
        if (probe) {
            checkRequest(*probe, n);
        }
        void *p = rm_malloc(n);
        if (probe && p) {
            ++probe->backend_allocations_;
        }
        return p;
    }

    static void *callocate(size_t nelem, size_t elemsz) {
        auto *probe = AllocationProbe::current();
        if (probe) {
            size_t bytes;
            checkRequest(*probe, __builtin_mul_overflow(nelem, elemsz, &bytes) ? SIZE_MAX : bytes);
        }
        void *p = rm_calloc(nelem, elemsz);
        if (probe && p) {
            ++probe->backend_allocations_;
        }
        return p;
    }

    static void *reallocate(void *p, size_t n) {
        auto *probe = AllocationProbe::current();
        if (probe) {
            checkRequest(*probe, n);
        }
        void *resized = rm_realloc(p, n);
        if (probe && resized) {
            ++probe->backend_allocations_;
        }
        return resized;
    }

    static void release(void *p) {
        auto *probe = AllocationProbe::current();
        if (probe && p) {
            ++probe->backend_frees_;
        }
        rm_free(p);
    }

    static void countDefaultAllocation() {
        if (auto *probe = AllocationProbe::current()) {
            ++probe->default_allocations_;
        }
    }
};

namespace {
constexpr VecSimTestAllocationBackend probe_backend{
    AllocationProbeAccess::allocate, AllocationProbeAccess::callocate,
    AllocationProbeAccess::reallocate, AllocationProbeAccess::release};

void *defaultAllocate(size_t size) {
    AllocationProbeAccess::countDefaultAllocation();
    if (void *p = std::malloc(size ? size : 1)) {
        return p;
    }
    throw std::bad_alloc();
}

void *defaultAllocateAligned(size_t size, std::align_val_t alignment) {
    AllocationProbeAccess::countDefaultAllocation();
    void *p = nullptr;
    const auto align = std::max(static_cast<size_t>(alignment), sizeof(void *));
    if (posix_memalign(&p, align, size ? size : 1) == 0) {
        return p;
    }
    throw std::bad_alloc();
}
} // namespace

AllocationProbe::AllocationProbe() : owner_(std::this_thread::get_id()) {
    AllocationProbe *expected = nullptr;
    [[maybe_unused]] const bool installed =
        active_probe.compare_exchange_strong(expected, this, std::memory_order_acq_rel);
    assert(installed && "Only one AllocationProbe may exist at a time");
    [[maybe_unused]] auto *previous = VecSim_SetTestAllocationBackend(&probe_backend);
    assert(!previous && "The allocation backend is already replaced");
}

AllocationProbe::~AllocationProbe() {
    VecSim_SetTestAllocationBackend(nullptr);
    active_probe.store(nullptr, std::memory_order_release);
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

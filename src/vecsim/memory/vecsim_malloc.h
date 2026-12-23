/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include "vecsim/vec_sim_common.h"
// Redis allocation in the module build, libc in standalone builds that run without Redis.
#include "rmalloc.h"
#include <stddef.h>
#include <memory>
#include <atomic>
#include <cstring>

#ifdef VECSIM_ALLOCATION_TEST_HOOKS
/**
 * Allocation functions that replace the build-time backend. Only unit-test builds compile the
 * override; production, benchmark and Python targets always use rmalloc.h.
 */
struct VecSimTestAllocationBackend {
    void *(*allocate)(size_t n);
    void *(*callocate)(size_t nelem, size_t elemsz);
    void *(*reallocate)(void *p, size_t n);
    void (*release)(void *p);
};

/**
 * Replace the allocation backend, or restore the build-time backend when backend is null.
 * Memory must be released through the backend that allocated it.
 *
 * @return The previous override, or null if the build-time backend was in use.
 */
const VecSimTestAllocationBackend *
VecSim_SetTestAllocationBackend(const VecSimTestAllocationBackend *backend);

namespace vecsim_detail {
extern std::atomic<const VecSimTestAllocationBackend *> testAllocationBackend;
} // namespace vecsim_detail
#endif

struct VecSimAllocator {
private:
    std::atomic_uint64_t allocated;

    // Static member that indicates each allocation additional size.
    static size_t allocation_header_size;

    // Forward declaration of the deleter for the unique_ptr.
    struct Deleter;
    // Lets std::allocate_shared construct while only newVecsimAllocator can name the key.
    struct ConstructionKey {
        explicit ConstructionKey() = default;
    };

public:
    explicit VecSimAllocator(ConstructionKey)
        : allocated(std::atomic_uint64_t(sizeof(VecSimAllocator))) {}

    static std::shared_ptr<VecSimAllocator> newVecsimAllocator();
    void *allocate(size_t size);
    void *allocate_aligned(size_t size, unsigned char alignment);
    void *callocate(size_t size);
    void deallocate(void *p, size_t size);
    void *reallocate(void *p, size_t size);
    void free_allocation(void *p);

    /**
     * Transfer accounting for an allocation owned by this allocator to destination.
     * The pointer, contents and alignment are preserved. Null and self transfers are no-ops.
     * The caller must exclusively own p and update any owning deleter before freeing it
     * through destination. The two accounting counters are not updated atomically together.
     */
    void transferAllocationTo(void *p, VecSimAllocator &destination) noexcept;

    // Allocations for scope-life-time memory.
    std::unique_ptr<void, Deleter> allocate_aligned_unique(size_t size, size_t alignment);
    std::unique_ptr<void, Deleter> allocate_unique(size_t size);

    uint64_t getAllocationSize() const;
    inline friend bool operator==(const VecSimAllocator &a, const VecSimAllocator &b) {
        return a.allocated == b.allocated;
    }

    inline friend bool operator!=(const VecSimAllocator &a, const VecSimAllocator &b) {
        return a.allocated != b.allocated;
    }

    static size_t getAllocationOverheadSize() { return allocation_header_size; }

private:
    // Retrieve the available bytes after p. Required for remalloc.
    size_t getPointerAllocationSize(void *p);

    struct Deleter {
        VecSimAllocator &allocator;
        explicit constexpr Deleter(VecSimAllocator &allocator) : allocator(allocator) {}
        void operator()(void *ptr) const { allocator.free_allocation(ptr); }
    };
};

/**
 * @brief Global function to call for allocating memory buffer (malloc style).
 *
 * @param n - Amount of bytes to allocate.
 * @return void* - Allocated buffer.
 */
inline void *vecsim_malloc(size_t n) {
#ifdef VECSIM_ALLOCATION_TEST_HOOKS
    if (auto *backend = vecsim_detail::testAllocationBackend.load(std::memory_order_acquire)) {
        return backend->allocate(n);
    }
#endif
    return rm_malloc(n);
}

/**
 * @brief Global function to call for allocating memory buffer initiliazed to zero (calloc style).
 *
 * @param nelem Number of elements.
 * @param elemsz Element size.
 * @return void* - Allocated buffer.
 */
inline void *vecsim_calloc(size_t nelem, size_t elemsz) {
#ifdef VECSIM_ALLOCATION_TEST_HOOKS
    if (auto *backend = vecsim_detail::testAllocationBackend.load(std::memory_order_acquire)) {
        return backend->callocate(nelem, elemsz);
    }
#endif
    return rm_calloc(nelem, elemsz);
}

/**
 * @brief Global function to reallocate a buffer (realloc style).
 *
 * @param p Allocated buffer.
 * @param n Number of bytes required to the new buffer.
 * @return void* Allocated buffer with size >= n.
 */
inline void *vecsim_realloc(void *p, size_t n) {
#ifdef VECSIM_ALLOCATION_TEST_HOOKS
    if (auto *backend = vecsim_detail::testAllocationBackend.load(std::memory_order_acquire)) {
        return backend->reallocate(p, n);
    }
#endif
    return rm_realloc(p, n);
}

/**
 * @brief Global function to free an allocated buffer.
 *
 * @param p Allocated buffer.
 */
inline void vecsim_free(void *p) {
#ifdef VECSIM_ALLOCATION_TEST_HOOKS
    if (auto *backend = vecsim_detail::testAllocationBackend.load(std::memory_order_acquire)) {
        backend->release(p);
        return;
    }
#endif
    rm_free(p);
}

template <typename T>
struct VecsimSTLAllocator {
    using value_type = T;
    // Tiered indexes use separate allocators for frontend/backend/management layers.
    // Swapping containers across these layers is safe (same underlying alloc functions),
    // so we must tell std::vector::swap to swap the allocator along with the data.
    using propagate_on_container_swap = std::true_type;

private:
    VecsimSTLAllocator() {}

public:
    std::shared_ptr<VecSimAllocator> vecsim_allocator;
    VecsimSTLAllocator(std::shared_ptr<VecSimAllocator> vecsim_allocator)
        : vecsim_allocator(vecsim_allocator) {}

    // Copy constructor and assignment operator. Any VecsimSTLAllocator can be used for any type.
    template <typename U>
    VecsimSTLAllocator(const VecsimSTLAllocator<U> &other)
        : vecsim_allocator(other.vecsim_allocator) {}

    template <typename U>
    VecsimSTLAllocator &operator=(const VecsimSTLAllocator<U> &other) {
        this->vecsim_allocator = other.vecsim_allocator;
        return *this;
    }

    T *allocate(size_t size) { return (T *)this->vecsim_allocator->allocate(size * sizeof(T)); }

    void deallocate(T *ptr, size_t size) {
        this->vecsim_allocator->deallocate(ptr, size * sizeof(T));
    }
};

template <class T, class U>
bool operator==(const VecsimSTLAllocator<T> &a, const VecsimSTLAllocator<U> &b) {
    return a.vecsim_allocator == b.vecsim_allocator;
}
template <class T, class U>
bool operator!=(const VecsimSTLAllocator<T> &a, const VecsimSTLAllocator<U> &b) {
    return a.vecsim_allocator != b.vecsim_allocator;
}

// Guard against regressions of the allocator swap-propagation trait. Tiered indexes swap
// std::vectors whose allocators reference different VecSimAllocator instances, which is UB
// unless the allocator is swapped along with the buffer (see hnsw_tiered.h getNextResults).
static_assert(std::allocator_traits<VecsimSTLAllocator<char>>::propagate_on_container_swap::value,
              "VecsimSTLAllocator must propagate on container swap.");

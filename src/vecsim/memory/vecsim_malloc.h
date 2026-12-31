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
#include <stddef.h>
#include <memory>
#include <atomic>
#include <cstring>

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

// The global allocation functions are defined by the allocation backend that each linked target
// selects (see VECSIM_ALLOCATION_BACKEND in src/vecsim/CMakeLists.txt): Redis in the module, libc
// in targets that run without Redis, and a counting probe in some VecSim unit tests.

/**
 * @brief Global function to call for allocating memory buffer (malloc style).
 *
 * @param n - Amount of bytes to allocate.
 * @return void* - Allocated buffer.
 */
void *vecsim_malloc(size_t n);

/**
 * @brief Global function to call for allocating memory buffer initiliazed to zero (calloc style).
 *
 * @param nelem Number of elements.
 * @param elemsz Element size.
 * @return void* - Allocated buffer.
 */
void *vecsim_calloc(size_t nelem, size_t elemsz);

/**
 * @brief Global function to reallocate a buffer (realloc style).
 *
 * @param p Allocated buffer.
 * @param n Number of bytes required to the new buffer.
 * @return void* Allocated buffer with size >= n.
 */
void *vecsim_realloc(void *p, size_t n);

/**
 * @brief Global function to free an allocated buffer.
 *
 * @param p Allocated buffer.
 */
void vecsim_free(void *p);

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

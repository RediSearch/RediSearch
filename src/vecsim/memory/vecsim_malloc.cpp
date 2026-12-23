/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "vecsim_malloc.h"
#include <stdlib.h>
#include <cstdint>
#include <memory>
#include <new>
#include <string.h>
#include <sys/param.h>

namespace {
// Allocates an allocator's shared control block, which cannot be charged to the allocator it holds.
template <typename T>
struct BackendAllocator {
    static_assert(alignof(T) <= alignof(std::max_align_t),
                  "The allocation backend only guarantees malloc alignment.");
    using value_type = T;

    BackendAllocator() noexcept = default;
    template <typename U>
    BackendAllocator(const BackendAllocator<U> &) noexcept {}

    T *allocate(size_t n) {
        if (n > SIZE_MAX / sizeof(T)) {
            throw std::bad_array_new_length();
        }
        if (auto *p = static_cast<T *>(vecsim_malloc(n * sizeof(T)))) {
            return p;
        }
        throw std::bad_alloc();
    }
    void deallocate(T *p, size_t) noexcept { vecsim_free(p); }

    template <typename U>
    bool operator==(const BackendAllocator<U> &) const noexcept {
        return true;
    }
};
} // namespace

#ifdef VECSIM_ALLOCATION_TEST_HOOKS
std::atomic<const VecSimTestAllocationBackend *> vecsim_detail::testAllocationBackend{nullptr};

const VecSimTestAllocationBackend *
VecSim_SetTestAllocationBackend(const VecSimTestAllocationBackend *backend) {
    return vecsim_detail::testAllocationBackend.exchange(backend, std::memory_order_acq_rel);
}
#endif

std::shared_ptr<VecSimAllocator> VecSimAllocator::newVecsimAllocator() {
    return std::allocate_shared<VecSimAllocator>(BackendAllocator<VecSimAllocator>(),
                                                 ConstructionKey());
}

struct VecSimAllocationHeader {
    std::size_t allocation_size : 63;
    std::size_t is_aligned : 1;
};

// Requested blob alignment need not satisfy the allocation header's alignment.
static VecSimAllocationHeader readAllocationHeader(const void *p) {
    VecSimAllocationHeader header;
    memcpy(&header, static_cast<const unsigned char *>(p) - sizeof(header), sizeof(header));
    return header;
}

static unsigned char allocationOffset(const void *p, const VecSimAllocationHeader &header) {
    return header.is_aligned
               ? (static_cast<const unsigned char *>(p) - sizeof(VecSimAllocationHeader))[-1]
               : 0;
}

size_t VecSimAllocator::allocation_header_size = sizeof(VecSimAllocationHeader);

void *VecSimAllocator::allocate(size_t size) {
    auto ptr = static_cast<VecSimAllocationHeader *>(vecsim_malloc(size + allocation_header_size));
    if (ptr) {
        this->allocated += size + allocation_header_size;
        *ptr = {size, false};
        return ptr + 1;
    }
    return nullptr;
}

void *VecSimAllocator::allocate_aligned(size_t size, unsigned char alignment) {
    if (!alignment) {
        return allocate(size);
    }

    size += alignment; // Add enough space for alignment.
    auto ptr = static_cast<unsigned char *>(vecsim_malloc(size + allocation_header_size));
    if (ptr) {
        this->allocated += size + allocation_header_size;
        size_t remainder = (((uintptr_t)ptr) + allocation_header_size) % alignment;
        unsigned char offset = alignment - remainder;
        // Store the allocation header in the 8 bytes before the returned pointer.
        const VecSimAllocationHeader header{size, true};
        memcpy(ptr + offset, &header, sizeof(header));
        // Store the offset in the byte right before the header.
        ptr[offset - 1] = offset;
        // Return the aligned pointer.
        return ptr + allocation_header_size + offset;
    }
    return nullptr;
}

void VecSimAllocator::deallocate(void *p, size_t size) { free_allocation(p); }

void *VecSimAllocator::reallocate(void *p, size_t size) {
    if (!p) {
        return this->allocate(size);
    }
    size_t oldSize = getPointerAllocationSize(p);
    void *new_ptr = this->allocate(size);
    if (new_ptr) {
        memcpy(new_ptr, p, MIN(oldSize, size));
        free_allocation(p);
        return new_ptr;
    }
    return nullptr;
}

void VecSimAllocator::transferAllocationTo(void *p, VecSimAllocator &destination) noexcept {
    if (!p || this == &destination) {
        return;
    }
    const auto header = readAllocationHeader(p);
    const size_t bytes = header.allocation_size + allocation_header_size;
    this->allocated -= bytes;
    destination.allocated += bytes;
}

void VecSimAllocator::free_allocation(void *p) {
    if (!p)
        return;

    const auto header = readAllocationHeader(p);
    const auto offset = allocationOffset(p, header);

    this->allocated -= (header.allocation_size + allocation_header_size);
    vecsim_free((char *)p - offset - allocation_header_size);
}

size_t VecSimAllocator::getPointerAllocationSize(void *p) {
    const auto header = readAllocationHeader(p);
    // Alignment padding before the returned pointer is not available to copy.
    return header.allocation_size - allocationOffset(p, header);
}

void *VecSimAllocator::callocate(size_t size) {
    size_t *ptr = (size_t *)vecsim_calloc(1, size + allocation_header_size);

    if (ptr) {
        this->allocated += size + allocation_header_size;
        *ptr = size;
        return ptr + 1;
    }
    return nullptr;
}

std::unique_ptr<void, VecSimAllocator::Deleter>
VecSimAllocator::allocate_aligned_unique(size_t size, size_t alignment) {
    void *ptr = this->allocate_aligned(size, alignment);
    return {ptr, Deleter(*this)};
}

std::unique_ptr<void, VecSimAllocator::Deleter> VecSimAllocator::allocate_unique(size_t size) {
    void *ptr = this->allocate(size);
    return {ptr, Deleter(*this)};
}

uint64_t VecSimAllocator::getAllocationSize() const { return this->allocated; }

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "test_allocation_backend.h"
#include "vecsim/memory/vecsim_malloc.h"

#include <atomic>
#include <cstdlib>

namespace {
std::atomic<const VecSimTestAllocationBackend *> replacement{nullptr};

const VecSimTestAllocationBackend *current() { return replacement.load(std::memory_order_acquire); }
} // namespace

const VecSimTestAllocationBackend *
VecSim_SetTestAllocationBackend(const VecSimTestAllocationBackend *backend) {
    return replacement.exchange(backend, std::memory_order_acq_rel);
}

void *vecsim_malloc(size_t n) {
    auto *backend = current();
    return backend ? backend->allocate(n) : std::malloc(n);
}

void *vecsim_calloc(size_t nelem, size_t elemsz) {
    auto *backend = current();
    return backend ? backend->callocate(nelem, elemsz) : std::calloc(nelem, elemsz);
}

void *vecsim_realloc(void *p, size_t n) {
    auto *backend = current();
    return backend ? backend->reallocate(p, n) : std::realloc(p, n);
}

void vecsim_free(void *p) {
    auto *backend = current();
    backend ? backend->release(p) : std::free(p);
}

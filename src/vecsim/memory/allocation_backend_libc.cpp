/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
// Allocation backend for targets that run without Redis, such as tools, benchmarks and the
// Python extension.
#include "vecsim_malloc.h"
#include <cstdlib>

void *vecsim_malloc(size_t n) { return std::malloc(n); }
void *vecsim_calloc(size_t nelem, size_t elemsz) { return std::calloc(nelem, elemsz); }
void *vecsim_realloc(void *p, size_t n) { return std::realloc(p, n); }
void vecsim_free(void *p) { std::free(p); }

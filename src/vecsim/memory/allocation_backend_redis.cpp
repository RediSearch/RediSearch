/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
// Allocation backend for targets loaded by Redis. Redis must initialize the module API before the
// first VecSim allocation.
#ifndef REDIS_MODULE_TARGET
#error "The Redis allocation backend must be compiled with REDIS_MODULE_TARGET"
#endif
#include "rmalloc.h"
#include "vecsim_malloc.h"

void *vecsim_malloc(size_t n) { return rm_malloc(n); }
void *vecsim_calloc(size_t nelem, size_t elemsz) { return rm_calloc(nelem, elemsz); }
void *vecsim_realloc(void *p, size_t n) { return rm_realloc(p, n); }
void vecsim_free(void *p) { rm_free(p); }

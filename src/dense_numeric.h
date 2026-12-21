/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#pragma once

#include <stdbool.h>
#include <stddef.h>

// VecSim charges each numeric block before allocation and returns the charge
// when the block is freed. Both callbacks can run on indexing or tiering threads.
bool DenseNumeric_Reserve(size_t bytes);
void DenseNumeric_Release(size_t bytes);

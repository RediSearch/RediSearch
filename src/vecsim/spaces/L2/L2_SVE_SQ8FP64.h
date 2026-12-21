/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include "vecsim/spaces/IP/IP_SVE_SQ8FP64.h"

namespace spaces {
namespace {

template <bool partial_chunk, unsigned char additional_steps>
double SQ8FP64_L2SqrSIMD_SVE(const void *left, const void *right, size_t dim) {
    return SQ8FP64_DistanceSIMD_SVE<SQ8FP64Kernel::L2, partial_chunk, additional_steps>(left, right,
                                                                                        dim);
}

template <bool partial_chunk, unsigned char additional_steps>
double SQ8FP64_FP64_L2SqrSIMD_SVE(const void *left, const void *right, size_t dim) {
    return SQ8FP64_DistanceSIMD_SVE<SQ8FP64Kernel::L2Query, partial_chunk, additional_steps>(
        left, right, dim);
}

} // namespace
} // namespace spaces

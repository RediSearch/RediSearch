/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include "vecsim/spaces/IP/IP_AVX2_SQ8FP64.h"

namespace spaces {

template <unsigned char residual> // 0..7
double SQ8FP64_L2SqrSIMD8_AVX2(const void *left, const void *right, size_t dim) {
    return SQ8FP64_Distance_X86<SQ8FP64Ops_AVX2<false>, SQ8FP64Kernel::L2, residual>(left, right,
                                                                                     dim);
}

template <unsigned char residual> // 0..7
double SQ8FP64_FP64_L2SqrSIMD8_AVX2(const void *left, const void *right, size_t dim) {
    return SQ8FP64_Distance_X86<SQ8FP64Ops_AVX2<false>, SQ8FP64Kernel::L2Query, residual>(
        left, right, dim);
}

template <unsigned char residual> // 0..7
double SQ8FP64_L2SqrSIMD8_AVX2_FMA(const void *left, const void *right, size_t dim) {
    return SQ8FP64_Distance_X86<SQ8FP64Ops_AVX2<true>, SQ8FP64Kernel::L2, residual>(left, right,
                                                                                    dim);
}

template <unsigned char residual> // 0..7
double SQ8FP64_FP64_L2SqrSIMD8_AVX2_FMA(const void *left, const void *right, size_t dim) {
    return SQ8FP64_Distance_X86<SQ8FP64Ops_AVX2<true>, SQ8FP64Kernel::L2Query, residual>(
        left, right, dim);
}

} // namespace spaces

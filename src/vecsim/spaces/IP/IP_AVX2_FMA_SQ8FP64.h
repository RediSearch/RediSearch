/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include "vecsim/spaces/space_includes.h"
#include "vecsim/spaces/sq8_fp64_operands.h"

namespace spaces {

// Widens 4 SQ8 codes to 4 doubles.
static inline __m256d SQ8FP64_Codes_AVX2_FMA(const uint8_t *codes) {
    const __m128i bytes = _mm_cvtsi32_si128(load_unaligned<int32_t>(codes));
    return _mm256_cvtepi32_pd(_mm_cvtepu8_epi32(bytes));
}

// The 4 lanes of lhs and rhs (see SQ8FP64Kernel) starting at element i.
template <SQ8FP64Kernel Kernel>
static inline void SQ8FP64_Factors_AVX2_FMA(const SQ8FP64Operands &op, size_t i, __m256d &lhs,
                                            __m256d &rhs) {
    const __m256d x = SQ8FP64_Codes_AVX2_FMA(op.a + i);
    if constexpr (Kernel == SQ8FP64Kernel::IP || Kernel == SQ8FP64Kernel::IPQuery) {
        lhs = _mm256_fmadd_pd(_mm256_set1_pd(op.delta_a), x, _mm256_set1_pd(op.min_a));
        if constexpr (Kernel == SQ8FP64Kernel::IP) {
            rhs = _mm256_fmadd_pd(_mm256_set1_pd(op.delta_b), SQ8FP64_Codes_AVX2_FMA(op.b + i),
                                  _mm256_set1_pd(op.min_b));
        } else {
            rhs = _mm256_loadu_pd(reinterpret_cast<const double *>(op.b) + i);
        }
    } else if constexpr (Kernel == SQ8FP64Kernel::L2) {
        const __m256d y = SQ8FP64_Codes_AVX2_FMA(op.b + i);
        const __m256d scaled = _mm256_fmadd_pd(_mm256_set1_pd(op.delta_a - op.delta_b), x,
                                               _mm256_set1_pd(op.min_a - op.min_b));
        lhs = _mm256_fmadd_pd(_mm256_set1_pd(op.delta_b), _mm256_sub_pd(x, y), scaled);
        rhs = lhs;
    } else {
        const __m256d y = _mm256_loadu_pd(reinterpret_cast<const double *>(op.b) + i);
        lhs = _mm256_fmadd_pd(_mm256_set1_pd(op.delta_a), x,
                              _mm256_sub_pd(_mm256_set1_pd(op.min_a), y));
        rhs = lhs;
    }
}

// Requires dim >= 4: the residual block reads the first 4 elements and zeroes the extra lanes.
template <SQ8FP64Kernel Kernel, unsigned char residual> // 0..7
double SQ8FP64_DistanceSIMD8_AVX2_FMA(const void *left, const void *right, size_t dim) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<Kernel>(left, right, dim);
    // Two accumulators break the FMA dependency chain.
    __m256d sum0 = _mm256_setzero_pd();
    __m256d sum1 = _mm256_setzero_pd();
    __m256d lhs;
    __m256d rhs;
    size_t i = 0;
    if constexpr (residual % 4) {
        constexpr int mask = (1 << (residual % 4)) - 1;
        SQ8FP64_Factors_AVX2_FMA<Kernel>(op, 0, lhs, rhs);
        sum0 = _mm256_blend_pd(_mm256_setzero_pd(), _mm256_mul_pd(lhs, rhs), mask);
        i = residual % 4;
    }
    if constexpr (residual >= 4) {
        SQ8FP64_Factors_AVX2_FMA<Kernel>(op, i, lhs, rhs);
        sum1 = _mm256_fmadd_pd(lhs, rhs, sum1);
        i += 4;
    }
    for (; i < dim; i += 8) {
        SQ8FP64_Factors_AVX2_FMA<Kernel>(op, i, lhs, rhs);
        sum0 = _mm256_fmadd_pd(lhs, rhs, sum0);
        SQ8FP64_Factors_AVX2_FMA<Kernel>(op, i + 4, lhs, rhs);
        sum1 = _mm256_fmadd_pd(lhs, rhs, sum1);
    }
    const __m256d sum = _mm256_add_pd(sum0, sum1);
    const __m128d half = _mm_add_pd(_mm256_castpd256_pd128(sum), _mm256_extractf128_pd(sum, 1));
    return SQ8FP64_Finish<Kernel>(_mm_cvtsd_f64(_mm_add_sd(half, _mm_unpackhi_pd(half, half))));
}

template <unsigned char residual> // 0..7
double SQ8FP64_InnerProductSIMD8_AVX2_FMA(const void *left, const void *right, size_t dim) {
    return SQ8FP64_DistanceSIMD8_AVX2_FMA<SQ8FP64Kernel::IP, residual>(left, right, dim);
}

template <unsigned char residual> // 0..7
double SQ8FP64_FP64_InnerProductSIMD8_AVX2_FMA(const void *left, const void *right, size_t dim) {
    return SQ8FP64_DistanceSIMD8_AVX2_FMA<SQ8FP64Kernel::IPQuery, residual>(left, right, dim);
}

} // namespace spaces

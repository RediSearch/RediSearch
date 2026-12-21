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

// Widens 8 SQ8 codes to 8 doubles.
static inline __m512d SQ8FP64_Codes_AVX512F(const uint8_t *codes) {
    const __m128i bytes = _mm_loadl_epi64(reinterpret_cast<const __m128i *>(codes));
    return _mm512_cvtepi32_pd(_mm256_cvtepu8_epi32(bytes));
}

// The 8 lanes of lhs and rhs (see SQ8FP64Kernel) starting at element i.
template <SQ8FP64Kernel Kernel>
static inline void SQ8FP64_Factors_AVX512F(const SQ8FP64Operands &op, size_t i, __m512d &lhs,
                                           __m512d &rhs) {
    const __m512d x = SQ8FP64_Codes_AVX512F(op.a + i);
    if constexpr (Kernel == SQ8FP64Kernel::IP || Kernel == SQ8FP64Kernel::IPQuery) {
        lhs = _mm512_fmadd_pd(_mm512_set1_pd(op.delta_a), x, _mm512_set1_pd(op.min_a));
        if constexpr (Kernel == SQ8FP64Kernel::IP) {
            rhs = _mm512_fmadd_pd(_mm512_set1_pd(op.delta_b), SQ8FP64_Codes_AVX512F(op.b + i),
                                  _mm512_set1_pd(op.min_b));
        } else {
            rhs = _mm512_loadu_pd(reinterpret_cast<const double *>(op.b) + i);
        }
    } else if constexpr (Kernel == SQ8FP64Kernel::L2) {
        const __m512d y = SQ8FP64_Codes_AVX512F(op.b + i);
        const __m512d scaled = _mm512_fmadd_pd(_mm512_set1_pd(op.delta_a - op.delta_b), x,
                                               _mm512_set1_pd(op.min_a - op.min_b));
        lhs = _mm512_fmadd_pd(_mm512_set1_pd(op.delta_b), _mm512_sub_pd(x, y), scaled);
        rhs = lhs;
    } else {
        const __m512d y = _mm512_loadu_pd(reinterpret_cast<const double *>(op.b) + i);
        lhs = _mm512_fmadd_pd(_mm512_set1_pd(op.delta_a), x,
                              _mm512_sub_pd(_mm512_set1_pd(op.min_a), y));
        rhs = lhs;
    }
}

// Requires dim >= 8: the residual block reads the first 8 elements and masks the extra lanes.
template <SQ8FP64Kernel Kernel, unsigned char residual> // 0..15
double SQ8FP64_DistanceSIMD16_AVX512F(const void *left, const void *right, size_t dim) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<Kernel>(left, right, dim);
    // Two accumulators break the FMA dependency chain.
    __m512d sum0 = _mm512_setzero_pd();
    __m512d sum1 = _mm512_setzero_pd();
    __m512d lhs;
    __m512d rhs;
    size_t i = 0;
    if constexpr (residual % 8) {
        constexpr __mmask8 mask = (1 << (residual % 8)) - 1;
        SQ8FP64_Factors_AVX512F<Kernel>(op, 0, lhs, rhs);
        sum0 = _mm512_maskz_mul_pd(mask, lhs, rhs);
        i = residual % 8;
    }
    if constexpr (residual >= 8) {
        SQ8FP64_Factors_AVX512F<Kernel>(op, i, lhs, rhs);
        sum1 = _mm512_fmadd_pd(lhs, rhs, sum1);
        i += 8;
    }
    for (; i < dim; i += 16) {
        SQ8FP64_Factors_AVX512F<Kernel>(op, i, lhs, rhs);
        sum0 = _mm512_fmadd_pd(lhs, rhs, sum0);
        SQ8FP64_Factors_AVX512F<Kernel>(op, i + 8, lhs, rhs);
        sum1 = _mm512_fmadd_pd(lhs, rhs, sum1);
    }
    return SQ8FP64_Finish<Kernel>(_mm512_reduce_add_pd(_mm512_add_pd(sum0, sum1)));
}

template <unsigned char residual> // 0..15
double SQ8FP64_InnerProductSIMD16_AVX512F(const void *left, const void *right, size_t dim) {
    return SQ8FP64_DistanceSIMD16_AVX512F<SQ8FP64Kernel::IP, residual>(left, right, dim);
}

template <unsigned char residual> // 0..15
double SQ8FP64_FP64_InnerProductSIMD16_AVX512F(const void *left, const void *right, size_t dim) {
    return SQ8FP64_DistanceSIMD16_AVX512F<SQ8FP64Kernel::IPQuery, residual>(left, right, dim);
}

} // namespace spaces

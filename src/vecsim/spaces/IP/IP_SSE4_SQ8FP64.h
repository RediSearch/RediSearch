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

// Widens 2 codes to doubles.
static inline __m128d SQ8FP64_LoadCodes_SSE4(const uint8_t *codes) {
    const __m128i bytes = _mm_cvtsi32_si128(load_unaligned<uint16_t>(codes));
    return _mm_cvtepi32_pd(_mm_cvtepu8_epi32(bytes));
}

// a * b + c, rounded twice: this tier has no FMA.
static inline __m128d SQ8FP64_Madd_SSE4(__m128d a, __m128d b, __m128d c) {
    return _mm_add_pd(_mm_mul_pd(a, b), c);
}

static inline double SQ8FP64_ReduceAdd_SSE4(__m128d v) {
    return _mm_cvtsd_f64(_mm_add_sd(v, _mm_unpackhi_pd(v, v)));
}

// Stored IP: sum += (min_a + delta_a * x) * (min_b + delta_b * y) over 2 elements.
static inline void SQ8FP64_InnerProductStep_SSE4(const uint8_t *&pVect1, const uint8_t *&pVect2,
                                                 __m128d &sum, __m128d min_a, __m128d delta_a,
                                                 __m128d min_b, __m128d delta_b) {
    const __m128d x = SQ8FP64_Madd_SSE4(delta_a, SQ8FP64_LoadCodes_SSE4(pVect1), min_a);
    pVect1 += 2;
    const __m128d y = SQ8FP64_Madd_SSE4(delta_b, SQ8FP64_LoadCodes_SSE4(pVect2), min_b);
    pVect2 += 2;
    sum = SQ8FP64_Madd_SSE4(x, y, sum);
}

// Query IP: sum += x * y over 2 elements, without dequantizing x.
static inline void SQ8FP64_FP64_InnerProductStep_SSE4(const uint8_t *&pVect1, const double *&pVect2,
                                                      __m128d &sum) {
    const __m128d x = SQ8FP64_LoadCodes_SSE4(pVect1);
    pVect1 += 2;
    const __m128d y = _mm_loadu_pd(pVect2);
    pVect2 += 2;
    sum = SQ8FP64_Madd_SSE4(x, y, sum);
}

// Returns the dequantized inner product (see SQ8FP64Kernel::IP); the caller takes 1 - IP.
template <unsigned char residual> // 0..3
double SQ8FP64_InnerProductImp_SSE4(const void *pVect1v, const void *pVect2v, size_t dimension) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<SQ8FP64Kernel::IP>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const uint8_t *pVect2 = op.b;
    const uint8_t *pEnd1 = pVect1 + dimension;
    const __m128d min_a = _mm_set1_pd(op.min_a);
    const __m128d delta_a = _mm_set1_pd(op.delta_a);
    const __m128d min_b = _mm_set1_pd(op.min_b);
    const __m128d delta_b = _mm_set1_pd(op.delta_b);

    __m128d sum0 = _mm_setzero_pd();
    __m128d sum1 = _mm_setzero_pd();

    // The full-register load is safe because `dim` is at least 2. The lane past the residual is
    // dropped, since the dequantized product of a zero code is not zero.
    if constexpr (residual % 2) {
        const __m128d x = SQ8FP64_Madd_SSE4(delta_a, SQ8FP64_LoadCodes_SSE4(pVect1), min_a);
        pVect1 += 1;
        const __m128d y = SQ8FP64_Madd_SSE4(delta_b, SQ8FP64_LoadCodes_SSE4(pVect2), min_b);
        pVect2 += 1;
        sum0 = _mm_move_sd(_mm_setzero_pd(), _mm_mul_pd(x, y));
    }
    if constexpr (residual >= 2) {
        SQ8FP64_InnerProductStep_SSE4(pVect1, pVect2, sum1, min_a, delta_a, min_b, delta_b);
    }

    // The rest is a multiple of 4 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_InnerProductStep_SSE4(pVect1, pVect2, sum0, min_a, delta_a, min_b, delta_b);
        SQ8FP64_InnerProductStep_SSE4(pVect1, pVect2, sum1, min_a, delta_a, min_b, delta_b);
    }

    return SQ8FP64_ReduceAdd_SSE4(_mm_add_pd(sum0, sum1));
}

// Returns the dequantized inner product of a stored vector and an FP64 query (see
// SQ8FP64Kernel::IPQuery); the caller takes 1 - IP.
template <unsigned char residual> // 0..3
double SQ8FP64_FP64_InnerProductImp_SSE4(const void *pVect1v, const void *pVect2v,
                                         size_t dimension) {
    const SQ8FP64Operands op =
        SQ8FP64_GetOperands<SQ8FP64Kernel::IPQuery>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const double *pVect2 = static_cast<const double *>(pVect2v);
    const uint8_t *pEnd1 = pVect1 + dimension;

    __m128d sum0 = _mm_setzero_pd();
    __m128d sum1 = _mm_setzero_pd();

    // The full-register load is safe because `dim` is at least 2.
    if constexpr (residual % 2) {
        const __m128d x = SQ8FP64_LoadCodes_SSE4(pVect1);
        pVect1 += 1;
        const __m128d y = _mm_loadu_pd(pVect2);
        pVect2 += 1;
        sum0 = _mm_move_sd(_mm_setzero_pd(), _mm_mul_pd(x, y));
    }
    if constexpr (residual >= 2) {
        SQ8FP64_FP64_InnerProductStep_SSE4(pVect1, pVect2, sum1);
    }

    // The rest is a multiple of 4 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_FP64_InnerProductStep_SSE4(pVect1, pVect2, sum0);
        SQ8FP64_FP64_InnerProductStep_SSE4(pVect1, pVect2, sum1);
    }

    const double dot = SQ8FP64_ReduceAdd_SSE4(_mm_add_pd(sum0, sum1));
    const double y_sum = load_unaligned<double>(static_cast<const double *>(pVect2v) + dimension);
    return op.min_a * y_sum + op.delta_a * dot;
}

template <unsigned char residual> // 0..3
double SQ8FP64_InnerProductSIMD4_SSE4(const void *pVect1v, const void *pVect2v, size_t dimension) {
    return 1.0 - SQ8FP64_InnerProductImp_SSE4<residual>(pVect1v, pVect2v, dimension);
}

template <unsigned char residual> // 0..3
double SQ8FP64_FP64_InnerProductSIMD4_SSE4(const void *pVect1v, const void *pVect2v,
                                           size_t dimension) {
    return 1.0 - SQ8FP64_FP64_InnerProductImp_SSE4<residual>(pVect1v, pVect2v, dimension);
}

} // namespace spaces

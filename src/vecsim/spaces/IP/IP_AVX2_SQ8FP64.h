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
#include "vecsim/spaces/sq8_fp64_x86_driver.h"

namespace spaces {

// Compiled by both AVX2.cpp (UseFMA = false) and AVX2_FMA.cpp (UseFMA = true).
template <bool UseFMA>
struct SQ8FP64Ops_AVX2 {
    using vec = __m256d;
    static constexpr size_t lanes = 4;
    static vec zero() { return _mm256_setzero_pd(); }
    static vec set1(double value) { return _mm256_set1_pd(value); }
    static vec loadu(const double *values) { return _mm256_loadu_pd(values); }
    static vec codes(const uint8_t *codes) {
        const __m128i bytes = _mm_cvtsi32_si128(load_unaligned<int32_t>(codes));
        return _mm256_cvtepi32_pd(_mm_cvtepu8_epi32(bytes));
    }
    static vec add(vec a, vec b) { return _mm256_add_pd(a, b); }
    static vec sub(vec a, vec b) { return _mm256_sub_pd(a, b); }
    static vec mul(vec a, vec b) { return _mm256_mul_pd(a, b); }
    static vec madd(vec a, vec b, vec c) {
        if constexpr (UseFMA) {
            return _mm256_fmadd_pd(a, b, c);
        } else {
            return _mm256_add_pd(_mm256_mul_pd(a, b), c);
        }
    }
    template <size_t n>
    static vec keepFirst(vec v) {
        return _mm256_blend_pd(_mm256_setzero_pd(), v, (1 << n) - 1);
    }
    static double reduce(vec v) {
        const __m128d half = _mm_add_pd(_mm256_castpd256_pd128(v), _mm256_extractf128_pd(v, 1));
        return _mm_cvtsd_f64(_mm_add_sd(half, _mm_unpackhi_pd(half, half)));
    }
};

template <unsigned char residual> // 0..7
double SQ8FP64_InnerProductSIMD8_AVX2(const void *left, const void *right, size_t dim) {
    return SQ8FP64_Distance_X86<SQ8FP64Ops_AVX2<false>, SQ8FP64Kernel::IP, residual>(left, right,
                                                                                     dim);
}

template <unsigned char residual> // 0..7
double SQ8FP64_FP64_InnerProductSIMD8_AVX2(const void *left, const void *right, size_t dim) {
    return SQ8FP64_Distance_X86<SQ8FP64Ops_AVX2<false>, SQ8FP64Kernel::IPQuery, residual>(
        left, right, dim);
}

template <unsigned char residual> // 0..7
double SQ8FP64_InnerProductSIMD8_AVX2_FMA(const void *left, const void *right, size_t dim) {
    return SQ8FP64_Distance_X86<SQ8FP64Ops_AVX2<true>, SQ8FP64Kernel::IP, residual>(left, right,
                                                                                    dim);
}

template <unsigned char residual> // 0..7
double SQ8FP64_FP64_InnerProductSIMD8_AVX2_FMA(const void *left, const void *right, size_t dim) {
    return SQ8FP64_Distance_X86<SQ8FP64Ops_AVX2<true>, SQ8FP64Kernel::IPQuery, residual>(
        left, right, dim);
}

} // namespace spaces

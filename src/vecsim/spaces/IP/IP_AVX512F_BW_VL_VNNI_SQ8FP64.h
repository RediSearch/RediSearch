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

// Integer sums of one pass over two code vectors: sum(a_i * b_i), sum(a_i) and sum(b_i).
struct SQ8FP64CodeSums_AVX512F_BW_VL_VNNI {
    __m512i dot0 = _mm512_setzero_si512();
    __m512i dot1 = _mm512_setzero_si512();
    __m512i sum_a = _mm512_setzero_si512();
    __m512i sum_b = _mm512_setzero_si512();

    // Adds 64 codes of each vector. The low and high byte halves go to separate dot
    // accumulators, which breaks the vpdpwssd dependency chain.
    void add(__m512i a, __m512i b) {
        const __m512i zero = _mm512_setzero_si512();
        dot0 =
            _mm512_dpwssd_epi32(dot0, _mm512_unpacklo_epi8(a, zero), _mm512_unpacklo_epi8(b, zero));
        dot1 =
            _mm512_dpwssd_epi32(dot1, _mm512_unpackhi_epi8(a, zero), _mm512_unpackhi_epi8(b, zero));
        sum_a = _mm512_add_epi64(sum_a, _mm512_sad_epu8(a, zero));
        sum_b = _mm512_add_epi64(sum_b, _mm512_sad_epu8(b, zero));
    }
};

/*
 * Stored-stored inner product with the FP32 SQ8 algebra. With x_i = min_a + delta_a * a_i and
 * y_i = min_b + delta_b * b_i:
 *   IP = dim * min_a * min_b + min_a * delta_b * sum(b) + min_b * delta_a * sum(a)
 *        + delta_a * delta_b * sum(a_i * b_i)
 * The FP64 layout stores no sums, so sum(a) and sum(b) come from the same pass as the integer dot
 * product. All three sums are exact; only the final combination rounds.
 * Requires dim <= UINT8_MAX_EXACT_SIMD_DIM, so that the dot product fits int32.
 */
template <unsigned char residual> // 0..63
double SQ8FP64_InnerProductSIMD64_AVX512F_BW_VL_VNNI(const void *left, const void *right,
                                                     size_t dim) {
    const auto *a = static_cast<const uint8_t *>(left);
    const auto *b = static_cast<const uint8_t *>(right);
    SQ8FP64CodeSums_AVX512F_BW_VL_VNNI sums;
    size_t i = 0;
    // Masked-out bytes load as zero and add nothing to any of the sums.
    if constexpr (residual) {
        constexpr __mmask64 mask = (__mmask64{1} << residual) - 1;
        sums.add(_mm512_maskz_loadu_epi8(mask, a), _mm512_maskz_loadu_epi8(mask, b));
        i = residual;
    }
    for (; i < dim; i += 64) {
        sums.add(_mm512_loadu_si512(a + i), _mm512_loadu_si512(b + i));
    }
    const double dot = _mm512_reduce_add_epi32(_mm512_add_epi32(sums.dot0, sums.dot1));
    const double sum_a = static_cast<double>(_mm512_reduce_add_epi64(sums.sum_a));
    const double sum_b = static_cast<double>(_mm512_reduce_add_epi64(sums.sum_b));

    const SQ8FP64Operands op = SQ8FP64_GetOperands<SQ8FP64Kernel::IP>(left, right, dim);
    const double ip = static_cast<double>(dim) * op.min_a * op.min_b +
                      op.min_a * op.delta_b * sum_b + op.min_b * op.delta_a * sum_a +
                      op.delta_a * op.delta_b * dot;
    return SQ8FP64_Finish<SQ8FP64Kernel::IP>(ip);
}

} // namespace spaces

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "AVX2.h"

#include "vecsim/spaces/IP/IP_AVX2_BF16.h"
#include "vecsim/spaces/L2/L2_AVX2_BF16.h"
#include "vecsim/spaces/IP/IP_AVX2_SQ8_FP32.h"
#include "vecsim/spaces/L2/L2_AVX2_SQ8_FP32.h"

#include "vecsim/spaces/IP/IP_AVX2_SQ4_SQ4.h"
#include "vecsim/spaces/L2/L2_AVX2_SQ4_SQ4.h"
#include "vecsim/spaces/sq8_fp64_avx2.h"
#include "vecsim/spaces/quantized_distance_helpers.h"

#include "vecsim/spaces/IP/IP_AVX2_SQ8FP64_INT.h"
namespace spaces {

#include "implementation_chooser.h"

dist_func_t<float> Choose_BF16_IP_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, BF16_InnerProductSIMD32_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_BF16_L2_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, BF16_L2SqrSIMD32_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP32_IP_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8_FP32_InnerProductSIMD16_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP32_Cosine_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8_FP32_CosineSIMD16_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP32_L2_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8_FP32_L2SqrSIMD16_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ4_SQ4_IP_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 64, SQ4_SQ4_InnerProductSIMD64_AVX2);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ4_SQ4_L2_implementation_AVX2(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 64, SQ4_SQ4_L2SqrSIMD64_AVX2);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_IP_implementation_AVX2(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_AVX2<false>, SQ8FP64Kernel::IP>(dim);
}

dist_func_t<double> Choose_SQ8FP64_L2_implementation_AVX2(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_AVX2<false>, SQ8FP64Kernel::L2>(dim);
}

dist_func_t<double> Choose_SQ8FP64_FP64_IP_implementation_AVX2(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_AVX2<false>, SQ8FP64Kernel::IPQuery>(dim);
}

dist_func_t<double> Choose_SQ8FP64_FP64_L2_implementation_AVX2(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_AVX2<false>, SQ8FP64Kernel::L2Query>(dim);
}

dist_func_t<double> Choose_SQ8FP64_INT_IP_implementation_AVX2(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8FP64_INT_InnerProductSIMD32_AVX2);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_INT_L2_implementation_AVX2(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8FP64_INT_L2SqrSIMD32_AVX2);
    return ret_dist_func;
}

static int sq8DotAVX2(const uint8_t *a, const uint8_t *b, size_t dim) {
    return SQ8CodeSums_AVX2<SQ8FP64Kernel::IP>(a, b, dim, dim % 32).ab;
}

#ifdef OPT_AVX_VNNI
// VPDPBUSD takes a signed second operand. Compute a * (b - 128) - a * (-128) exactly.
__attribute__((target("avxvnni"))) static int sq8DotVNNI(const uint8_t *x, const uint8_t *y,
                                                         size_t dim) {
    const __m256i bias = _mm256_set1_epi8(-128);
    __m256i dot[4] = {}, correction[4] = {};
    for (size_t i = 0; i < dim; i += 128) {
#pragma GCC unroll 4
        for (size_t j = 0; j < 4; ++j) {
            const auto a = load_unaligned<__m256i>(x + i + j * 32);
            const auto b = load_unaligned<__m256i>(y + i + j * 32);
            dot[j] = _mm256_dpbusd_avx_epi32(dot[j], a, _mm256_xor_si256(b, bias));
            correction[j] = _mm256_dpbusd_avx_epi32(correction[j], a, bias);
            // Keep both accumulators in place. GCC 12 otherwise copies each twice per step.
            asm("" : "+x"(dot[j]), "+x"(correction[j]));
        }
    }
    __m256i sum = {};
#pragma GCC unroll 4
    for (size_t j = 0; j < 4; ++j) {
        sum = _mm256_add_epi32(sum, _mm256_sub_epi32(dot[j], correction[j]));
    }
    return SQ8FP64_INT_ReduceAdd32_AVX2(sum);
}
#endif

template <VecSimMetric metric>
static dist_func_t<float> chooseSQ8AVX2(size_t dim) {
#ifdef OPT_AVX_VNNI
    if (dim % 128 == 0 && __builtin_cpu_supports("avxvnni")) {
        return quantized::sq8Distance<metric, sq8DotVNNI>;
    }
#endif
    return quantized::sq8Distance<metric, sq8DotAVX2>;
}

dist_func_t<float> Choose_SQ8_SQ8_IP_implementation_AVX2(size_t dim) {
    return chooseSQ8AVX2<VecSimMetric_IP>(dim);
}

dist_func_t<float> Choose_SQ8_SQ8_L2_implementation_AVX2(size_t dim) {
    return chooseSQ8AVX2<VecSimMetric_L2>(dim);
}

#include "implementation_chooser_cleanup.h"

} // namespace spaces

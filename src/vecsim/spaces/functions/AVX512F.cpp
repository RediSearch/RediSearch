/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "AVX512F.h"
#include "vecsim/spaces/IP/IP_AVX512F_TQ.h"

#include "vecsim/spaces/L2/L2_AVX512F_FP16.h"
#include "vecsim/spaces/L2/L2_AVX512F_FP32.h"
#include "vecsim/spaces/L2/L2_AVX512F_FP64.h"
#include "vecsim/spaces/L2/L2_AVX512F_SQ8_FP16.h"

#include "vecsim/spaces/IP/IP_AVX512F_FP16.h"
#include "vecsim/spaces/IP/IP_AVX512F_FP32.h"
#include "vecsim/spaces/IP/IP_AVX512F_FP64.h"
#include "vecsim/spaces/IP/IP_AVX512F_SQ8_FP16.h"
#include "vecsim/spaces/sq8_fp64_simd.h"

namespace spaces {

#include "implementation_chooser.h"

dist_func_t<float> Choose_FP32_IP_implementation_AVX512F(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, FP32_InnerProductSIMD16_AVX512);
    return ret_dist_func;
}

dist_func_t<double> Choose_FP64_IP_implementation_AVX512F(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, FP64_InnerProductSIMD8_AVX512);
    return ret_dist_func;
}

dist_func_t<float> Choose_FP32_L2_implementation_AVX512F(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, FP32_L2SqrSIMD16_AVX512);
    return ret_dist_func;
}

dist_func_t<double> Choose_FP64_L2_implementation_AVX512F(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, FP64_L2SqrSIMD8_AVX512);
    return ret_dist_func;
}

dist_func_t<float> Choose_FP16_IP_implementation_AVX512F(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, FP16_InnerProductSIMD32_AVX512);
    return ret_dist_func;
}

dist_func_t<float> Choose_FP16_L2_implementation_AVX512F(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, FP16_L2SqrSIMD32_AVX512);
    return ret_dist_func;
}

// SQ8↔FP16 kernels only use AVX-512F (cvtph_ps + FMA), so they register here rather than under
// the VNNI tier — CPUs with AVX-512F but no VNNI (Skylake-X, some Cascade Lake variants) can use
// these kernels.
dist_func_t<float> Choose_SQ8_FP16_IP_implementation_AVX512F(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, SQ8_FP16_InnerProductSIMD16_AVX512F);
    return ret_dist_func;
}
dist_func_t<float> Choose_SQ8_FP16_Cosine_implementation_AVX512F(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, SQ8_FP16_CosineSIMD16_AVX512F);
    return ret_dist_func;
}
dist_func_t<float> Choose_SQ8_FP16_L2_implementation_AVX512F(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 16, SQ8_FP16_L2SqrSIMD16_AVX512F);
    return ret_dist_func;
}

struct SQ8FP64Ops_AVX512F {
    using vec = __m512d;
    static constexpr size_t lanes = 8;
    static vec zero() { return _mm512_setzero_pd(); }
    static vec set1(double value) { return _mm512_set1_pd(value); }
    static vec loadu(const double *values) { return _mm512_loadu_pd(values); }
    static vec codes(const uint8_t *codes) {
        const __m128i bytes = _mm_loadl_epi64(reinterpret_cast<const __m128i *>(codes));
        return _mm512_cvtepi32_pd(_mm256_cvtepu8_epi32(bytes));
    }
    static vec add(vec a, vec b) { return _mm512_add_pd(a, b); }
    static vec sub(vec a, vec b) { return _mm512_sub_pd(a, b); }
    static vec mul(vec a, vec b) { return _mm512_mul_pd(a, b); }
    static vec madd(vec a, vec b, vec c) { return _mm512_fmadd_pd(a, b, c); }
    template <size_t n>
    static vec keepFirst(vec v) {
        return _mm512_maskz_mov_pd(static_cast<__mmask8>((1U << n) - 1), v);
    }
    static double reduce(vec v) { return _mm512_reduce_add_pd(v); }
};

dist_func_t<double> Choose_SQ8FP64_IP_implementation_AVX512F(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_AVX512F, SQ8FP64Kernel::IP>(dim);
}

dist_func_t<double> Choose_SQ8FP64_L2_implementation_AVX512F(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_AVX512F, SQ8FP64Kernel::L2>(dim);
}

dist_func_t<double> Choose_SQ8FP64_FP64_IP_implementation_AVX512F(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_AVX512F, SQ8FP64Kernel::IPQuery>(dim);
}

dist_func_t<double> Choose_SQ8FP64_FP64_L2_implementation_AVX512F(size_t dim) {
    return ChooseSQ8FP64<SQ8FP64Ops_AVX512F, SQ8FP64Kernel::L2Query>(dim);
}

#include "implementation_chooser_cleanup.h"

tq_packed_dot_t Choose_TQ_FP32_IP_implementation_AVX512F(unsigned bits) {
    namespace tq = vecsim::quantization::turboquant_detail;
    return bits == 2 ? tq::packedDotAVX512<2> : tq::packedDotAVX512<3>;
}

tq_packed_pair_dot_t Choose_TQ_TQ_IP_implementation_AVX512F(unsigned bits) {
    namespace tq = vecsim::quantization::turboquant_detail;
    return bits == 2 ? tq::packedPairDotAVX512<2> : tq::packedPairDotAVX512<3>;
}

} // namespace spaces

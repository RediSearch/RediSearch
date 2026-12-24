/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "AVX2_FMA.h"
#include "vecsim/spaces/IP/IP_AVX2_FMA_TQ.h"
#include "vecsim/spaces/L2/L2_AVX2_FMA_SQ8_FP32.h"
#include "vecsim/spaces/IP/IP_AVX2_FMA_SQ8_FP32.h"
#include "vecsim/spaces/IP/IP_AVX2_FMA_SQ4_FP32.h"
#include "vecsim/spaces/L2/L2_AVX2_FMA_SQ4_FP32.h"
#include "vecsim/spaces/IP/IP_AVX2_FMA_SQ8FP64.h"
#include "vecsim/spaces/L2/L2_AVX2_FMA_SQ8FP64.h"

namespace spaces {

#include "implementation_chooser.h"
// FMA optimized implementations
dist_func_t<float> Choose_SQ8_FP32_IP_implementation_AVX2_FMA(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8_FP32_InnerProductSIMD16_AVX2_FMA);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ8_FP32_Cosine_implementation_AVX2_FMA(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8_FP32_CosineSIMD16_AVX2_FMA);
    return ret_dist_func;
}
dist_func_t<float> Choose_SQ8_FP32_L2_implementation_AVX2_FMA(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ8_FP32_L2SqrSIMD16_AVX2_FMA);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ4_FP32_IP_implementation_AVX2_FMA(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ4_FP32_InnerProductSIMD32_AVX2_FMA);
    return ret_dist_func;
}

dist_func_t<float> Choose_SQ4_FP32_L2_implementation_AVX2_FMA(size_t dim) {
    dist_func_t<float> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 32, SQ4_FP32_L2SqrSIMD32_AVX2_FMA);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_IP_implementation_AVX2_FMA(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 8, SQ8FP64_InnerProductSIMD8_AVX2_FMA);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_L2_implementation_AVX2_FMA(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 8, SQ8FP64_L2SqrSIMD8_AVX2_FMA);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_FP64_IP_implementation_AVX2_FMA(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 8, SQ8FP64_FP64_InnerProductSIMD8_AVX2_FMA);
    return ret_dist_func;
}

dist_func_t<double> Choose_SQ8FP64_FP64_L2_implementation_AVX2_FMA(size_t dim) {
    dist_func_t<double> ret_dist_func;
    CHOOSE_IMPLEMENTATION(ret_dist_func, dim, 8, SQ8FP64_FP64_L2SqrSIMD8_AVX2_FMA);
    return ret_dist_func;
}

#include "implementation_chooser_cleanup.h"

tq_packed_dot_t Choose_TQ_FP32_IP_implementation_AVX2_FMA(unsigned bits) {
    namespace tq = vecsim::quantization::turboquant_detail;
    return bits == 2 ? tq::packedDotAVX2<2> : tq::packedDotAVX2<3>;
}

tq_packed_pair_dot_t Choose_TQ_TQ_IP_implementation_AVX2_FMA(unsigned bits) {
    namespace tq = vecsim::quantization::turboquant_detail;
    return bits == 2 ? tq::packedPairDotAVX2<2> : tq::packedPairDotAVX2<3>;
}

} // namespace spaces

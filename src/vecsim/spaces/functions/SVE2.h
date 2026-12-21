/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include "vecsim/spaces/spaces.h"

namespace spaces {

dist_func_t<float> Choose_FP32_IP_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_FP32_L2_implementation_SVE2(size_t dim);

dist_func_t<float> Choose_FP16_IP_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_FP16_L2_implementation_SVE2(size_t dim);

dist_func_t<double> Choose_FP64_IP_implementation_SVE2(size_t dim);
dist_func_t<double> Choose_FP64_L2_implementation_SVE2(size_t dim);

dist_func_t<float> Choose_INT8_L2_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_INT8_Cosine_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_INT8_IP_implementation_SVE2(size_t dim);

dist_func_t<float> Choose_UINT8_L2_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_UINT8_Cosine_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_UINT8_IP_implementation_SVE2(size_t dim);

dist_func_t<float> Choose_SQ8_FP32_IP_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_SQ8_FP32_Cosine_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_SQ8_FP32_L2_implementation_SVE2(size_t dim);

// SQ4 storage with an FP32 query
dist_func_t<float> Choose_SQ4_FP32_IP_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_SQ4_FP32_L2_implementation_SVE2(size_t dim);

// SQ4-to-SQ4 distance functions (both vectors are SQ4 quantized with precomputed sum)
dist_func_t<float> Choose_SQ4_SQ4_IP_implementation_SVE2(size_t dim);
// L2 by the stored-sum identity (see L2_SQ4_SQ4_GetDistFunc)
dist_func_t<float> Choose_SQ4_SQ4_L2_implementation_SVE2(size_t dim);

dist_func_t<float> Choose_SQ8_FP16_IP_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_SQ8_FP16_Cosine_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_SQ8_FP16_L2_implementation_SVE2(size_t dim);

// SQ8-to-SQ8 distance functions (both vectors are uint8 quantized)
dist_func_t<float> Choose_SQ8_SQ8_IP_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_SQ8_SQ8_Cosine_implementation_SVE2(size_t dim);
dist_func_t<float> Choose_SQ8_SQ8_L2_implementation_SVE2(size_t dim);

// FP64 SQ8 storage against FP64 SQ8 storage (SQ8FP64) or an FP64 query (SQ8FP64_FP64).
dist_func_t<double> Choose_SQ8FP64_IP_implementation_SVE2(size_t dim);
dist_func_t<double> Choose_SQ8FP64_L2_implementation_SVE2(size_t dim);
dist_func_t<double> Choose_SQ8FP64_FP64_IP_implementation_SVE2(size_t dim);
dist_func_t<double> Choose_SQ8FP64_FP64_L2_implementation_SVE2(size_t dim);

// FP64 SQ8 storage against FP64 SQ8 storage, from exact integer code sums. Valid up to
// UINT8_MAX_EXACT_SIMD_DIM.
dist_func_t<double> Choose_SQ8FP64_INT_IP_implementation_SVE2(size_t dim);
dist_func_t<double> Choose_SQ8FP64_INT_L2_implementation_SVE2(size_t dim);

} // namespace spaces

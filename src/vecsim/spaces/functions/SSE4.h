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

dist_func_t<float> Choose_SQ8_FP32_IP_implementation_SSE4(size_t dim);
dist_func_t<float> Choose_SQ8_FP32_Cosine_implementation_SSE4(size_t dim);
dist_func_t<float> Choose_SQ8_FP32_L2_implementation_SSE4(size_t dim);

// FP64 SQ8 storage against FP64 SQ8 storage (SQ8FP64) or an FP64 query (SQ8FP64_FP64).
dist_func_t<double> Choose_SQ8FP64_IP_implementation_SSE4(size_t dim);
dist_func_t<double> Choose_SQ8FP64_L2_implementation_SSE4(size_t dim);
dist_func_t<double> Choose_SQ8FP64_FP64_IP_implementation_SSE4(size_t dim);
dist_func_t<double> Choose_SQ8FP64_FP64_L2_implementation_SSE4(size_t dim);

dist_func_t<float> Choose_SQ8_SQ8_IP_implementation_SSE4(size_t dim);
inline constexpr auto Choose_SQ8_SQ8_Cosine_implementation_SSE4 =
    Choose_SQ8_SQ8_IP_implementation_SSE4;
dist_func_t<float> Choose_SQ8_SQ8_L2_implementation_SSE4(size_t dim);

} // namespace spaces

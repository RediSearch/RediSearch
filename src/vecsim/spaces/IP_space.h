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

struct TurboQuantKernels {
    tq_packed_dot_t query;
    tq_packed_pair_dot_t pair;
};

TurboQuantKernels GetTurboQuantKernels(unsigned bits, const void *arch_opt = nullptr);
// Packed SQ4 storage has no alignment requirement, including its metadata.
dist_func_t<float> IP_SQ4_FP32_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                           const void *arch_opt = nullptr);
dist_func_t<float> IP_SQ4_SQ4_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                          const void *arch_opt = nullptr);

// SQ8-FP32: asymmetric distance between FP32 query and SQ8 storage
dist_func_t<float> IP_SQ8_FP32_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                           const void *arch_opt = nullptr);
// SQ8-FP16: asymmetric distance between FP16 query and SQ8 storage
dist_func_t<float> IP_SQ8_FP16_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                           const void *arch_opt = nullptr);

dist_func_t<float> IP_FP32_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                       const void *arch_opt = nullptr);
dist_func_t<double> IP_FP64_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                        const void *arch_opt = nullptr);
// FP64 SQ8 storage against FP64 SQ8 storage. Cosine uses the IP functions. The blobs carry
// unaligned FP64 metadata, so the alignment hint is always 0.
dist_func_t<double> IP_SQ8FP64_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                           const void *arch_opt = nullptr);
// FP64 SQ8 storage against an FP64 query, with the same contract.
dist_func_t<double> IP_SQ8FP64_FP64_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                                const void *arch_opt = nullptr);
dist_func_t<float> IP_BF16_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                       const void *arch_opt = nullptr);
dist_func_t<float> IP_FP16_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                       const void *arch_opt = nullptr);
dist_func_t<float> IP_INT8_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                       const void *arch_opt = nullptr);
dist_func_t<float> Cosine_INT8_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                           const void *arch_opt = nullptr);
dist_func_t<float> IP_UINT8_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                        const void *arch_opt = nullptr);
dist_func_t<float> Cosine_UINT8_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                            const void *arch_opt = nullptr);
// SQ8-FP32: asymmetric cosine distance between FP32 query and SQ8 storage
dist_func_t<float> Cosine_SQ8_FP32_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                               const void *arch_opt = nullptr);
// SQ8-FP16: asymmetric cosine distance between FP16 query and SQ8 storage
dist_func_t<float> Cosine_SQ8_FP16_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                               const void *arch_opt = nullptr);
// SQ8-to-SQ8 distance functions (both vectors are uint8 quantized with precomputed sum)
dist_func_t<float> IP_SQ8_SQ8_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                          const void *arch_opt = nullptr);
dist_func_t<float> Cosine_SQ8_SQ8_GetDistFunc(size_t dim, unsigned char *alignment = nullptr,
                                              const void *arch_opt = nullptr);
} // namespace spaces

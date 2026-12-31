/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "vecsim/types/bfloat16.h"
#include "vecsim/types/float16.h"
#include "vecsim/types/sq8.h"
#include "vecsim/types/sq8_fp64.h"
#include "vecsim/types/sq4.h"
#include "vecsim/spaces/IP/IP.h"
#include "vecsim/spaces/L2/L2.h"
#include "vecsim/spaces/space_includes.h"
#include "vecsim/spaces/spaces.h"
#include "vecsim/spaces/IP_space.h"
#include "vecsim/spaces/L2_space.h"
#include "vecsim/spaces/normalize/normalize_naive.h"
#include "vecsim/spaces/sq8_fp64_integer.h"
#include "vecsim/spaces/functions/AVX512F_BW_VL_VNNI.h"
#include "vecsim/spaces/functions/AVX512F.h"
#include "vecsim/spaces/functions/AVX2_FMA.h"
#include "vecsim/spaces/functions/AVX2.h"
#include "vecsim/spaces/functions/SSE4.h"
#include "vecsim/spaces/functions/SVE2.h"
#include "vecsim/spaces/functions/SVE.h"
#include "vecsim/spaces/functions/NEON_DOTPROD.h"
#include "vecsim/spaces/functions/NEON.h"

#include <stdexcept>
namespace spaces {

// Set the distance function for a given data type, metric and dimension. The alignment hint is
// determined according to the chosen implementation and available optimizations.

template <>
dist_func_t<float> GetDistFunc<vecsim_types::bfloat16, float>(VecSimMetric metric, size_t dim,
                                                              unsigned char *alignment) {
    switch (metric) {
    case VecSimMetric_Cosine:
    case VecSimMetric_IP:
        return IP_BF16_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_BF16_GetDistFunc(dim, alignment);
    }
    throw std::invalid_argument("Invalid metric");
}

template <>
dist_func_t<float> GetDistFunc<vecsim_types::float16, float>(VecSimMetric metric, size_t dim,
                                                             unsigned char *alignment) {
    switch (metric) {
    case VecSimMetric_Cosine:
    case VecSimMetric_IP:
        return IP_FP16_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_FP16_GetDistFunc(dim, alignment);
    }
    throw std::invalid_argument("Invalid metric");
}

template <>
dist_func_t<float> GetDistFunc<float, float>(VecSimMetric metric, size_t dim,
                                             unsigned char *alignment) {
    switch (metric) {
    case VecSimMetric_Cosine:
    case VecSimMetric_IP:
        return IP_FP32_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_FP32_GetDistFunc(dim, alignment);
    }
    throw std::invalid_argument("Invalid metric");
}

template <>
dist_func_t<double> GetDistFunc<double, double>(VecSimMetric metric, size_t dim,
                                                unsigned char *alignment) {
    switch (metric) {
    case VecSimMetric_Cosine:
    case VecSimMetric_IP:
        return IP_FP64_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_FP64_GetDistFunc(dim, alignment);
    }
    throw std::invalid_argument("Invalid metric");
}

template <>
dist_func_t<float> GetDistFunc<int8_t, float>(VecSimMetric metric, size_t dim,
                                              unsigned char *alignment) {
    switch (metric) {
    case VecSimMetric_Cosine:
        return Cosine_INT8_GetDistFunc(dim, alignment);
    case VecSimMetric_IP:
        return IP_INT8_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_INT8_GetDistFunc(dim, alignment);
    }
    throw std::invalid_argument("Invalid metric");
}

template <>
dist_func_t<float> GetDistFunc<uint8_t, float>(VecSimMetric metric, size_t dim,
                                               unsigned char *alignment) {
    switch (metric) {
    case VecSimMetric_Cosine:
        return Cosine_UINT8_GetDistFunc(dim, alignment);
    case VecSimMetric_IP:
        return IP_UINT8_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_UINT8_GetDistFunc(dim, alignment);
    }
    throw std::invalid_argument("Invalid metric");
}

// All four kernels share the same floating-point tiers. Only stored pairs can use code sums.
template <SQ8FP64Kernel Kernel>
static dist_func_t<double> selectSQ8FP64(size_t dim, unsigned char *alignment,
                                         const void *arch_opt) {
    if (alignment) {
        *alignment = 0;
    }
    using K = SQ8FP64Kernel;
    constexpr auto choose = [](auto ip, auto ipQuery, auto l2, auto l2Query) {
        if constexpr (Kernel == K::IP) {
            return ip;
        } else if constexpr (Kernel == K::IPQuery) {
            return ipQuery;
        } else if constexpr (Kernel == K::L2) {
            return l2;
        } else {
            return l2Query;
        }
    };
#ifdef CPU_FEATURES_ARCH_AARCH64
    [[maybe_unused]] const auto features = getCpuOptimizationFeatures(arch_opt);
    [[maybe_unused]] constexpr bool stored = Kernel == K::IP || Kernel == K::L2;
    [[maybe_unused]] const bool exact = dim <= UINT8_MAX_EXACT_SIMD_DIM;
    // The SVE kernels predicate their tails, so they take any dim.
#ifdef OPT_SVE2
    if (features.sve2) {
        if constexpr (stored) {
            if (exact && dim >= SQ8FP64_INT_MIN_DIM_SVE) {
                return Kernel == K::IP ? Choose_SQ8FP64_INT_IP_implementation_SVE2(dim)
                                       : Choose_SQ8FP64_INT_L2_implementation_SVE2(dim);
            }
        }
        return choose(
            Choose_SQ8FP64_IP_implementation_SVE2, Choose_SQ8FP64_FP64_IP_implementation_SVE2,
            Choose_SQ8FP64_L2_implementation_SVE2, Choose_SQ8FP64_FP64_L2_implementation_SVE2)(dim);
    }
#endif
#ifdef OPT_SVE
    if (features.sve) {
        if constexpr (stored) {
            if (exact && dim >= SQ8FP64_INT_MIN_DIM_SVE) {
                return Kernel == K::IP ? Choose_SQ8FP64_INT_IP_implementation_SVE(dim)
                                       : Choose_SQ8FP64_INT_L2_implementation_SVE(dim);
            }
        }
        return choose(
            Choose_SQ8FP64_IP_implementation_SVE, Choose_SQ8FP64_FP64_IP_implementation_SVE,
            Choose_SQ8FP64_L2_implementation_SVE, Choose_SQ8FP64_FP64_L2_implementation_SVE)(dim);
    }
#endif
    // NEON has only two double lanes, which measured no faster than the scalar kernels, so
    // NEON-only CPUs keep SIMD for the integer kernels alone.
    if constexpr (stored) {
        if (exact) {
#ifdef OPT_NEON_DOTPROD
            if (dim >= SQ8FP64_INT_MIN_DIM_NEON_DOTPROD && features.asimddp) {
                return Kernel == K::IP ? Choose_SQ8FP64_INT_IP_implementation_NEON_DOTPROD(dim)
                                       : Choose_SQ8FP64_INT_L2_implementation_NEON_DOTPROD(dim);
            }
#endif
#ifdef OPT_NEON
            if (dim >= SQ8FP64_INT_MIN_DIM_NEON && features.asimd) {
                return Kernel == K::IP ? Choose_SQ8FP64_INT_IP_implementation_NEON(dim)
                                       : Choose_SQ8FP64_INT_L2_implementation_NEON(dim);
            }
#endif
        }
    }
#endif
#ifdef CPU_FEATURES_ARCH_X86_64
    [[maybe_unused]] const auto features = getCpuOptimizationFeatures(arch_opt);
    if constexpr (Kernel == K::IP || Kernel == K::L2) {
        if (dim <= UINT8_MAX_EXACT_SIMD_DIM) {
#ifdef OPT_AVX512_F_BW_VL_VNNI
            if (dim >= SQ8FP64_INT_MIN_DIM_VNNI && features.avx512f && features.avx512bw &&
                features.avx512vl && features.avx512vnni) {
                return Kernel == K::IP
                           ? Choose_SQ8FP64_INT_IP_implementation_AVX512F_BW_VL_VNNI(dim)
                           : Choose_SQ8FP64_INT_L2_implementation_AVX512F_BW_VL_VNNI(dim);
            }
#endif
#ifdef OPT_AVX2
            if (dim >= SQ8FP64_INT_MIN_DIM_AVX2 && features.avx2) {
                return Kernel == K::IP ? Choose_SQ8FP64_INT_IP_implementation_AVX2(dim)
                                       : Choose_SQ8FP64_INT_L2_implementation_AVX2(dim);
            }
#endif
        }
    }

    // The first load can overlap later elements, but must fit within the vector.
#ifdef OPT_AVX512F
    if (dim >= 8 && features.avx512f) {
        return choose(Choose_SQ8FP64_IP_implementation_AVX512F,
                      Choose_SQ8FP64_FP64_IP_implementation_AVX512F,
                      Choose_SQ8FP64_L2_implementation_AVX512F,
                      Choose_SQ8FP64_FP64_L2_implementation_AVX512F)(dim);
    }
#endif
#ifdef OPT_AVX2_FMA
    if (dim >= 4 && features.avx2 && features.fma3) {
        return choose(Choose_SQ8FP64_IP_implementation_AVX2_FMA,
                      Choose_SQ8FP64_FP64_IP_implementation_AVX2_FMA,
                      Choose_SQ8FP64_L2_implementation_AVX2_FMA,
                      Choose_SQ8FP64_FP64_L2_implementation_AVX2_FMA)(dim);
    }
#endif
#ifdef OPT_AVX2
    if (dim >= 4 && features.avx2) {
        return choose(
            Choose_SQ8FP64_IP_implementation_AVX2, Choose_SQ8FP64_FP64_IP_implementation_AVX2,
            Choose_SQ8FP64_L2_implementation_AVX2, Choose_SQ8FP64_FP64_L2_implementation_AVX2)(dim);
    }
#endif
#ifdef OPT_SSE4
    if (dim >= 2 && features.sse4_1) {
        return choose(
            Choose_SQ8FP64_IP_implementation_SSE4, Choose_SQ8FP64_FP64_IP_implementation_SSE4,
            Choose_SQ8FP64_L2_implementation_SSE4, Choose_SQ8FP64_FP64_L2_implementation_SSE4)(dim);
    }
#endif
#endif
    return choose(IP_SQ8FP64, IP_SQ8FP64_FP64, L2_SQ8FP64, L2_SQ8FP64_FP64);
}

dist_func_t<double> IP_SQ8FP64_GetDistFunc(size_t dim, unsigned char *alignment,
                                           const void *arch_opt) {
    return selectSQ8FP64<SQ8FP64Kernel::IP>(dim, alignment, arch_opt);
}

dist_func_t<double> IP_SQ8FP64_FP64_GetDistFunc(size_t dim, unsigned char *alignment,
                                                const void *arch_opt) {
    return selectSQ8FP64<SQ8FP64Kernel::IPQuery>(dim, alignment, arch_opt);
}

dist_func_t<double> L2_SQ8FP64_GetDistFunc(size_t dim, unsigned char *alignment,
                                           const void *arch_opt) {
    return selectSQ8FP64<SQ8FP64Kernel::L2>(dim, alignment, arch_opt);
}

dist_func_t<double> L2_SQ8FP64_FP64_GetDistFunc(size_t dim, unsigned char *alignment,
                                                const void *arch_opt) {
    return selectSQ8FP64<SQ8FP64Kernel::L2Query>(dim, alignment, arch_opt);
}

template <>
dist_func_t<double> GetDistFunc<vecsim_types::sq8_fp64, double>(VecSimMetric metric, size_t dim,
                                                                unsigned char *alignment) {
    switch (metric) {
    case VecSimMetric_Cosine:
    case VecSimMetric_IP:
        return IP_SQ8FP64_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_SQ8FP64_GetDistFunc(dim, alignment);
    }
    throw std::invalid_argument("Invalid metric");
}

template <>
dist_func_t<double> GetDistFunc<vecsim_types::sq8_fp64, double, double>(VecSimMetric metric,
                                                                        size_t dim,
                                                                        unsigned char *alignment) {
    switch (metric) {
    case VecSimMetric_Cosine:
    case VecSimMetric_IP:
        return IP_SQ8FP64_FP64_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_SQ8FP64_FP64_GetDistFunc(dim, alignment);
    }
    throw std::invalid_argument("Invalid metric");
}

template <>
dist_func_t<float> GetDistFunc<vecsim_types::sq8, float>(VecSimMetric metric, size_t dim,
                                                         unsigned char *alignment) {
    switch (metric) {
    case VecSimMetric_Cosine:
        return Cosine_SQ8_SQ8_GetDistFunc(dim, alignment);
    case VecSimMetric_IP:
        return IP_SQ8_SQ8_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_SQ8_SQ8_GetDistFunc(dim, alignment);
    }
    throw std::invalid_argument("Invalid metric");
}

template <>
dist_func_t<float> GetDistFunc<vecsim_types::sq8, float, float>(VecSimMetric metric, size_t dim,
                                                                unsigned char *alignment) {
    switch (metric) {
    case VecSimMetric_Cosine:
        return Cosine_SQ8_FP32_GetDistFunc(dim, alignment);
    case VecSimMetric_IP:
        return IP_SQ8_FP32_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_SQ8_FP32_GetDistFunc(dim, alignment);
    }
    throw std::invalid_argument("Invalid metric");
}

template <>
dist_func_t<float>
GetDistFunc<vecsim_types::sq8, float, vecsim_types::float16>(VecSimMetric metric, size_t dim,
                                                             unsigned char *alignment) {
    switch (metric) {
    case VecSimMetric_Cosine:
        return Cosine_SQ8_FP16_GetDistFunc(dim, alignment);
    case VecSimMetric_IP:
        return IP_SQ8_FP16_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_SQ8_FP16_GetDistFunc(dim, alignment);
    }
    throw std::invalid_argument("Invalid metric");
}

template <>
dist_func_t<float> GetDistFunc<vecsim_types::sq4, float>(VecSimMetric metric, size_t dim,
                                                         unsigned char *alignment) {
    if (alignment) {
        *alignment = 0;
    }
    switch (metric) {
    case VecSimMetric_IP:
        return IP_SQ4_SQ4_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_SQ4_SQ4_GetDistFunc(dim, alignment);
    default:
        throw std::invalid_argument("SQ4 supports only IP and L2 metrics");
    }
}

template <>
dist_func_t<float> GetDistFunc<vecsim_types::sq4, float, float>(VecSimMetric metric, size_t dim,
                                                                unsigned char *alignment) {
    if (alignment) {
        *alignment = 0;
    }
    switch (metric) {
    case VecSimMetric_IP:
        return IP_SQ4_FP32_GetDistFunc(dim, alignment);
    case VecSimMetric_L2:
        return L2_SQ4_FP32_GetDistFunc(dim, alignment);
    default:
        throw std::invalid_argument("SQ4 supports only IP and L2 metrics");
    }
}

template <>
normalizeVector_f<float> GetNormalizeFunc<float>(void) {
    return normalizeVector_imp<float>;
}

template <>
normalizeVector_f<double> GetNormalizeFunc<double>(void) {
    return normalizeVector_imp<double>;
}

template <>
normalizeVector_f<vecsim_types::bfloat16> GetNormalizeFunc<vecsim_types::bfloat16>(void) {
    if (is_little_endian()) {
        return bfloat16_normalizeVector<true>;
    } else {
        return bfloat16_normalizeVector<false>;
    }
}

template <>
normalizeVector_f<vecsim_types::float16> GetNormalizeFunc<vecsim_types::float16>(void) {
    return float16_normalizeVector;
}

/** The returned function computes the norm and stores it at the end of the given vector */
template <>
normalizeVector_f<int8_t> GetNormalizeFunc<int8_t>(void) {
    return integer_normalizeVector<int8_t>;
}
template <>
normalizeVector_f<uint8_t> GetNormalizeFunc<uint8_t>(void) {
    return integer_normalizeVector<uint8_t>;
}

} // namespace spaces

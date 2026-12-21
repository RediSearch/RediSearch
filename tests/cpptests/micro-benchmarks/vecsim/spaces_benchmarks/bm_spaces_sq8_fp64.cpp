/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include <cstring>
#include <vector>
#include "bm_spaces.h"
#include "vecsim/spaces/sq8_fp64.h"
#include "vecsim/types/sq8_fp64.h"

using sq8_fp64 = vecsim_types::sq8_fp64;

// FP64 SQ8 storage blobs (codes, then FP64 min and delta) against another blob (SQ8FP64) or an
// FP64 query (SQ8FP64_FP64).
template <bool Query>
class BM_VecSimSpaces_SQ8FP64_Base : public benchmark::Fixture {
protected:
    std::mt19937 rng;
    size_t dim;
    std::vector<uint8_t> left;
    std::vector<uint8_t> right;
    const void *v1;
    const void *v2;

    std::vector<uint8_t> storedBlob() {
        std::uniform_int_distribution<int> code(0, 255);
        std::uniform_real_distribution<double> offset(-1.0, 1.0);
        std::uniform_real_distribution<double> step(1e-3, 1e-2);
        std::vector<uint8_t> blob(sq8_fp64::storage_bytes_count<VecSimMetric_L2>(dim));
        for (size_t i = 0; i < dim; ++i) {
            blob[i] = code(rng);
        }
        const double metadata[] = {offset(rng), step(rng)};
        std::memcpy(blob.data() + dim, metadata, sizeof(metadata));
        return blob;
    }

public:
    BM_VecSimSpaces_SQ8FP64_Base() { rng.seed(47); }

    void SetUp(const ::benchmark::State &state) {
        dim = state.range(0);
        left = storedBlob();
        if constexpr (Query) {
            std::uniform_real_distribution<double> value(-1.0, 1.0);
            std::vector<double> query(dim);
            for (auto &element : query) {
                element = value(rng);
            }
            right.resize(dim * sizeof(double));
            std::memcpy(right.data(), query.data(), right.size());
        } else {
            right = storedBlob();
        }
        v1 = left.data();
        v2 = right.data();
    }
    void TearDown(const ::benchmark::State &state) {}
};

class BM_VecSimSpaces_SQ8FP64 : public BM_VecSimSpaces_SQ8FP64_Base<false> {};
class BM_VecSimSpaces_SQ8FP64_FP64 : public BM_VecSimSpaces_SQ8FP64_Base<true> {};

#define INITIALIZE_SQ8FP64_BENCHMARKS(arch, supported)                                             \
    INITIALIZE_BENCHMARKS_SET_L2_IP(BM_VecSimSpaces_SQ8FP64, SQ8FP64, arch, 16, supported);        \
    INITIALIZE_BENCHMARKS_SET_L2_IP(BM_VecSimSpaces_SQ8FP64_FP64, SQ8FP64_FP64, arch, 16, supported)

#ifdef CPU_FEATURES_ARCH_AARCH64
cpu_features::Aarch64Features opt = cpu_features::GetAarch64Info().features;

#ifdef OPT_NEON
bool neon_supported = opt.asimd;
INITIALIZE_SQ8FP64_BENCHMARKS(NEON, neon_supported);
#endif
#ifdef OPT_SVE
bool sve_supported = opt.sve;
INITIALIZE_SQ8FP64_BENCHMARKS(SVE, sve_supported);
#endif
#endif // AARCH64

#ifdef CPU_FEATURES_ARCH_X86_64
cpu_features::X86Features opt = cpu_features::GetX86Info().features;

#ifdef OPT_AVX512F
bool avx512f_supported = opt.avx512f;
INITIALIZE_SQ8FP64_BENCHMARKS(AVX512F, avx512f_supported);
#endif
#ifdef OPT_AVX2_FMA
bool avx2_fma3_supported = opt.avx2 && opt.fma3;
INITIALIZE_SQ8FP64_BENCHMARKS(AVX2_FMA, avx2_fma3_supported);
#endif
#endif // x86_64

// The naive benchmark macro calls <type_prefix>_<metric>; these name the scalar kernels that way.
// The extra dimensions match the SIMD exact-chunk and high-dim runs for a direct speedup.
static double SQ8FP64_InnerProduct(const void *a, const void *b, size_t dim) {
    return spaces::IP_SQ8FP64(a, b, dim);
}
static double SQ8FP64_L2Sqr(const void *a, const void *b, size_t dim) {
    return spaces::L2_SQ8FP64(a, b, dim);
}
static double SQ8FP64_FP64_InnerProduct(const void *a, const void *b, size_t dim) {
    return spaces::IP_SQ8FP64_FP64(a, b, dim);
}
static double SQ8FP64_FP64_L2Sqr(const void *a, const void *b, size_t dim) {
    return spaces::L2_SQ8FP64_FP64(a, b, dim);
}

INITIALIZE_NAIVE_BM(BM_VecSimSpaces_SQ8FP64, SQ8FP64, InnerProduct, 16)->Arg(512)->Arg(960);
INITIALIZE_NAIVE_BM(BM_VecSimSpaces_SQ8FP64, SQ8FP64, L2Sqr, 16)->Arg(512)->Arg(960);
INITIALIZE_NAIVE_BM(BM_VecSimSpaces_SQ8FP64_FP64, SQ8FP64_FP64, InnerProduct, 16)
    ->Arg(512)
    ->Arg(960);
INITIALIZE_NAIVE_BM(BM_VecSimSpaces_SQ8FP64_FP64, SQ8FP64_FP64, L2Sqr, 16)->Arg(512)->Arg(960);

BENCHMARK_MAIN();

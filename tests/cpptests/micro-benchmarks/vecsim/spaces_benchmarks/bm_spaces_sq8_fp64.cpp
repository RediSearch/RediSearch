/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include <cstring>
#include <numeric>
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
            // The query's sum follows its values, as the IP query kernels expect.
            query.push_back(std::accumulate(query.begin(), query.end(), 0.0));
            right.resize(query.size() * sizeof(double));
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

// Dimensions of the FP64 disk workloads, for comparison with the scalar run below and with the
// SQ8_FP32 exact-chunk runs at 16, 64, 256 and 1024. AVX512F needs at least 8 elements.
#define SQ8FP64_WORKLOAD_DIMS(bm) bm->Arg(8)->Arg(16)->Arg(128)->Arg(768)->Arg(1536)

#define INITIALIZE_SQ8FP64_METRIC(bm_class, type_prefix, arch, metric, supported)                  \
    INITIALIZE_BENCHMARKS_SET_##metric(bm_class, type_prefix, arch, 16, supported);                \
    SQ8FP64_WORKLOAD_DIMS(INITIALIZE_BM(bm_class, type_prefix, arch, metric, workload, supported))

#define INITIALIZE_SQ8FP64_BENCHMARKS(arch, supported)                                             \
    INITIALIZE_SQ8FP64_METRIC(BM_VecSimSpaces_SQ8FP64, SQ8FP64, arch, L2, supported);              \
    INITIALIZE_SQ8FP64_METRIC(BM_VecSimSpaces_SQ8FP64, SQ8FP64, arch, IP, supported);              \
    INITIALIZE_SQ8FP64_METRIC(BM_VecSimSpaces_SQ8FP64_FP64, SQ8FP64_FP64, arch, L2, supported);    \
    INITIALIZE_SQ8FP64_METRIC(BM_VecSimSpaces_SQ8FP64_FP64, SQ8FP64_FP64, arch, IP, supported)

// Stored-to-stored kernels from exact integer code sums. Some reload the last full block for
// their tail, so every run here has at least one block of codes (block is 16, 32 or 64).
#define INITIALIZE_SQ8FP64_INT_METRIC(arch, metric, block, supported)                              \
    INITIALIZE_BENCHMARKS_SET_##metric(BM_VecSimSpaces_SQ8FP64, SQ8FP64_INT, arch, block,          \
                                       supported);                                                 \
    INITIALIZE_BM(BM_VecSimSpaces_SQ8FP64, SQ8FP64_INT, arch, metric, workload, supported)         \
        ->Arg(32)                                                                                  \
        ->Arg(64)                                                                                  \
        ->Arg(128)                                                                                 \
        ->Arg(768)                                                                                 \
        ->Arg(1536)

#define INITIALIZE_SQ8FP64_INT_BENCHMARKS(arch, block, supported)                                  \
    INITIALIZE_SQ8FP64_INT_METRIC(arch, L2, block, supported);                                     \
    INITIALIZE_SQ8FP64_INT_METRIC(arch, IP, block, supported)

#ifdef CPU_FEATURES_ARCH_AARCH64
cpu_features::Aarch64Features opt = cpu_features::GetAarch64Info().features;

#ifdef OPT_SVE2
bool sve2_supported = opt.sve2;
INITIALIZE_SQ8FP64_BENCHMARKS(SVE2, sve2_supported);
INITIALIZE_SQ8FP64_INT_BENCHMARKS(SVE2, 16, sve2_supported);
#endif
#ifdef OPT_SVE
bool sve_supported = opt.sve;
INITIALIZE_SQ8FP64_BENCHMARKS(SVE, sve_supported);
INITIALIZE_SQ8FP64_INT_BENCHMARKS(SVE, 16, sve_supported);
#endif
#ifdef OPT_NEON
bool neon_supported = opt.asimd;
INITIALIZE_SQ8FP64_BENCHMARKS(NEON, neon_supported);
INITIALIZE_SQ8FP64_INT_BENCHMARKS(NEON, 16, neon_supported);
#endif
#ifdef OPT_NEON_DOTPROD
bool neon_dotprod_supported = opt.asimddp;
INITIALIZE_SQ8FP64_INT_BENCHMARKS(NEON_DOTPROD, 32, neon_dotprod_supported);
#endif
#endif // AARCH64

#ifdef CPU_FEATURES_ARCH_X86_64
cpu_features::X86Features opt = cpu_features::GetX86Info().features;

#ifdef OPT_AVX512_F_BW_VL_VNNI
bool avx512_bw_vl_vnni_supported = opt.avx512f && opt.avx512bw && opt.avx512vl && opt.avx512vnni;
INITIALIZE_SQ8FP64_INT_BENCHMARKS(AVX512F_BW_VL_VNNI, 64, avx512_bw_vl_vnni_supported);
#endif
#ifdef OPT_AVX512F
bool avx512f_supported = opt.avx512f;
INITIALIZE_SQ8FP64_BENCHMARKS(AVX512F, avx512f_supported);
#endif
#ifdef OPT_AVX2_FMA
bool avx2_fma3_supported = opt.avx2 && opt.fma3;
INITIALIZE_SQ8FP64_BENCHMARKS(AVX2_FMA, avx2_fma3_supported);
#endif
#ifdef OPT_AVX2
bool avx2_supported = opt.avx2;
INITIALIZE_SQ8FP64_BENCHMARKS(AVX2, avx2_supported);
INITIALIZE_SQ8FP64_INT_BENCHMARKS(AVX2, 32, avx2_supported);
#endif
#ifdef OPT_SSE4
bool sse4_supported = opt.sse4_1;
INITIALIZE_SQ8FP64_BENCHMARKS(SSE4, sse4_supported);
#endif
#endif // x86_64

// The naive benchmark macro calls <type_prefix>_<metric>; these name the scalar kernels that way.
// The extra dimensions match the SIMD exact-chunk, high-dim and workload runs for a direct speedup.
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

INITIALIZE_NAIVE_BM(BM_VecSimSpaces_SQ8FP64, SQ8FP64, InnerProduct, 16)
    ->Arg(512)
    ->Arg(960)
    ->Arg(4)
    ->Arg(8)
    ->Arg(128)
    ->Arg(768)
    ->Arg(1536);
INITIALIZE_NAIVE_BM(BM_VecSimSpaces_SQ8FP64, SQ8FP64, L2Sqr, 16)
    ->Arg(512)
    ->Arg(960)
    ->Arg(4)
    ->Arg(8)
    ->Arg(128)
    ->Arg(768)
    ->Arg(1536);
INITIALIZE_NAIVE_BM(BM_VecSimSpaces_SQ8FP64_FP64, SQ8FP64_FP64, InnerProduct, 16)
    ->Arg(512)
    ->Arg(960)
    ->Arg(4)
    ->Arg(8)
    ->Arg(128)
    ->Arg(768)
    ->Arg(1536);
INITIALIZE_NAIVE_BM(BM_VecSimSpaces_SQ8FP64_FP64, SQ8FP64_FP64, L2Sqr, 16)
    ->Arg(512)
    ->Arg(960)
    ->Arg(4)
    ->Arg(8)
    ->Arg(128)
    ->Arg(768)
    ->Arg(1536);

BENCHMARK_MAIN();

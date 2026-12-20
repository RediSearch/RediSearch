/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "gtest/gtest.h"
#include "vecsim/algorithms/hnsw/hnsw_single.h"
#include "vecsim/algorithms/hnsw/hnsw_tiered.h"
#include "vecsim/index_factories/hnsw_factory.h"
#include "vecsim/index_factories/tiered_factory.h"
#include "vecsim/quantization/turboquant_components.h"
#include "vecsim/quantization/turboquant_kernels.h"
#include "vecsim/spaces/IP_space.h"
#include "vecsim/spaces/functions/AVX2_FMA.h"
#include "vecsim/spaces/functions/AVX512F.h"
#include "vecsim/vec_sim.h"
#include "mock_thread_pool.h"
#include "unit_test_utils.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cfloat>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <iterator>
#include <memory>
#include <new>
#include <random>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

using namespace vecsim::quantization;

// Friend of HNSWIndex and TieredHNSWIndex, for typed inspection in the tests below.
class TurboQuantTest : public ::testing::TestWithParam<unsigned> {
protected:
    static void expectSelectedKernels(const TurboQuant &codec, unsigned bits) {
        const auto expected = spaces::GetTurboQuantKernels(bits);
        EXPECT_EQ(codec.kernels_.query, expected.query);
        EXPECT_EQ(codec.kernels_.pair, expected.pair);
    }

    template <typename DataType = float, typename DistType = float>
    static const TurboQuant &codecOf(const HNSWIndex<DataType, DistType> *index) {
        const auto *codec = GetTurboQuantCodec(index->getIndexCalculator());
        if (!codec)
            throw std::runtime_error("Expected a TurboQuant index");
        return *codec;
    }
    static size_t scaleOffset(const TurboQuant &codec) {
        return codec.storedFieldOffset(TurboQuant::SCALE);
    }
    template <typename DataType>
    static void runTieredTrainingSequence(unsigned bits, VecSimWriteMode mode, VecSimMetric metric,
                                          std::vector<float> &fitted);
    template <typename DataType = float, typename DistType = float>
    static HNSWIndex<DataType, DistType> *backendOf(VecSimIndex *index) {
        return dynamic_cast<TieredHNSWIndex<DataType, DistType> *>(index)->getHNSWIndex();
    }
};

namespace {
using IndexOwner = std::unique_ptr<VecSimIndex, decltype(&VecSimIndex_Free)>;

HNSWParams parameters(unsigned bits, size_t dim, const float *mean = nullptr) {
    return {.type = VecSimType_FLOAT32,
            .dim = dim,
            .metric = VecSimMetric_IP,
            .multi = false,
            .blockSize = 8,
            .M = 8,
            .efConstruction = 64,
            .efRuntime = 128,
            .quantType = bits == 2 ? VecSimQuant_TQ2 : VecSimQuant_TQ3,
            .quantParams = mean};
}
double unalignedDouble(const void *data, size_t offset) {
    double value;
    std::memcpy(&value, static_cast<const char *>(data) + offset, sizeof(value));
    return value;
}
std::vector<float> gaussianVector(size_t dim, uint32_t seed, float scale = 1.0f) {
    std::mt19937 rng(seed); // NOSONAR(S2245) test data
    std::normal_distribution<float> normal(0.0f, scale);
    std::vector<float> values(dim);
    for (float &value : values)
        value = normal(rng);
    return values;
}
std::vector<float> applyRotation(const TurboQuantRotation &rotation, const std::vector<float> &x) {
    std::vector<float> out(x.size()), scratch(x.size());
    rotation.apply(x.data(), out.data(), scratch.data());
    return out;
}
// An independent bit reader and decoded-score references, including the mean terms.
std::vector<double> decoded(const TurboQuant &quantizer, const void *blob) {
    const auto *bytes = static_cast<const unsigned char *>(blob);
    std::vector<double> values(quantizer.dim());
    const double scale = unalignedDouble(blob, (quantizer.dim() * quantizer.bits() + 7) / 8);
    for (size_t i = 0; i < values.size(); ++i) {
        unsigned code = 0;
        for (unsigned b = 0; b < quantizer.bits(); ++b) {
            const size_t bit = i * quantizer.bits() + b;
            code |= ((bytes[bit / 8] >> (bit % 8)) & 1) << b;
        }
        values[i] = double(scale) * quantizer.centroids()[code];
    }
    return values;
}
double queryReference(const TurboQuant &quantizer, const void *blob,
                      const std::vector<float> &query) {
    const auto values = decoded(quantizer, blob);
    const auto mean = quantizer.biasMean();
    const auto rotated = applyRotation(quantizer.rotation(), query);
    const std::vector<float> mean_vector(mean.begin(), mean.end());
    const auto rotated_mean = applyRotation(quantizer.rotation(), mean_vector);
    double query_mean = 0, mean_squared = 0, decoded_query = 0, decoded_mean = 0;
    for (size_t i = 0; i < quantizer.dim(); ++i) {
        query_mean += double(mean[i]) * query[i];
        mean_squared += double(mean[i]) * mean[i];
        decoded_query += values[i] * rotated[i];
        decoded_mean += values[i] * rotated_mean[i];
    }
    const double input_mean = unalignedDouble(blob, quantizer.storageBytes() - sizeof(double));
    const double projection = mean_squared == 0 ? 0 : query_mean / mean_squared;
    const double score = 1 - decoded_query + projection * (decoded_mean - input_mean);
    return score;
}
double graphReference(const TurboQuant &quantizer, const void *a, const void *b) {
    const auto x = decoded(quantizer, a), y = decoded(quantizer, b);
    double inner = 0, mean_squared = 0;
    for (size_t i = 0; i < quantizer.dim(); ++i) {
        inner += x[i] * y[i];
        mean_squared += double(quantizer.biasMean()[i]) * quantizer.biasMean()[i];
    }
    return 1 -
           (inner - mean_squared + unalignedDouble(a, quantizer.storageBytes() - sizeof(double)) +
            unalignedDouble(b, quantizer.storageBytes() - sizeof(double)));
}
// Independent double-precision reference of the documented transform: explicit Sylvester
// Hadamard entries (-1)^popcount(i & j) / sqrt(block), no butterflies.
std::vector<double> referenceRotation(const TurboQuantRotation &rotation,
                                      const std::vector<float> &x) {
    const size_t dim = rotation.dim(), block = rotation.block();
    std::vector<double> current(x.begin(), x.end()), next(dim);
    for (unsigned round = 0; round < TurboQuantRotation::kRounds; ++round) {
        if (round > 0) {
            const auto *permutation = rotation.permutations().data() + (round - 1) * dim;
            for (size_t i = 0; i < dim; ++i)
                next[i] = current[permutation[i]];
            current.swap(next);
        }
        const auto *signs = rotation.scaledSigns().data() + round * dim;
        for (size_t i = 0; i < dim; ++i)
            current[i] *= signs[i] < 0 ? -1.0 : 1.0;
        for (size_t start = 0; start < dim; start += block) {
            for (size_t i = 0; i < block; ++i) {
                double sum = 0;
                for (size_t j = 0; j < block; ++j)
                    sum += (std::popcount(uint64_t(i & j)) % 2 ? -1.0 : 1.0) * current[start + j];
                next[start + i] = sum / std::sqrt(double(block));
            }
        }
        current.swap(next);
    }
    return current;
}
std::shared_ptr<TurboQuant> newCodec(const std::shared_ptr<VecSimAllocator> &allocator, size_t dim,
                                     unsigned bits = 2, uint64_t seed = kTurboQuantSeed) {
    std::vector<float> mean(dim, 0.0f);
    return std::allocate_shared<TurboQuant>(VecsimSTLAllocator<TurboQuant>(allocator), allocator,
                                            dim, bits, seed, std::span<const float>(mean));
}
struct WriteModeGuard {
    VecSimWriteMode previous = VecSimIndexInterface::asyncWriteMode;
    ~WriteModeGuard() { VecSim_SetWriteMode(previous); }
};
struct TestPool : tieredIndexMock {
    TestPool() : tieredIndexMock(0) {}
    ~TestPool() {
        while (!jobQ.empty())
            thread_iteration();
        reset_ctx(); // The mock destructor otherwise dereferences an empty index context.
    }
};
VecSimIndex *newTiered(TestPool &pool, VecSimParams &primary, size_t training_size) {
    TieredIndexParams params{
        .jobQueue = &pool.jobQ,
        .jobQueueCtx = pool.ctx,
        .submitCb = tieredIndexMock::submit_callback,
        .flatBufferLimit = 1,
        .primaryIndexParams = &primary,
        .specificParams = {TieredHNSWParams{.QuantNormalizationSetSize = training_size}}};
    auto *index = TieredFactory::NewIndex(&params);
    pool.ctx->index_strong_ref = std::shared_ptr<VecSimIndex>(index, VecSimIndex_Free);
    return index;
}
} // namespace

TEST_P(TurboQuantTest, EncodingAndScoresMatchIndependentReferences) {
    const unsigned bits = GetParam();
    for (size_t dim : {64, 768}) {
        auto allocator = VecSimAllocator::newVecsimAllocator();
        const auto mean = gaussianVector(dim, 11, 0.02f);
        auto parts = CreateTurboQuantIndexComponents(allocator, dim, bits, mean.data());
        std::unique_ptr<PreprocessorsContainerAbstract> pp(parts.preprocessors);
        std::unique_ptr<IndexCalculatorInterface<float>> calculator(parts.indexCalculator);
        const TurboQuant &native = *GetTurboQuantCodec(calculator.get());
        const size_t code_bytes = (dim * bits + 7) / 8;
        EXPECT_EQ(native.storageBytes(), code_bytes + 2 * sizeof(double));
        EXPECT_EQ(native.queryBytes(), dim * sizeof(float) + 2 * sizeof(double));
        const auto x = gaussianVector(dim, 100, 0.04f), y = gaussianVector(dim, 101, 0.04f);
        const auto query = gaussianVector(dim, 200, 0.04f);
        auto a = pp->preprocessForStorage(x.data(), dim * sizeof(float));
        auto b = pp->preprocessForStorage(y.data(), dim * sizeof(float));
        auto q = pp->preprocessQuery(query.data(), dim * sizeof(float));
        double mean_ip = 0, mean_squared = 0;
        for (size_t i = 0; i < dim; ++i) {
            mean_ip += double(mean[i]) * query[i];
            mean_squared += double(mean[i]) * mean[i];
        }
        const double query_projection = mean_ip / mean_squared;
        const auto trailer = dim * sizeof(float);
        EXPECT_NEAR(unalignedDouble(q.get(), trailer + sizeof(double)), query_projection, 1e-12);

        std::vector<float> unit(dim);
        double norm = 0;
        for (size_t i = 0; i < dim; ++i)
            norm = std::hypot(norm, double(x[i]) - mean[i]);
        for (size_t i = 0; i < dim; ++i)
            unit[i] = static_cast<float>((double(x[i]) - mean[i]) / norm);
        const auto rotated_unit = applyRotation(native.rotation(), unit);
        double projection = 0, input_mean = 0;
        std::vector<unsigned> codes(dim);
        for (size_t i = 0; i < dim; ++i) {
            for (size_t c = 1; c < native.centroids().size(); ++c)
                if (rotated_unit[i] > (native.centroids()[c - 1] + native.centroids()[c]) * 0.5f)
                    codes[i] = c;
            projection += double(rotated_unit[i]) * native.centroids()[codes[i]];
            input_mean += double(x[i]) * mean[i];
        }
        const double scale = unalignedDouble(a.get(), code_bytes);
        EXPECT_NEAR(scale, norm / projection, scale * 1e-12);
        EXPECT_DOUBLE_EQ(unalignedDouble(a.get(), code_bytes + sizeof(double)), input_mean);
        const auto values = decoded(native, a.get());
        for (size_t i = 0; i < dim; ++i)
            ASSERT_DOUBLE_EQ(values[i], double(scale) * native.centroids()[codes[i]]) << i;
        // A one-byte offset exercises the real unaligned record layout.
        std::vector<unsigned char> unaligned(native.storageBytes() + 1);
        std::memcpy(unaligned.data() + 1, a.get(), native.storageBytes());
        EXPECT_NEAR(calculator->calcDistanceForQuery(unaligned.data() + 1, q.get(), dim),
                    queryReference(native, a.get(), query), 3e-6);
        EXPECT_NEAR(calculator->calcDistance(a.get(), b.get(), dim),
                    graphReference(native, a.get(), b.get()), 3e-6);
        // Cached dispatches use the same scoring as the virtual calls.
        const auto cached = calculator->getDistanceDispatch(DistanceMode::StoredToQuery);
        EXPECT_EQ(cached(a.get(), q.get(), dim),
                  calculator->calcDistanceForQuery(a.get(), q.get(), dim));
        // In-place encoding reads the whole input before writing, so it matches exactly.
        std::vector<float> in_place(x);
        pp->preprocessStorageInPlace(in_place.data(), dim * sizeof(float));
        EXPECT_EQ(std::memcmp(in_place.data(), a.get(), native.storageBytes()), 0);
        auto zero_residual = pp->preprocessForStorage(mean.data(), dim * sizeof(float));
        EXPECT_EQ(unalignedDouble(zero_residual.get(), code_bytes), 0);
        EXPECT_NEAR(calculator->calcDistanceForQuery(zero_residual.get(), q.get(), dim),
                    queryReference(native, zero_residual.get(), query), 3e-6);
    }
}

TEST_P(TurboQuantTest, UnalignedInputPreservesEncodedAndPreparedBytes) {
    constexpr size_t dim = 64;
    auto allocator = VecSimAllocator::newVecsimAllocator();
    auto codec = newCodec(allocator, dim, GetParam());
    const auto mean = gaussianVector(dim, 4, 0.07f);
    codec->setMean(mean);
    const auto input = gaussianVector(dim, 13, 0.2f);
    alignas(float) std::array<unsigned char, dim * sizeof(float) + 1> unaligned;
    std::memcpy(unaligned.data() + 1, input.data(), dim * sizeof(float));

    std::vector<unsigned char> stored(codec->storageBytes());
    std::vector<unsigned char> stored_unaligned(stored.size());
    codec->encode(input.data(), stored.data());
    codec->encode(unaligned.data() + 1, stored_unaligned.data());
    EXPECT_EQ(stored, stored_unaligned);

    std::vector<float> query(codec->queryBytes() / sizeof(float));
    std::vector<float> query_unaligned(query.size());
    codec->prepareQuery(input.data(), query.data());
    codec->prepareQuery(unaligned.data() + 1, query_unaligned.data());
    EXPECT_EQ(std::memcmp(query.data(), query_unaligned.data(), codec->queryBytes()), 0);
}

TEST_P(TurboQuantTest, Fp64InputEncodesLikeTheSameFp32Values) {
    constexpr size_t dim = 128;
    auto codec = newCodec(VecSimAllocator::newVecsimAllocator(), dim, GetParam());
    codec->setMean(gaussianVector(dim, 11, 0.02f));
    const auto f32 = gaussianVector(dim, 7);
    const std::vector<double> f64(f32.begin(), f32.end());
    std::vector<unsigned char> a(codec->storageBytes()), b(codec->storageBytes());
    codec->encode<float>(f32.data(), a.data());
    codec->encode<double>(f64.data(), b.data());
    EXPECT_EQ(a, b);
    std::vector<unsigned char> qa(codec->queryBytes()), qb(codec->queryBytes());
    codec->prepareQuery<float>(f32.data(), qa.data());
    codec->prepareQuery<double>(f64.data(), qb.data());
    EXPECT_EQ(qa, qb);
}

TEST_P(TurboQuantTest, Fp64HugeFiniteInputEncodesWithAFiniteScale) {
    constexpr size_t dim = 64;
    auto codec = newCodec(VecSimAllocator::newVecsimAllocator(), dim, GetParam());
    std::vector<double> huge(dim, 1e300);
    huge[3] = -1e300;
    std::vector<unsigned char> stored(codec->storageBytes());
    codec->encode<double>(huge.data(), stored.data()); // must not trip the debug assert
    const double scale = unalignedDouble(stored.data(), scaleOffset(*codec));
    EXPECT_TRUE(std::isfinite(scale));
    EXPECT_GT(scale, 0);
}

TEST_P(TurboQuantTest, InnerProductScoresScaleWithTheQuery) {
    constexpr size_t dim = 64;
    const auto mean = gaussianVector(dim, 11, 0.2f);
    auto params = CreateParams(parameters(GetParam(), dim, mean.data()));
    IndexOwner index(VecSimIndex_New(&params), VecSimIndex_Free);
    ASSERT_NE(index, nullptr);
    const auto a = gaussianVector(dim, 100, 0.4f), b = gaussianVector(dim, 101, 0.4f);
    ASSERT_EQ(VecSimIndex_AddVector(index.get(), a.data(), 0), 1);
    ASSERT_EQ(VecSimIndex_AddVector(index.get(), b.data(), 1), 1);

    const std::array<float, dim> zero{};
    const auto query = gaussianVector(dim, 200, 0.4f);
    auto scaled_query = query;
    constexpr float factor = 0.125f;
    for (float &value : scaled_query) {
        value *= factor;
    }
    for (size_t label : {0, 1}) {
        auto distance = [&](const float *q) {
            return VecSimIndex_GetDistanceFrom_Unsafe(index.get(), label, q);
        };
        EXPECT_EQ(distance(zero.data()), 1.0);
        const auto &stored = label == 0 ? a : b;
        double exact_mean_ip = 0;
        for (size_t i = 0; i < dim; ++i) {
            exact_mean_ip += double(stored[i]) * mean[i];
        }
        EXPECT_NEAR(distance(mean.data()), 1.0 - exact_mean_ip, 1e-6);
        EXPECT_NEAR(1.0 - distance(scaled_query.data()), factor * (1.0 - distance(query.data())),
                    1e-6);
    }
}

TEST_P(TurboQuantTest, ExtremeFiniteVectorsHaveFiniteInnerProductScores) {
    constexpr size_t dim = 64;
    const std::vector<float> large(dim, 1e38f);
    for (float value : {2e-38f, std::numeric_limits<float>::denorm_min()}) {
        SCOPED_TRACE(value);
        const std::vector<float> small(dim, value);
        auto params = CreateParams(parameters(GetParam(), dim));
        IndexOwner index(VecSimIndex_New(&params), VecSimIndex_Free);
        ASSERT_NE(index, nullptr);
        ASSERT_EQ(VecSimIndex_AddVector(index.get(), large.data(), 0), 1);
        ASSERT_EQ(VecSimIndex_AddVector(index.get(), small.data(), 1), 1);
        const double expected = 1.0 - dim * double(large[0]) * value;
        for (const auto &[label, query] :
             {std::pair{0U, small.data()}, std::pair{1U, large.data()}}) {
            const double score = VecSimIndex_GetDistanceFrom_Unsafe(index.get(), label, query);
            EXPECT_TRUE(std::isfinite(score));
            EXPECT_NEAR(score, expected, 1e-6 * std::max(1.0, std::abs(expected)));
        }
    }
}

TEST_P(TurboQuantTest, NonfiniteVectorsAreStoredWithoutAborting) {
    constexpr size_t dim = 64;
    auto params = CreateParams(parameters(GetParam(), dim));
    IndexOwner index(VecSimIndex_New(&params), VecSimIndex_Free);
    ASSERT_NE(index, nullptr);
    size_t label = 0;
    for (float value :
         {std::numeric_limits<float>::quiet_NaN(), std::numeric_limits<float>::infinity()}) {
        SCOPED_TRACE(value);
        std::vector<float> vector(dim, 0.1f);
        vector[dim / 2] = value;
        EXPECT_EQ(VecSimIndex_AddVector(index.get(), vector.data(), label++), 1);
    }
}

TEST_P(TurboQuantTest, MeanProjectionAvoidsCancellationForSmallInputs) {
    constexpr size_t dim = 64;
    std::array<float, dim> mean{}, small{};
    mean[0] = 0x1p40f;

    auto allocator = VecSimAllocator::newVecsimAllocator();
    auto parts = CreateTurboQuantIndexComponents(allocator, dim, GetParam(), mean.data());
    std::unique_ptr<PreprocessorsContainerAbstract> pp(parts.preprocessors);
    std::unique_ptr<IndexCalculatorInterface<float>> calculator(parts.indexCalculator);
    auto stored_mean = pp->preprocessForStorage(mean.data(), sizeof(mean));
    auto query = pp->preprocessQuery(mean.data(), sizeof(mean));
    auto almost_mean = mean;
    almost_mean[1] = 0x1p-60f;
    auto stored_almost_mean = pp->preprocessForStorage(almost_mean.data(), sizeof(almost_mean));
    for (const float value : {0x1p-20f, -0x1p-20f}) {
        small[0] = value;
        auto stored = pp->preprocessForStorage(small.data(), sizeof(small));
        const float expected = 1.0f - mean[0] * value;
        EXPECT_EQ(calculator->calcDistanceForQuery(stored.get(), query.get(), dim), expected);
        EXPECT_EQ(calculator->calcDistance(stored.get(), stored_mean.get(), dim), expected);
        EXPECT_EQ(calculator->calcDistance(stored_mean.get(), stored.get(), dim), expected);
        EXPECT_EQ(calculator->calcDistance(stored.get(), stored_almost_mean.get(), dim), expected);
        EXPECT_EQ(calculator->calcDistance(stored_almost_mean.get(), stored.get(), dim), expected);
    }
}

TEST_P(TurboQuantTest, PreparedQueryPreservesAllocationHeaderAlignment) {
    constexpr size_t dim = 64;
    auto allocator = VecSimAllocator::newVecsimAllocator();
    auto parts = CreateTurboQuantIndexComponents(allocator, dim, GetParam(), nullptr);
    std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(parts.preprocessors);
    std::unique_ptr<IndexCalculatorInterface<float>> calculator(parts.indexCalculator);
    const std::array<float, dim> input{};
    auto query = preprocessors->preprocessQuery(input.data(), sizeof(input));
    const auto payload = reinterpret_cast<std::uintptr_t>(query.get());
    const auto header = payload - VecSimAllocator::getAllocationOverheadSize();
    EXPECT_EQ(payload % alignof(float), 0);
    EXPECT_EQ(header % alignof(size_t), 0);
}

TEST_P(TurboQuantTest, Fp64ComponentsScoreLikeFp32Components) {
    constexpr size_t dim = 64;
    const std::vector<float> zero_mean(dim, 0.0f);
    auto allocator = VecSimAllocator::newVecsimAllocator();
    auto parts32 =
        CreateTurboQuantIndexComponents<float, float>(allocator, dim, GetParam(), zero_mean.data());
    auto parts64 = CreateTurboQuantIndexComponents<double, double>(allocator, dim, GetParam(),
                                                                   zero_mean.data());
    std::unique_ptr<PreprocessorsContainerAbstract> pp32(parts32.preprocessors);
    std::unique_ptr<PreprocessorsContainerAbstract> pp64(parts64.preprocessors);
    std::unique_ptr<IndexCalculatorInterface<float>> calc32(parts32.indexCalculator);
    std::unique_ptr<IndexCalculatorInterface<double>> calc64(parts64.indexCalculator);
    ASSERT_NE(GetTurboQuantCodec(calc32.get()), nullptr);
    ASSERT_NE(GetTurboQuantCodec(calc64.get()), nullptr);

    const auto x32 = gaussianVector(dim, 300, 0.04f), y32 = gaussianVector(dim, 301, 0.04f);
    const auto q32 = gaussianVector(dim, 302, 0.04f);
    const std::vector<double> x64(x32.begin(), x32.end()), y64(y32.begin(), y32.end());
    const std::vector<double> q64(q32.begin(), q32.end());

    auto a32 = pp32->preprocessForStorage(x32.data(), dim * sizeof(float));
    auto b32 = pp32->preprocessForStorage(y32.data(), dim * sizeof(float));
    auto a64 = pp64->preprocessForStorage(x64.data(), dim * sizeof(double));
    auto b64 = pp64->preprocessForStorage(y64.data(), dim * sizeof(double));
    const size_t stored_bytes = GetTurboQuantCodec(calc32.get())->storageBytes();
    ASSERT_EQ(GetTurboQuantCodec(calc64.get())->storageBytes(), stored_bytes);
    EXPECT_EQ(std::memcmp(a32.get(), a64.get(), stored_bytes), 0);
    EXPECT_EQ(std::memcmp(b32.get(), b64.get(), stored_bytes), 0);

    auto qp32 = pp32->preprocessQuery(q32.data(), dim * sizeof(float));
    auto qp64 = pp64->preprocessQuery(q64.data(), dim * sizeof(double));
    EXPECT_EQ(double(calc32->calcDistanceForQuery(a32.get(), qp32.get(), dim)),
              calc64->calcDistanceForQuery(a64.get(), qp64.get(), dim));
    EXPECT_EQ(double(calc32->calcDistance(a32.get(), b32.get(), dim)),
              calc64->calcDistance(a64.get(), b64.get(), dim));
}

TEST_P(TurboQuantTest, PublicFactoryMetadataQueriesAndMutation) {
    const unsigned bits = GetParam();
    constexpr size_t dim = 64;
    std::vector<float> mean(dim, 0.01f), query(dim, 0.05f);
    auto params = CreateParams(parameters(bits, dim, mean.data()));
    IndexOwner index(VecSimIndex_New(&params), VecSimIndex_Free);
    ASSERT_NE(index, nullptr);
    auto *hnsw = dynamic_cast<HNSWIndex<float, float> *>(index.get());
    ASSERT_NE(hnsw, nullptr);
    const TurboQuant &codec = codecOf(hnsw);
    expectSelectedKernels(codec, bits);
    EXPECT_TRUE(std::ranges::equal(codec.biasMean(), mean));
    EXPECT_EQ(hnsw->getStoredDataSize(), (dim * bits + 7) / 8 + 2 * sizeof(double));
    EXPECT_EQ(index->debugInfo().commonInfo.memory, hnsw->getAllocator()->getAllocationSize());
    EXPECT_GE(VecSimIndex_EstimateInitialSize(&params), index->getAllocationSize());
    EXPECT_GE(VecSimIndex_EstimateElementSize(&params), hnsw->getStoredDataSize());
    std::array<std::array<float, dim>, 12> rows{};
    for (size_t i = 0; i < rows.size(); ++i) {
        for (size_t j = 0; j < dim; ++j)
            rows[i][j] = 0.2f * std::sin(float(i * dim + j + 1));
        EXPECT_EQ(VecSimIndex_AddVector(index.get(), rows[i].data(), i), 1);
    }
    const double expected = queryReference(codec, hnsw->getDataByInternalId(0), query);
    EXPECT_NEAR(VecSimIndex_GetDistanceFrom_Unsafe(index.get(), 0, query.data()), expected, 3e-6);
    for (double radius : {expected - 1e-3, expected + 1e-3}) {
        auto *reply = VecSimIndex_RangeQuery(index.get(), query.data(), radius, nullptr, BY_SCORE);
        auto *it = VecSimQueryReply_GetIterator(reply);
        bool found = false;
        while (VecSimQueryReply_IteratorHasNext(it)) {
            const auto *item = VecSimQueryReply_IteratorNext(it);
            if (VecSimQueryResult_GetId(item) == 0)
                found = true;
            EXPECT_LE(VecSimQueryResult_GetScore(item), radius + 1e-6);
        }
        EXPECT_EQ(found, radius > expected);
        VecSimQueryReply_IteratorFree(it);
        VecSimQueryReply_Free(reply);
    }
    EXPECT_EQ(VecSimIndex_AddVector(index.get(), rows[0].data(), 99), 1);
    EXPECT_EQ(index->relabelVector(99, 100), VecSimRelabel_OK);
    EXPECT_EQ(VecSimIndex_DeleteVector(index.get(), 100), 1);
    EXPECT_TRUE(hnsw->checkIntegrity().valid_state);
    // TQ state is not serialized: saving is refused before the destination is opened.
    const auto filename = ::testing::TempDir() + "vecsim_tq" + std::to_string(bits) + ".hnsw";
    std::ofstream(filename) << "existing";
    EXPECT_THROW(hnsw->saveIndex(filename), std::runtime_error);
    std::ifstream kept(filename);
    EXPECT_EQ(std::string(std::istreambuf_iterator<char>(kept), std::istreambuf_iterator<char>()),
              "existing");
    std::remove(filename.c_str());
}

TEST_P(TurboQuantTest, CosineRequiresNormalizedInputOptIn) {
    const unsigned bits = GetParam();
    constexpr size_t dim = 64;
    auto hp = parameters(bits, dim);
    hp.metric = VecSimMetric_Cosine;
    auto params = CreateParams(hp);
    EXPECT_EQ(VecSimIndex_New(&params), nullptr);
    // Opting in promises normalized queries and inserts; the backend normalizes neither.
    IndexOwner index(HNSWFactory::NewIndex(&params, true), VecSimIndex_Free);
    ASSERT_NE(index, nullptr);
    auto *backend = dynamic_cast<HNSWIndex<float, float> *>(index.get());
    ASSERT_NE(backend, nullptr);
    std::vector<float> row(dim), query(dim);
    row[0] = 3, row[1] = 4, query[0] = 4, query[1] = 3;
    VecSim_Normalize(row.data(), dim, VecSimType_FLOAT32);
    VecSim_Normalize(query.data(), dim, VecSimType_FLOAT32);
    ASSERT_EQ(VecSimIndex_AddVector(index.get(), row.data(), 0), 1);
    EXPECT_NEAR(VecSimIndex_GetDistanceFrom_Unsafe(index.get(), 0, query.data()),
                queryReference(codecOf(backend), backend->getDataByInternalId(0), query), 3e-6);
}

TEST_P(TurboQuantTest, Fp64IndexMatchesFp32IndexOnTheSameValues) {
    constexpr size_t dim = 128, rows = 50, queries = 5;
    auto hp32 = parameters(GetParam(), dim);
    auto hp64 = hp32;
    hp64.type = VecSimType_FLOAT64;
    auto params32 = CreateParams(hp32), params64 = CreateParams(hp64);
    IndexOwner index32(VecSimIndex_New(&params32), VecSimIndex_Free);
    IndexOwner index64(VecSimIndex_New(&params64), VecSimIndex_Free);
    ASSERT_NE(index32, nullptr);
    ASSERT_NE(index64, nullptr);
    EXPECT_GE(VecSimIndex_EstimateInitialSize(&params64), index64->getAllocationSize());
    for (size_t i = 0; i < rows; ++i) {
        const auto row = gaussianVector(dim, 500 + i);
        const std::vector<double> wide(row.begin(), row.end());
        ASSERT_EQ(VecSimIndex_AddVector(index32.get(), row.data(), i), 1);
        ASSERT_EQ(VecSimIndex_AddVector(index64.get(), wide.data(), i), 1);
    }
    for (size_t q = 0; q < queries; ++q) {
        const auto query = gaussianVector(dim, 900 + q);
        const std::vector<double> wide(query.begin(), query.end());
        for (size_t label = 0; label < rows; ++label)
            EXPECT_EQ(VecSimIndex_GetDistanceFrom_Unsafe(index32.get(), label, query.data()),
                      VecSimIndex_GetDistanceFrom_Unsafe(index64.get(), label, wide.data()));
        auto *reply32 = VecSimIndex_TopKQuery(index32.get(), query.data(), 10, nullptr, BY_SCORE);
        auto *reply64 = VecSimIndex_TopKQuery(index64.get(), wide.data(), 10, nullptr, BY_SCORE);
        std::vector<size_t> labels32, labels64;
        for (auto *it = VecSimQueryReply_GetIterator(reply32);
             VecSimQueryReply_IteratorHasNext(it);)
            labels32.push_back(VecSimQueryResult_GetId(VecSimQueryReply_IteratorNext(it)));
        for (auto *it = VecSimQueryReply_GetIterator(reply64);
             VecSimQueryReply_IteratorHasNext(it);)
            labels64.push_back(VecSimQueryResult_GetId(VecSimQueryReply_IteratorNext(it)));
        EXPECT_EQ(labels32.size(), 10u);
        EXPECT_EQ(labels32, labels64);
        VecSimQueryReply_Free(reply32);
        VecSimQueryReply_Free(reply64);
    }
    EXPECT_EQ(VecSimIndex_EstimateElementSize(&params32),
              VecSimIndex_EstimateElementSize(&params64));
    EXPECT_NE(VecSimIndex_EstimateInitialSize(&params64), SIZE_MAX);

    auto *hnsw64 = dynamic_cast<HNSWIndex<double, double> *>(index64.get());
    ASSERT_NE(hnsw64, nullptr);
    const auto filename = ::testing::TempDir() + "vecsim_tq64_" + std::to_string(GetParam());
    EXPECT_THROW(hnsw64->saveIndex(filename), std::runtime_error);
    std::remove(filename.c_str());
}

TEST_P(TurboQuantTest, Fp64CosineRequiresNormalizedInputOptIn) {
    const unsigned bits = GetParam();
    constexpr size_t dim = 64;
    auto hp = parameters(bits, dim);
    hp.type = VecSimType_FLOAT64;
    hp.metric = VecSimMetric_Cosine;
    auto params = CreateParams(hp);
    EXPECT_EQ(VecSimIndex_New(&params), nullptr);
    IndexOwner index(HNSWFactory::NewIndex(&params, true), VecSimIndex_Free);
    ASSERT_NE(index, nullptr);
    auto *backend = dynamic_cast<HNSWIndex<double, double> *>(index.get());
    ASSERT_NE(backend, nullptr);
    std::vector<double> row(dim), query(dim);
    row[0] = 3, row[1] = 4, query[0] = 4, query[1] = 3;
    VecSim_Normalize(row.data(), dim, VecSimType_FLOAT64);
    VecSim_Normalize(query.data(), dim, VecSimType_FLOAT64);
    ASSERT_EQ(VecSimIndex_AddVector(index.get(), row.data(), 0), 1);
    const std::vector<float> query32(query.begin(), query.end());
    EXPECT_NEAR(
        VecSimIndex_GetDistanceFrom_Unsafe(index.get(), 0, query.data()),
        queryReference(codecOf<double, double>(backend), backend->getDataByInternalId(0), query32),
        3e-6);
}

TEST_P(TurboQuantTest, RestoredCentroidsMustBeSymmetric) {
    const unsigned bits = GetParam();
    constexpr size_t dim = 64;
    const std::vector<float> mean(dim, 0.0f);
    TurboQuant codec(VecSimAllocator::newVecsimAllocator(), dim, bits, 1, mean);
    const std::vector<float> computed(codec.centroids().begin(), codec.centroids().end());
    EXPECT_TRUE(
        std::ranges::equal(computed, computed | std::views::reverse, {}, {}, std::negate<float>{}));
    EXPECT_NO_THROW(codec.restoreCentroids(computed));

    // Ordered, with a sign change in the middle, but the central midpoint is not zero.
    auto shifted = computed;
    shifted[shifted.size() / 2 - 1] /= 4;
    EXPECT_THROW(codec.restoreCentroids(shifted), std::invalid_argument);
    EXPECT_TRUE(std::ranges::equal(codec.centroids(), computed));
}

TEST_P(TurboQuantTest, UnsupportedConfigurationsAreRejected) {
    auto hp = parameters(GetParam(), 64);
    auto expectRejected = [](const HNSWParams &rejected) {
        auto params = CreateParams(rejected);
        EXPECT_EQ(VecSimIndex_New(&params), nullptr);
        EXPECT_EQ(VecSimIndex_EstimateInitialSize(&params), SIZE_MAX);
        EXPECT_EQ(VecSimIndex_EstimateElementSize(&params), SIZE_MAX);
    };
    for (auto type : {VecSimType_FLOAT16, VecSimType_INT8}) {
        hp.type = type;
        expectRejected(hp);
    }
    hp.type = VecSimType_FLOAT32;
    hp.metric = VecSimMetric_L2;
    expectRejected(hp);
    hp.metric = VecSimMetric_IP;
    // A nonfinite mean is rejected at construction.
    hp.dim = 64;
    std::vector<float> nan_mean(64, 0.0f);
    nan_mean[5] = std::nanf("");
    hp.quantParams = nan_mean.data();
    auto nan_params = CreateParams(hp);
    EXPECT_EQ(VecSimIndex_New(&nan_params), nullptr);
    hp.quantParams = nullptr;
    // The block Hadamard rotation needs dim to be a multiple of 64.
    for (size_t dim : {1, 32, 96, 100}) {
        hp.dim = dim;
        expectRejected(hp);
    }
}

TEST_P(TurboQuantTest, OversizedDimensionIsRejectedBeforeAllocation) {
    constexpr uint64_t oversized_dim = uint64_t{1} << 32;
    if (oversized_dim > SIZE_MAX) {
        GTEST_SKIP() << "Requires a size_t that can represent dimensions above UINT32_MAX";
    }

    static bool attempted_large_allocation;
    struct RestoreMemoryFunctions {
        ~RestoreMemoryFunctions() {
            VecSim_SetMemoryFunctions({std::malloc, std::calloc, std::realloc, std::free});
        }
    } restore;
    VecSim_SetMemoryFunctions({[](size_t size) -> void * {
                                   // Record an attempt without actually allocating the mean.
                                   if (size >= 1024 * 1024) {
                                       attempted_large_allocation = true;
                                       throw std::bad_alloc{};
                                   }
                                   return std::malloc(size);
                               },
                               std::calloc, std::realloc, std::free});

    auto hnsw = CreateParams(parameters(GetParam(), static_cast<size_t>(oversized_dim)));
    VecSimParams tiered{};
    tiered.algo = VecSimAlgo_TIERED;
    tiered.algoParams.tieredParams.primaryIndexParams = &hnsw;
    tiered.algoParams.tieredParams.specificParams.tieredHnswParams.QuantNormalizationSetSize = 64;
    for (auto *params : {&hnsw, &tiered}) {
        SCOPED_TRACE(params->algo);
        attempted_large_allocation = false;
        IndexOwner index(VecSimIndex_New(params), VecSimIndex_Free);
        EXPECT_EQ(index, nullptr);
        EXPECT_FALSE(attempted_large_allocation);
        EXPECT_EQ(VecSimIndex_EstimateInitialSize(params), SIZE_MAX);
        EXPECT_EQ(VecSimIndex_EstimateElementSize(params), SIZE_MAX);
    }
}

template <typename DataType>
void TurboQuantTest::runTieredTrainingSequence(unsigned bits, VecSimWriteMode mode,
                                               VecSimMetric metric, std::vector<float> &fitted) {
    constexpr auto type =
        std::is_same_v<DataType, double> ? VecSimType_FLOAT64 : VecSimType_FLOAT32;
    VecSim_SetWriteMode(mode);
    TestPool pool;
    constexpr size_t dim = 64;
    auto hp = parameters(bits, dim);
    hp.type = type;
    hp.metric = metric;
    auto primary = CreateParams(hp);
    auto *base = newTiered(pool, primary, 4);
    ASSERT_NE(base, nullptr);
    auto *tiered = dynamic_cast<TieredHNSWIndex<DataType, DataType> *>(base);
    auto *backend = backendOf<DataType, DataType>(base);
    std::array<std::array<DataType, dim>, 5> rows{};
    for (size_t i = 0; i < rows.size(); ++i)
        for (size_t j = 0; j < dim; ++j)
            rows[i][j] = DataType(0.3f * std::sin(float(i * dim + j + 1)));
    VecSimIndex_AddVector(base, rows[0].data(), 10);
    VecSimIndex_AddVector(base, rows[1].data(), 20);
    EXPECT_EQ(VecSimIndex_AddVector(base, rows[2].data(), 10), 0);
    EXPECT_EQ(VecSimIndex_DeleteVector(base, 20), 1);
    EXPECT_EQ(base->relabelVector(10, 11), VecSimRelabel_OK);
    EXPECT_EQ(base->statisticInfo().flatBufferSize, 1);
    EXPECT_EQ(backend->indexSize(), 0);
    EXPECT_TRUE(pool.jobQ.empty());
    VecSimIndex_AddVector(base, rows[1].data(), 20);
    VecSimIndex_AddVector(base, rows[3].data(), 30);
    tiered->setBeforeQuantizationFinalizationHook([] { throw std::bad_alloc(); });
    EXPECT_THROW(VecSimIndex_AddVector(base, rows[4].data(), 40), std::bad_alloc);
    EXPECT_EQ(base->statisticInfo().flatBufferSize, 4);
    EXPECT_EQ(backend->indexSize(), 0);
    for (float value : codecOf<DataType, DataType>(backend).biasMean())
        EXPECT_EQ(value, 0);
    // A failed finalization attempt is retried by the next writer.
    tiered->setBeforeQuantizationFinalizationHook({});
    EXPECT_EQ(VecSimIndex_AddVector(base, rows[4].data(), 40), 0);
    if (mode == VecSim_WriteAsync) {
        EXPECT_EQ(pool.jobQ.size(), 4);
        while (!pool.jobQ.empty())
            pool.thread_iteration();
    } else {
        EXPECT_TRUE(pool.jobQ.empty());
    }
    ASSERT_EQ(backend->indexSize(), 4);
    EXPECT_EQ(base->statisticInfo().flatBufferSize, 0);
    std::vector<double> expected_mean(dim);
    for (size_t i : {size_t(1), size_t(2), size_t(3), size_t(4)}) {
        auto row = rows[i];
        if (metric == VecSimMetric_Cosine)
            VecSim_Normalize(row.data(), dim, type);
        for (size_t j = 0; j < dim; ++j)
            expected_mean[j] += double(row[j]) / 4;
    }
    const auto saved = codecOf<DataType, DataType>(backend).biasMean();
    for (size_t j = 0; j < dim; ++j)
        EXPECT_NEAR(saved[j], expected_mean[j], 3e-8);
    EXPECT_TRUE(backend->checkIntegrity().valid_state);
    fitted.assign(saved.begin(), saved.end());
    // Removing every row and adding again never restarts a fitted backend.
    for (size_t label : {11, 20, 30, 40})
        VecSimIndex_DeleteVector(base, label);
    while (!pool.jobQ.empty())
        pool.thread_iteration();
    VecSimIndex_AddVector(base, rows[0].data(), 50);
    while (!pool.jobQ.empty())
        pool.thread_iteration();
    EXPECT_TRUE(std::equal(fitted.begin(), fitted.end(),
                           codecOf<DataType, DataType>(backend).biasMean().begin()));
}

TEST_P(TurboQuantTest, TieredLiveMeanTrainingRetriesAndMigratesInBothWriteModes) {
    WriteModeGuard mode_guard;
    for (auto mode : {VecSim_WriteAsync, VecSim_WriteInPlace}) {
        for (auto metric : {VecSimMetric_IP, VecSimMetric_Cosine}) {
            std::vector<float> fitted;
            runTieredTrainingSequence<float>(GetParam(), mode, metric, fitted);
        }
    }
}

// Runs the same retry, overwrite, delete, relabel and migration sequence on FP64 rows. Training
// sums are FP64 on both paths, so the fitted means agree.
TEST_P(TurboQuantTest, Fp64TieredTrainingFitsTheSameMeanAsFp32) {
    WriteModeGuard mode_guard;
    for (auto mode : {VecSim_WriteAsync, VecSim_WriteInPlace}) {
        for (auto metric : {VecSimMetric_IP, VecSimMetric_Cosine}) {
            std::vector<float> mean32, mean64;
            runTieredTrainingSequence<float>(GetParam(), mode, metric, mean32);
            runTieredTrainingSequence<double>(GetParam(), mode, metric, mean64);
            ASSERT_EQ(mean32.size(), mean64.size());
            ASSERT_FALSE(mean32.empty());
            for (size_t j = 0; j < mean32.size(); ++j) {
                if (metric == VecSimMetric_IP) {
                    EXPECT_EQ(mean32[j], mean64[j]) << j;
                } else {
                    // FP32 normalizes the rows in float and FP64 in double.
                    EXPECT_NEAR(mean32[j], mean64[j], 3e-8) << j;
                }
            }
        }
    }
}

TEST_P(TurboQuantTest, TrainingMeanOutsideFp32RangeIsClamped) {
    WriteModeGuard mode_guard;
    VecSim_SetWriteMode(VecSim_WriteInPlace);
    TestPool pool;
    constexpr size_t dim = 64;
    auto hp = parameters(GetParam(), dim);
    hp.type = VecSimType_FLOAT64;
    auto primary = CreateParams(hp);
    auto *base = newTiered(pool, primary, 4);
    ASSERT_NE(base, nullptr);
    auto *backend = backendOf<double, double>(base);
    const std::vector<double> huge(dim, 1e300);
    for (size_t i = 0; i < 4; ++i)
        EXPECT_EQ(VecSimIndex_AddVector(base, huge.data(), i), 1);
    while (!pool.jobQ.empty())
        pool.thread_iteration();
    ASSERT_EQ(backend->indexSize(), 4);
    for (float value : codecOf<double, double>(backend).biasMean())
        EXPECT_EQ(value, FLT_MAX);
    for (size_t i = 4; i < 8; ++i)
        EXPECT_EQ(VecSimIndex_AddVector(base, huge.data(), i), 1);
    while (!pool.jobQ.empty())
        pool.thread_iteration();
    EXPECT_EQ(backend->indexSize(), 8);
}

TEST_P(TurboQuantTest, TrainingMeanNanCoordinateBecomesZero) {
    WriteModeGuard mode_guard;
    VecSim_SetWriteMode(VecSim_WriteInPlace);
    TestPool pool;
    constexpr size_t dim = 64;
    auto hp = parameters(GetParam(), dim);
    hp.type = VecSimType_FLOAT64;
    auto primary = CreateParams(hp);
    auto *base = newTiered(pool, primary, 4);
    ASSERT_NE(base, nullptr);
    auto *backend = backendOf<double, double>(base);
    constexpr double inf = std::numeric_limits<double>::infinity();
    // Coordinate 0 sums +inf and -inf to NaN; coordinate 1 stays below -FLT_MAX.
    for (size_t i = 0; i < 4; ++i) {
        std::vector<double> row(dim, 0.5);
        row[0] = i % 2 == 0 ? inf : -inf;
        row[1] = -1e300;
        EXPECT_EQ(VecSimIndex_AddVector(base, row.data(), i), 1);
    }
    while (!pool.jobQ.empty())
        pool.thread_iteration();
    ASSERT_EQ(backend->indexSize(), 4);
    const auto mean = codecOf<double, double>(backend).biasMean();
    EXPECT_EQ(mean[0], 0.0f);
    EXPECT_EQ(mean[1], -FLT_MAX);
    EXPECT_EQ(mean[2], 0.5f);
    for (size_t i = 4; i < 8; ++i) {
        const std::vector<double> row(dim, 0.25);
        EXPECT_EQ(VecSimIndex_AddVector(base, row.data(), i), 1);
    }
    while (!pool.jobQ.empty())
        pool.thread_iteration();
    EXPECT_EQ(backend->indexSize(), 8);
}

TEST_P(TurboQuantTest, MultiValueTrainingAndSubsequentUpdatesKeepOneFittedMean) {
    WriteModeGuard guard;
    VecSim_SetWriteMode(VecSim_WriteInPlace);
    TestPool pool;
    constexpr size_t dim = 64;
    auto hp = parameters(GetParam(), dim);
    hp.multi = true;
    auto primary = CreateParams(hp);
    auto *base = newTiered(pool, primary, 3);
    ASSERT_NE(base, nullptr);
    auto *backend = backendOf(base);
    std::array<float, dim> a{}, b{}, c{};
    for (size_t i = 0; i < dim; ++i) {
        a[i] = 0.01f * i;
        b[i] = -0.01f * i;
        c[i] = 0.003f * i;
    }
    VecSimIndex_AddVector(base, a.data(), 10);
    VecSimIndex_AddVector(base, b.data(), 10);
    EXPECT_EQ(VecSimIndex_DeleteVector(base, 10), 2);
    EXPECT_EQ(base->statisticInfo().flatBufferSize, 0);
    VecSimIndex_AddVector(base, a.data(), 11);
    std::array<float, 2 * dim> replacement{};
    std::copy(b.begin(), b.end(), replacement.begin());
    std::copy(c.begin(), c.end(), replacement.begin() + dim);
    EXPECT_EQ(VecSimIndex_UpdateVectors(base, 11, replacement.data(), 2), VecSimUpdate_OK);
    EXPECT_EQ(base->statisticInfo().flatBufferSize, 2);
    EXPECT_EQ(backend->indexSize(), 0);
    VecSimIndex_AddVector(base, a.data(), 12);
    EXPECT_EQ(base->statisticInfo().flatBufferSize, 0);
    EXPECT_EQ(backend->indexSize(), 3);
    for (size_t i = 0; i < dim; ++i)
        EXPECT_NEAR(codecOf(backend).biasMean()[i], (double(a[i]) + b[i] + c[i]) / 3, 2e-8);
    EXPECT_EQ(VecSimIndex_UpdateVectors(base, 11, a.data(), 1), VecSimUpdate_OK);
    EXPECT_EQ(base->indexSize(), 2);
    EXPECT_TRUE(backend->checkIntegrity().valid_state);
}

TEST(TurboQuantRotation, BlockSizeRule) {
    const std::pair<size_t, size_t> cases[] = {{768, 256},   {384, 128}, {1536, 512}, {1024, 1024},
                                               {2048, 1024}, {960, 64},  {64, 64},    {96, 0},
                                               {100, 0},     {32, 0},    {0, 0}};
    auto allocator = VecSimAllocator::newVecsimAllocator();
    for (auto [dim, block] : cases) {
        EXPECT_EQ(TurboQuantRotation::hadamardBlock(dim), block) << dim;
        EXPECT_EQ(TurboQuant::dimSupported(dim), block != 0) << dim;
        if (!block)
            continue;
        const auto codec = newCodec(allocator, dim);
        EXPECT_EQ(codec->rotation().block(), block) << dim;
        EXPECT_EQ(codec->rotation().sharedBytes(), TurboQuantRotation::sharedBytesFor(dim)) << dim;
    }
    // About 15 KB instead of the 2.36 MB dense matrix at dim 768.
    EXPECT_EQ(TurboQuantRotation::sharedBytesFor(768), 3 * 768 * 4 + 2 * 768 * 4);
}

TEST(TurboQuantRotation, MatchesReferenceAndPreservesNormsAndInnerProducts) {
    auto allocator = VecSimAllocator::newVecsimAllocator();
    for (size_t dim : {64, 384, 768, 960, 1024, 1536}) {
        const auto owner = newCodec(allocator, dim);
        const auto &rotation = owner->rotation();
        for (uint32_t trial = 0; trial < 4; ++trial) {
            const auto x = gaussianVector(dim, 1000 * dim + 2 * trial);
            const auto y = gaussianVector(dim, 1000 * dim + 2 * trial + 1);
            const auto rx = applyRotation(rotation, x), ry = applyRotation(rotation, y);
            double nx = 0, nrx = 0, xy = 0, rxy = 0;
            for (size_t i = 0; i < dim; ++i) {
                nx += double(x[i]) * x[i];
                nrx += double(rx[i]) * rx[i];
                xy += double(x[i]) * y[i];
                rxy += double(rx[i]) * ry[i];
            }
            EXPECT_NEAR(std::sqrt(nrx), std::sqrt(nx), 1e-5 * std::sqrt(nx)) << dim;
            EXPECT_NEAR(rxy, xy, 1e-5 * nx) << dim; // |x| ~ |y|
            if (trial == 0 && dim <= 1024) {
                const auto reference = referenceRotation(rotation, x);
                double max_error = 0;
                for (size_t i = 0; i < dim; ++i)
                    max_error = std::max(max_error, std::abs(reference[i] - rx[i]));
                EXPECT_LT(max_error, 1e-5) << dim;
            }
        }
    }
}

TEST(TurboQuantRotation, DeterministicPerSeedAndDistinctAcrossSeeds) {
    auto allocator = VecSimAllocator::newVecsimAllocator();
    auto a = newCodec(allocator, 768, 2, 42), b = newCodec(allocator, 768, 3, 42);
    auto c = newCodec(allocator, 768, 2, 43);
    const auto &ra = a->rotation(), &rb = b->rotation(), &rc = c->rotation();
    EXPECT_TRUE(std::ranges::equal(ra.scaledSigns(), rb.scaledSigns()));
    EXPECT_TRUE(std::ranges::equal(ra.permutations(), rb.permutations()));
    EXPECT_FALSE(std::ranges::equal(ra.scaledSigns(), rc.scaledSigns()));
    EXPECT_FALSE(std::ranges::equal(ra.permutations(), rc.permutations()));
    // Every round holds a valid sign vector and permutation.
    const float magnitude = 1.0f / 16.0f;
    for (float sign : ra.scaledSigns())
        EXPECT_TRUE(sign == magnitude || sign == -magnitude);
    for (size_t round = 0; round + 1 < TurboQuantRotation::kRounds; ++round) {
        std::vector<uint32_t> sorted(ra.permutations().begin() + round * 768,
                                     ra.permutations().begin() + (round + 1) * 768);
        std::sort(sorted.begin(), sorted.end());
        for (uint32_t i = 0; i < 768; ++i)
            EXPECT_EQ(sorted[i], i);
    }
}

// Check the production dispatch against the scalar kernels on both packed code widths.
TEST(TurboQuantKernels, SelectedKernelsMatchScalar) {
    for (unsigned bits : {2U, 3U}) {
        const auto scalar_dot =
            bits == 2 ? turboquant_detail::packedDot<2> : turboquant_detail::packedDot<3>;
        const auto scalar_pair =
            bits == 2 ? turboquant_detail::packedPairDot<2> : turboquant_detail::packedPairDot<3>;
        std::vector<spaces::TurboQuantKernels> kernels{spaces::GetTurboQuantKernels(bits)};
#ifdef CPU_FEATURES_ARCH_X86_64
        [[maybe_unused]] auto features = spaces::getCpuOptimizationFeatures();
#ifdef OPT_AVX512F
        if (features.avx512f) {
            EXPECT_EQ(kernels.front().query,
                      spaces::Choose_TQ_FP32_IP_implementation_AVX512F(bits));
            EXPECT_EQ(kernels.front().pair, spaces::Choose_TQ_TQ_IP_implementation_AVX512F(bits));
            // Exercise the fallback without disabling SIMD support in the actual CPU.
            features.avx512f = false;
            kernels.push_back(spaces::GetTurboQuantKernels(bits, &features));
        }
#endif
#ifdef OPT_AVX2_FMA
        if (features.avx2 && features.fma3) {
            EXPECT_EQ(kernels.back().query,
                      spaces::Choose_TQ_FP32_IP_implementation_AVX2_FMA(bits));
            EXPECT_EQ(kernels.back().pair, spaces::Choose_TQ_TQ_IP_implementation_AVX2_FMA(bits));
        }
#endif
#endif
        std::mt19937 rng(bits); // NOSONAR(S2245) test data
        for (size_t dim : {64, 768, 1024}) {
            std::vector<unsigned char> a(dim * bits / 8), b(dim * bits / 8);
            for (auto &byte : a)
                byte = static_cast<unsigned char>(rng());
            for (auto &byte : b)
                byte = static_cast<unsigned char>(rng());
            const auto query = gaussianVector(dim, 7 + bits, 0.05f);
            const auto centroids = gaussianVector(size_t(1) << bits, 11 + bits, 0.1f);
            const auto *q = reinterpret_cast<const unsigned char *>(query.data());
            const float dot = scalar_dot(a.data(), q, centroids.data(), dim);
            const float pair = scalar_pair(a.data(), b.data(), centroids.data(), dim);
            for (const auto &kernel : kernels) {
                SCOPED_TRACE(::testing::Message() << "bits " << bits << " dim " << dim);
                // Only the float summation order differs from the scalar loop.
                EXPECT_NEAR(kernel.query(a.data(), q, centroids.data(), dim), dot, 1e-5);
                EXPECT_NEAR(kernel.pair(a.data(), b.data(), centroids.data(), dim), pair, 1e-5);
            }
        }
    }
}

INSTANTIATE_TEST_SUITE_P(TQ2AndTQ3, TurboQuantTest, ::testing::Values(2U, 3U));

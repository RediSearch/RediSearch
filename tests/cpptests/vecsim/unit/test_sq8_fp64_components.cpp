/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <vector>
#include "gtest/gtest.h"
#include <random>
#include <span>
#include "vecsim/index_factories/components/components_factory.h"
#include "vecsim/quantization/sq8_mean.h"
#include "vecsim/quantization/sq8_training_state.h"
#include "vecsim/spaces/sq8_fp64.h"

namespace {
using vecsim_types::sq8_fp64;

static_assert(QuantPreprocessorInput<float, vecsim_types::sq8>);
static_assert(QuantPreprocessorInput<vecsim_types::float16, vecsim_types::sq8>);
static_assert(QuantPreprocessorInput<float, vecsim_types::sq4>);
static_assert(QuantPreprocessorInput<vecsim_types::float16, vecsim_types::sq4>);
static_assert(QuantPreprocessorInput<double, sq8_fp64>);

static_assert(!QuantPreprocessorInput<double, vecsim_types::sq8>);
static_assert(!QuantPreprocessorInput<double, vecsim_types::sq4>);
static_assert(!QuantPreprocessorInput<float, sq8_fp64>);
static_assert(!QuantPreprocessorInput<vecsim_types::float16, sq8_fp64>);

static_assert(!QuantPreprocessorInput<int, vecsim_types::sq8>);
static_assert(!QuantPreprocessorInput<int, vecsim_types::sq4>);
static_assert(!QuantPreprocessorInput<int, sq8_fp64>);

double readMetadata(const void *blob, size_t offset, size_t index) {
    double result;
    std::memcpy(&result, static_cast<const uint8_t *>(blob) + offset + index * sizeof(double),
                sizeof(result));
    return result;
}

template <VecSimMetric Metric>
void checkLayout(size_t dim, double constant) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    SQ8FP64Preprocessor<Metric> preprocessor(allocator, dim);
    const std::vector<double> input(dim, constant);
    const auto original = input;
    void *storage = nullptr;
    void *query = nullptr;
    size_t storage_size = input.size() * sizeof(double);
    size_t query_size = storage_size;
    preprocessor.preprocess(input.data(), storage, query, storage_size, query_size, 32, 64);
    EXPECT_EQ(storage_size, sq8_fp64::storage_bytes_count<Metric>(dim));
    EXPECT_EQ(query_size, sq8_fp64::query_bytes_count<Metric>(dim));
    EXPECT_EQ(reinterpret_cast<uintptr_t>(storage) % 32, 0);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(query) % 64, 0);
    EXPECT_EQ(std::memcmp(input.data(), query, dim * sizeof(double)), 0);
    EXPECT_EQ(input, original);
    EXPECT_DOUBLE_EQ(readMetadata(storage, dim, sq8_fp64::MIN_VAL), constant);
    EXPECT_DOUBLE_EQ(readMetadata(storage, dim, sq8_fp64::DELTA), 1.0);
    EXPECT_EQ(storage_size, dim + 2 * sizeof(double));
    constexpr size_t query_metadata = Metric == VecSimMetric_L2 ? 0 : 1;
    EXPECT_EQ(query_size, (dim + query_metadata) * sizeof(double));
    if constexpr (query_metadata) {
        double y_sum;
        std::memcpy(&y_sum, static_cast<const uint8_t *>(query) + dim * sizeof(double),
                    sizeof(y_sum));
        EXPECT_NEAR(y_sum, dim * constant, 1e-12 * dim * std::abs(constant));
    }
    EXPECT_NE(query, input.data());
    EXPECT_NE(query, storage);
    EXPECT_EQ(sq8_fp64::storage_metadata_count<Metric>(), 2);
    EXPECT_EQ(sq8_fp64::query_metadata_count<Metric>(), query_metadata);
    for (size_t i = 0; i < dim; ++i) {
        EXPECT_EQ(static_cast<const uint8_t *>(storage)[i], 0);
    }
    std::vector<double> inplace((std::max(storage_size, dim * sizeof(double)) + 7) / 8);
    std::memcpy(inplace.data(), input.data(), dim * sizeof(double));
    preprocessor.preprocessStorageInPlace(inplace.data(), inplace.size() * sizeof(double));
    EXPECT_EQ(std::memcmp(inplace.data(), storage, storage_size), 0);
    allocator->free_allocation(storage);
    allocator->free_allocation(query);
}

TEST(SQ8FP64Components, LayoutAlignmentConstantsAndInPlace) {
    for (size_t dim : {1, 3, 4, 5, 17}) {
        checkLayout<VecSimMetric_L2>(dim, 0.0);
        checkLayout<VecSimMetric_L2>(dim, 1.25);
        checkLayout<VecSimMetric_IP>(dim, -2.0);
        checkLayout<VecSimMetric_Cosine>(dim, 1.0 / std::sqrt(double(dim)));
    }
}

TEST(SQ8FP64Components, DoublePrecisionRangeAndMetadata) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    SQ8FP64Preprocessor<VecSimMetric_L2> preprocessor(allocator, 3);
    for (double scale : {1.0, 1e100, 1e-300}) {
        const std::array<double, 3> input = {scale, 1.25 * scale, 2.0 * scale};
        void *storage = nullptr;
        size_t size = input.size() * sizeof(double);
        preprocessor.preprocessForStorage(input.data(), storage, size, 0);
        std::vector<double> inplace(
            (std::max(size, input.size() * sizeof(double)) + sizeof(double) - 1) / sizeof(double));
        std::memcpy(inplace.data(), input.data(), input.size() * sizeof(double));
        preprocessor.preprocessStorageInPlace(inplace.data(), inplace.size() * sizeof(double));
        EXPECT_EQ(std::memcmp(inplace.data(), storage, size), 0);
        const auto *codes = static_cast<const uint8_t *>(storage);
        EXPECT_EQ(codes[0], 0);
        EXPECT_EQ(codes[1], 64);
        EXPECT_EQ(codes[2], 255);
        const double delta = readMetadata(storage, 3, sq8_fp64::DELTA);
        EXPECT_GT(delta, 0.0);
        EXPECT_TRUE(std::isfinite(delta));
        EXPECT_DOUBLE_EQ(readMetadata(storage, 3, sq8_fp64::MIN_VAL), scale);
        EXPECT_DOUBLE_EQ(delta, scale / 255);
        allocator->free_allocation(storage);
    }
}

TEST(SQ8FP64Components, DefinedConversionOutsideRepresentableDeltaDomain) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    SQ8FP64Preprocessor<VecSimMetric_IP> preprocessor(allocator, 2);
    const double tiny = std::numeric_limits<double>::denorm_min();
    for (const auto &input : {std::vector<double>{-1e308, 1e308}, std::vector<double>{0.0, tiny}}) {
        void *storage = nullptr;
        size_t size = input.size() * sizeof(double);
        preprocessor.preprocessForStorage(input.data(), storage, size, 0);
        const auto *codes = static_cast<const uint8_t *>(storage);
        EXPECT_EQ(codes[0], 0);
        EXPECT_EQ(codes[1], input[0] == 0.0 ? 255 : 0);
        allocator->free_allocation(storage);
    }
}

template <VecSimMetric Metric>
void checkZeroDistance(double expected) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const auto components = CreateSQ8FP64IndexComponents<Metric>(allocator, 3);
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    const std::array<double, 3> input = {0.0, 0.0, 0.0};
    const auto blobs = preprocessors->preprocess(input.data(), input.size() * sizeof(double));
    EXPECT_DOUBLE_EQ(calculator->calcDistance(blobs.getStorageBlob(), blobs.getStorageBlob(), 3),
                     expected);
    EXPECT_DOUBLE_EQ(
        calculator->calcDistanceForQuery(blobs.getStorageBlob(), blobs.getQueryBlob(), 3),
        expected);
}

TEST(SQ8FP64Components, ZeroDistances) {
    checkZeroDistance<VecSimMetric_L2>(0.0);
    checkZeroDistance<VecSimMetric_IP>(1.0);
}

TEST(SQ8FP64Components, NearbyLargeValuesKeepDoublePrecision) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const auto components = CreateSQ8FP64IndexComponents<VecSimMetric_L2>(allocator, 2);
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    const std::array<double, 2> input = {1e8, 1e8 + 1.0};
    const std::array<double, 2> query = {1e8, 1e8};
    const auto stored =
        preprocessors->preprocessForStorage(input.data(), input.size() * sizeof(double));
    const auto processed =
        preprocessors->preprocessQuery(query.data(), query.size() * sizeof(double));
    EXPECT_EQ(static_cast<const uint8_t *>(stored.get())[0], 0);
    EXPECT_EQ(static_cast<const uint8_t *>(stored.get())[1], 255);
    EXPECT_NEAR(calculator->calcDistanceForQuery(stored.get(), processed.get(), 2), 1.0, 1e-14);
    const std::array<double, 2> close = {1.0, 1.0 + std::ldexp(1.0, -40)};
    const auto precise =
        preprocessors->preprocessForStorage(close.data(), close.size() * sizeof(double));
    EXPECT_DOUBLE_EQ(readMetadata(precise.get(), 2, sq8_fp64::DELTA), std::ldexp(1.0, -40) / 255);
    EXPECT_NEAR(calculator->calcDistance(precise.get(), precise.get(), 2), 0.0, 1e-40);
}
} // namespace

TEST(SQ8FP64Components, AsymmetricL2UnalignedQuery) {
    constexpr size_t dim = 3;
    std::vector<uint8_t> stored(sq8_fp64::storage_bytes_count<VecSimMetric_L2>(dim));
    stored[0] = 2;
    stored[1] = 5;
    stored[2] = 9;
    const double minimum = 100000000.0;
    const double delta = 0.5;
    std::memcpy(stored.data() + dim, &minimum, sizeof(minimum));
    std::memcpy(stored.data() + dim + sizeof(double), &delta, sizeof(delta));
    const std::array<double, 3> values = {100000000.5, 100000003.5, 100000002.0};
    alignas(double) std::array<uint8_t, 3 * sizeof(double) + 1> query;
    std::memcpy(query.data() + 1, values.data(), values.size() * sizeof(double));
    EXPECT_DOUBLE_EQ(spaces::L2_SQ8FP64_FP64(stored.data(), query.data() + 1, dim), 7.5);
}

TEST(SQ8FP64Components, AsymmetricL2PreservesSmallResiduals) {
    constexpr size_t dim = 3;
    std::vector<uint8_t> stored(sq8_fp64::storage_bytes_count<VecSimMetric_L2>(dim));
    stored[0] = 1;
    stored[1] = 2;
    stored[2] = 3;
    const double minimum = 1e15;
    const double delta = 0x1p-10;
    std::memcpy(stored.data() + dim, &minimum, sizeof(minimum));
    std::memcpy(stored.data() + dim + sizeof(double), &delta, sizeof(delta));
    const std::array<double, 3> query = {minimum + 0.125, minimum + 0.25, minimum + 0.375};
    EXPECT_EQ(spaces::L2_SQ8FP64_FP64(stored.data(), query.data(), dim), 112903.0 / 524288.0);
}

TEST(SQ8FP64Components, SymmetricL2PreservesDistinctSmallResiduals) {
    constexpr size_t dim = 3;
    std::vector<uint8_t> left(sq8_fp64::storage_bytes_count<VecSimMetric_L2>(dim));
    std::vector<uint8_t> right(sq8_fp64::storage_bytes_count<VecSimMetric_L2>(dim));
    const std::array<uint8_t, 3> left_codes = {1, 2, 3};
    const std::array<uint8_t, 3> right_codes = {3, 2, 1};
    const std::array<double, 2> left_metadata = {1e15, 0x1p-10};
    const std::array<double, 2> right_metadata = {1e15, 0x1p-9};
    std::memcpy(left.data(), left_codes.data(), left_codes.size() * sizeof(uint8_t));
    std::memcpy(right.data(), right_codes.data(), right_codes.size() * sizeof(uint8_t));
    std::memcpy(left.data() + dim, left_metadata.data(), left_metadata.size() * sizeof(double));
    std::memcpy(right.data() + dim, right_metadata.data(), right_metadata.size() * sizeof(double));
    EXPECT_EQ(spaces::L2_SQ8FP64(left.data(), right.data(), dim), 30.0 / 1048576.0);
    EXPECT_EQ(spaces::L2_SQ8FP64(right.data(), left.data(), dim), 30.0 / 1048576.0);
}

TEST(SQ8FP64Components, SymmetricL2PreservesTinyRangeAgainstConstant) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const auto components = CreateSQ8FP64IndexComponents<VecSimMetric_L2>(allocator, 2);
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    for (double origin : {0.0, 1.0}) {
        const std::array<double, 2> variable = {origin, origin + 0x1p-47};
        const std::array<double, 2> constant = {origin, origin};
        const auto left =
            preprocessors->preprocessForStorage(variable.data(), variable.size() * sizeof(double));
        const auto right =
            preprocessors->preprocessForStorage(constant.data(), constant.size() * sizeof(double));
        EXPECT_EQ(calculator->calcDistance(left.get(), right.get(), 2), 0x1p-94);
        EXPECT_EQ(calculator->calcDistance(right.get(), left.get(), 2), 0x1p-94);
        EXPECT_EQ(calculator->calcDistance(left.get(), left.get(), 2), 0.0);
        EXPECT_EQ(calculator->calcDistance(right.get(), right.get(), 2), 0.0);
    }
}

TEST(SQ8FP64Components, SymmetricL2ReordersDifferentMinima) {
    const std::array left_input{0.0, 0.5};
    const std::array right_input{1.0, 2.0};
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const auto components =
        CreateSQ8FP64IndexComponents<VecSimMetric_L2>(allocator, left_input.size());
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    const auto left =
        preprocessors->preprocessForStorage(left_input.data(), left_input.size() * sizeof(double));
    const auto right = preprocessors->preprocessForStorage(right_input.data(),
                                                           right_input.size() * sizeof(double));
    EXPECT_EQ(calculator->calcDistance(left.get(), right.get(), left_input.size()), 3.25);
    EXPECT_EQ(calculator->calcDistance(right.get(), left.get(), left_input.size()), 3.25);
}

TEST(SQ8FP64Components, SymmetricL2PreservesCloseLargeDeltas) {
    constexpr size_t dim = 3;
    std::vector<uint8_t> left(sq8_fp64::storage_bytes_count<VecSimMetric_L2>(dim));
    std::vector<uint8_t> right(sq8_fp64::storage_bytes_count<VecSimMetric_L2>(dim));
    const std::array<uint8_t, 3> codes = {0, 3, 255};
    const std::array<double, 2> left_metadata = {0.0, 1e15 + 0.125};
    const std::array<double, 2> right_metadata = {0.0, 1e15 + 0.25};
    std::memcpy(left.data(), codes.data(), codes.size() * sizeof(uint8_t));
    std::memcpy(right.data(), codes.data(), codes.size() * sizeof(uint8_t));
    std::memcpy(left.data() + dim, left_metadata.data(), left_metadata.size() * sizeof(double));
    std::memcpy(right.data() + dim, right_metadata.data(), right_metadata.size() * sizeof(double));
    EXPECT_EQ(spaces::L2_SQ8FP64(left.data(), right.data(), dim), 32517.0 / 32.0);
    EXPECT_EQ(spaces::L2_SQ8FP64(right.data(), left.data(), dim), 32517.0 / 32.0);
}

TEST(SQ8FP64Components, TinyDeltaUsesDirectDivision) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    for (size_t dim : {3, 4, 5, 7, 9}) {
        SQ8FP64Preprocessor<VecSimMetric_L2> preprocessor(allocator, dim);
        std::vector<double> input(dim, 6.4e-309);
        input[0] = 0.0;
        input[dim - 1] = 2.55e-308;
        auto in_place = input;
        const auto original = input;
        void *storage = nullptr;
        size_t size = input.size() * sizeof(double);
        preprocessor.preprocessForStorage(input.data(), storage, size, 0);
        const auto *codes = static_cast<const uint8_t *>(storage);
        EXPECT_EQ(size, dim + 2 * sizeof(double));
        EXPECT_EQ(codes[0], 0);
        for (size_t i = 1; i + 1 < dim; ++i) {
            EXPECT_EQ(codes[i], 64);
        }
        EXPECT_EQ(codes[dim - 1], 255);
        EXPECT_EQ(std::memcmp(input.data(), original.data(), input.size() * sizeof(double)), 0);
        preprocessor.preprocessStorageInPlace(in_place.data(), in_place.size() * sizeof(double));
        EXPECT_EQ(std::memcmp(in_place.data(), storage, size), 0);
        allocator->free_allocation(storage);
    }
}

TEST(SQ8FP64Components, SharedFactoryAcceptsNullMean) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const auto components =
        CreateQuantizedIndexComponents<double, VecSimMetric_L2, sq8_fp64>(allocator, 3, nullptr);
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    const std::array<double, 3> input = {1.0, 2.0, 3.0};
    const auto blobs = preprocessors->preprocess(input.data(), input.size() * sizeof(double));
    EXPECT_EQ(calculator->calcDistance(blobs.getStorageBlob(), blobs.getStorageBlob(), 3), 0.0);
}

namespace {
using Vec = std::vector<double>;

double exactDistance(VecSimMetric metric, const Vec &x, const Vec &y) {
    double result = 0.0;
    for (size_t i = 0; i < x.size(); ++i) {
        result += metric == VecSimMetric_L2 ? (x[i] - y[i]) * (x[i] - y[i]) : x[i] * y[i];
    }
    return metric == VecSimMetric_L2 ? result : 1.0 - result;
}

// Vectors that share a large per-coordinate offset: the case centring exists for.
std::vector<Vec> offsetVectors(size_t count, size_t dim, unsigned seed) {
    std::mt19937_64 rng(seed);
    std::normal_distribution<double> offset(0.0, 4.0);
    std::uniform_real_distribution<double> noise(-0.05, 0.05);
    Vec shared(dim);
    for (double &value : shared) {
        value = offset(rng);
    }
    std::vector<Vec> vectors(count, Vec(dim));
    for (auto &vector : vectors) {
        for (size_t i = 0; i < dim; ++i) {
            vector[i] = shared[i] + noise(rng);
        }
    }
    return vectors;
}

Vec meanOf(const std::vector<Vec> &vectors) {
    Vec mean(vectors[0].size(), 0.0);
    for (const auto &vector : vectors) {
        for (size_t i = 0; i < mean.size(); ++i) {
            mean[i] += vector[i];
        }
    }
    for (double &value : mean) {
        value /= double(vectors.size());
    }
    return mean;
}

template <VecSimMetric Metric>
void checkCentredLayout(size_t dim) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const auto vectors = offsetVectors(2, dim, 7);
    const Vec mean = meanOf(vectors);
    vecsim_stl::vector<double> mean_vec(allocator);
    mean_vec.assign(mean.begin(), mean.end());
    QuantPreprocessor<double, Metric, true, sq8_fp64> preprocessor(allocator, dim, mean_vec);
    void *storage = nullptr;
    void *query = nullptr;
    size_t storage_size = dim * sizeof(double);
    size_t query_size = storage_size;
    preprocessor.preprocess(vectors[0].data(), storage, query, storage_size, query_size, 0, 0);

    EXPECT_EQ(storage_size, (sq8_fp64::storage_bytes_count<Metric, true>(dim)));
    EXPECT_EQ(query_size, (sq8_fp64::query_bytes_count<Metric, true>(dim)));
    double centred_min = vectors[0][0] - mean[0];
    double x_mean_ip = 0.0;
    for (size_t i = 0; i < dim; ++i) {
        centred_min = std::min(centred_min, vectors[0][i] - mean[i]);
        x_mean_ip += vectors[0][i] * mean[i];
    }
    EXPECT_DOUBLE_EQ(readMetadata(storage, dim, sq8_fp64::MIN_VAL), centred_min);
    const auto *query_values = static_cast<const double *>(query);
    if constexpr (Metric == VecSimMetric_L2) {
        EXPECT_EQ(storage_size, dim + 2 * sizeof(double));
        EXPECT_EQ(query_size, dim * sizeof(double));
        for (size_t i = 0; i < dim; ++i) {
            EXPECT_EQ(query_values[i], vectors[0][i] - mean[i]);
        }
    } else {
        EXPECT_EQ(storage_size, dim + 3 * sizeof(double));
        EXPECT_EQ(query_size, (dim + 2) * sizeof(double));
        EXPECT_EQ(std::memcmp(query_values, vectors[0].data(), dim * sizeof(double)), 0);
        double y_sum = 0.0;
        for (size_t i = 0; i < dim; ++i) {
            y_sum += vectors[0][i];
        }
        EXPECT_DOUBLE_EQ(readMetadata(query, dim * sizeof(double), sq8_fp64::SUM_QUERY), y_sum);
        EXPECT_NE(sq8_fp64::query_mean_ip_index<Metric>(), sq8_fp64::SUM_QUERY);
        const double tolerance = 1e-12 * (1.0 + std::abs(x_mean_ip));
        EXPECT_NEAR(readMetadata(storage, dim, sq8_fp64::mean_ip_index<Metric>()), x_mean_ip,
                    tolerance);
        EXPECT_NEAR(
            readMetadata(query, dim * sizeof(double), sq8_fp64::query_mean_ip_index<Metric>()),
            x_mean_ip, tolerance);
    }
    allocator->free_allocation(storage);
    allocator->free_allocation(query);
}

TEST(SQ8FP64TrainedComponents, CentredLayout) {
    for (size_t dim : {1, 3, 4, 5, 17}) {
        checkCentredLayout<VecSimMetric_L2>(dim);
        checkCentredLayout<VecSimMetric_IP>(dim);
    }
}

struct DistanceErrors {
    double stored = 0.0;
    double query = 0.0;
};

template <VecSimMetric Metric>
DistanceErrors meanAbsoluteErrors(const IndexComponents<double, double> &components,
                                  const std::vector<Vec> &vectors) {
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    const size_t dim = vectors[0].size();
    DistanceErrors errors;
    size_t pairs = 0;
    for (size_t a = 0; a < vectors.size(); ++a) {
        const auto left = preprocessors->preprocess(vectors[a].data(), dim * sizeof(double));
        for (size_t b = a + 1; b < vectors.size(); ++b) {
            const auto right = preprocessors->preprocess(vectors[b].data(), dim * sizeof(double));
            const double exact = exactDistance(Metric, vectors[a], vectors[b]);
            errors.stored += std::abs(
                calculator->calcDistance(left.getStorageBlob(), right.getStorageBlob(), dim) -
                exact);
            errors.query += std::abs(
                calculator->calcDistanceForQuery(left.getStorageBlob(), right.getQueryBlob(), dim) -
                exact);
            ++pairs;
        }
    }
    errors.stored /= double(pairs);
    errors.query /= double(pairs);
    return errors;
}

template <VecSimMetric Metric>
void checkCentringReducesError() {
    constexpr size_t dim = 32;
    const auto vectors = offsetVectors(24, dim, 11);
    const Vec mean = meanOf(vectors);
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const auto plain =
        meanAbsoluteErrors<Metric>(CreateSQ8FP64IndexComponents<Metric>(allocator, dim), vectors);
    const auto centred = meanAbsoluteErrors<Metric>(
        CreateSQ8FP64IndexComponents<Metric, true>(allocator, dim, mean.data()), vectors);
    // The shared offset makes each plain vector's range far wider than the noise; centring on the
    // mean shrinks the quantization step, and the distance error, by more than an order.
    EXPECT_LT(centred.stored * 10, plain.stored);
    EXPECT_LT(centred.query * 10, plain.query);
}

TEST(SQ8FP64TrainedComponents, CentringReducesErrorL2) {
    checkCentringReducesError<VecSimMetric_L2>();
}

TEST(SQ8FP64TrainedComponents, CentringReducesErrorIP) {
    checkCentringReducesError<VecSimMetric_IP>();
}

// A backend created with a placeholder mean and given the real mean later, as tiered training
// does, must score exactly like one created with that mean.
template <VecSimMetric Metric>
void checkLateMeanMatchesInitialMean() {
    constexpr size_t dim = 9;
    const auto vectors = offsetVectors(4, dim, 23);
    const Vec mean = meanOf(vectors);
    const Vec zeros(dim, 0.0);
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const auto initial = CreateSQ8FP64IndexComponents<Metric, true>(allocator, dim, mean.data());
    const auto late = CreateSQ8FP64IndexComponents<Metric, true>(allocator, dim, zeros.data());
    applyQuantizationMean<double, Metric, sq8_fp64>(*late.preprocessors, *late.indexCalculator,
                                                    std::span<const double>(mean));
    const std::unique_ptr<IndexCalculatorInterface<double>> initial_calc(initial.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> initial_pp(initial.preprocessors);
    const std::unique_ptr<IndexCalculatorInterface<double>> late_calc(late.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> late_pp(late.preprocessors);
    const auto a_initial = initial_pp->preprocess(vectors[0].data(), dim * sizeof(double));
    const auto b_initial = initial_pp->preprocess(vectors[1].data(), dim * sizeof(double));
    const auto a_late = late_pp->preprocess(vectors[0].data(), dim * sizeof(double));
    const auto b_late = late_pp->preprocess(vectors[1].data(), dim * sizeof(double));
    EXPECT_EQ(std::memcmp(a_initial.getStorageBlob(), a_late.getStorageBlob(),
                          sq8_fp64::storage_bytes_count<Metric, true>(dim)),
              0);
    EXPECT_EQ(
        initial_calc->calcDistance(a_initial.getStorageBlob(), b_initial.getStorageBlob(), dim),
        late_calc->calcDistance(a_late.getStorageBlob(), b_late.getStorageBlob(), dim));
    EXPECT_EQ(initial_calc->calcDistanceForQuery(a_initial.getStorageBlob(),
                                                 b_initial.getQueryBlob(), dim),
              late_calc->calcDistanceForQuery(a_late.getStorageBlob(), b_late.getQueryBlob(), dim));
    const auto stored = late_calc->getDistanceDispatch(DistanceMode::StoredToStored);
    const auto query = late_calc->getDistanceDispatch(DistanceMode::StoredToQuery);
    EXPECT_EQ(stored(a_late.getStorageBlob(), b_late.getStorageBlob(), dim),
              late_calc->calcDistance(a_late.getStorageBlob(), b_late.getStorageBlob(), dim));
    EXPECT_EQ(query(a_late.getStorageBlob(), b_late.getQueryBlob(), dim),
              late_calc->calcDistanceForQuery(a_late.getStorageBlob(), b_late.getQueryBlob(), dim));
}

TEST(SQ8FP64TrainedComponents, LateMeanMatchesInitialMeanL2) {
    checkLateMeanMatchesInitialMean<VecSimMetric_L2>();
}

TEST(SQ8FP64TrainedComponents, LateMeanMatchesInitialMeanIP) {
    checkLateMeanMatchesInitialMean<VecSimMetric_IP>();
}

// The dispatched query kernel reads sum(y) from the query blob, while the scalar kernel sums the
// per-element products. Trained IP distances, and Cosine ones built as IP on normalized input as
// the tiered frontend does, must match the scalar kernel plus the mean corrections.
void checkTrainedIPMatchesScalar(size_t dim, bool normalized) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    auto vectors = offsetVectors(3, dim, 31 + unsigned(dim));
    if (normalized) {
        for (auto &vector : vectors) {
            double norm = 0.0;
            for (double value : vector) {
                norm += value * value;
            }
            norm = std::sqrt(norm);
            for (double &value : vector) {
                value /= norm;
            }
        }
    }
    const Vec mean = meanOf(vectors);
    const auto components =
        CreateSQ8FP64IndexComponents<VecSimMetric_IP, true>(allocator, dim, mean.data());
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    const size_t input_size = dim * sizeof(double);
    const auto left = preprocessors->preprocessForStorage(vectors[0].data(), input_size);
    const auto right = preprocessors->preprocessForStorage(vectors[1].data(), input_size);
    const auto query = preprocessors->preprocessQuery(vectors[2].data(), input_size);

    const size_t stored_meta = sq8_fp64::data_bytes_count(dim);
    const size_t query_meta = dim * sizeof(double);
    double y_sum = 0.0;
    double mean_sum_squares = 0.0;
    for (size_t i = 0; i < dim; ++i) {
        y_sum += vectors[2][i];
        mean_sum_squares += mean[i] * mean[i];
    }
    const double scale = 1.0 + std::abs(y_sum) + mean_sum_squares;
    EXPECT_NEAR(readMetadata(query.get(), query_meta, sq8_fp64::SUM_QUERY), y_sum,
                1e-14 * (dim + 1) * scale);

    const double y_mean_ip =
        readMetadata(query.get(), query_meta, sq8_fp64::query_mean_ip_index<VecSimMetric_IP>());
    const double expected_query = spaces::IP_SQ8FP64_FP64(left.get(), query.get(), dim) - y_mean_ip;
    const double tolerance = 1e-12 * (dim + 1) * scale;
    EXPECT_NEAR(calculator->calcDistanceForQuery(left.get(), query.get(), dim), expected_query,
                tolerance);
    EXPECT_NEAR(
        calculator->getDistanceDispatch(DistanceMode::StoredToQuery)(left.get(), query.get(), dim),
        expected_query, tolerance);

    const double x_mean_ip_left =
        readMetadata(left.get(), stored_meta, sq8_fp64::mean_ip_index<VecSimMetric_IP>());
    const double x_mean_ip_right =
        readMetadata(right.get(), stored_meta, sq8_fp64::mean_ip_index<VecSimMetric_IP>());
    const double expected_stored = spaces::IP_SQ8FP64(left.get(), right.get(), dim) -
                                   x_mean_ip_left - x_mean_ip_right + mean_sum_squares;
    EXPECT_NEAR(calculator->calcDistance(left.get(), right.get(), dim), expected_stored, tolerance);
}

// Trained L2 has no mean correction: the dispatched kernels must match the scalar ones on the
// centred stored blobs and the centred query.
void checkTrainedL2MatchesScalar(size_t dim) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const auto vectors = offsetVectors(3, dim, 41 + unsigned(dim));
    const Vec mean = meanOf(vectors);
    const auto components =
        CreateSQ8FP64IndexComponents<VecSimMetric_L2, true>(allocator, dim, mean.data());
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    const size_t input_size = dim * sizeof(double);
    const auto left = preprocessors->preprocessForStorage(vectors[0].data(), input_size);
    const auto right = preprocessors->preprocessForStorage(vectors[1].data(), input_size);
    const auto query = preprocessors->preprocessQuery(vectors[2].data(), input_size);

    const double expected_query = spaces::L2_SQ8FP64_FP64(left.get(), query.get(), dim);
    const double expected_stored = spaces::L2_SQ8FP64(left.get(), right.get(), dim);
    const double tolerance = 1e-12 * (dim + 1);
    EXPECT_NEAR(calculator->calcDistanceForQuery(left.get(), query.get(), dim), expected_query,
                tolerance * (1.0 + expected_query));
    EXPECT_NEAR(
        calculator->getDistanceDispatch(DistanceMode::StoredToQuery)(left.get(), query.get(), dim),
        expected_query, tolerance * (1.0 + expected_query));
    EXPECT_NEAR(calculator->calcDistance(left.get(), right.get(), dim), expected_stored,
                tolerance * (1.0 + expected_stored));
}

TEST(SQ8FP64TrainedComponents, TrainedL2MatchesScalar) {
    for (size_t dim : {1, 3, 4, 5, 8, 16, 17, 31, 64, 67, 128}) {
        SCOPED_TRACE(dim);
        checkTrainedL2MatchesScalar(dim);
    }
}

TEST(SQ8FP64TrainedComponents, TrainedIPAndCosineMatchScalarWithQuerySum) {
    for (size_t dim : {1, 3, 4, 5, 8, 16, 17, 31, 64, 67, 128}) {
        SCOPED_TRACE(dim);
        checkTrainedIPMatchesScalar(dim, false);
        checkTrainedIPMatchesScalar(dim, true);
    }
}

TEST(SQ8FP64TrainedComponents, SharedFactorySelectsCentringFromMean) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const std::array<double, 3> mean = {10.0, 20.0, 30.0};
    const auto components = CreateQuantizedIndexComponents<double, VecSimMetric_L2, sq8_fp64>(
        allocator, 3, mean.data());
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    // Centred, every value is a range end, so the stored codes reconstruct it without error.
    const std::array<double, 3> input = {10.5, 20.5, 29.5};
    const auto blobs = preprocessors->preprocess(input.data(), input.size() * sizeof(double));
    // The query is centred only when the factory picked the WithMean preprocessor.
    const auto *query = static_cast<const double *>(blobs.getQueryBlob());
    EXPECT_EQ(query[0], 0.5);
    EXPECT_EQ(query[1], 0.5);
    EXPECT_EQ(query[2], -0.5);
    EXPECT_NEAR(calculator->calcDistanceForQuery(blobs.getStorageBlob(), blobs.getQueryBlob(), 3),
                0.0, 1e-12);
}

TEST(SQ8FP64TrainedComponents, TrainingStateKeepsDoubleMean) {
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    SQ8TrainingState state(allocator, 2, 2);
    // 1 + 2^-40 is not representable in FP32, so a float mean rounds it to 1.
    const std::array<double, 2> first = {1.0 + 0x1p-40, -3.0};
    const std::array<double, 2> second = {1.0 + 0x1p-40, -5.0};
    const std::array<double, 2> removed = {100.0, 100.0};
    state.add<double>(first);
    state.add<double>(removed);
    state.subtract<double>(removed);
    state.add<double>(second);
    ASSERT_TRUE(state.shouldFinalize());
    const auto mean = state.calculateMean<double>();
    EXPECT_EQ(mean[0], 1.0 + 0x1p-40);
    EXPECT_EQ(mean[1], -4.0);
    EXPECT_EQ(state.calculateMean<float>()[0], 1.0f);
}

struct TrainedIPDistances {
    double stored_xy;
    double stored_yx;
    double query;
};

TrainedIPDistances trainedIPDistances(const Vec &mean, const Vec &x, const Vec &y) {
    const size_t dim = mean.size();
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    const auto components =
        CreateSQ8FP64IndexComponents<VecSimMetric_IP, true>(allocator, dim, mean.data());
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    const auto left = preprocessors->preprocess(x.data(), dim * sizeof(double));
    const auto right = preprocessors->preprocess(y.data(), dim * sizeof(double));
    return {
        .stored_xy = calculator->calcDistance(left.getStorageBlob(), right.getStorageBlob(), dim),
        .stored_yx = calculator->calcDistance(right.getStorageBlob(), left.getStorageBlob(), dim),
        .query = calculator->calcDistanceForQuery(left.getStorageBlob(), right.getQueryBlob(), dim),
    };
}

// The mean terms cancel exactly here, so a correction applied term by term to the base loses
// the base entirely. The query path applies a single term and is checked as a reference.
TEST(SQ8FP64TrainedComponents, StoredIPKeepsBaseUnderLargeMeanTerms) {
    const auto distances = trainedIPDistances({1e8, 0.0}, {1e8, 0.0}, {0.0, 1.0});
    EXPECT_EQ(distances.stored_xy, 1.0);
    EXPECT_EQ(distances.stored_yx, 1.0);
    EXPECT_EQ(distances.query, 1.0);
}

// Each mean term is finite but two of them added together overflow. The query path applies a
// single term and is checked as a reference.
TEST(SQ8FP64TrainedComponents, StoredIPMeanTermsDoNotOverflow) {
    const double value = 1e154;
    const double expected = 1.0 - value * value;
    ASSERT_TRUE(std::isfinite(expected));
    const auto distances = trainedIPDistances({value}, {value}, {value});
    EXPECT_EQ(distances.stored_xy, expected);
    EXPECT_EQ(distances.stored_yx, expected);
    EXPECT_EQ(distances.query, expected);
}

// The sum of the samples overflows a double, but their mean does not.
TEST(SQ8FP64TrainedComponents, TrainingMeanOfLargeSamplesIsFinite) {
    constexpr size_t dim = 1;
    const Vec sample = {1e308};
    const auto allocator = VecSimAllocator::newVecsimAllocator();
    SQ8TrainingState state(allocator, dim, 2);
    state.add<double>(sample);
    state.add<double>(sample);
    ASSERT_TRUE(state.shouldFinalize());
    const auto mean = state.calculateMean<double>();
    ASSERT_EQ(mean[0], sample[0]);

    const auto components =
        CreateSQ8FP64IndexComponents<VecSimMetric_L2, true>(allocator, dim, mean.data());
    const std::unique_ptr<IndexCalculatorInterface<double>> calculator(components.indexCalculator);
    const std::unique_ptr<PreprocessorsContainerAbstract> preprocessors(components.preprocessors);
    const auto blob = preprocessors->preprocess(sample.data(), dim * sizeof(double));
    EXPECT_EQ(calculator->calcDistance(blob.getStorageBlob(), blob.getStorageBlob(), dim), 0.0);
    EXPECT_EQ(calculator->calcDistanceForQuery(blob.getStorageBlob(), blob.getQueryBlob(), dim),
              0.0);
}
} // namespace

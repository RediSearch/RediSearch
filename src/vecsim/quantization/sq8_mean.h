/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include <cassert>
#include <span>

#include "vecsim/spaces/computer/calculator.h"
#include "vecsim/spaces/computer/preprocessor_container.h"

// Install before storing vectors, with queries excluded by the caller. Slot 0 and the calculator
// must be the centered components for StorageType. The frontend handles cosine normalization.
// The mean and the calculator's distances both use StorageType::metadata_type.
template <typename DataType, VecSimMetric Metric, typename StorageType>
    requires QuantPreprocessorInput<DataType, StorageType, true>
void applyQuantizationMean(
    PreprocessorsContainerAbstract &preprocessors,
    IndexCalculatorInterface<typename StorageType::metadata_type> &index_calculator,
    std::span<const typename StorageType::metadata_type> mean) noexcept {
    using DistType = typename StorageType::metadata_type;
    using Preprocessor = QuantPreprocessor<DataType, Metric, true, StorageType>;
    using Calculator = DistanceCalculatorWithNorm<DataType, DistType, Metric, StorageType>;
    auto &container = static_cast<MultiPreprocessorsContainer<DataType, 1> &>(preprocessors);
    auto *preprocessor = container.getPreprocessors()[0];
    assert(dynamic_cast<Preprocessor *>(preprocessor) &&
           dynamic_cast<Calculator *>(&index_calculator));
    static_cast<Preprocessor &>(*preprocessor).setMean(mean);
    static_cast<Calculator &>(index_calculator).setMeanSumSquares(mean);
}

template <QuantInput DataType, VecSimMetric Metric>
void applySQ8Mean(PreprocessorsContainerAbstract &preprocessors,
                  IndexCalculatorInterface<float> &index_calculator,
                  std::span<const float> mean) noexcept {
    applyQuantizationMean<DataType, Metric, vecsim_types::sq8>(preprocessors, index_calculator,
                                                               mean);
}

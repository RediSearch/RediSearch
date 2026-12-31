/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#ifndef BM25_STD_H__
#define BM25_STD_H__

#include "redisearch.h"

#ifdef __cplusplus
extern "C" {
#endif

static const float BM25_STD_K1 = 1.2f;

/** The score bound must start from the same binary32 sum as the numerator. */
static inline float BM25Std_Saturation(void) {
  return BM25_STD_K1 + 1;
}

/** Shared by the regular scorer and the text union collector. The float products
 * and the order of operations affect both the returned score and heap ties. */
static inline double BM25Std_TermScore(double weight, double idf, double f, int docLen,
                                       double avgDocLen) {
  const float b = 0.75f;
  return weight * idf * f * BM25Std_Saturation() /
         (f + BM25_STD_K1 * (1.0f - b + b * (float)docLen / avgDocLen));
}

/** Built-in scorer before any separate normalization step. */
double BM25Std_Score(const ScoringFunctionArgs *ctx, const RSIndexResult *r,
                     const RSDocumentMetadata *dmd, double minScore);

#ifdef __cplusplus
}
#endif

#endif

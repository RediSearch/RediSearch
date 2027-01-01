/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

extern "C" {
#include "hiredis/sds.h"
#include "util/dict.h"
}

#include "buffer/buffer.h"
#include "forward_index.h"
#include "index_result.h"
#include "indexes_scan.h"
#include "alias.h"
#include "query_parser/tokenizer.h"
#include "spec.h"
#include "tokenize.h"
#include "varint_ffi.h"
extern "C" {
#include "vector_index.h"
#include "redis_index.h"
#include "search_disk.h"
#include "search_disk_api.h"
extern RedisSearchDiskAPI *disk;
}
#include "iterators_ffi.h"
#include "yielded_values_ffi.h"
#include "query_term_ffi.h"
#include "sorting_vector_ffi.h"
#include "util/arr.h"
#include "util/references.h"
#include "types_ffi.h"
#include "extension.h"

#include "rmutil/alloc.h"

#include "gtest/gtest.h"

#include "common.h"
#include "index_utils.h"

#include <assert.h>
#include <math.h>
#include <stdio.h>
#include <time.h>
#include <float.h>
#include <algorithm>
#include <array>
#include <iterator>  // std::size
#include <memory>
#include <functional>
#include <vector>
#include <cstdint>
#include <random>
#include <chrono>
#include <iostream>
#include <string>
#include <cstdarg>

class IndexTest : public ::testing::Test {};

// Helper: create a query term for use with NewInvIndIterator_TermQuery.
// Ownership is transferred to the iterator.
static RSQueryTerm *makeTestQueryTerm() {
  RSToken tok = {.str = const_cast<char*>("term"), .len = 4, .flags = 0};
  return NewQueryTerm(&tok, 1);
}

class IndexFlagsTest : public testing::TestWithParam<int> {};

TEST_P(IndexFlagsTest, testRWFlags) {
  IndexFlags indexFlags = (IndexFlags)GetParam();
  size_t index_memsize;
  InvertedIndex *idx = NewInvertedIndex(indexFlags, &index_memsize);
  int useFieldMask = indexFlags & Index_StoreFieldFlags;

  size_t t_fiedlMask_memsize = sizeof(t_fieldMask);
  size_t exp_t_fieldMask_memsize = 16;
  ASSERT_EQ(exp_t_fieldMask_memsize, t_fiedlMask_memsize);

  size_t exp_idx_no_block_memsize = 32;

  if (useFieldMask) {
    exp_idx_no_block_memsize += t_fiedlMask_memsize;
  }

  size_t expectedIndexSize = exp_idx_no_block_memsize;
  // The memory occupied by a new inverted index depends of its flags
  // see NewInvertedIndex() for details
  ASSERT_EQ(expectedIndexSize, index_memsize);

  for (size_t i = 0; i < 200; i++) {

    ForwardIndexEntry h;
    h.docId = i + 1; // docId starts from 1
    h.fieldMask = 1;
    h.freq = (1 + i % 100) / (float)101;

    h.vw = NewVarintVectorWriter(8);
    for (int n = 0; n < i % 4; n++) {
      VVW_Write(h.vw, n);
    }
    VVW_Truncate(h.vw);

    InvertedIndex_WriteForwardIndexEntry(idx, &h, false);

    // printf("doc %d, score %f offset %zd\n", h.docId, h.docScore, w->bw.buf->offset);
    VVW_Free(h.vw);
  }

  ASSERT_EQ(200, InvertedIndex_NumDocs(idx));
  if ((indexFlags & INDEX_STORAGE_MASK) != Index_DocIdsOnly) {
    ASSERT_EQ(2, InvertedIndex_NumBlocks(idx));
  } else {
    ASSERT_EQ(1, InvertedIndex_NumBlocks(idx));
  }
  ASSERT_EQ(200, InvertedIndex_LastId(idx));

  for (int xx = 0; xx < 1; xx++) {
    IndexDecoderCtx decoderCtx = {.fieldmask_tag = IndexDecoderCtx_FieldMask, .fieldmask = RS_FIELDMASK_ALL};
    IndexReader *reader = NewIndexReader(idx, decoderCtx);
    RSIndexResult *res = NewTokenRecord(NULL, 1);
    res->freq = 1;
    res->fieldMask = RS_FIELDMASK_ALL;

    int n = 1;
    IteratorStatus rc;
    while (IndexReader_Next(reader, res)) {
      ASSERT_EQ(res->docId, n);
      n++;
    }
    IndexReader_Free(reader);
    IndexResult_Free(res);
  }

  InvertedIndex_Free(idx);
}

INSTANTIATE_TEST_SUITE_P(IndexFlagsP, IndexFlagsTest, ::testing::Values(
    // 1. Full encoding - docId, freq, flags, offset
    int(Index_StoreFreqs | Index_StoreTermOffsets | Index_StoreFieldFlags),
    int(Index_StoreFreqs | Index_StoreTermOffsets | Index_StoreFieldFlags | Index_WideSchema),
    // 2. (Frequency, Field)
    int(Index_StoreFreqs | Index_StoreFieldFlags),
    int(Index_StoreFreqs | Index_StoreFieldFlags | Index_WideSchema),
    // 3. Frequencies only
    int(Index_StoreFreqs),
    // 4. Field only
    int(Index_StoreFieldFlags),
    int(Index_StoreFieldFlags | Index_WideSchema),
    // 5. (field, offset)
    int(Index_StoreFieldFlags | Index_StoreTermOffsets),
    int(Index_StoreFieldFlags | Index_StoreTermOffsets | Index_WideSchema),
    // 6. (offset)
    int(Index_StoreTermOffsets),
    // 7. (freq, offset) Store term offsets but not field flags
    int(Index_StoreFreqs | Index_StoreTermOffsets),
    // 0. docid only
    int(Index_DocIdsOnly)
));

TEST_F(IndexTest, testUnion) {
  int oldConfig = RSGlobalConfig.iteratorsConfigParams.minUnionIterHeap;
  for (int cfg = 0; cfg < 2; ++cfg) {
    InvertedIndex *w = createPopulateTermsInvIndex(10, 2);
    InvertedIndex *w2 = createPopulateTermsInvIndex(10, 3);

    // printf("Reading!\n");
    QueryIterator **irs = (QueryIterator **)rm_calloc(2, sizeof(QueryIterator *));
    FieldMaskOrIndex f = {.mask_tag = FieldMaskOrIndex_Mask, .mask = RS_FIELDMASK_ALL};
    MockQueryEvalCtx mockQctx(10, 10);
    irs[0] = NewInvIndIterator_TermQuery(w, &mockQctx.sctx, f, makeTestQueryTerm(), 1);
    irs[1] = NewInvIndIterator_TermQuery(w2, &mockQctx.sctx, f, makeTestQueryTerm(), 1);
    IteratorsConfig config{};
    iteratorsConfig_init(&config);
    QueryIterator *ui = NewUnionIterator(irs, 2, 0, 1, QN_UNION, NULL, &config);
    int expected[] = {2, 3, 4, 6, 8, 9, 10, 12, 14, 15, 16, 18, 20, 21, 24, 27, 30};
    int i = 0;
    while (ui->Read(ui) != ITERATOR_EOF) {
      // printf("%d <=> %d\n", h.docId, expected[i]);
      ASSERT_EQ(expected[i], ui->lastDocId);
      i++;

      RSIndexResult *copy = IndexResult_DeepCopy(ui->current);
      ASSERT_TRUE(copy != NULL);
      ASSERT_TRUE(copy != ui->current);
      ASSERT_EQ(copy->data.term.tag, RSTermRecord_Owned);

      ASSERT_EQ(copy->docId, ui->current->docId);
      ASSERT_EQ(copy->data.tag, ui->current->data.tag);

      IndexResult_Free(copy);

      // printf("%d, ", h.docId);
    }


    // test read after skip goes to next id
    ui->Rewind(ui);
    ASSERT_EQ(ui->SkipTo(ui, 6), ITERATOR_OK);
    ASSERT_EQ(ui->lastDocId, 6);
    ASSERT_EQ(ui->Read(ui), ITERATOR_OK);
    ASSERT_EQ(ui->lastDocId, 8);
    // test for last id
    ASSERT_EQ(ui->SkipTo(ui, 30), ITERATOR_OK);
    ASSERT_EQ(ui->lastDocId, 30);
    ASSERT_EQ(ui->Read(ui), ITERATOR_EOF);

    ui->Free(ui);
    // IndexResult_Free(&h);
    InvertedIndex_Free(w);
    InvertedIndex_Free(w2);

    // change config parameter to use UI_ReadHigh and UI_SkipToHigh
    RSGlobalConfig.iteratorsConfigParams.minUnionIterHeap = 1;
  }
  RSGlobalConfig.iteratorsConfigParams.minUnionIterHeap = oldConfig;
}

TEST_F(IndexTest, testWeight) {
  InvertedIndex *w = createPopulateTermsInvIndex(10, 1);
  InvertedIndex *w2 = createPopulateTermsInvIndex(10, 2);
  FieldMaskOrIndex fieldMaskOrIndex = {.index_tag = FieldMaskOrIndex_Index, .index = RS_INVALID_FIELD_INDEX};
  QueryIterator **irs = (QueryIterator **)rm_calloc(2, sizeof(QueryIterator *));
  MockQueryEvalCtx mockQctx(10, 10);
  irs[0] = NewInvIndIterator_TermQuery(w, &mockQctx.sctx, fieldMaskOrIndex, makeTestQueryTerm(), 0.5);
  FieldMaskOrIndex f = {.mask_tag = FieldMaskOrIndex_Mask, .mask = RS_FIELDMASK_ALL};
  irs[1] = NewInvIndIterator_TermQuery(w2, &mockQctx.sctx, f, makeTestQueryTerm(), 1);
  IteratorsConfig config{};
  iteratorsConfig_init(&config);
  QueryIterator *ui = NewUnionIterator(irs, 2, 0, 0.8, QN_UNION, NULL, &config);
  int expected[] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 14, 16, 18, 20};
  int i = 0;
  while (ui->Read(ui) != ITERATOR_EOF) {
    RSIndexResult *h = ui->current;
    // printf("%d <=> %d\n", h.docId, expected[i]);
    ASSERT_EQ(h->docId, expected[i++]);
    ASSERT_EQ(h->weight, 0.8);
    const RSAggregateResult *agg = IndexResult_AggregateRef(h);
    if (AggregateResult_NumChildren(agg) == 2) {
      ASSERT_EQ(AggregateResult_Get(agg, 0)->weight, 0.5);
      ASSERT_EQ(AggregateResult_Get(agg, 1)->weight, 1);
    } else {
      if (i <= 10) {
        ASSERT_EQ(AggregateResult_Get(agg, 0)->weight, 0.5);
      } else {
        ASSERT_EQ(AggregateResult_Get(agg, 0)->weight, 1);
      }
    }
  }

  ui->Free(ui);
  // IndexResult_Free(&h);
  InvertedIndex_Free(w);
  InvertedIndex_Free(w2);
}

TEST_F(IndexTest, testNot) {
  auto ctx = std::make_unique<MockQueryEvalCtx>();
  InvertedIndex *w = createPopulateTermsInvIndex(16, 1);
  // not all numbers that divide by 3
  InvertedIndex *w2 = createPopulateTermsInvIndex(10, 3);
  QueryIterator **irs = (QueryIterator **)rm_calloc(2, sizeof(QueryIterator *));
  FieldMaskOrIndex f = {.mask_tag = FieldMaskOrIndex_Mask, .mask = RS_FIELDMASK_ALL};
  MockQueryEvalCtx mockQctx(16, 16);
  irs[0] = NewInvIndIterator_TermQuery(w, &mockQctx.sctx, f, makeTestQueryTerm(), 1);
  MockQueryEvalCtx mockQctx2(10, 10);
  irs[1] = NewNotIterator(NewInvIndIterator_TermQuery(w2, &mockQctx2.sctx, f, makeTestQueryTerm(), 1), InvertedIndex_LastId(w2), 1, &ctx->qctx);

  QueryIterator *ui = NewIntersectionIterator(irs, 2, -1, 0, 1);
  int expected[] = {1, 2, 4, 5, 7, 8, 10, 11, 13, 14, 16};
  int i = 0;
  while (ui->Read(ui) != ITERATOR_EOF) {
    // printf("%d <=> %d\n", h->docId, expected[i]);
    ASSERT_EQ(expected[i++], ui->lastDocId);
    // printf("%d, ", h.docId);
  }

  ui->Free(ui);
  // IndexResult_Free(&h);
  InvertedIndex_Free(w);
  InvertedIndex_Free(w2);
}

TEST_F(IndexTest, testPureNot) {
  InvertedIndex *w = createPopulateTermsInvIndex(10, 3);
  auto ctx = std::make_unique<MockQueryEvalCtx>();
  FieldMaskOrIndex f = {.mask_tag = FieldMaskOrIndex_Mask, .mask = RS_FIELDMASK_ALL};
  MockQueryEvalCtx mockQctx(10, 10);
  QueryIterator *ir = NewNotIterator(NewInvIndIterator_TermQuery(w, &mockQctx.sctx, f, makeTestQueryTerm(), 1), InvertedIndex_LastId(w) + 5, 1, &ctx->qctx);

  RSIndexResult *h = NULL;
  int expected[] = {1,  2,  4,  5,  7,  8,  10, 11, 13, 14, 16, 17, 19,
                    20, 22, 23, 25, 26, 28, 29, 31, 32, 33, 34, 35};
  int i = 0;
  while (ir->Read(ir) != ITERATOR_EOF) {

    // printf("%d <=> %d\n", h->docId, expected[i]);
    ASSERT_EQ(expected[i++], ir->lastDocId);
  }
  ir->Free(ir);
  InvertedIndex_Free(w);
}

TEST_F(IndexTest, testNumericInverted) {
  size_t index_memsize;
  InvertedIndex *idx = NewInvertedIndex(Index_StoreNumeric, &index_memsize);

  size_t sz = 0;
  size_t expected_sz = 0;
  size_t written_bytes = 0;
  size_t bytes_per_entry = 0;
  size_t buff_cap = 0; // Initial block capacity

  for (int i = 0; i < 75; i++) {
    // The buffer has an initial capacity of 0 bytes
    // For values < 7 (tiny numbers) the header (H) and value (V) will occupy
    // only 1 byte.
    // For values >= 7, the header will occupy 1 byte, and the value 1 bytes.
    //
    // The delta will occupy 1 byte.
    // The first entry has zero delta, so it will not be written.
    //
    // The buffer will grow when there is not enough space to write the entry
    //
    // The number of bytes added to the capacity is defined by the formula:
    // MIN(1 + buf.cap / 5, 1024 * 1024)  (see controlled_cursor.rs reserve_and_pad())
    //
    //   | H + V | Delta | Bytes     | Written  | Buff cap | Available | sz
    // i | bytes | bytes | per Entry | bytes    |          | size      |
    // ----------------------------------------------------------------------
    // 0 | 1     | 0     | 1         |  1       |  1       | 0         | 1
    // 1 | 1     | 1     | 2         |  3       |  3       | 0         | 2
    // 2 | 1     | 1     | 2         |  5       |  5       | 0         | 2
    // 3 | 1     | 1     | 2         |  7       |  7       | 0         | 2
    // 4 | 1     | 1     | 2         |  9       |  9       | 0         | 2
    // 5 | 1     | 1     | 2         | 11       | 11       | 0         | 2
    // 6 | 1     | 1     | 2         | 13       | 14       | 1         | 3
    // 7 | 2     | 1     | 3         | 16       | 17       | 1         | 3
    // 8 | 2     | 1     | 3         | 19       | 21       | 2         | 4
    // 9 | 2     | 1     | 3         | 22       | 26       | 4         | 5

    if (i < 1) {
      bytes_per_entry = 1;
    } else if (i < 7) {
      bytes_per_entry = 2;
    } else {
      bytes_per_entry = 3;
    }

    // Simulate the buffer growth to get the expected size
    written_bytes += bytes_per_entry;
    size_t target_cap = buff_cap;
    while (target_cap < written_bytes) {
      target_cap += MIN(1 + target_cap / 5, 1024 * 1024);
    }

    expected_sz = target_cap - buff_cap;
    buff_cap = target_cap;

    // The first write add an index block of 48 bytes
    // and the vector header
    if (i < 1) {
      expected_sz += 48 + 8;
    }

    // Check if the write matches the simulation
    sz = InvertedIndex_WriteNumericEntry(idx, i + 1, (double)(i + 1)).mem_growth;
    ASSERT_EQ(sz, expected_sz) << " at i=" << i;
  }
  ASSERT_EQ(75, InvertedIndex_LastId(idx));

  // printf("written %zd bytes\n", IndexBlock_DataLen(&idx->blocks[0]));

  IndexDecoderCtx decoderCtx = {.tag = IndexDecoderCtx_None};
  IndexReader *reader = NewIndexReader(idx, decoderCtx);
  RSIndexResult *res = NewNumericResult();

  t_docId i = 1;
  while (IndexReader_Next(reader, res)) {
    // printf("%d %f\n", res->docId, res->num.value);

    ASSERT_EQ(i++, res->docId);
    ASSERT_EQ(IndexResult_NumValue(res), (float)res->docId);
  }
  IndexReader_Free(reader);
  IndexResult_Free(res);
  InvertedIndex_Free(idx);
}

TEST_F(IndexTest, testNumericVaried) {
  // For various numeric values, of different types (NUM_ENCODING_COMMON_TYPE_TINY,
  // NUM_ENCODING_COMMON_TYPE_FLOAT, etc..) check that the number of allocated
  // bytes in buffers is as expected.

  size_t index_memsize;
  InvertedIndex *idx = NewInvertedIndex(Index_StoreNumeric, &index_memsize);

  static const double nums[] = {0,          0.13,          0.001,     -0.1,     1.0,
                                5.0,        4.323,         65535,     65535.53, 32768.432,
                                1LLU << 32, -(1LLU << 32), 1LLU << 40};
  static const size_t numCount = sizeof(nums) / sizeof(double);

  for (size_t i = 0; i < numCount; i++) {
    size_t sz = InvertedIndex_WriteNumericEntry(idx, i + 1, nums[i]).mem_growth;
    // printf("[%lu]: Stored %lf\n", i, nums[i]);
  }

  IndexDecoderCtx decoderCtx = {.tag = IndexDecoderCtx_None};
  IndexReader *reader = NewIndexReader(idx, decoderCtx);
  RSIndexResult *res = NewNumericResult();

  for (size_t i = 0; i < numCount; i++) {
    // printf("Checking i=%lu. Expected=%lf\n", i, nums[i]);
    ASSERT_TRUE(IndexReader_Next(reader, res));
    ASSERT_LT(fabs(nums[i] - IndexResult_NumValue(res)), 0.01);
  }

  ASSERT_FALSE(IndexReader_Next(reader, res));
  IndexReader_Free(reader);
  IndexResult_Free(res);
  InvertedIndex_Free(idx);
}

typedef struct {
  double value;
} encodingInfo;
static const encodingInfo infos[] = {
    {0},                    // 0
    {1},                    // 1
    {63},                   // 2
    {-1},                   // 3
    {-63},                  // 4
    {64},                   // 5
    {-64},                  // 6
    {255},                  // 7
    {-255},                 // 8
    {65535},                // 9
    {-65535},               // 10
    {16777215},             // 11
    {-16777215},            // 12
    {4294967295},           // 13
    {-4294967295},          // 14
    {4294967295 + 1},       // 15
    {4294967295 + 2},       // 16
    {549755813888.0},       // 17
    {549755813888.0 + 2},   // 18
    {549755813888.0 - 23},  // 19
    {-549755813888.0},      // 20
    {1503342028.957225},   // 21
    {42.4345},              // 22
    {(float)0.5},           // 23
    {DBL_MAX},             // 24
    {UINT64_MAX >> 12},     // 25
    {INFINITY},             // 26
    {-INFINITY}             // 27
};

void testNumericEncodingHelper(bool isMulti) {
  static const size_t numInfos = sizeof(infos) / sizeof(infos[0]);
  size_t index_memsize;
  InvertedIndex *idx = NewInvertedIndex(Index_StoreNumeric, &index_memsize);

  for (size_t ii = 0; ii < numInfos; ii++) {
    // printf("\n[%lu]: Expecting Val=%lf, Sz=%lu\n", ii, infos[ii].value, infos[ii].size);
    size_t sz = InvertedIndex_WriteNumericEntry(idx, ii + 1, infos[ii].value).mem_growth;

    if (isMulti) {
      size_t sz = InvertedIndex_WriteNumericEntry(idx, ii + 1, infos[ii].value).mem_growth;
    }
  }

  IndexDecoderCtx decoderCtx = {.tag = IndexDecoderCtx_None};
  IndexReader *reader = NewIndexReader(idx, decoderCtx);
  RSIndexResult *res = NewNumericResult();

  for (size_t ii = 0; ii < numInfos; ii++) {
    // printf("\nReading [%lu]\n", ii);

    ASSERT_TRUE(IndexReader_Next(reader, res));
    // printf("%lf <-> %lf\n", infos[ii].value, res->num.value);
    if (isinf(infos[ii].value)) {
      ASSERT_EQ(infos[ii].value, IndexResult_NumValue(res));
    } else {
      ASSERT_NEAR(infos[ii].value, IndexResult_NumValue(res), 0.01);
    }

    if (isMulti) {
      // In multi mode, each value is written twice, so read it again
      ASSERT_TRUE(IndexReader_Next(reader, res));
      if (isinf(infos[ii].value)) {
        ASSERT_EQ(infos[ii].value, IndexResult_NumValue(res));
      } else {
        ASSERT_NEAR(infos[ii].value, IndexResult_NumValue(res), 0.01);
      }
    }
  }

  IndexReader_Free(reader);
  IndexResult_Free(res);
  InvertedIndex_Free(idx);
}

TEST_F(IndexTest, testNumericEncoding) {
  testNumericEncodingHelper(0);
}

TEST_F(IndexTest, testNumericEncodingMulti) {
  testNumericEncodingHelper(1);
}

TEST_F(IndexTest, testIntersection) {

  InvertedIndex *w = createPopulateTermsInvIndex(100000, 4);
  InvertedIndex *w2 = createPopulateTermsInvIndex(100000, 2);

  QueryIterator **irs = (QueryIterator **)rm_calloc(2, sizeof(QueryIterator *));
  FieldMaskOrIndex f = {.mask_tag = FieldMaskOrIndex_Mask, .mask = RS_FIELDMASK_ALL};
  MockQueryEvalCtx mockQctx(100000, 100000);
  irs[0] = NewInvIndIterator_TermQuery(w, &mockQctx.sctx, f, makeTestQueryTerm(), 1);
  irs[1] = NewInvIndIterator_TermQuery(w2, &mockQctx.sctx, f, makeTestQueryTerm(), 1);

  int count = 0;
  QueryIterator *ii = NewIntersectionIterator(irs, 2, -1, 0, 1);

  uint32_t topFreq = 0;
  while (ii->Read(ii) != ITERATOR_EOF) {
    RSIndexResult *h = ii->current;
    ASSERT_EQ(h->data.tag, RSResultData_Intersection);
    ASSERT_TRUE(IndexResult_IsAggregate(h));
    ASSERT_TRUE(RSIndexResult_HasOffsets(h));
    topFreq = std::max(topFreq, h->freq);

    RSIndexResult *copy = IndexResult_DeepCopy(h);
    ASSERT_TRUE(copy != NULL);
    ASSERT_TRUE(copy != h);
    ASSERT_EQ(copy->data.term.tag, RSTermRecord_Owned);

    ASSERT_TRUE(copy->docId == h->docId);
    ASSERT_TRUE(copy->data.tag == RSResultData_Intersection);
    ASSERT_EQ((count * 2 + 2) * 2, h->docId);
    ASSERT_EQ(2, h->freq);
    IndexResult_Free(copy);
    ++count;
  }

  // int count = IR_Intersect(r1, r2, onIntersect, &ctx);

  // printf("%d intersections in %lldms, %.0fns per iteration\n", count,
  // TimeSampler_DurationMS(&ts),
  // 1000000 * TimeSampler_IterationMS(&ts));
  // printf("top freq: %f\n", topFreq);
  ASSERT_EQ(count, 50000);
  ASSERT_EQ(topFreq, 2);

  // test read after skip goes to next id
  ii->Rewind(ii);
  ASSERT_EQ(ii->SkipTo(ii, 8), ITERATOR_OK);
  ASSERT_EQ(ii->lastDocId, 8);
  ASSERT_EQ(ii->Read(ii), ITERATOR_OK);
  ASSERT_EQ(ii->lastDocId, 12);
  // test for last id
  ASSERT_EQ(ii->SkipTo(ii, 200000), ITERATOR_OK);
  ASSERT_EQ(ii->lastDocId, 200000);
  ASSERT_EQ(ii->Read(ii), ITERATOR_EOF);

  ii->Free(ii);
  // IndexResult_Free(&h);
  InvertedIndex_Free(w);
  InvertedIndex_Free(w2);
}

TEST_F(IndexTest, testMetric_VectorRange) {

  size_t n = 100;
  size_t d = 4;
  size_t k = 10;
  VecSimMetric met = VecSimMetric_Cosine;
  VecSimType t = VecSimType_FLOAT32;

  // Create vector index
  VecSimLogCtx logCtx = { .index_field_name = "v" };
  VecSimParams params{.algo = VecSimAlgo_HNSWLIB,
                      .algoParams = {.hnswParams = HNSWParams{.type = t,
                                               .dim = d,
                                               .metric = met,
                                               .initialCapacity = n,
                                               .M = 16,
                                               .efConstruction = 100}},
                      .logCtx = &logCtx};
  VecSimIndex *index = VecSimIndex_New(&params);
  for (size_t i = 1; i <= n; i++) {
    float f[d];
    f[0] = 1.0f;
    for (size_t j = 1; j < d; j++) {
      f[j] = (float)i / n;
    }
    VecSimIndex_AddVector(index, (const void *)f, (int)i);
  }
  ASSERT_EQ(VecSimIndex_IndexSize(index), n);

  float query[] = {(float)n, (float)n, (float)n, (float)n};
  RangeVectorQuery range_query = {
      .vector = query, .vecLen = sizeof(query), .radius = 0.2, .order = BY_ID};
  VecSimQueryParams queryParams = {0};
  queryParams.hnswRuntimeParams.efRuntime = n;

  // Drive the production lazy range path: the VecSim range query is deferred to the iterator's
  // first Read/SkipTo, and must run on the *raw* query vector. The explicit UNARMED timeout
  // mirrors request-owned state without imposing a deadline on the test.
  QueryRequestLimits timeout = {};
  TimeoutConfig timeoutConfig = {};
  timeoutConfig.timeoutPolicy = TimeoutPolicy_Return;
  timeoutConfig.queryTimeoutMS = 0;
  QueryRequestLimits_Init(&timeout, &timeoutConfig);
  QueryIterator *vecIt = NewLazyVectorRangeIteratorFromParams(
      index, range_query.vector, range_query.vecLen, range_query.radius, queryParams,
      range_query.order, /*yields_metric=*/true, &timeout);
  size_t count = 0;
  size_t lowest_id = 25;
  size_t n_expected_res = n - lowest_id + 1;

  // Expect to get top 76 results that are within the range, with ids: 25, 26, ... , 100.
  // VecSimIndex_GetDistanceFrom_Unsafe does not normalize its input, so compute expected distances
  // against a normalized copy. The iterator runs its deferred range query on its own copy of the
  // raw `query`.
  float query_normalized[d];
  memcpy(query_normalized, query, sizeof(query));
  VecSim_Normalize(nullptr, query_normalized, d, t);
  while (vecIt->Read(vecIt) != ITERATOR_EOF) {
    RSIndexResult *h = vecIt->current;
    ASSERT_EQ(h->data.tag, RSResultData_Metric);
    ASSERT_EQ(h->docId, lowest_id + count);
    double exp_dist = VecSimIndex_GetDistanceFrom_Unsafe(index, h->docId, query_normalized);
    ASSERT_EQ(IndexResult_NumValue(h), exp_dist);
    ASSERT_EQ(YieldedValues_AsSlice(&h->yieldedValues).data[0].value, exp_dist);
    count++;
  }
  ASSERT_EQ(count, n_expected_res);
  ASSERT_TRUE(vecIt->atEOF);

  vecIt->Rewind(vecIt);
  ASSERT_FALSE(vecIt->atEOF);
  ASSERT_EQ(vecIt->NumEstimated(vecIt), n_expected_res);

  // Read one result to verify that we get the minimum id after rewind.
  ASSERT_EQ(vecIt->Read(vecIt), ITERATOR_OK);
  ASSERT_EQ(vecIt->lastDocId, lowest_id);

  // Test valid combinations of SkipTo
  ASSERT_EQ(vecIt->SkipTo(vecIt, lowest_id + 10), ITERATOR_OK);
  ASSERT_EQ(vecIt->lastDocId, lowest_id + 10);
  double exp_dist = VecSimIndex_GetDistanceFrom_Unsafe(index, vecIt->lastDocId, query_normalized);
  ASSERT_EQ(IndexResult_NumValue(vecIt->current), exp_dist);
  ASSERT_EQ(YieldedValues_AsSlice(&vecIt->current->yieldedValues).data[0].value, exp_dist);

  ASSERT_EQ(vecIt->SkipTo(vecIt, n-1), ITERATOR_OK);
  ASSERT_EQ(vecIt->lastDocId, n-1);
  exp_dist = VecSimIndex_GetDistanceFrom_Unsafe(index, vecIt->lastDocId, query_normalized);
  ASSERT_EQ(IndexResult_NumValue(vecIt->current), exp_dist);
  ASSERT_EQ(YieldedValues_AsSlice(&vecIt->current->yieldedValues).data[0].value, exp_dist);

  // Invalid SkipTo
  ASSERT_EQ(vecIt->SkipTo(vecIt, n+1), ITERATOR_EOF);
  ASSERT_EQ(vecIt->lastDocId, n - 1);
  ASSERT_EQ(vecIt->SkipTo(vecIt, n), ITERATOR_EOF);
  ASSERT_EQ(vecIt->SkipTo(vecIt, lowest_id + 10), ITERATOR_EOF);

  // Rewind and test skipping to the first id.
  vecIt->Rewind(vecIt);
  ASSERT_EQ(vecIt->lastDocId, 0);
  ASSERT_EQ(vecIt->SkipTo(vecIt, lowest_id), ITERATOR_OK);
  ASSERT_EQ(vecIt->lastDocId, lowest_id);

  // check rerun and abort (go over only half of the results)
  count = 1;
  for (size_t i = 0; i < n_expected_res/2; i++) {
    ASSERT_EQ(vecIt->Read(vecIt), ITERATOR_OK);
    RSIndexResult *h = vecIt->current;
    ASSERT_EQ(h->data.tag, RSResultData_Metric);
    ASSERT_EQ(h->docId, lowest_id + count);
    count++;
  }
  ASSERT_EQ(vecIt->lastDocId, lowest_id + count - 1);
  ASSERT_FALSE(vecIt->atEOF);

  vecIt->Free(vecIt);
  VecSimIndex_Free(index);
}

TEST_F(IndexTest, testMetric_SkipTo) {
  size_t results_num = 7;

  t_docId *ids_arr = (t_docId *)rm_malloc(sizeof(t_docId) * results_num);
  t_docId ids[] = {2, 4, 6, 8, 10, 15, 20};
  memcpy(ids_arr, ids, sizeof(t_docId) * results_num);

  double *metrics_arr = (double *)rm_malloc(sizeof(double) * results_num);
  double metrics[7] = {1.0};
  memcpy(metrics_arr, metrics, sizeof(double) * results_num);

  QueryIterator *metric_it = NewMetricIteratorSortedById(ids_arr, metrics_arr, results_num, VECTOR_DISTANCE);

  // Copy the behaviour of INV_IDX_ITERATOR in terms of SkipTo. That is, the iterator will return the
  // next docId whose id is equal or greater than the given id, as if we call Read and returned
  // that id (hence the iterator will advance its pointer).
  ASSERT_EQ(metric_it->SkipTo(metric_it, 1), ITERATOR_NOTFOUND);
  ASSERT_EQ(metric_it->lastDocId, 2);

  ASSERT_EQ(metric_it->SkipTo(metric_it, 3), ITERATOR_NOTFOUND);
  ASSERT_EQ(metric_it->lastDocId, 4);

  ASSERT_EQ(metric_it->SkipTo(metric_it, 8), ITERATOR_OK);
  ASSERT_EQ(metric_it->lastDocId, 8);

  ASSERT_EQ(metric_it->SkipTo(metric_it, 9), ITERATOR_NOTFOUND);
  ASSERT_EQ(metric_it->lastDocId, 10);

  ASSERT_EQ(metric_it->SkipTo(metric_it, 12), ITERATOR_NOTFOUND);
  ASSERT_EQ(metric_it->lastDocId, 15);

  ASSERT_EQ(metric_it->SkipTo(metric_it, 20), ITERATOR_OK);
  ASSERT_EQ(metric_it->lastDocId, 20);

  ASSERT_EQ(metric_it->SkipTo(metric_it, 21), ITERATOR_EOF);
  ASSERT_EQ(metric_it->lastDocId, 20);

  metric_it->Free(metric_it);
}

TEST_F(IndexTest, testBuffer) {
  // TEST_START();
  Buffer b = {0};
  Buffer_Init(&b, 2);
  BufferWriter w = NewBufferWriter(&b);
  ASSERT_TRUE(w.buf->cap == 2) << "Wrong capacity";
  ASSERT_TRUE(w.buf->data != NULL);
  ASSERT_TRUE(Buffer_Offset(w.buf) == 0);
  ASSERT_TRUE(w.buf->data == BufferWriter_Current(&w));

  const char *x = "helololoolo";
  size_t l = Buffer_Write(&w, (void *)x, strlen(x) + 1);

  ASSERT_TRUE(l == strlen(x) + 1);
  ASSERT_TRUE(Buffer_Offset(w.buf) == l);
  ASSERT_EQ(Buffer_Capacity(w.buf), 14);

  l = WriteVarint(1337654, &w);
  ASSERT_TRUE(l == 3);
  ASSERT_EQ(Buffer_Offset(w.buf), 15);
  ASSERT_EQ(Buffer_Capacity(w.buf), 17);

  Buffer_Truncate(w.buf, 0);

  ASSERT_TRUE(Buffer_Capacity(w.buf) == 15);

  BufferReader br = NewBufferReader(w.buf);
  ASSERT_TRUE(br.pos == 0);

  char *y = (char *)malloc(strlen(x) + 1);
  l = Buffer_Read(&br, y, strlen(x) + 1);
  ASSERT_TRUE(l == strlen(x) + 1);

  ASSERT_TRUE(strcmp(y, x) == 0);
  ASSERT_TRUE(BufferReader_Offset(&br) == l);

  free(y);

  int n = ReadVarint(&br);
  ASSERT_TRUE(n == 1337654);

  Buffer_Free(w.buf);
}

TEST_F(IndexTest, testIndexSpec) {
  const char *title = "title", *body = "body", *foo = "foo", *bar = "bar", *name = "name";
  const char *args[] = {"STOPWORDS", "2",      "hello", "world",    "SCHEMA", title,
                        "text",      "weight", "0.1",   body,       "text",   "weight",
                        "2.0",       foo,      "text",  "sortable", bar,      "numeric",
                        "sortable",  name,     "text",  "nostem"};
  QueryError err = QueryError_Default();
  const char* spec_name = "idx";
  StrongRef ref = IndexSpec_ParseC(NULL, spec_name, args, sizeof(args) / sizeof(const char *), &err);
  IndexSpec *s = (IndexSpec *)StrongRef_Get(ref);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  ASSERT_TRUE(s);
  ASSERT_TRUE(s->numFields == 5);
  ASSERT_TRUE(s->stopwords != NULL);
  ASSERT_TRUE(s->stopwords != DefaultStopWordList());
  ASSERT_TRUE(s->flags & Index_StoreFieldFlags);
  ASSERT_TRUE(s->flags & Index_StoreTermOffsets);
  ASSERT_TRUE(s->flags & Index_HasCustomStopwords);

  ASSERT_TRUE(StopWordList_Contains(s->stopwords, "hello", 5));
  ASSERT_TRUE(StopWordList_Contains(s->stopwords, "world", 5));
  ASSERT_TRUE(!StopWordList_Contains(s->stopwords, "werld", 5));

  const char *realName = IndexSpec_FormatName(s, false);
  ASSERT_STREQ(realName, spec_name);

  const char *obfuscatedName = IndexSpec_FormatName(s, true);
  ASSERT_STREQ(obfuscatedName, "Index@4e7f626df794f6491574a236f22c100c34ed804f");

  const FieldSpec *f = IndexSpec_GetFieldWithLength(s, body, strlen(body));
  ASSERT_TRUE(f != NULL);
  ASSERT_TRUE(FIELD_IS(f, INDEXFLD_T_FULLTEXT));
  ASSERT_STREQ(RediSearch_HiddenStringGet(f->fieldName), body);
  ASSERT_EQ(f->ftWeight, 2.0);
  ASSERT_EQ(FIELD_BIT(f), 2);
  ASSERT_EQ(f->options, 0);
  ASSERT_EQ(f->sortIdx, -1);

  f = IndexSpec_GetFieldWithLength(s, title, strlen(title));
  ASSERT_TRUE(f != NULL);
  ASSERT_TRUE(FIELD_IS(f, INDEXFLD_T_FULLTEXT));
  ASSERT_STREQ(RediSearch_HiddenStringGet(f->fieldName), title);
  ASSERT_TRUE(f->ftWeight == 0.1);
  ASSERT_TRUE(FIELD_BIT(f) == 1);
  ASSERT_TRUE(f->options == 0);
  ASSERT_TRUE(f->sortIdx == -1);

  f = IndexSpec_GetFieldWithLength(s, foo, strlen(foo));
  ASSERT_TRUE(f != NULL);
  ASSERT_TRUE(FIELD_IS(f, INDEXFLD_T_FULLTEXT));
  ASSERT_STREQ(RediSearch_HiddenStringGet(f->fieldName), foo);
  ASSERT_TRUE(f->ftWeight == 1);
  ASSERT_TRUE(FIELD_BIT(f) == 4);
  ASSERT_TRUE(f->options == FieldSpec_Sortable);
  ASSERT_TRUE(f->sortIdx == 0);

  f = IndexSpec_GetFieldWithLength(s, bar, strlen(bar));
  ASSERT_TRUE(f != NULL);
  ASSERT_TRUE(FIELD_IS(f, INDEXFLD_T_NUMERIC));

  ASSERT_STREQ(RediSearch_HiddenStringGet(f->fieldName), bar);
  ASSERT_EQ(f->options, FieldSpec_Sortable | FieldSpec_UNF); // UNF is set implicitly for sortable numerics
  ASSERT_TRUE(f->sortIdx == 1);
  ASSERT_TRUE(IndexSpec_GetFieldWithLength(s, "fooz", 4) == NULL);

  f = IndexSpec_GetFieldWithLength(s, name, strlen(name));
  ASSERT_TRUE(f != NULL);
  ASSERT_TRUE(FIELD_IS(f, INDEXFLD_T_FULLTEXT));
  ASSERT_STREQ(RediSearch_HiddenStringGet(f->fieldName), name);
  ASSERT_TRUE(f->ftWeight == 1);
  ASSERT_TRUE(FIELD_BIT(f) == 8);
  ASSERT_TRUE(f->options == FieldSpec_NoStemming);
  ASSERT_TRUE(f->sortIdx == -1);
  ASSERT_TRUE(s->numSortableFields == 2);

  Indexes_RemoveSpecFromGlobals(ref, false);

  QueryError_ClearError(&err);
  const char *args2[] = {
      "NOOFFSETS", "NOFIELDS", "SCHEMA", title, "text",
  };
  ref = IndexSpec_ParseC(NULL, "idx", args2, sizeof(args2) / sizeof(const char *), &err);
  s = (IndexSpec *)StrongRef_Get(ref);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  ASSERT_TRUE(s);
  ASSERT_TRUE(s->numFields == 1);

  ASSERT_TRUE(!(s->flags & Index_StoreFieldFlags));
  ASSERT_TRUE(!(s->flags & Index_StoreTermOffsets));
  Indexes_RemoveSpecFromGlobals(ref, false);

  const char *args_invalid[] = {
      "NOFIELDS", "MAXTEXTFIELDS", "SCHEMA", title, "TEXT",
  };
  QueryError_ClearError(&err);
  ref = IndexSpec_ParseC(NULL, "idx", args_invalid, sizeof(args_invalid) / sizeof(args_invalid[0]), &err);
  ASSERT_TRUE(QueryError_HasError(&err));
  ASSERT_EQ(nullptr, StrongRef_Get(ref));
  ASSERT_NE(nullptr, strstr(QueryError_GetUserError(&err), "MAXTEXTFIELDS cannot be used with NOFIELDS"));

  // User-reported bug
  const char *args3[] = {"SCHEMA", "ha", "NUMERIC", "hb", "TEXT", "WEIGHT", "1", "NOSTEM"};
  QueryError_ClearError(&err);
  ref = IndexSpec_ParseC(NULL, "idx", args3, sizeof(args3) / sizeof(args3[0]), &err);
  s = (IndexSpec *)StrongRef_Get(ref);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  ASSERT_TRUE(s);
  ASSERT_TRUE(FieldSpec_IsNoStem(s->fields + 1));
  Indexes_RemoveSpecFromGlobals(ref, false);
}

static void fillSchema(std::vector<char *> &args, size_t nfields) {
  args.resize(1 + nfields * 3);
  args[0] = strdup("SCHEMA");
  size_t n = 1;
  for (unsigned i = 0; i < nfields; i++) {
    __ignore__(asprintf(&args[n++], "field%u", i));
    if (i % 2 == 0) {
      args[n++] = strdup("TEXT");
    } else {
      if (i < 40) {
        // odd fields under 40 are TEXT noINDEX
        args[n++] = strdup("TEXT");
        args[n++] = strdup("NOINDEX");
      } else {
        // the rest are numeric
        args[n++] = strdup("NUMERIC");
      }
    }
  }
  args.resize(n);

  // for (int i = 0; i < n; i++) {
  //   printf("%s ", args[i]);
  // }
  // printf("\n");
}

static void freeSchemaArgs(std::vector<char *> &args) {
  for (auto s : args) {
    free(s);
  }
  args.clear();
}

TEST_F(IndexTest, testHugeSpec) {
  int N = 64;
  std::vector<char *> args;
  fillSchema(args, N);

  QueryError err = QueryError_Default();
  StrongRef ref = IndexSpec_ParseC(NULL, "idx", (const char **)&args[0], args.size(), &err);
  IndexSpec *s = (IndexSpec *)StrongRef_Get(ref);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  ASSERT_TRUE(s);
  ASSERT_TRUE(s->numFields == N);
  Indexes_RemoveSpecFromGlobals(ref, false);
  freeSchemaArgs(args);

  // test too big a schema
  N = 300;
  fillSchema(args, N);

  QueryError_ClearError(&err);
  ref = IndexSpec_ParseC(NULL, "idx", (const char **)&args[0], args.size(), &err);
  s = (IndexSpec *)StrongRef_Get(ref);
  ASSERT_TRUE(s == NULL);
  ASSERT_TRUE(QueryError_HasError(&err));
#if (defined(__x86_64__) || defined(__aarch64__) || defined(__arm64__))
  ASSERT_STREQ("SEARCH_LIMIT_OVER Schema is limited to 128 TEXT fields", QueryError_GetUserError(&err));
#else
  ASSERT_STREQ("SEARCH_LIMIT_OVER Schema is limited to 64 TEXT fields", QueryError_GetUserError(&err));
#endif
  freeSchemaArgs(args);
  QueryError_ClearError(&err);
}

TEST_F(IndexTest, testIndexFlags) {

  ForwardIndexEntry h;
  h.docId = 1234;
  h.fieldMask = 0x01;
  h.freq = 1;
  h.vw = NewVarintVectorWriter(8);
  for (int n = 0; n < 10; n++) {
    VVW_Write(h.vw, n);
  }
  VVW_Truncate(h.vw);

  uint32_t flags = INDEX_DEFAULT_FLAGS;
  size_t index_memsize;
  InvertedIndex *w = NewInvertedIndex(IndexFlags(flags), &index_memsize);
  // The memory occupied by a empty inverted index
  // created with INDEX_DEFAULT_FLAGS is 48 bytes,
  // which is the sum of the following (See NewInvertedIndex()):
  // sizeof InvertedIndex                 32
  // storing fieldmask on idx             16
  ASSERT_EQ(48, index_memsize);
  ASSERT_TRUE(InvertedIndex_Flags(w) == flags);
  size_t sz = InvertedIndex_WriteForwardIndexEntry(w, &h, false).mem_growth;
  ASSERT_EQ(73, sz);
  InvertedIndex_Free(w);

  flags &= ~Index_StoreTermOffsets;
  w = NewInvertedIndex(IndexFlags(flags), &index_memsize);
  ASSERT_EQ(48, index_memsize);
  ASSERT_TRUE(!(InvertedIndex_Flags(w) & Index_StoreTermOffsets));
  size_t sz2 = InvertedIndex_WriteForwardIndexEntry(w, &h, false).mem_growth;
  ASSERT_EQ(sz2, 60);
  InvertedIndex_Free(w);

  flags = INDEX_DEFAULT_FLAGS | Index_WideSchema;
  w = NewInvertedIndex(IndexFlags(flags), &index_memsize);
  ASSERT_EQ(48, index_memsize);
  ASSERT_TRUE((InvertedIndex_Flags(w) & Index_WideSchema));
  h.fieldMask = 0xffffffffffff;
  ASSERT_EQ(77, InvertedIndex_WriteForwardIndexEntry(w, &h, false).mem_growth);
  InvertedIndex_Free(w);

  flags &= Index_StoreFreqs;
  w = NewInvertedIndex(IndexFlags(flags), &index_memsize);
  // The memory occupied by a empty inverted index with
  // Index_StoreFieldFlags == 0 is 32 bytes
  // which is the sum of the following (See NewInvertedIndex()):
  // sizeof InvertedIndex                 32
  ASSERT_EQ(32, index_memsize);
  ASSERT_TRUE(!(InvertedIndex_Flags(w) & Index_StoreTermOffsets));
  ASSERT_TRUE(!(InvertedIndex_Flags(w) & Index_StoreFieldFlags));
  sz = InvertedIndex_WriteForwardIndexEntry(w, &h, false).mem_growth;
  ASSERT_EQ(59, sz);
  InvertedIndex_Free(w);

  flags |= Index_StoreFieldFlags | Index_WideSchema;
  w = NewInvertedIndex(IndexFlags(flags), &index_memsize);
  ASSERT_EQ(48, index_memsize);
  ASSERT_TRUE((InvertedIndex_Flags(w) & Index_WideSchema));
  ASSERT_TRUE((InvertedIndex_Flags(w) & Index_StoreFieldFlags));
  h.fieldMask = 0xffffffffffff;
  sz = InvertedIndex_WriteForwardIndexEntry(w, &h, false).mem_growth;
  ASSERT_EQ(67, sz);
  InvertedIndex_Free(w);

  VVW_Free(h.vw);
}

TEST_F(IndexTest, testDocTablePayloadSlotLifecycle) {
  DocTable dt = NewDocTable(10, 10, false);
  const size_t emptySize = dt.memsize;
  RSDocumentMetadata *dmd =
      DocTable_Put(&dt, "doc", 3, 0.5, Document_HasPayloadSlot, nullptr, 0, DocumentType_Hash);
  const t_docId id = dmd->id;
  const size_t baseSize = emptySize + sizeof(RSDocumentMetadata) + sdsAllocSize(dmd->keyPtr);
  const size_t tableSize = dt.size;
  EXPECT_EQ(dt.memsize, baseSize);
  EXPECT_TRUE(dmd->flags & Document_HasPayloadSlot);
  EXPECT_FALSE(hasPayload(dmd->flags));
  EXPECT_EQ(dmd->payload, nullptr);
  dmd->docLen = 7;
  dmd->maxTermFreq = 3;
  dmd->expirationTimeNs = 123456789;

  const std::vector<std::string> payloads = {std::string("a\0b", 3), "longer payload", "x"};
  for (const auto &payload : payloads) {
    EXPECT_EQ(DocTable_SetPayload(&dt, dmd, payload.data(), payload.size()), 1);
    EXPECT_EQ(dt.memsize, baseSize + sizeof(RSPayload) + payload.size());
    EXPECT_TRUE(hasPayload(dmd->flags));
    ASSERT_NE(dmd->payload, nullptr);
    EXPECT_EQ(std::string(dmd->payload->data, dmd->payload->len), payload);
    EXPECT_EQ(dmd->payload->data[payload.size()], '\0');
  }

  DocTable_ClearPayload(&dt, dmd);
  EXPECT_EQ(dt.memsize, baseSize);
  EXPECT_FALSE(hasPayload(dmd->flags));
  EXPECT_TRUE(dmd->flags & Document_HasPayloadSlot);
  EXPECT_EQ(dmd->payload, nullptr);
  DocTable_ClearPayload(&dt, dmd);
  EXPECT_EQ(dt.memsize, baseSize);

  // The low-level setter retains empty payload support; the Hash update path clears it.
  EXPECT_EQ(DocTable_SetPayload(&dt, dmd, "", 0), 1);
  EXPECT_TRUE(hasPayload(dmd->flags));
  EXPECT_EQ(dmd->payload->len, 0u);
  EXPECT_EQ(dt.memsize, baseSize + sizeof(RSPayload));
  DocTable_ClearPayload(&dt, dmd);
  EXPECT_EQ(dt.memsize, baseSize);
  EXPECT_EQ(DocTable_SetPayload(&dt, dmd, "again", 5), 1);
  EXPECT_EQ(dt.memsize, baseSize + sizeof(RSPayload) + 5);

  EXPECT_EQ(dmd->id, id);
  EXPECT_EQ(dt.maxDocId, id);
  EXPECT_EQ(dt.size, tableSize);
  EXPECT_FLOAT_EQ(dmd->score, 0.5);
  EXPECT_EQ(dmd->docLen, 7u);
  EXPECT_EQ(dmd->maxTermFreq, 3u);
  EXPECT_EQ(dmd->expirationTimeNs, 123456789);
  EXPECT_STREQ(dmd->keyPtr, "doc");
  EXPECT_EQ(RSSortingVector_Length(&dmd->sortVector), 0u);

  const RSDocumentMetadata *borrowed = DocTable_Borrow(&dt, id);
  DMD_Return(dmd);
  RSDocumentMetadata *removed = DocTable_DeleteById(&dt, id);
  ASSERT_EQ(removed, borrowed);
  EXPECT_EQ(dt.memsize, emptySize);
  EXPECT_EQ(dt.size, tableSize - 1);
  EXPECT_EQ(DocTable_Borrow(&dt, id), nullptr);
  DMD_Return(removed);
  EXPECT_TRUE(borrowed->flags & Document_Deleted);
  EXPECT_EQ(std::string(borrowed->payload->data, borrowed->payload->len), "again");
  DMD_Return(borrowed);
  DocTable_Free(&dt);
}

TEST_F(IndexTest, testDocTableClearedPayloadSlotAccounting) {
  DocTable dt = NewDocTable(10, 10, false);
  const size_t emptySize = dt.memsize;
  RSDocumentMetadata *dmd =
      DocTable_Put(&dt, "doc", 3, 1.0, Document_DefaultFlags, "payload", 7, DocumentType_Hash);
  const t_docId id = dmd->id;
  EXPECT_TRUE(dmd->flags & Document_HasPayloadSlot);
  DocTable_ClearPayload(&dt, dmd);
  EXPECT_EQ(dt.memsize, emptySize + sizeof(RSDocumentMetadata) + sdsAllocSize(dmd->keyPtr));
  DMD_Return(dmd);
  DMD_Return(DocTable_DeleteById(&dt, id));
  EXPECT_EQ(dt.memsize, emptySize);
  DocTable_Free(&dt);
}

TEST_F(IndexTest, testDocTablePayloadWithoutSlotIsRejected) {
  DocTable dt = NewDocTable(10, 10, false);
  const size_t emptySize = dt.memsize;
  RSDocumentMetadata *dmd =
      DocTable_Put(&dt, "doc", 3, 1.0, Document_DefaultFlags, nullptr, 0, DocumentType_Hash);
  const t_docId id = dmd->id;
  const size_t leanSize =
      emptySize + sizeof(RSDocumentMetadata) - sizeof(RSPayload *) + sdsAllocSize(dmd->keyPtr);
  EXPECT_EQ(dt.memsize, leanSize);
  EXPECT_EQ(DocTable_SetPayload(&dt, dmd, "payload", 7), 0);
  DocTable_ClearPayload(&dt, dmd);
  EXPECT_EQ(dt.memsize, leanSize);
  EXPECT_FALSE(hasPayload(dmd->flags));
  EXPECT_FALSE(dmd->flags & Document_HasPayloadSlot);
  DMD_Return(dmd);
  DMD_Return(DocTable_DeleteById(&dt, id));
  EXPECT_EQ(dt.memsize, emptySize);
  DocTable_Free(&dt);
}

TEST_F(IndexTest, testDocTable) {
  char buf[16];
  DocTable dt = NewDocTable(10, 10, false);
  size_t doc_table_size = sizeof(DocTable) + (10 * sizeof(DMDChain));
  ASSERT_EQ(doc_table_size, (int)dt.memsize);
  t_docId did = 0;
  // N is set to 100 and the max cap of the doc table is 10 so we surely will
  // get overflow and check that everything works correctly
  int N = 100;
  for (int i = 0; i < N; i++) {
    size_t nkey = snprintf(buf, sizeof(buf), "doc_%d", i);
    RSDocumentMetadata *dmd = DocTable_Put(&dt, buf, nkey, (double)i, Document_DefaultFlags, buf, strlen(buf), DocumentType_Hash);
    t_docId nd = dmd->id;
    DMD_Return(dmd);
    ASSERT_EQ(did + 1, nd);
    did = nd;
  }

  ASSERT_EQ(N + 1, dt.size);
  ASSERT_EQ(N, dt.maxDocId);
#ifdef __x86_64__
  ASSERT_EQ(10180 + doc_table_size, (int)dt.memsize);
#endif
  for (int i = 0; i < N; i++) {
    snprintf(buf, sizeof(buf), "doc_%d", i);
    const sds key = DocTable_GetKey(&dt, i + 1, NULL);
    ASSERT_STREQ(key, buf);
    sdsfree(key);

    const RSDocumentMetadata *dmd = DocTable_Borrow(&dt, i + 1);
    ASSERT_TRUE(dmd != NULL);
    ASSERT_TRUE(dmd->flags & Document_HasPayload);
    ASSERT_STREQ(dmd->keyPtr, buf);
    char *pl = dmd->payload->data;
    ASSERT_TRUE(!(strncmp(pl, (char *)buf, dmd->payload->len)));

    ASSERT_EQ((int)dmd->score, i);
    ASSERT_EQ((int)dmd->flags, (int)(Document_DefaultFlags | Document_HasPayload | Document_HasPayloadSlot));

    // key -> docId is no longer stored in the DocTable (it lives on the Redis
    // key as DocIdMeta); delete by the docId we already hold.
    ASSERT_TRUE(DocTable_DeleteById(&dt, dmd->id) != NULL);
    DMD_Return(dmd);

    ASSERT_TRUE((int)(dmd->flags & Document_Deleted));
    DMD_Return(dmd);
    dmd = DocTable_Borrow(&dt, i + 1);
    ASSERT_TRUE(!dmd);
  }

  ASSERT_FALSE(DocTable_Borrow(&dt, N + 2));

  RSDocumentMetadata *dmd = DocTable_Put(&dt, "Hello", 5, 1.0, Document_DefaultFlags, NULL, 0, DocumentType_Hash);
  t_docId strDocId = dmd->id;
  ASSERT_TRUE(0 != strDocId);
  ASSERT_EQ(71 + doc_table_size, (int)dt.memsize);

  // Test that binary keys also work here
  static const char binBuf[] = {"Hello\x00World"};
  const size_t binBufLen = 11;
  DMD_Return(dmd);
  dmd = DocTable_Put(&dt, binBuf, binBufLen, 1.0, Document_DefaultFlags, NULL, 0, DocumentType_Hash);
  ASSERT_TRUE(dmd);
  ASSERT_EQ(148 + doc_table_size, (int)dt.memsize);
  // A fresh Put always assigns a new incremental docId (no key-based dedup).
  ASSERT_NE(dmd->id, strDocId);
  DMD_Return(dmd);
  DocTable_Free(&dt);
}

namespace {
// Frees the table even when an ASSERT returns early.
struct ScopedDocTable {
  DocTable t;
  ScopedDocTable(size_t cap, size_t maxSize) : t(NewDocTable(cap, maxSize, false)) {}
  ~ScopedDocTable() { DocTable_Free(&t); }

  void put(size_t n) {
    char buf[16];
    for (size_t i = 0; i < n; i++) {
      size_t nkey = snprintf(buf, sizeof(buf), "doc_%zu", i);
      DMD_Return(DocTable_Put(&t, buf, nkey, 1.0, Document_DefaultFlags, NULL, 0, DocumentType_Hash));
    }
  }
};
}  // namespace

static void collectLiveId(void *ctx, t_docId docId) {
  static_cast<std::vector<t_docId> *>(ctx)->push_back(docId);
}

TEST_F(IndexTest, testDocTableForEachLiveId) {
  // A max size below N chains documents in shared buckets.
  ScopedDocTable dt(10, 10);
  const size_t N = 100;
  dt.put(N);
  for (t_docId id = 3; id <= N; id += 3) {
    DMD_Return(DocTable_DeleteById(&dt.t, id));
  }

  std::vector<t_docId> ids;
  DocTable_ForEachLiveId(&dt.t, collectLiveId, &ids);
  std::sort(ids.begin(), ids.end());
  std::vector<t_docId> expected;
  for (t_docId id = 0; id <= N + 10; id++) {
    if (DocTable_Exists(&dt.t, id)) {
      expected.push_back(id);
    }
  }
  ASSERT_EQ(N - N / 3, expected.size());
  ASSERT_EQ(expected, ids);
}

TEST_F(IndexTest, testVarintFieldMask) {
  t_fieldMask x = 127;
  size_t expected[] = {0, 2, 1, 1, 2, 0, 2, 0, 2, 3, 0, 0, 3, 0, 0, 4};
  Buffer b = {0};
  Buffer_Init(&b, 1);
  BufferWriter bw = NewBufferWriter(&b);
  for (int i = 0; i < sizeof(t_fieldMask); i++, x |= x << 8) {
    size_t sz = WriteVarintFieldMask(x, &bw);
    ASSERT_EQ(expected[i], sz);
    BufferReader br = NewBufferReader(bw.buf);

    t_fieldMask y = ReadVarintFieldMask(&br);

    ASSERT_EQ(y, x);
    BufferWriter_Seek(&bw, 0);
  }
  Buffer_Free(&b);
}

TEST_F(IndexTest, testDeltaSplits) {
  size_t index_memsize = 0;
  InvertedIndex *idx = NewInvertedIndex((IndexFlags)(INDEX_DEFAULT_FLAGS | Index_WideSchema), &index_memsize);
  ForwardIndexEntry ent = {0};
  ent.docId = 1;
  ent.fieldMask = RS_FIELDMASK_ALL;

  InvertedIndex_WriteForwardIndexEntry(idx, &ent, false);
  ASSERT_EQ(InvertedIndex_NumBlocks(idx), 1);

  ent.docId = 200;
  InvertedIndex_WriteForwardIndexEntry(idx, &ent, false);
  ASSERT_EQ(InvertedIndex_NumBlocks(idx), 1);

  ent.docId = 1LLU << 48;
  InvertedIndex_WriteForwardIndexEntry(idx, &ent, false);
  ASSERT_EQ(InvertedIndex_NumBlocks(idx), 2);
  ent.docId++;
  InvertedIndex_WriteForwardIndexEntry(idx, &ent, false);
  ASSERT_EQ(InvertedIndex_NumBlocks(idx), 2);

  IndexDecoderCtx decoderCtx = {.fieldmask_tag = IndexDecoderCtx_FieldMask, .fieldmask = RS_FIELDMASK_ALL};
  IndexReader *reader = NewIndexReader(idx, decoderCtx);
  RSIndexResult *res = NewTokenRecord(NULL, 1);
  res->freq = 1;
  res->fieldMask = RS_FIELDMASK_ALL;

  ASSERT_TRUE(IndexReader_Next (reader, res));
  ASSERT_EQ(1, res->docId);

  ASSERT_TRUE(IndexReader_Next (reader, res));
  ASSERT_EQ(200, res->docId);

  ASSERT_TRUE(IndexReader_Next (reader, res));
  ASSERT_EQ((1LLU << 48), res->docId);

  ASSERT_TRUE(IndexReader_Next (reader, res));
  ASSERT_EQ((1LLU << 48) + 1, res->docId);

  ASSERT_FALSE(IndexReader_Next (reader, res));

  IndexReader_Free(reader);
  IndexResult_Free(res);
  InvertedIndex_Free(idx);
}

TEST_F(IndexTest, testRawDocId) {
  const int previousConfig = RSGlobalConfig.invertedIndexRawDocidEncoding;
  RSGlobalConfig.invertedIndexRawDocidEncoding = true;
  size_t index_memsize = 0;
  InvertedIndex *idx = NewInvertedIndex(Index_DocIdsOnly, &index_memsize);

  // Add a few entries, all with an odd docId
  for (t_docId id = 1; id < 100; id += 2) {
    RSIndexResult rec = {.docId = id, .data = {.tag = RSResultData_Virtual}};
    InvertedIndex_WriteEntryGeneric(idx, &rec);
  }

  // Test that we can read them back
  FieldMaskOrIndex f = {.mask_tag = FieldMaskOrIndex_Mask, .mask = RS_FIELDMASK_ALL};
  MockQueryEvalCtx mockQctx(100, 50);
  QueryIterator *ir = NewInvIndIterator_TermQuery(idx, &mockQctx.sctx, f, makeTestQueryTerm(), 1);
  for (t_docId id = 1; id < 100; id += 2) {
    ASSERT_EQ(ITERATOR_OK, ir->Read(ir));
    ASSERT_EQ(id, ir->lastDocId);
  }
  ASSERT_EQ(ITERATOR_EOF, ir->Read(ir));

  // Test that we can skip to all the ids
  for (t_docId id = 1; id < 100; id++) {
    ir->Rewind(ir);
    IteratorStatus rc = ir->SkipTo(ir, id);
    RSIndexResult *cur = ir->current;
    if (id % 2 == 0) {
      ASSERT_EQ(ITERATOR_NOTFOUND, rc);
      ASSERT_EQ(id + 1, ir->lastDocId);
      ASSERT_EQ(id + 1, cur->docId) << "Expected to skip to " << id + 1 << " but got " << cur->docId;
    } else {
      ASSERT_EQ(ITERATOR_OK, rc);
      ASSERT_EQ(id, ir->lastDocId);
      ASSERT_EQ(id, cur->docId);
    }
  }

  // Clean up
  ir->Free(ir);
  InvertedIndex_Free(idx);
  RSGlobalConfig.invertedIndexRawDocidEncoding = previousConfig;
}

// Forces disk-mode validation on (SearchDisk_IsEnabledForValidation() reads
// RSGlobalConfig.simulateInFlex) and restores the previous value on scope exit,
// even if an ASSERT_* aborts the test body. (MOD-15148)
struct SimulateInFlexGuard {
  bool prev;
  SimulateInFlexGuard() : prev(RSGlobalConfig.simulateInFlex) {
    RSGlobalConfig.simulateInFlex = true;
  }
  // Non-copyable/movable: a copy would restore the flag twice on scope exit.
  SimulateInFlexGuard(const SimulateInFlexGuard &) = delete;
  SimulateInFlexGuard &operator=(const SimulateInFlexGuard &) = delete;
  ~SimulateInFlexGuard() {
    RSGlobalConfig.simulateInFlex = prev;
  }
};

// Keeps the last RedisModule_Log message and restores the logger on scope exit.
struct CaptureLogGuard {
  using LogFn = void (*)(RedisModuleCtx *, const char *, const char *, ...);
  static std::string last;
  LogFn prev = RedisModule_Log;
  CaptureLogGuard();
  CaptureLogGuard(const CaptureLogGuard &) = delete;
  CaptureLogGuard &operator=(const CaptureLogGuard &) = delete;
  ~CaptureLogGuard();
  static void capture(RedisModuleCtx *, const char *, const char *fmt, ...)
      __attribute__((format(printf, 3, 4)));
};

std::string CaptureLogGuard::last;

CaptureLogGuard::CaptureLogGuard() {
  last.clear();
  RedisModule_Log = capture;
}

CaptureLogGuard::~CaptureLogGuard() {
  RedisModule_Log = prev;
}

void CaptureLogGuard::capture(RedisModuleCtx *, const char *, const char *fmt, ...) {
  std::array<char, BUFSIZ> buffer;
  va_list args;
  va_start(args, fmt);
  vsnprintf(buffer.data(), buffer.size(), fmt, args);
  va_end(args);
  last = buffer.data();
}

// Consumes the parsed spec's StrongRef on scope exit (via
// Indexes_RemoveSpecFromGlobals), so the spec/prefix globals are cleaned up even
// if an ASSERT_* aborts the test body. The StrongRef_Get check skips removal
// only when the parse failed (the ref carries no object). This guard must be the
// sole owner of the ref: do NOT also call Indexes_RemoveSpecFromGlobals on the
// same ref, since that consumes it and the StrongRef_Get here would then be a
// use-after-free. (MOD-15148)
struct SpecCleanupGuard {
  StrongRef ref;
  explicit SpecCleanupGuard(StrongRef r) : ref(r) {
  }
  // Non-copyable/movable: a copy would let two destructors each consume the same
  // StrongRef, double-removing the spec (use-after-free).
  SpecCleanupGuard(const SpecCleanupGuard &) = delete;
  SpecCleanupGuard &operator=(const SpecCleanupGuard &) = delete;
  ~SpecCleanupGuard() {
    if (StrongRef_Get(ref)) {
      Indexes_RemoveSpecFromGlobals(ref, false);
    }
  }
};

TEST_F(IndexTest, testMetadataRegistryLoadsDefinitionsWithoutIndexStorage) {
  auto freeName = [](HiddenString *name) { HiddenString_Free(name, true); };
  std::unique_ptr<HiddenString, decltype(freeName)> name(NewHiddenString("products", 8, true), freeName);
  std::unique_ptr<HiddenString, decltype(freeName)> alias(NewHiddenString("catalog", 7, true), freeName);
  std::unique_ptr<HiddenString, decltype(freeName)> other(NewHiddenString("other", 5, true), freeName);
  HiddenUnicodeString *prefixes[] = {NewHiddenUnicodeString("second:"),
                                     NewHiddenUnicodeStringWithLen("first\0:", 7)};
  FieldSpec field{};
  field.fieldName = field.fieldPath = NewHiddenString("price", 5, true);
  field.types = INDEXFLD_T_NUMERIC;
  field.options = FieldSpec_Sortable;
  field.sortIdx = 0;

  IndexDefinitionParams params{};
  params.name = name.get();
  params.generation = 37;
  params.schema_version = 2;
  params.document_type = DocumentType_Hash;
  params.fields = &field;
  params.nfields = 1;
  params.prefixes = prefixes;
  params.num_prefixes = std::size(prefixes);
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> definition(
      IndexDefinition_New(&params), IndexSpecCache_Decref);
  HiddenString_Free(field.fieldName, true);
  field.fieldName = field.fieldPath = nullptr;
  params.name = other.get();
  params.nfields = 0;
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> collision(
      IndexDefinition_New(&params), IndexSpecCache_Decref);
  for (auto *prefix : prefixes) {
    HiddenUnicodeString_Free(prefix);
  }

  std::unique_ptr<IndexDefRegistry, decltype(&IndexDefRegistry_Free)> registry(
      IndexDefRegistry_New(), IndexDefRegistry_Free);
  const HiddenString *aliases[] = {alias.get()};
  ASSERT_TRUE(IndexDefRegistry_Load(registry.get(), definition.get(), aliases, std::size(aliases)));
  EXPECT_FALSE(IndexDefRegistry_Load(registry.get(), collision.get(), aliases, std::size(aliases)));
  EXPECT_EQ(IndexDefRegistry_Get(registry.get(), other.get(), nullptr), nullptr);
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> byName(
      IndexDefRegistry_Get(registry.get(), name.get(), nullptr), IndexSpecCache_Decref);
  IndexDefEntry *borrowedEntry;
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> byAlias(
      IndexDefRegistry_Get(registry.get(), alias.get(), &borrowedEntry), IndexSpecCache_Decref);
  EXPECT_EQ(byName.get(), definition.get());
  ASSERT_EQ(byAlias.get(), definition.get());
  ASSERT_NE(borrowedEntry, nullptr);

  std::unique_ptr<IndexDefEntry, decltype(&IndexDefEntry_Release)> entry(
      IndexDefEntry_Retain(borrowedEntry), IndexDefEntry_Release);
  params.name = name.get();
  params.schema_version++;
  params.fields = nullptr;
  params.prefixes = nullptr;
  params.num_prefixes = 0;
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> updated(
      IndexDefinition_New(&params), IndexSpecCache_Decref);
  ASSERT_TRUE(IndexDefRegistry_Replace(registry.get(), updated.get()));
  EXPECT_FALSE(IndexDefEntry_IsDropped(entry.get()));

  registry.reset();
  definition.reset();

  EXPECT_TRUE(IndexDefEntry_IsDropped(entry.get()));
  EXPECT_EQ(byAlias->generation, 37u);
  EXPECT_EQ(byAlias->schema_version, 2u);
  ASSERT_EQ(byAlias->nfields, 1u);
  EXPECT_EQ(byAlias->fields[0].sortIdx, 0);
  EXPECT_STREQ(HiddenString_GetUnsafe(byAlias->fields[0].fieldName, nullptr), "price");
  ASSERT_EQ(byAlias->num_prefixes, 2u);
  size_t len;
  const char *first = HiddenUnicodeString_GetUnsafe(byAlias->prefixes[0], &len);
  EXPECT_EQ(std::string(first, len), "second:");
  const char *second = HiddenUnicodeString_GetUnsafe(byAlias->prefixes[1], &len);
  EXPECT_EQ(std::string(second, len), std::string("first\0:", 7));
}

TEST_F(IndexTest, testCoordinatorResolvesDefinitionWithoutLocalSpec) {
  const std::string canonical = "metadata_only_index";
  const std::string alias = "metadata_only_alias";
  auto freeName = [](HiddenString *name) { HiddenString_Free(name, true); };
  std::unique_ptr<HiddenString, decltype(freeName)> name(
      NewHiddenString(canonical.data(), canonical.size(), true), freeName);
  std::unique_ptr<HiddenString, decltype(freeName)> aliasName(
      NewHiddenString(alias.data(), alias.size(), true), freeName);

  IndexDefinitionParams params{};
  params.name = name.get();
  params.generation = 19;
  params.document_type = DocumentType_Hash;
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> definition(
      IndexDefinition_New(&params), IndexSpecCache_Decref);
  const HiddenString *aliases[] = {aliasName.get()};
  ASSERT_TRUE(Indexes_RegisterDefinition(definition.get(), aliases, std::size(aliases)));
  // Remove the registry entry even when an expectation below fails.
  auto removeDefinition = [](const HiddenString *name) { Indexes_RemoveDefinition(name); };
  std::unique_ptr<const HiddenString, decltype(removeDefinition)> registered(
      name.get(), removeDefinition);

  dict *localSpecs = specDict_g;
  specDict_g = nullptr;
  const auto localLookup = Indexes_LoadIndexSpecUnsafe(canonical.c_str());
  IndexDefEntry *borrowedEntry;
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> byAlias(
      Indexes_GetDefinitionWithEntry(aliasName.get(), &borrowedEntry), IndexSpecCache_Decref);
  specDict_g = localSpecs;
  EXPECT_EQ(localLookup.rm, nullptr);
  EXPECT_EQ(Indexes_LoadIndexSpecUnsafe(alias.c_str()).rm, nullptr);
  EXPECT_EQ(byAlias.get(), definition.get());
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> byName(
      Indexes_GetDefinition(name.get()), IndexSpecCache_Decref);
  EXPECT_EQ(byName.get(), definition.get());

  ASSERT_NE(borrowedEntry, nullptr);
  std::unique_ptr<IndexDefEntry, decltype(&IndexDefEntry_Release)> inFlight(
      IndexDefEntry_Retain(borrowedEntry), IndexDefEntry_Release);
  const char *missingError = "SEARCH_INDEX_NOT_FOUND Index not found: metadata";
  EXPECT_FALSE(IndexDefEntry_IsDropped(inFlight.get()));
  EXPECT_FALSE(IndexDefEntry_MatchesMissingError(inFlight.get(), missingError));

  Indexes_RemoveDefinition(name.get());
  EXPECT_TRUE(IndexDefEntry_IsDropped(inFlight.get()));
  EXPECT_TRUE(IndexDefEntry_MatchesMissingError(inFlight.get(), missingError));
  EXPECT_FALSE(IndexDefEntry_MatchesMissingError(inFlight.get(), "ERR shard failure"));
  EXPECT_EQ(Indexes_GetDefinition(aliasName.get()), nullptr);

  // A restored definition can reuse both the canonical name and the saved generation.
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> restored(
      IndexDefinition_New(&params), IndexSpecCache_Decref);
  ASSERT_TRUE(Indexes_RegisterDefinition(restored.get(), aliases, std::size(aliases)));
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> current(
      Indexes_GetDefinitionWithEntry(aliasName.get(), &borrowedEntry), IndexSpecCache_Decref);
  EXPECT_EQ(current.get(), restored.get());
  ASSERT_NE(borrowedEntry, nullptr);
  EXPECT_TRUE(IndexDefEntry_IsDropped(inFlight.get()));
  EXPECT_FALSE(IndexDefEntry_IsDropped(borrowedEntry));
  EXPECT_FALSE(IndexDefEntry_MatchesMissingError(borrowedEntry, missingError));
}

TEST_F(IndexTest, testCombinedIndexSharesDefinitionAndPublishesAlter) {
  std::array args{"ON", "HASH", "PREFIX", "1", "test-metadata:", "SCHEMA", "price", "NUMERIC"};
  QueryError error = QueryError_Default();
  const StrongRef ref =
      IndexSpec_ParseC(nullptr, "shared_metadata", args.data(), args.size(), &error);
  SpecCleanupGuard cleanup(ref);
  auto *sp = static_cast<IndexSpec *>(StrongRef_Get(ref));
  ASSERT_NE(sp, nullptr);
  Spec_AddToDict(ref.rm);
  auto freeName = [](HiddenString *name) { HiddenString_Free(name, true); };
  std::unique_ptr<HiddenString, decltype(freeName)> alias(
      NewHiddenString("shared_metadata_alias", 21, true), freeName);
  ASSERT_EQ(IndexAlias_Add(alias.get(), ref, 0, &error), REDISMODULE_OK);

  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> original(
      Indexes_GetDefinition(alias.get()), IndexSpecCache_Decref);
  ASSERT_EQ(original.get(), sp->spcache);
  EXPECT_EQ(original->generation, sp->specId);
  EXPECT_EQ(original->schema_version, 1u);

  // A canonical name can shadow an alias until the canonical index is dropped.
  {
    const StrongRef shadowRef = IndexSpec_ParseC(
        nullptr, HiddenString_GetUnsafe(alias.get(), nullptr), args.data(), args.size(), &error);
    SpecCleanupGuard shadowCleanup(shadowRef);
    auto *shadow = static_cast<IndexSpec *>(StrongRef_Get(shadowRef));
    ASSERT_NE(shadow, nullptr);
    Spec_AddToDict(shadowRef.rm);
    std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> byName(
        Indexes_GetDefinition(alias.get()), IndexSpecCache_Decref);
    EXPECT_EQ(byName.get(), shadow->spcache);
  }
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> byAlias(
      Indexes_GetDefinition(alias.get()), IndexSpecCache_Decref);
  EXPECT_EQ(byAlias.get(), original.get());

  std::array fields{"rating", "NUMERIC", "SORTABLE"};
  ArgsCursor cursor;
  ArgsCursor_InitCString(&cursor, fields.data(), fields.size());
  IndexSpec_LockWrite(sp);
  IndexSpec_InitializeSynonym(sp);
  int added = IndexSpec_AddFields(ref, sp, RSDummyContext, &cursor, &error);
  IndexSpec_Unlock(sp);
  ASSERT_EQ(added, 1);

  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> updated(
      Indexes_GetDefinition(alias.get()), IndexSpecCache_Decref);
  ASSERT_EQ(updated.get(), sp->spcache);
  EXPECT_NE(original.get(), updated.get());
  EXPECT_EQ(updated->generation, original->generation);
  EXPECT_EQ(updated->schema_version, original->schema_version + 1);
  EXPECT_NE(sp->flags & Index_HasSmap, 0);
  EXPECT_EQ(updated->flags, sp->flags & ~Index_HasSmap);
  EXPECT_EQ(original->nfields, 1u);
  ASSERT_EQ(updated->nfields, 2u);
  EXPECT_TRUE(FieldSpec_IsSortable(&updated->fields[1]));

  ASSERT_EQ(IndexAlias_Del(alias.get(), ref, 0, &error), REDISMODULE_OK);
  EXPECT_EQ(Indexes_GetDefinition(alias.get()), nullptr);
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> canonical(
      Indexes_GetDefinition(sp->specName), IndexSpecCache_Decref);
  EXPECT_EQ(canonical.get(), updated.get());
}

// MOD-15148: disk HNSW validation accepts FLOAT16, FLOAT32 and FLOAT64, and keeps
// rejecting every other element type. All schemas carry ON HASH SKIPINITIALSCAN
// because Flex specs require the SkipInitialScan flag (src/spec.c).
TEST_F(IndexTest, testDiskHnswAcceptsFloat16) {
  SimulateInFlexGuard flexGuard;
  const size_t dim = 4;

  // Positive: FLOAT16 disk HNSW parses, and the stored params carry the FP16
  // type and the matching 2-byte blob size.
  {
    QueryError err = QueryError_Default();
    const char *args[] = {
        "ON",
        "HASH",
        "SKIPINITIALSCAN",
        "SCHEMA",
        "v",
        "VECTOR",
        "HNSW",
        "14",
        "TYPE",
        "FLOAT16",
        "DIM",
        "4",
        "DISTANCE_METRIC",
        "L2",
        "M",
        "16",
        "EF_CONSTRUCTION",
        "200",
        "EF_RUNTIME",
        "10",
        "RERANK",
        "TRUE",
    };
    StrongRef ref =
        IndexSpec_ParseC(nullptr, "idx_fp16", args, std::size(args), &err);
    // Cleans up on scope exit even if an assertion below aborts the test.
    SpecCleanupGuard cleanup(ref);
    auto *s = (IndexSpec *)StrongRef_Get(ref);
    ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
    ASSERT_TRUE(s);

    const FieldSpec *f = IndexSpec_GetFieldWithLength(s, "v", 1);
    ASSERT_TRUE(f != nullptr);
    ASSERT_TRUE(FIELD_IS(f, INDEXFLD_T_VECTOR));
    // HNSW is stored as a TIERED wrapper; the HNSW params live under primaryIndexParams.
    ASSERT_EQ(f->vectorOpts.vecSimParams.algo, VecSimAlgo_TIERED);
    const VecSimParams *prim = f->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams;
    ASSERT_TRUE(prim != nullptr);
    ASSERT_EQ(prim->algo, VecSimAlgo_HNSWLIB);
    ASSERT_EQ(prim->algoParams.hnswParams.type, VecSimType_FLOAT16);
    ASSERT_EQ(f->vectorOpts.expBlobSize, (size_t)dim * 2);  // VecSimType_sizeof(FLOAT16) == 2
  }

  // Negative: every other element type is still rejected on disk.
  const char *unsupportedTypes[] = {"BFLOAT16", "INT8", "UINT8"};
  for (const char *vecType : unsupportedTypes) {
    QueryError err = QueryError_Default();
    const char *args[] = {
        "ON",
        "HASH",
        "SKIPINITIALSCAN",
        "SCHEMA",
        "v",
        "VECTOR",
        "HNSW",
        "14",
        "TYPE",
        vecType,
        "DIM",
        "4",
        "DISTANCE_METRIC",
        "L2",
        "M",
        "16",
        "EF_CONSTRUCTION",
        "200",
        "EF_RUNTIME",
        "10",
        "RERANK",
        "TRUE",
    };
    StrongRef ref =
        IndexSpec_ParseC(nullptr, "idx_bad", args, std::size(args), &err);
    // Cleans up if a regression ever lets an unsupported type parse, so a failing
    // assertion below cannot leak the created spec into later tests.
    SpecCleanupGuard cleanup(ref);
    ASSERT_TRUE(QueryError_HasError(&err)) << "type " << vecType << " should be rejected";
    ASSERT_EQ(nullptr, StrongRef_Get(ref));
    ASSERT_NE(nullptr, strstr(QueryError_GetUserError(&err), "Disk index does not support"))
        << "type " << vecType << " got: " << QueryError_GetUserError(&err);
    QueryError_ClearError(&err);
  }
}

class Float64AdmissionGuard {
 public:
  explicit Float64AdmissionGuard(bool enabled);
  ~Float64AdmissionGuard();
  Float64AdmissionGuard(const Float64AdmissionGuard &) = delete;
  Float64AdmissionGuard &operator=(const Float64AdmissionGuard &) = delete;

 private:
  bool previousGate = RSGlobalConfig.diskFloat64Enabled;
  bool previousSq8 = RSGlobalConfig.diskSq8Enabled;
  bool previousSq4 = RSGlobalConfig.diskSq4Enabled;
  decltype(RedisModule_GetContextFlags) previousFlags = RedisModule_GetContextFlags;
  decltype(RedisModule_GetClientId) previousClientId = RedisModule_GetClientId;
};

Float64AdmissionGuard::Float64AdmissionGuard(bool enabled) {
  RSGlobalConfig.diskFloat64Enabled = enabled;
}

Float64AdmissionGuard::~Float64AdmissionGuard() {
  RSGlobalConfig.diskFloat64Enabled = previousGate;
  RSGlobalConfig.diskSq8Enabled = previousSq8;
  RSGlobalConfig.diskSq4Enabled = previousSq4;
  RedisModule_GetContextFlags = previousFlags;
  RedisModule_GetClientId = previousClientId;
}

static StrongRef parseDiskFloat64(RedisModuleCtx *ctx, QueryError *error,
                                  const std::vector<const char *> &extra = {}) {
  std::vector<const char *> args = {"ON",
                                    "HASH",
                                    "SKIPINITIALSCAN",
                                    "SCHEMA",
                                    "v",
                                    "VECTOR",
                                    "HNSW",
                                    nullptr,
                                    "TYPE",
                                    "FLOAT64",
                                    "DIM",
                                    "4",
                                    "DISTANCE_METRIC",
                                    "L2",
                                    "M",
                                    "16",
                                    "EF_CONSTRUCTION",
                                    "200",
                                    "EF_RUNTIME",
                                    "10",
                                    "RERANK",
                                    "TRUE"};
  args.insert(args.end(), extra.begin(), extra.end());
  const std::string count = std::to_string(args.size() - 8);
  args[7] = count.c_str();
  return IndexSpec_ParseC(ctx, "idx_fp64_gate", args.data(), args.size(), error);
}

// Runs `parse` in every replication/AOF context with its admission gate off: replicas and AOF
// replay must accept what the primary admitted, while client requests are rejected with
// `expectedError`.
static void ExpectAdmissionByContext(
    const std::function<StrongRef(RedisModuleCtx *, QueryError *)> &parse,
    const char *expectedError) {
  static int contextFlags;
  static unsigned long long clientId;
  RedisModule_GetContextFlags = [](RedisModuleCtx *) { return contextFlags; };
  struct AdmissionCase {
    bool context;
    int flags;
    unsigned long long id;
    bool clientApi;
    bool allowed;
  };
  const std::vector<AdmissionCase> cases = {
      {false, 0, 1, true, false},
      {true, 0, 1, false, false},
      {true, REDISMODULE_CTX_FLAGS_AOF, 1, true, false},
      {true, REDISMODULE_CTX_FLAGS_LOADING | REDISMODULE_CTX_FLAGS_SLAVE, 1, true, false},
      {true, REDISMODULE_CTX_FLAGS_ASYNC_LOADING, 1, true, false},
      {true, REDISMODULE_CTX_FLAGS_REPLICATED, 1, false, true},
      {true, 0, UINT64_MAX, true, true},
  };
  for (const auto &test : cases) {
    SCOPED_TRACE(::testing::Message() << test.context << ", " << test.flags << ", " << test.id);
    contextFlags = test.flags;
    clientId = test.id;
    RedisModule_GetClientId = test.clientApi ? +[](RedisModuleCtx *) { return clientId; } : nullptr;
    QueryError error = QueryError_Default();
    const StrongRef ref = parse(test.context ? RSDummyContext : nullptr, &error);
    SpecCleanupGuard cleanup(ref);
    EXPECT_EQ(StrongRef_Get(ref) != nullptr, test.allowed);
    if (!test.allowed) {
      ASSERT_TRUE(QueryError_HasError(&error));
      EXPECT_STREQ(QueryError_GetUserError(&error), expectedError);
    }
    QueryError_ClearError(&error);
  }
}

TEST_F(IndexTest, testDiskFloat64AdmissionContexts) {
  SimulateInFlexGuard flexGuard;
  Float64AdmissionGuard guard(false);
  RSGlobalConfig.diskSq8Enabled = true;
  ExpectAdmissionByContext(
      [](RedisModuleCtx *ctx, QueryError *error) { return parseDiskFloat64(ctx, error); },
      "SEARCH_QUERY_BAD Disk FLOAT64 is disabled; enable search-disk-float64-enabled "
      "only after all receivers support it");
}

TEST_F(IndexTest, testDiskFloat64AdmissionRollsBackFields) {
  SimulateInFlexGuard flexGuard;
  Float64AdmissionGuard guard(false);
  std::array base{"ON", "HASH", "SKIPINITIALSCAN", "SCHEMA", "original", "TEXT"};
  QueryError error = QueryError_Default();
  const StrongRef ref =
      IndexSpec_ParseC(nullptr, "idx_fp64_rollback", base.data(), base.size(), &error);
  SpecCleanupGuard cleanup(ref);
  auto *spec = static_cast<IndexSpec *>(StrongRef_Get(ref));
  ASSERT_NE(spec, nullptr);
  const auto previousFlags = spec->flags;
  std::array fields{"safe",
                    "TEXT",
                    "v",
                    "VECTOR",
                    "HNSW",
                    "14",
                    "TYPE",
                    "FLOAT64",
                    "DIM",
                    "4",
                    "DISTANCE_METRIC",
                    "L2",
                    "M",
                    "16",
                    "EF_CONSTRUCTION",
                    "200",
                    "EF_RUNTIME",
                    "10",
                    "RERANK",
                    "TRUE"};
  ArgsCursor cursor;
  ArgsCursor_InitCString(&cursor, fields.data(), fields.size());
  EXPECT_EQ(IndexSpec_AddFields(ref, spec, RSDummyContext, &cursor, &error), 0);
  EXPECT_TRUE(QueryError_HasError(&error));
  EXPECT_EQ(spec->numFields, 1);
  EXPECT_EQ(spec->flags, previousFlags);
  EXPECT_EQ(IndexSpec_GetFieldWithLength(spec, "safe", 4), nullptr);
  EXPECT_EQ(IndexSpec_GetFieldWithLength(spec, "v", 1), nullptr);
  QueryError_ClearError(&error);
  RSGlobalConfig.diskFloat64Enabled = true;
  ArgsCursor_InitCString(&cursor, fields.data(), fields.size());
  ASSERT_EQ(IndexSpec_AddFields(ref, spec, RSDummyContext, &cursor, &error), 1);
  EXPECT_EQ(spec->numFields, 3);
}

TEST_F(IndexTest, testDiskFloat64ReplayStillRejectsExplicitQuantization) {
  SimulateInFlexGuard flexGuard;
  Float64AdmissionGuard guard(false);
  for (bool aof : {false, true}) {
    RedisModule_GetContextFlags =
        aof ? +[](RedisModuleCtx *) { return 0; }
            : +[](RedisModuleCtx *) { return REDISMODULE_CTX_FLAGS_REPLICATED; };
    RedisModule_GetClientId =
        aof ? +[](RedisModuleCtx *) -> unsigned long long { return UINT64_MAX; }
            : +[](RedisModuleCtx *) { return 1ULL; };
    for (const auto &extra : {std::vector<const char *>{"COMPRESSION", "SQ8"},
                              std::vector<const char *>{"TRAINING_THRESHOLD", "0"}}) {
      QueryError error = QueryError_Default();
      const StrongRef ref = parseDiskFloat64(RSDummyContext, &error, extra);
      SpecCleanupGuard cleanup(ref);
      EXPECT_EQ(StrongRef_Get(ref), nullptr);
      ASSERT_TRUE(QueryError_HasError(&error));
      EXPECT_EQ(strstr(QueryError_GetUserError(&error), "Disk FLOAT64 is disabled"), nullptr);
      QueryError_ClearError(&error);
    }
  }
}

TEST_F(IndexTest, testDiskHnswAcceptsFloat64) {
  SimulateInFlexGuard flexGuard;
  Float64AdmissionGuard gate(true);
  const size_t dim = 4;
  QueryError err = QueryError_Default();
  std::array args{"ON", "HASH", "SKIPINITIALSCAN", "SCHEMA", "v", "VECTOR", "HNSW", "14",
                  "TYPE", "FLOAT64", "DIM", "4", "DISTANCE_METRIC", "L2", "M", "16",
                  "EF_CONSTRUCTION", "200", "EF_RUNTIME", "10", "RERANK", "TRUE"};
  const StrongRef ref = IndexSpec_ParseC(nullptr, "idx_fp64", args.data(), args.size(), &err);
  SpecCleanupGuard cleanup(ref);
  const auto *s = (const IndexSpec *)StrongRef_Get(ref);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  ASSERT_TRUE(s);

  const FieldSpec *f = IndexSpec_GetFieldWithLength(s, "v", 1);
  ASSERT_TRUE(f != nullptr);
  ASSERT_TRUE(FIELD_IS(f, INDEXFLD_T_VECTOR));
  ASSERT_EQ(f->vectorOpts.vecSimParams.algo, VecSimAlgo_TIERED);
  const VecSimParams *prim = f->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams;
  ASSERT_TRUE(prim != nullptr);
  ASSERT_EQ(prim->algo, VecSimAlgo_HNSWLIB);
  ASSERT_EQ(prim->algoParams.hnswParams.type, VecSimType_FLOAT64);
  ASSERT_EQ(f->vectorOpts.expBlobSize, dim * 8);
}

// Parses a one-field FLOAT32 L2 HNSW schema; RERANK is disk-only.
static StrongRef parseHnswSchema(size_t dim, bool onDisk, QueryError *err) {
  const std::string dimStr = std::to_string(dim);
  std::vector<const char *> args = {"ON",   "HASH", "SKIPINITIALSCAN", "SCHEMA", "v", "VECTOR",
                                    "HNSW", nullptr};
  const size_t countIdx = args.size() - 1;
  args.insert(args.end(), {"TYPE", "FLOAT32", "DIM", dimStr.c_str(), "DISTANCE_METRIC", "L2", "M",
                           "16", "EF_CONSTRUCTION", "200", "EF_RUNTIME", "10"});
  if (onDisk) {
    args.insert(args.end(), {"RERANK", "TRUE"});
  }
  const std::string count = std::to_string(args.size() - countIdx - 1);
  args[countIdx] = count.c_str();
  return IndexSpec_ParseC(nullptr, "idx_hnsw_log", args.data(), args.size(), err);
}

static const VecSimParams *primaryParams(const VecSimParams &params) {
  return params.algo == VecSimAlgo_TIERED ? params.algoParams.tieredParams.primaryIndexParams
                                          : &params;
}

static std::string expectedDiskHnswLog(const HNSWParams &hnsw, size_t overhead) {
  VecSimParams flat = {};
  flat.algo = VecSimAlgo_BF;
  flat.algoParams.bfParams.type = hnsw.type;
  flat.algoParams.bfParams.dim = hnsw.dim;
  flat.algoParams.bfParams.metric = hnsw.metric;
  flat.algoParams.bfParams.multi = hnsw.multi;

  return "Creating vector index of type HNSW on disk. Block of " + std::to_string(hnsw.blockSize) +
         " vectors: ~" + std::to_string((hnsw.dim + overhead) * hnsw.blockSize) +
         "B RAM in the index (compressed vectors), ~" +
         std::to_string(VecSimIndex_EstimateElementSize(&flat) * hnsw.blockSize) +
         "B in the flat buffer (full vectors)";
}

TEST_F(IndexTest, testDiskHnswLogShowsIndexAndBufferRam) {
  constexpr size_t kDiskSingleOverhead = 64;
  constexpr size_t kDiskMultiOverhead = 128;
  CaptureLogGuard logGuard;
  const size_t dim = 768;

  {
    SimulateInFlexGuard flexGuard;
    QueryError err = QueryError_Default();
    const StrongRef ref = parseHnswSchema(dim, true, &err);
    SpecCleanupGuard cleanup(ref);
    ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
    const auto *spec = static_cast<IndexSpec *>(StrongRef_Get(ref));
    const VecSimParams *primary = primaryParams(spec->fields[0].vectorOpts.vecSimParams);
    const HNSWParams &hnsw = primary->algoParams.hnswParams;
    ASSERT_FALSE(hnsw.multi);

    EXPECT_EQ(CaptureLogGuard::last, expectedDiskHnswLog(hnsw, kDiskSingleOverhead));
  }
  {
    SimulateInFlexGuard flexGuard;
    VecSimParams primary = {};
    primary.algo = VecSimAlgo_HNSWLIB;
    primary.algoParams.hnswParams.type = VecSimType_FLOAT32;
    primary.algoParams.hnswParams.dim = dim;
    primary.algoParams.hnswParams.metric = VecSimMetric_L2;
    primary.algoParams.hnswParams.multi = true;
    primary.algoParams.hnswParams.initialCapacity = SIZE_MAX;
    primary.algoParams.hnswParams.M = 16;
    primary.algoParams.hnswParams.efConstruction = 200;
    primary.algoParams.hnswParams.efRuntime = 10;
    VecSimParams tiered = {};
    tiered.algo = VecSimAlgo_TIERED;
    tiered.algoParams.tieredParams.primaryIndexParams = &primary;
    tiered.algoParams.tieredParams.flatBufferLimit = RSGlobalConfig.tieredVecSimIndexBufferLimit;
    QueryError err = QueryError_Default();
    ASSERT_EQ(VecSimIndex_validate_params(RSDummyContext, &tiered, &err), REDISMODULE_OK)
        << QueryError_GetUserError(&err);

    EXPECT_EQ(CaptureLogGuard::last,
              expectedDiskHnswLog(primary.algoParams.hnswParams, kDiskMultiOverhead));
  }
  {
    QueryError err = QueryError_Default();
    const StrongRef ref = parseHnswSchema(dim, false, &err);
    SpecCleanupGuard cleanup(ref);
    ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
    const auto *spec = static_cast<IndexSpec *>(StrongRef_Get(ref));
    const VecSimParams *primary = primaryParams(spec->fields[0].vectorOpts.vecSimParams);
    const size_t blockSize = primary->algoParams.hnswParams.blockSize;
    const size_t blockBytes = VecSimIndex_EstimateInitialSize(primary) +
                              VecSimIndex_EstimateElementSize(primary) * blockSize;

    EXPECT_EQ(CaptureLogGuard::last,
              "Creating vector index of type HNSW. Required memory for a block of " +
                  std::to_string(blockSize) + " vectors: " + std::to_string(blockBytes) + "B");
  }
}

TEST_F(IndexTest, testDiskHnswForwardsOptionalSq8TrainingWithoutChangingSchema) {
  SimulateInFlexGuard flexGuard;
  struct RestoreSq8Gate {
    bool previous = RSGlobalConfig.diskSq8Enabled;
    ~RestoreSq8Gate() {
      RSGlobalConfig.diskSq8Enabled = previous;
    }
  } restoreSq8Gate;
  struct {
    bool enabled;
    bool compression;
    const char *threshold;
    size_t expectedThreshold;
  } cases[] = {
      {false, false, nullptr, 0}, {false, true, nullptr, HNSW_QUANT_DEFAULT_TRAINING_THRESHOLD},
      {false, true, "0", 0},      {false, true, "32", 32},
      {true, false, nullptr, 0},  {true, true, nullptr, HNSW_QUANT_DEFAULT_TRAINING_THRESHOLD},
      {true, true, "0", 0},       {true, true, "32", 32},
  };
  for (const char *type : {"FLOAT32", "FLOAT16"}) {
    for (const auto &testCase : cases) {
      RSGlobalConfig.diskSq8Enabled = testCase.enabled;
      SCOPED_TRACE(::testing::Message() << type << ", enabled=" << testCase.enabled
                                        << ", compression=" << testCase.compression
                                        << ", threshold=" << testCase.expectedThreshold);
      std::vector<const char *> args = {"ON",
                                        "HASH",
                                        "SKIPINITIALSCAN",
                                        "SCHEMA",
                                        "v",
                                        "VECTOR",
                                        "HNSW",
                                        nullptr,
                                        "TYPE",
                                        type,
                                        "DIM",
                                        "4",
                                        "DISTANCE_METRIC",
                                        "L2",
                                        "M",
                                        "16",
                                        "EF_CONSTRUCTION",
                                        "200",
                                        "EF_RUNTIME",
                                        "10",
                                        "RERANK",
                                        "TRUE"};
      if (testCase.compression) {
        args.insert(args.end(), {"COMPRESSION", "SQ8"});
      }
      if (testCase.threshold) {
        args.insert(args.end(), {"TRAINING_THRESHOLD", testCase.threshold});
      }
      const std::string count = std::to_string(args.size() - 8);
      args[7] = count.c_str();
      QueryError err = QueryError_Default();
      StrongRef ref = IndexSpec_ParseC(nullptr, "idx_disk_sq8", args.data(), args.size(), &err);
      SpecCleanupGuard cleanup(ref);
      if (testCase.compression && !testCase.enabled) {
        EXPECT_EQ(StrongRef_Get(ref), nullptr);
        ASSERT_TRUE(QueryError_HasError(&err));
        EXPECT_STREQ(QueryError_GetUserError(&err),
                     "SEARCH_QUERY_BAD Disk COMPRESSION SQ8 is disabled; enable search-disk-sq8-enabled "
                     "only after all nodes have upgraded");
        QueryError_ClearError(&err);
        continue;
      }
      ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
      auto *spec = static_cast<IndexSpec *>(StrongRef_Get(ref));
      ASSERT_NE(spec, nullptr);
      auto *field = &spec->fields[0];
      auto *primary = field->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams;
      const auto expectedQuant = testCase.compression ? VecSimQuant_SQ8 : VecSimQuant_NONE;
      EXPECT_EQ(primary->algoParams.hnswParams.quantType, expectedQuant);
      EXPECT_EQ(field->vectorOpts.vecSimParams.algoParams.tieredParams.specificParams
                    .tieredHnswParams.QuantNormalizationSetSize,
                testCase.expectedThreshold);

      static size_t forwardedThreshold;
      static VecSimQuantType forwardedQuant;
      static unsigned creates;
      creates = 0;
      RedisSearchDiskAPI api{};
      api.vector.createVectorIndex = [](RedisModuleCtx *, RedisSearchDiskIndexSpec *,
                                        const VecSimParamsDisk *params) -> void * {
        ++creates;
        const auto &tiered = params->indexParams->algoParams.tieredParams;
        forwardedThreshold = tiered.specificParams.tieredHnswDiskParams.QuantNormalizationSetSize;
        forwardedQuant = tiered.primaryIndexParams->algoParams.hnswParams.quantType;
        return nullptr;
      };
      auto *savedDisk = disk;
      disk = &api;
      field->vectorOpts.diskCtx.storage = reinterpret_cast<RedisSearchDiskIndexSpec *>(field);
      unsigned char fieldBefore[sizeof(*field)], primaryBefore[sizeof(*primary)];
      memcpy(fieldBefore, field, sizeof(*field));
      memcpy(primaryBefore, primary, sizeof(*primary));
      const auto fingerprintBefore = IndexSpec_SchemaFingerprint(spec);

      EXPECT_EQ(openVectorIndex(RSDummyContext, field, CREATE_INDEX), nullptr);

      EXPECT_EQ(creates, 1u);
      EXPECT_EQ(forwardedThreshold, testCase.expectedThreshold);
      EXPECT_EQ(forwardedQuant, expectedQuant);
      EXPECT_EQ(memcmp(fieldBefore, field, sizeof(*field)), 0);
      EXPECT_EQ(memcmp(primaryBefore, primary, sizeof(*primary)), 0);
      EXPECT_EQ(IndexSpec_SchemaFingerprint(spec), fingerprintBefore);
      field->vectorOpts.diskCtx.storage = nullptr;
      disk = savedDisk;
    }
  }
}

namespace {
// Parses an HNSW vector field with the disk-required parameters plus `extra`; RERANK is disk-only.
StrongRef ParseSq4Field(const char *type, bool rerank, std::vector<const char *> extra,
                        QueryError *err, RedisModuleCtx *ctx = nullptr) {
  std::vector<const char *> args = {"ON", "HASH", "SKIPINITIALSCAN", "SCHEMA", "v", "VECTOR",
                                    "HNSW", nullptr, "TYPE", type, "DIM", "4", "DISTANCE_METRIC",
                                    "L2", "M", "16", "EF_CONSTRUCTION", "200", "EF_RUNTIME", "10"};
  if (rerank) {
    args.insert(args.end(), {"RERANK", "TRUE"});
  }
  args.insert(args.end(), extra.begin(), extra.end());
  const std::string count = std::to_string(args.size() - 8);
  args[7] = count.c_str();
  return IndexSpec_ParseC(ctx, "idx_sq4", args.data(), args.size(), err);
}
}  // namespace

TEST_F(IndexTest, testDiskHnswSq4AdmissionAndTrainingThreshold) {
  SimulateInFlexGuard flexGuard;
  struct RestoreSq4Gate {
    bool previous = RSGlobalConfig.diskSq4Enabled;
    ~RestoreSq4Gate() {
      RSGlobalConfig.diskSq4Enabled = previous;
    }
  } restoreSq4Gate;

  QueryError err = QueryError_Default();
  RSGlobalConfig.diskSq4Enabled = false;
  StrongRef ref = ParseSq4Field("FLOAT32", true, {"COMPRESSION", "SQ4"}, &err);
  SpecCleanupGuard gatedCleanup(ref);
  EXPECT_EQ(StrongRef_Get(ref), nullptr);
  ASSERT_TRUE(QueryError_HasError(&err));
  EXPECT_STREQ(QueryError_GetUserError(&err),
               "SEARCH_QUERY_BAD Disk COMPRESSION SQ4 is disabled; enable search-disk-sq4-enabled "
               "only after all nodes have upgraded");
  QueryError_ClearError(&err);

  RSGlobalConfig.diskSq4Enabled = true;
  struct {
    const char *threshold;
    size_t expectedThreshold;
  } cases[] = {{nullptr, HNSW_QUANT_DEFAULT_TRAINING_THRESHOLD}, {"0", 0}, {"32", 32}};
  for (const auto &testCase : cases) {
    SCOPED_TRACE(::testing::Message()
                 << "threshold=" << (testCase.threshold ? testCase.threshold : "omitted"));
    std::vector<const char *> extra = {"COMPRESSION", "SQ4"};
    if (testCase.threshold) {
      extra.insert(extra.end(), {"TRAINING_THRESHOLD", testCase.threshold});
    }
    StrongRef sq4 = ParseSq4Field("FLOAT32", true, extra, &err);
    SpecCleanupGuard cleanup(sq4);
    ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
    auto *spec = static_cast<IndexSpec *>(StrongRef_Get(sq4));
    ASSERT_NE(spec, nullptr);
    auto *field = &spec->fields[0];
    auto *primary = field->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams;
    EXPECT_EQ(primary->algoParams.hnswParams.quantType, VecSimQuant_SQ4);
    EXPECT_EQ(field->vectorOpts.vecSimParams.algoParams.tieredParams.specificParams
                  .tieredHnswParams.QuantNormalizationSetSize,
              testCase.expectedThreshold);

    // The disk index receives the quantization type and the threshold unchanged.
    static size_t forwardedThreshold;
    static VecSimQuantType forwardedQuant;
    forwardedThreshold = SIZE_MAX;
    forwardedQuant = VecSimQuant_NONE;
    RedisSearchDiskAPI api{};
    api.vector.createVectorIndex = [](RedisModuleCtx *, RedisSearchDiskIndexSpec *,
                                      const VecSimParamsDisk *params) -> void * {
      const auto &tiered = params->indexParams->algoParams.tieredParams;
      forwardedThreshold = tiered.specificParams.tieredHnswDiskParams.QuantNormalizationSetSize;
      forwardedQuant = tiered.primaryIndexParams->algoParams.hnswParams.quantType;
      return nullptr;
    };
    auto *savedDisk = disk;
    disk = &api;
    field->vectorOpts.diskCtx.storage = reinterpret_cast<RedisSearchDiskIndexSpec *>(field);
    EXPECT_EQ(openVectorIndex(RSDummyContext, field, CREATE_INDEX), nullptr);
    EXPECT_EQ(forwardedThreshold, testCase.expectedThreshold);
    EXPECT_EQ(forwardedQuant, VecSimQuant_SQ4);
    field->vectorOpts.diskCtx.storage = nullptr;
    disk = savedDisk;
  }

  StrongRef fp16 = ParseSq4Field("FLOAT16", true, {"COMPRESSION", "SQ4"}, &err);
  SpecCleanupGuard fp16Cleanup(fp16);
  EXPECT_EQ(StrongRef_Get(fp16), nullptr);
  ASSERT_TRUE(QueryError_HasError(&err));
  EXPECT_STREQ(QueryError_GetUserError(&err),
               "SEARCH_QUERY_BAD COMPRESSION SQ4 is only supported for FLOAT32 vector types");
  QueryError_ClearError(&err);
}


// The SQ4 gate applies to new client requests only; replicas and AOF replay re-run the parser
// for an index the primary already admitted.
TEST_F(IndexTest, testDiskSq4AdmissionContexts) {
  SimulateInFlexGuard flexGuard;
  Float64AdmissionGuard guard(false);
  RSGlobalConfig.diskSq4Enabled = false;
  ExpectAdmissionByContext(
      [](RedisModuleCtx *ctx, QueryError *error) {
        return ParseSq4Field("FLOAT32", true, {"COMPRESSION", "SQ4"}, error, ctx);
      },
      "SEARCH_QUERY_BAD Disk COMPRESSION SQ4 is disabled; enable search-disk-sq4-enabled "
      "only after all nodes have upgraded");
}

// A disk FLAT field is not tiered: the SQ4 gate must not read tiered parameters from it.
TEST_F(IndexTest, testDiskSq4GateIgnoresFlatField) {
  SimulateInFlexGuard flexGuard;
  Float64AdmissionGuard guard(false);
  RSGlobalConfig.diskSq4Enabled = false;
  const char *args[] = {"ON",   "HASH", "SKIPINITIALSCAN", "SCHEMA", "v",
                        "VECTOR", "FLAT", "6",              "TYPE",   "FLOAT32",
                        "DIM",  "4",    "DISTANCE_METRIC", "L2"};
  QueryError err = QueryError_Default();
  StrongRef ref = IndexSpec_ParseC(nullptr, "idx_flat_sq4_gate", args, std::size(args), &err);
  SpecCleanupGuard cleanup(ref);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  EXPECT_NE(StrongRef_Get(ref), nullptr);
}

TEST_F(IndexTest, testRamHnswRejectsSq4Compression) {
  QueryError err = QueryError_Default();
  StrongRef ref = ParseSq4Field("FLOAT32", false, {"COMPRESSION", "SQ4"}, &err);
  SpecCleanupGuard cleanup(ref);
  EXPECT_EQ(StrongRef_Get(ref), nullptr);
  ASSERT_TRUE(QueryError_HasError(&err));
  EXPECT_STREQ(QueryError_GetUserError(&err),
               "SEARCH_QUERY_BAD COMPRESSION SQ4 is only supported for disk-based vector indexes");
  QueryError_ClearError(&err);
}

namespace {
struct KeyMapTestCleanup {
  DocTable *table;
  DocTableKeyMapIterator *iterator = nullptr;

  void freeTable() {
    if (table) {
      DocTable_Free(table);
      table = nullptr;
    }
  }

  ~KeyMapTestCleanup() {
    if (iterator) DocTable_KeyMapIteratorReleaseNext(iterator);
    freeTable();
  }
};
}  // namespace

TEST_F(IndexTest, testDocKeyMapLifecycle) {
  DocTable dt = NewDocTable(1, 10, false);
  KeyMapTestCleanup cleanup{&dt};
  EXPECT_EQ(dt.keyMap, nullptr);
  EXPECT_EQ(DocTable_StartKeyMap(&dt), DocKeyMapActivation_Ready);
  ASSERT_NE(dt.keyMap, nullptr);
  const char binary[] = {'d', '\0', '1'};
  auto *first = DocTable_Put(&dt, binary, sizeof(binary), 1, (RSDocumentFlags)0, nullptr, 0,
                             DocumentType_Hash);
  const auto firstId = first->id;
  DMD_Return(first);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, binary, sizeof(binary)), firstId);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, binary, 1), 0);
  const size_t initialMemory = DocTable_KeyMapMemoryUsage(&dt);
  for (int i = 0; i < 1000; ++i) {
    std::string key = "doc:" + std::to_string(i);
    auto *dmd = DocTable_Put(&dt, key.data(), key.size(), 1, (RSDocumentFlags)0, nullptr, 0,
                             DocumentType_Hash);
    DMD_Return(dmd);
  }
  EXPECT_GT(DocTable_KeyMapMemoryUsage(&dt), initialMemory);
  DocTable_SetKeyById(&dt, firstId, "renamed", 7);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, binary, sizeof(binary)), 0);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "renamed", 7), firstId);
  auto *removed = DocTable_DeleteById(&dt, firstId);
  ASSERT_NE(removed, nullptr);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "renamed", 7), 0);
  DMD_Return(removed);
  auto *replacement =
      DocTable_Put(&dt, "renamed", 7, 1, (RSDocumentFlags)0, nullptr, 0, DocumentType_Hash);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "renamed", 7), replacement->id);
  EXPECT_NE(replacement->id, firstId);
  DMD_Return(replacement);
  cleanup.freeTable();
  EXPECT_EQ(dt.keyMap, nullptr);
  EXPECT_EQ(DocTable_KeyMapMemoryUsage(&dt), 0);
}

TEST_F(IndexTest, testDocKeyMapDisabledForDisk) {
  IndexSpec spec = {};
  // Keep the failure path valid if activation ever bypasses the disk guard.
  ASSERT_EQ(pthread_rwlock_init(&spec.rwlock, nullptr), 0);
  const bool previousFlex = isFlex;
  isFlex = true;
  spec.docs = NewDocTable(1, 10, false);
  KeyMapTestCleanup cleanup{&spec.docs};
  IndexSpec_ActivateKeyMap(&spec);
  isFlex = previousFlex;

  EXPECT_EQ(spec.docs.keyMap, nullptr);
  EXPECT_EQ(spec.docs.keyMapState, DocKeyMap_Inactive);
  EXPECT_EQ(DocTable_KeyMapMemoryUsage(&spec.docs), 0);
  cleanup.freeTable();
  EXPECT_EQ(pthread_rwlock_destroy(&spec.rwlock), 0);
}

TEST_F(IndexTest, testLazyKeyMapBackfillMutations) {
  DocTableKeyMapIterator iter = {};
  DocTable dt = NewDocTable(1, 2, false);
  KeyMapTestCleanup cleanup{&dt, &iter};
  for (int i = 1; i <= 8; ++i) {
    std::string key = "doc:" + std::to_string(i);
    auto *dmd = DocTable_Put(&dt, key.data(), key.size(), 1, (RSDocumentFlags)0, nullptr, 0,
                             DocumentType_Hash);
    DMD_Return(dmd);
  }
  EXPECT_EQ(DocTable_KeyMapMemoryUsage(&dt), 0u);
  EXPECT_EQ(DocTable_StartKeyMap(&dt), DocKeyMapActivation_NeedsBackfill);
  EXPECT_EQ(DocTable_StartKeyMap(&dt), DocKeyMapActivation_Unchanged);
  EXPECT_FALSE(DocTable_BuildKeyMapBatch(&dt, &iter, 3));
  ASSERT_NE(iter.next, nullptr);
  EXPECT_EQ(iter.next->id, 2u);
  EXPECT_EQ(iter.next->ref_count, 2u);
  // Delete the parked cursor and mutate both scanned and unscanned entries.
  DocTable_SetKeyById(&dt, 1, "renamed:1", 9);
  DocTable_SetKeyById(&dt, 8, "renamed:8", 9);
  DMD_Return(DocTable_DeleteById(&dt, 2));
  EXPECT_TRUE(iter.next->flags & Document_Deleted);
  EXPECT_EQ(iter.next->ref_count, 1u);
  DMD_Return(DocTable_DeleteById(&dt, 7));
  auto *added = DocTable_Put(&dt, "new", 3, 1, (RSDocumentFlags)0, nullptr, 0, DocumentType_Hash);
  const auto addedId = added->id;
  DMD_Return(added);
  size_t batches = 0;
  while (!DocTable_BuildKeyMapBatch(&dt, &iter, 2)) {
    ASSERT_LT(++batches, 10u);
  }
  EXPECT_EQ(iter.next, nullptr);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "renamed:1", 9), 1u);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "renamed:8", 9), 8u);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "doc:1", 5), 0u);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "doc:8", 5), 0u);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "doc:2", 5), 0u);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "doc:7", 5), 0u);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "doc:4", 5), 4u);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "new", 3), addedId);
  cleanup.freeTable();
}

TEST_F(IndexTest, testLazyKeyMapBucketGrowth) {
  DocTableKeyMapIterator iter = {};
  DocTable dt = NewDocTable(1, 64, false);
  KeyMapTestCleanup cleanup{&dt, &iter};
  for (int i = 1; i <= 4; ++i) {
    auto key = std::to_string(i);
    DMD_Return(DocTable_Put(&dt, key.data(), key.size(), 1, (RSDocumentFlags)0, nullptr, 0,
                            DocumentType_Hash));
  }
  EXPECT_EQ(DocTable_StartKeyMap(&dt), DocKeyMapActivation_NeedsBackfill);
  EXPECT_FALSE(DocTable_BuildKeyMapBatch(&dt, &iter, 0));
  EXPECT_FALSE(DocTable_BuildKeyMapBatch(&dt, &iter, 2));
  size_t snapshotCap = dt.cap;
  for (int i = 5; i <= 100; ++i) {
    auto key = std::to_string(i);
    DMD_Return(DocTable_Put(&dt, key.data(), key.size(), 1, (RSDocumentFlags)0, nullptr, 0,
                            DocumentType_Hash));
  }
  EXPECT_GT(dt.cap, snapshotCap);
  DocTable_SetKeyById(&dt, 2, "renamed", 7);
  DMD_Return(DocTable_DeleteById(&dt, 3));
  size_t batches = 0;
  while (!DocTable_BuildKeyMapBatch(&dt, &iter, 2)) {
    ASSERT_LT(++batches, 20u);
  }
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "renamed", 7), 2u);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "2", 1), 0u);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "3", 1), 0u);
  for (int i = 4; i <= 100; ++i) {
    auto key = std::to_string(i);
    EXPECT_EQ(DocTable_GetIdByKey(&dt, key.data(), key.size()), i);
  }
  cleanup.freeTable();
}

TEST_F(IndexTest, testLazyKeyMapUnorderedChain) {
  DocTableKeyMapIterator iter = {};
  DocTable dt = NewDocTable(1, 1, false);
  KeyMapTestCleanup cleanup{&dt, &iter};
  for (int i = 1; i <= 4; ++i) {
    auto key = std::to_string(i);
    DMD_Return(DocTable_Put(&dt, key.data(), key.size(), 1, (RSDocumentFlags)0, nullptr, 0,
                            DocumentType_Hash));
  }
  // Legacy loading need not preserve the insertion order of a bucket chain.
  auto *first = dt.buckets[0].root;
  auto *second = first->nextInChain;
  first->nextInChain = second->nextInChain;
  second->nextInChain = first;
  dt.buckets[0].root = second;
  EXPECT_EQ(DocTable_StartKeyMap(&dt), DocKeyMapActivation_NeedsBackfill);
  EXPECT_FALSE(DocTable_BuildKeyMapBatch(&dt, &iter, 1));
  DMD_Return(DocTable_DeleteById(&dt, 4));
  DocTable_SetKeyById(&dt, 1, "renamed", 7);
  EXPECT_TRUE(DocTable_BuildKeyMapBatch(&dt, &iter, 10));
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "renamed", 7), 1u);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "2", 1), 2u);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "3", 1), 3u);
  EXPECT_EQ(DocTable_GetIdByKey(&dt, "4", 1), 0u);
  cleanup.freeTable();
}

TEST_F(IndexTest, testLazyKeyMapCursorOutlivesTable) {
  DocTableKeyMapIterator iter = {};
  DocTable dt = NewDocTable(1, 1, false);
  KeyMapTestCleanup cleanup{&dt, &iter};
  for (int i = 1; i <= 3; ++i) {
    auto key = std::to_string(i);
    DMD_Return(DocTable_Put(&dt, key.data(), key.size(), 1, (RSDocumentFlags)0, nullptr, 0,
                            DocumentType_Hash));
  }
  EXPECT_EQ(DocTable_StartKeyMap(&dt), DocKeyMapActivation_NeedsBackfill);
  EXPECT_FALSE(DocTable_BuildKeyMapBatch(&dt, &iter, 1));
  ASSERT_NE(iter.next, nullptr);
  EXPECT_EQ(iter.next->id, 2u);
  EXPECT_EQ(iter.next->ref_count, 2u);
  EXPECT_EQ(dt.buckets[0].root->ref_count, 1u);
  EXPECT_EQ(iter.next->nextInChain->ref_count, 1u);
  EXPECT_FALSE(DocTable_BuildKeyMapBatch(&dt, &iter, 0));
  EXPECT_EQ(iter.next->ref_count, 2u);
  cleanup.freeTable();
  EXPECT_EQ(iter.next->ref_count, 1u);
  DocTable_KeyMapIteratorReleaseNext(&iter);
  EXPECT_EQ(iter.next, nullptr);
  DocTable_KeyMapIteratorReleaseNext(&iter);
}

// Terms of frequency 0 have no positions, so an aggregate of only those, or of those beside
// `Virtual` results, has none and adds no distance to the slop. One holding a term of frequency 1
// without positions, as in-memory tag values are, still reports them.
TEST_F(IndexTest, aggregateOfZeroFrequencyTermsHasNoOffsets) {
  for (bool besideVirtual : {false, true}) {
    for (uint32_t freq : {0u, 1u}) {
      RSIndexResult *term = NewTokenRecord(NULL, 1);
      term->freq = freq;
      RSIndexResult *other = besideVirtual ? NewVirtualResult(1, RS_FIELDMASK_ALL)
                                           : NewTokenRecord(NULL, 1);
      other->freq = besideVirtual ? 0 : freq;
      for (RSIndexResult *agg : {NewUnionResult(2, 1), NewIntersectResult(2, 1)}) {
        AggregateResult_AddChild(agg, other);
        AggregateResult_AddChild(agg, term);
        EXPECT_EQ(RSIndexResult_HasOffsets(agg), freq != 0)
            << "freq " << freq << ", beside a virtual result " << besideVirtual;
        IndexResult_Free(agg);
      }
      IndexResult_Free(term);
      IndexResult_Free(other);
    }
  }
}

// A term of frequency 0 adds nothing under BM25STD, as a `Virtual` result of frequency 0 does,
// even where the average document length is 0 because the index holds no text.
TEST_F(IndexTest, bm25StdScoresAZeroFrequencyTermZero) {
  ScoringFunctionArgs args = {};
  ExtScoringFunctionCtx *scorer = Extensions_GetScoringFunction(&args, BM25_STD_SCORER_NAME);
  ASSERT_TRUE(scorer);
  args.indexStats.avgDocLen = 0;
  RSDocumentMetadata dmd = {};
  dmd.score = 1;
  RSIndexResult *term = NewTokenRecord(makeTestQueryTerm(), 1);
  ASSERT_EQ(term->freq, 0);
  EXPECT_EQ(scorer->sf(&args, term, &dmd, 0), 0);
  IndexResult_Free(term);
}

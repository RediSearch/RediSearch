/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#pragma once

#include "query_ctx.h"
#include "query_request.h"
#include "inverted_index.h"
#include "inverted_index_ffi.h"
#include "ttl_table.h"
#include "llapi_test_helpers.h"
#include "gtest/gtest.h"
#include <string>
#include <vector>
#include <algorithm>
#include <cstring>

/** returns a string object containing @param id as a string */
std::string numToDocStr(unsigned id);

/** Adds a document to a given index.
 * Returns the memory added to the index */
size_t addDocumentWrapper(RedisModuleCtx *ctx, RSIndex *index, const char *docid, const char *field, const char *value);

InvertedIndex *createPopulateTermsInvIndex(int size, int idStep, int start_with=0);

/** Returns a reference manager object to new spec.
 * To get the spec object (not safe), call get_spec(ism);
 * To free the spec and its resources, call freeSpec;
 */
RefManager *createSpec(RedisModuleCtx *ctx, const std::vector<const char*>& prefixes = {});

void freeSpec(RefManager *ism);

class MockQueryEvalCtx {
public:
  QueryEvalCtx qctx;
  RedisSearchCtx sctx;
  TimeoutConfig timeoutConfig = {};
  QueryRequestLimits *limits;
  IndexSpec spec;
  SchemaRule rule;

  MockQueryEvalCtx(t_docId maxDocId = 0, size_t numDocs = 0) {
    // Initialize SchemaRule
    std::memset(&rule, 0, sizeof(rule));
    rule.index_all = false;

    // Initialize IndexSpec. memset instead of aggregate assignment: the
    // atomic scan_failed_OOM member deletes IndexSpec's assignment operator.
    std::memset(&spec, 0, sizeof(spec));
    spec.rule = &rule;
    spec.existingDocs = nullptr;
    spec.monitorDocumentExpiration = true; // Only depends on API availability, so always true
    spec.monitorFieldExpiration = true; // Only depends on API availability, so always true
    const size_t live = numDocs ?: maxDocId;
    FillDocTable(maxDocId, [live](t_docId docId) { return docId <= live; });
    spec.stats.scoring.numDocuments = live;

    // Initialize RedisSearchCtx
    sctx = {0};
    sctx.spec = &spec;
    sctx.currentTime = {0, 0};
    limits = static_cast<QueryRequestLimits *>(rm_calloc(1, sizeof(*limits)));
    timeoutConfig.timeoutPolicy = TimeoutPolicy_Return;
    QueryRequestLimits_Init(limits, &timeoutConfig);
    sctx.limits = limits;

    // Initialize QueryEvalCtx
    qctx = {0};
    qctx.sctx = &sctx;
    qctx.docTable = &spec.docs;
  }

  MockQueryEvalCtx(std::vector<t_docId> &docs) : MockQueryEvalCtx() {
    std::sort(docs.begin(), docs.end());
    docs.erase(std::unique(docs.begin(), docs.end()), docs.end());
    DocTable_Free(&spec.docs);
    FillDocTable(docs.empty() ? 0 : docs.back(), [&docs](t_docId docId) {
      return std::binary_search(docs.begin(), docs.end(), docId);
    });
    spec.stats.scoring.numDocuments = docs.size();
    rule.index_all = true; // Enable index_all for wildcard iterator tests
    spec.existingDocs = NewInvertedIndex(Index_DocIdsOnly, &spec.stats.invertedSize);
    for (t_docId docId : docs) {
      RSIndexResult rec = {.docId = docId, .data = {.tag = RSResultData_Virtual}};
      InvertedIndex_WriteEntryGeneric(spec.existingDocs, &rec);
    }
  }

  ~MockQueryEvalCtx() noexcept {
    rm_free(limits);
    if (spec.existingDocs) {
      InvertedIndex_Free(spec.existingDocs);
    }
    DocTable_Free(&spec.docs);
    array_free(spec.fieldIdToIndex);
  }

  void TTL_Add(t_docId docId, t_fieldIndex field, t_expirationTimePoint expiration = {LONG_MAX, LONG_MAX}) {
    VerifyTTLInit();
    FieldExpirations fe = FieldExpirations_Empty();
    FieldExpiration fe_entry = {field, expiration};
    FieldExpirations_Push(&fe, fe_entry);
    SetFieldExpirations(docId, fe);
  }
  void TTL_Add(t_docId docId, t_fieldMask fieldMask, t_expirationTimePoint expiration = {LONG_MAX, LONG_MAX}) {
    VerifyTTLInit();
    FieldExpirations fe = FieldExpirations_Empty();
    for (t_fieldIndex i = 0; i < sizeof(fieldMask) * 8; ++i) {
      if (fieldMask & (1ULL << i)) {
        FieldExpiration fe_entry = {i, expiration};
        FieldExpirations_Push(&fe, fe_entry);
      }
    }
    SetFieldExpirations(docId, fe);
  }

private:
  // Assigns IDs 1..maxDocId, then deletes those `keep` rejects, so the table reports the
  // requested maximum and size.
  template <typename Keep>
  void FillDocTable(t_docId maxDocId, Keep keep) {
    spec.docs = NewDocTable(INITIAL_DOC_TABLE_SIZE, maxDocId ?: 1, false);
    for (t_docId docId = 1; docId <= maxDocId; ++docId) {
      const std::string key = "doc" + std::to_string(docId);
      DMD_Return(DocTable_Put(&spec.docs, key.data(), key.size(), 1.0, Document_DefaultFlags,
                              nullptr, 0, DocumentType_Hash));
    }
    for (t_docId docId = 1; docId <= maxDocId; ++docId) {
      if (!keep(docId)) {
        DMD_Return(DocTable_DeleteById(&spec.docs, docId));
      }
    }
  }

  void SetFieldExpirations(t_docId docId, FieldExpirations fe) {
    const RSDocumentMetadata *dmd = DocTable_Borrow(&spec.docs, docId);
    ASSERT_NE(dmd, nullptr) << "field expirations need document " << docId;
    DocTable_UpdateFieldExpiration(&spec.docs, (RSDocumentMetadata *)dmd, fe);
    DMD_Return(dmd);
  }

  void VerifyTTLInit() {
    if (!spec.fieldIdToIndex) {
      // By default, set a max-length array (128 text fields) with fieldId(i) -> index(i)
      spec.fieldIdToIndex = array_new(t_fieldIndex, 128);
      for (t_fieldIndex i = 0; i < 128; ++i) {
        array_append(spec.fieldIdToIndex, i);
      }
    }
  }
};

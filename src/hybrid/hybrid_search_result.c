/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include <math.h>
#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "search_result_ffi.h"
#include "hybrid_search_result.h"
#include "score_explain.h"
#include "hybrid_scoring.h"
#include "hybrid_request.h"
#include "aggregate/aggregate.h"
#include "vector_index.h"
#include "config.h"
#include "document.h"
#include "hybrid/hybrid_lookup_context.h"
#include "hybrid/vector_query_utils.h"
#include "pipeline/pipeline.h"
#include "rlookup_ffi.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "search_result.h"
#include "sorting_vector_ffi.h"
#include "value_ffi.h"

void HybridExplainContext_Free(HybridExplainContext *ctx) {
  if (!ctx) return;
  rm_free(ctx->textScorerName);
  rm_free(ctx->vectorBranchEnvelope);
  rm_free(ctx);
}

HybridExplainContext *HybridExplainContext_Build(const struct AREQ *searchReq, const struct AREQ *vectorReq) {
  RS_ASSERT(searchReq && vectorReq);

  HybridExplainContext *ctx = rm_calloc(1, sizeof(HybridExplainContext));

  // Duplicate the resolved scorer name: searchopts.scorerName may point into
  // RSGlobalConfig.defaultScorer, which FT.CONFIG SET DEFAULT_SCORER frees and
  // replaces. AREQ_ApplyContext resolves scorerName to the configured default
  // before we get here, but we fall back defensively in case that ever changes.
  const char *resolved = searchReq->searchopts.scorerName
                             ? searchReq->searchopts.scorerName
                             : RSGlobalConfig.defaultScorer;
  ctx->textScorerName = resolved ? rm_strdup(resolved) : NULL;

  // Vector branch envelope: identify the retrieval mode and any salient params.
  // Read from the parsed-time snapshot on ParsedVectorData, since the live
  // VectorQuery has already been transferred into the AST by AREQ_ApplyContext.
  const ParsedVectorData *pvd = vectorReq->parsedVectorData;
  ctx->vectorMode = pvd ? pvd->explainQueryType : VECSIM_QT_KNN;

  if (pvd && pvd->explainQueryType == VECSIM_QT_RANGE) {
    if (pvd->explainRangeEpsilon) {
      rm_asprintf(&ctx->vectorBranchEnvelope,
                  "vector branch (RANGE: radius=%.4f, epsilon=%s)",
                  pvd->explainRangeRadius, pvd->explainRangeEpsilon);
    } else {
      rm_asprintf(&ctx->vectorBranchEnvelope,
                  "vector branch (RANGE: radius=%.4f)", pvd->explainRangeRadius);
    }
  } else {
    ctx->vectorBranchEnvelope = rm_strdup("vector branch (KNN)");
  }
  return ctx;
}

/**
 * Constructor for HybridSearchResult.
 * Allocates memory for storing SearchResults from numSources sources.
 */
HybridSearchResult* HybridSearchResult_New(size_t numSources) {
  RS_ASSERT(numSources > 0);

  HybridSearchResult* result = rm_calloc(1, sizeof(HybridSearchResult));
  result->searchResults = array_newlen(SearchResult*, numSources);
  result->hasResults = array_newlen(bool, numSources);
  for (size_t i = 0; i < numSources; ++i) {
    result->searchResults[i] = NULL;
    result->hasResults[i] = false;
  }
  result->numSources = numSources;
  return result;
}

/**
 * Destructor for HybridSearchResult.
 * Frees all stored SearchResults and the structure itself.
 */
void HybridSearchResult_Free(HybridSearchResult* result) {
  if (!result) {
    return;
  }

  // Free individual SearchResults with array_free_ex
  array_free_ex(result->searchResults, {
    SearchResult **sr = (SearchResult**)ptr;
    if (*sr) {
      SearchResult_Destroy(*sr);
      rm_free(*sr);
    }
  });

  array_free(result->hasResults);

  rm_free(result);
}

/**
 * Store a SearchResult from a source into the HybridSearchResult.
 * Updates the score of the SearchResult and marks the source as having results.
 */
void HybridSearchResult_StoreResult(HybridSearchResult* hybridResult, SearchResult* searchResult, int sourceIndex) {
  RS_ASSERT(hybridResult && searchResult);
  RS_ASSERT(sourceIndex < hybridResult->numSources);

  // Store the SearchResult from this source (preserving all data)
  hybridResult->searchResults[sourceIndex] = searchResult;
  hybridResult->hasResults[sourceIndex] = true;
}


/**
 * Calculate hybrid score from multiple sources by combining their individual scores.
 * Supports both RRF (with ranks) and Linear (with scores) hybrid scoring.
 */
double calculateHybridScore(HybridSearchResult *hybridResult, HybridScoringContext *scoringCtx) {
  RS_ASSERT(scoringCtx && hybridResult)

  // Extract values from SearchResults
  arrayof(double) values = array_newlen(double, hybridResult->numSources);
  for (size_t i = 0; i < hybridResult->numSources; i++) {
    if (hybridResult->hasResults[i]) {
      RS_ASSERT(hybridResult->searchResults[i]);
      // Note: SearchResult->score contains ranks for RRF, scores for Linear
      // This is set correctly by upstream processors based on scoring type
      values[i] = SearchResult_GetScore(hybridResult->searchResults[i]);
    } else {
      values[i] = 0.0;  // Default value for missing results
    }
  }

  // Calculate hybrid score using generic scoring function
  HybridScoringFunction scoringFunc = GetScoringFunction(scoringCtx->scoringType);
  double result = scoringFunc(scoringCtx, values, hybridResult->hasResults, hybridResult->numSources);

  array_free(values);
  return result;
}

/**
 * Merge field data from multiple source SearchResults into target SearchResult's rowdata.
 */
static void mergeRLookupRowsFromSourcesIntoTarget(HybridSearchResult *hybridResult,
                            HybridLookupContext *lookupCtx,
                            SearchResult *targetResult) {
  RS_ASSERT(hybridResult && lookupCtx);

  // Write fields from each source SearchResult
  for (size_t i = 0; i < hybridResult->numSources; i++) {
    if (hybridResult->hasResults[i]) {
      SearchResult *sourceResult = hybridResult->searchResults[i];
      RS_ASSERT(sourceResult);

      // move fields from source row to destination row
      RLookupRow_MoveFieldsFrom(lookupCtx->tailLookup, SearchResult_GetRowDataMut(sourceResult), SearchResult_GetRowDataMut(targetResult));
    }
  }
}

// Shallow-copy `src`'s root struct into `dst` and free the now-empty `src`
// container. The string + children pointers are transferred; `src` must not
// be used after this call.
static void moveScoreExplainInto(RSScoreExplain *dst, RSScoreExplain *src) {
  *dst = *src;
  rm_free(src);
}

// Detach and return the search sub-result's RSScoreExplain (or NULL).
// The caller takes ownership; the source no longer points to it.
static RSScoreExplain *takeTextSubresultScoreExplain(const HybridSearchResult *hybridResult) {
  SearchResult *textResult = hybridResult->searchResults[SEARCH_INDEX];
  RSScoreExplain *scorerSubtree = SearchResult_GetScoreExplainMut(textResult);
  if (scorerSubtree) {
    SearchResult_SetScoreExplain(textResult, NULL);
  }
  return scorerSubtree;
}

static char *formatTextBranchLabel(const HybridScoringContext *scoringCtx, bool isRRF,
                                   double textValue) {
  char *out = NULL;
  if (isRRF) {
    rm_asprintf(&out, "text rank = %.0f", textValue);
  } else {
    const double alpha = scoringCtx->linearCtx.numWeights > 0
                             ? scoringCtx->linearCtx.linearWeights[0]
                             : 0.0;
    rm_asprintf(&out, "text contribution = %.4f * %.4f = %.4f",
                alpha, textValue, alpha * textValue);
  }
  return out;
}

// Takes ownership of `scorerSubtree` (may be NULL).
static RSScoreExplain *buildTextScorerNode(const HybridExplainContext *explainCtx, bool isRRF,
                                           double textValue, RSScoreExplain *scorerSubtree) {
  RSScoreExplain *node = rm_calloc(1, sizeof(RSScoreExplain));
  rm_asprintf(&node->str, "Text scorer: %s",
              explainCtx->textScorerName ? explainCtx->textScorerName : "<default>");

  if (isRRF) {
    if (scorerSubtree) {
      node->numChildren = 1;
      node->children = rm_calloc(1, sizeof(RSScoreExplain));
      moveScoreExplainInto(&node->children[0], scorerSubtree);
    }
    return node;
  }

  // LINEAR: extra "normalized text score = X" sibling so the formula in the
  // parent line is fully derivable from the children.
  const int n = scorerSubtree ? 2 : 1;
  node->numChildren = n;
  node->children = rm_calloc(n, sizeof(RSScoreExplain));
  rm_asprintf(&node->children[0].str, "normalized text score = %.4f", textValue);
  if (scorerSubtree) {
    moveScoreExplainInto(&node->children[1], scorerSubtree);
  }
  return node;
}

// Build the text branch sub-tree.
//
//   RRF:    "text rank = N"
//             └── "Text scorer: <NAME>"
//                  └── <existing scorer subtree>
//
//   LINEAR: "text contribution = alpha * X = alpha*X"
//             └── "Text scorer: <NAME>"
//                  ├── "normalized text score = X"
//                  └── <existing scorer subtree>
//
// When the text sub-result is absent (no match), emit a leaf placeholder.
static RSScoreExplain *buildTextBranch(const HybridSearchResult *hybridResult,
                                       const HybridScoringContext *scoringCtx,
                                       const HybridExplainContext *explainCtx,
                                       double textValue) {
  const bool hasText = hybridResult->hasResults[SEARCH_INDEX];
  const bool isRRF = (scoringCtx->scoringType == HYBRID_SCORING_RRF);

  RSScoreExplain *parent = rm_calloc(1, sizeof(RSScoreExplain));

  if (!hasText) {
    parent->str = rm_strdup(isRRF ? "text rank = <no match>"
                                  : "text contribution = <no match>");
    return parent;
  }

  parent->str = formatTextBranchLabel(scoringCtx, isRRF, textValue);

  RSScoreExplain *scorerSubtree = takeTextSubresultScoreExplain(hybridResult);
  RSScoreExplain *scorerNode =
      buildTextScorerNode(explainCtx, isRRF, textValue, scorerSubtree);

  parent->numChildren = 1;
  parent->children = rm_calloc(1, sizeof(RSScoreExplain));
  moveScoreExplainInto(&parent->children[0], scorerNode);
  return parent;
}

// Build the vector branch sub-tree.
//
//   RRF:    "vector branch (KNN)" or "vector branch (RANGE: …)"
//             ├── "matched within radius = true/false"   # RANGE only
//             └── "vector rank = M"                     # or "<no match>"
//
//   LINEAR: "vector branch (KNN)" or "vector branch (RANGE: …)"
//             ├── "matched within radius = true/false"   # RANGE only
//             ├── "vector contribution = beta * Y = beta*Y"
//             └── "normalized vector score = Y"
static RSScoreExplain *buildVectorBranch(const HybridSearchResult *hybridResult,
                                         const HybridScoringContext *scoringCtx,
                                         const HybridExplainContext *explainCtx,
                                         double vectorValue) {
  const bool hasVector = hybridResult->hasResults[VECTOR_INDEX];
  const bool isRRF = (scoringCtx->scoringType == HYBRID_SCORING_RRF);
  const bool isRange = (explainCtx->vectorMode == VECSIM_QT_RANGE);

  RSScoreExplain *parent = rm_calloc(1, sizeof(RSScoreExplain));
  parent->str = rm_strdup(explainCtx->vectorBranchEnvelope);

  // Compute child slots:
  //   RANGE: + "matched within radius = …"
  //   RRF: + "vector rank = M" / "<no match>"
  //   LINEAR: + "vector contribution = …" + "normalized vector score = …" (when matched)
  //   LINEAR no-match: + single placeholder
  size_t slot = 0;
  RSScoreExplain children[3] = {0};

  if (isRange) {
    rm_asprintf(&children[slot++].str, "matched within radius = %s",
                hasVector ? "true" : "false");
  }

  if (isRRF) {
    if (hasVector) {
      rm_asprintf(&children[slot++].str, "vector rank = %.0f", vectorValue);
    } else {
      children[slot++].str = rm_strdup("vector rank = <no match>");
    }
  } else {
    if (hasVector) {
      const double beta = scoringCtx->linearCtx.numWeights > 1
                              ? scoringCtx->linearCtx.linearWeights[1]
                              : 0.0;
      rm_asprintf(&children[slot++].str,
                  "vector contribution = %.4f * %.4f = %.4f", beta, vectorValue, beta * vectorValue);
      rm_asprintf(&children[slot++].str, "normalized vector score = %.4f", vectorValue);
    } else {
      children[slot++].str = rm_strdup("vector contribution = <no match>");
    }
  }

  parent->numChildren = (int)slot;
  parent->children = rm_calloc(slot, sizeof(RSScoreExplain));
  for (size_t i = 0; i < slot; i++) {
    parent->children[i] = children[i];
  }
  return parent;
}

// Build the per-document RSScoreExplain wrapper for a hybrid result.
//
// Layout (MOD-10044):
//   "final score: <S>"
//     └── hybrid score node from HybridScoring_FormatHybridScoreNode
//           ├── text branch sub-tree
//           └── vector branch sub-tree
static RSScoreExplain *buildHybridScoreExplain(const HybridSearchResult *hybridResult,
                                               const HybridScoringContext *scoringCtx,
                                               const HybridExplainContext *explainCtx,
                                               double textValue, double vectorValue,
                                               double finalScore) {
  // Local stack array threaded into HybridScoring_FormatFinalScoreLine, which
  // takes the generic (values, hasResults, numSources) tuple.
  const double values[HYBRID_REQUEST_NUM_SUBQUERIES] = {textValue, vectorValue};

  RSScoreExplain *outer = rm_calloc(1, sizeof(RSScoreExplain));
  // Outer line is a formula, not just the value — matches the existing TEXT
  // EXPLAINSCORE convention (e.g. "(0.29 = Weight 1.00 * IDF 0.29 * …)").
  outer->str = HybridScoring_FormatFinalScoreLine(
      scoringCtx, values, hybridResult->hasResults,
      hybridResult->numSources, finalScore);

  RSScoreExplain *hybridNode = rm_calloc(1, sizeof(RSScoreExplain));
  hybridNode->str = HybridScoring_FormatHybridScoreNode(scoringCtx);

  RSScoreExplain *textBranch = buildTextBranch(hybridResult, scoringCtx, explainCtx, textValue);
  RSScoreExplain *vectorBranch = buildVectorBranch(hybridResult, scoringCtx, explainCtx, vectorValue);

  hybridNode->numChildren = 2;
  hybridNode->children = rm_calloc(2, sizeof(RSScoreExplain));
  moveScoreExplainInto(&hybridNode->children[0], textBranch);
  moveScoreExplainInto(&hybridNode->children[1], vectorBranch);

  outer->numChildren = 1;
  outer->children = rm_calloc(1, sizeof(RSScoreExplain));
  moveScoreExplainInto(&outer->children[0], hybridNode);

  return outer;
}

static size_t skipJsonWs(const char *s, size_t len, size_t pos) {
  while (pos < len && (s[pos] == ' ' || s[pos] == '\t' || s[pos] == '\r' || s[pos] == '\n')) {
    pos++;
  }
  return pos;
}

static bool parseJsonNullToken(const char *s, size_t len, size_t *pos) {
  if (*pos + 4 <= len && memcmp(s + *pos, "null", 4) == 0) {
    *pos += 4;
    return true;
  }
  return false;
}

static bool parseJsonHex4(const char *s, uint32_t *out) {
  uint32_t v = 0;
  for (size_t i = 0; i < 4; i++) {
    unsigned char c = (unsigned char)s[i];
    uint32_t digit;
    if (c >= '0' && c <= '9') {
      digit = (uint32_t)(c - '0');
    } else if (c >= 'a' && c <= 'f') {
      digit = (uint32_t)(c - 'a' + 10);
    } else if (c >= 'A' && c <= 'F') {
      digit = (uint32_t)(c - 'A' + 10);
    } else {
      return false;
    }
    v = (v << 4) | digit;
  }
  *out = v;
  return true;
}

static void appendBytes(char **buf, size_t *len, size_t *cap, const char *data, size_t n) {
  if (*len + n + 1 > *cap) {
    size_t newCap = *cap ? *cap * 2 : 64;
    while (newCap < *len + n + 1) {
      newCap *= 2;
    }
    *buf = rm_realloc(*buf, newCap);
    *cap = newCap;
  }
  memcpy(*buf + *len, data, n);
  *len += n;
  (*buf)[*len] = '\0';
}

static void appendUtf8CodePoint(char **buf, size_t *len, size_t *cap, uint32_t cp) {
  char enc[4];
  size_t n = 0;
  if (cp <= 0x7F) {
    enc[0] = (char)cp;
    n = 1;
  } else if (cp <= 0x7FF) {
    enc[0] = (char)(0xC0 | (cp >> 6));
    enc[1] = (char)(0x80 | (cp & 0x3F));
    n = 2;
  } else if (cp <= 0xFFFF) {
    enc[0] = (char)(0xE0 | (cp >> 12));
    enc[1] = (char)(0x80 | ((cp >> 6) & 0x3F));
    enc[2] = (char)(0x80 | (cp & 0x3F));
    n = 3;
  } else {
    enc[0] = (char)(0xF0 | (cp >> 18));
    enc[1] = (char)(0x80 | ((cp >> 12) & 0x3F));
    enc[2] = (char)(0x80 | ((cp >> 6) & 0x3F));
    enc[3] = (char)(0x80 | (cp & 0x3F));
    n = 4;
  }
  appendBytes(buf, len, cap, enc, n);
}

// Parse an RFC 8259 JSON string at s[*pos]. When outStr is non-NULL, decodes
// the unescaped UTF-8 bytes into a newly rm_malloc'd buffer; when NULL,
// validates syntax without allocating.
static bool parseJsonStringToken(const char *s, size_t len, size_t *pos, char **outStr,
                                 size_t *outLen) {
  size_t i = *pos;
  if (i >= len || s[i] != '"') {
    return false;
  }
  i++;

  char *buf = NULL;
  size_t blen = 0;
  size_t bcap = 0;
  if (outStr) {
    bcap = 64;
    buf = rm_malloc(bcap);
    buf[0] = '\0';
  }

  while (i < len) {
    unsigned char c = (unsigned char)s[i++];
    if (c == '"') {
      *pos = i;
      if (outStr) {
        *outStr = buf;
        *outLen = blen;
      }
      return true;
    }
    if (c < 0x20) {
      goto fail;
    }
    if (c != '\\') {
      if (outStr) {
        char ch = (char)c;
        appendBytes(&buf, &blen, &bcap, &ch, 1);
      }
      continue;
    }
    if (i >= len) {
      goto fail;
    }
    char esc = s[i++];
    char simple = 0;
    switch (esc) {
      case '"':
      case '\\':
      case '/':
        simple = esc;
        break;
      case 'b':
        simple = '\b';
        break;
      case 'f':
        simple = '\f';
        break;
      case 'n':
        simple = '\n';
        break;
      case 'r':
        simple = '\r';
        break;
      case 't':
        simple = '\t';
        break;
      case 'u': {
        if (i + 4 > len) {
          goto fail;
        }
        uint32_t cp = 0;
        if (!parseJsonHex4(s + i, &cp)) {
          goto fail;
        }
        i += 4;
        if (cp >= 0xD800 && cp <= 0xDBFF) {
          // UTF-16 high surrogate must be followed by a low surrogate \uDC00-\uDFFF.
          if (i + 6 > len || s[i] != '\\' || s[i + 1] != 'u') {
            goto fail;
          }
          uint32_t low = 0;
          if (!parseJsonHex4(s + i + 2, &low) || low < 0xDC00 || low > 0xDFFF) {
            goto fail;
          }
          i += 6;
          cp = 0x10000 + (((cp - 0xD800) << 10) | (low - 0xDC00));
        } else if (cp >= 0xDC00 && cp <= 0xDFFF) {
          goto fail;
        }
        if (outStr) {
          appendUtf8CodePoint(&buf, &blen, &bcap, cp);
        }
        continue;
      }
      default:
        goto fail;
    }
    if (outStr) {
      appendBytes(&buf, &blen, &bcap, &simple, 1);
    }
  }

fail:
  rm_free(buf);
  return false;
}

// Parse an RFC 8259 JSON number at s[*pos]. When outNum is non-NULL, converts
// the token to a finite double.
static bool parseJsonNumberToken(const char *s, size_t len, size_t *pos, double *outNum) {
  size_t i = *pos;
  size_t start = i;
  if (i < len && s[i] == '-') {
    i++;
  }
  if (i >= len) {
    return false;
  }
  if (s[i] == '0') {
    i++;
  } else if (s[i] >= '1' && s[i] <= '9') {
    while (i < len && s[i] >= '0' && s[i] <= '9') {
      i++;
    }
  } else {
    return false;
  }
  if (i < len && s[i] == '.') {
    i++;
    if (i >= len || s[i] < '0' || s[i] > '9') {
      return false;
    }
    while (i < len && s[i] >= '0' && s[i] <= '9') {
      i++;
    }
  }
  if (i < len && (s[i] == 'e' || s[i] == 'E')) {
    i++;
    if (i < len && (s[i] == '+' || s[i] == '-')) {
      i++;
    }
    if (i >= len || s[i] < '0' || s[i] > '9') {
      return false;
    }
    while (i < len && s[i] >= '0' && s[i] <= '9') {
      i++;
    }
  }

  size_t tokLen = i - start;
  if (outNum) {
    char stackBuf[128];
    char *buf = stackBuf;
    if (tokLen >= sizeof(stackBuf)) {
      buf = rm_malloc(tokLen + 1);
    }
    memcpy(buf, s + start, tokLen);
    buf[tokLen] = '\0';

    char *end = NULL;
    double parsed = strtod(buf, &end);
    bool ok = (end != buf && *end == '\0' && isfinite(parsed));
    if (buf != stackBuf) {
      rm_free(buf);
    }
    if (!ok) {
      return false;
    }
    *outNum = parsed;
  }
  *pos = i;
  return true;
}

typedef enum {
  JSON_ARRAY_NOT_ARRAY = 0,
  JSON_ARRAY_EMPTY_OR_NULL,
  JSON_ARRAY_VALUE,
} JsonArrayParseResult;

// Validate a flat JSON array of numbers/nulls at s[*pos] and, when captureFirst
// is true, record whether the first element is a finite number (*outNum) or
// absent/null (*outResult).
static bool parseFlatJsonNumericArray(const char *s, size_t len, size_t *pos, bool captureFirst,
                                      JsonArrayParseResult *outResult, double *outNum) {
  size_t i = skipJsonWs(s, len, *pos);
  if (i >= len || s[i] != '[') {
    return false;
  }
  i = skipJsonWs(s, len, i + 1);
  if (i < len && s[i] == ']') {
    *pos = i + 1;
    if (captureFirst) {
      *outResult = JSON_ARRAY_EMPTY_OR_NULL;
    }
    return true;
  }

  bool first = true;
  for (;;) {
    bool isNull = parseJsonNullToken(s, len, &i);
    if (isNull) {
      if (captureFirst && first) {
        *outResult = JSON_ARRAY_EMPTY_OR_NULL;
      }
    } else {
      double num = 0.0;
      if (!parseJsonNumberToken(s, len, &i, (captureFirst && first) ? &num : NULL)) {
        return false;
      }
      if (captureFirst && first) {
        *outNum = num;
        *outResult = JSON_ARRAY_VALUE;
      }
    }
    first = false;

    i = skipJsonWs(s, len, i);
    if (i >= len) {
      return false;
    }
    if (s[i] == ']') {
      *pos = i + 1;
      return true;
    }
    if (s[i] != ',') {
      return false;
    }
    i = skipJsonWs(s, len, i + 1);
  }
}

// Parse the first JSON number from a serialized JSON numeric array — either
// flat ("[10,20]" in DIALECT < 3 or multi-match JSONPath in DIALECT >= 3) or
// 1-level nested ("[[10,20]]" for a single-match JSONPath array in DIALECT >= 3),
// matching jsonIterToValue's comparison value (Trio.Left).
static JsonArrayParseResult parseFirstJsonNumericArrayValue(const char *s, size_t len,
                                                            double *outNum, bool *outNested) {
  *outNested = false;
  size_t i = skipJsonWs(s, len, 0);
  if (i >= len || s[i] != '[') {
    return JSON_ARRAY_NOT_ARRAY;
  }
  size_t afterOpen = skipJsonWs(s, len, i + 1);
  if (afterOpen < len && s[afterOpen] == '[') {
    *outNested = true;
    // 1-level nested JSONPath outer array: "[[15,30]]" or "[[15,30],[40,50]]".
    // Elements of the outer array may be inner numeric arrays, scalar numbers, or nulls.
    i = afterOpen;
    JsonArrayParseResult firstResult = JSON_ARRAY_EMPTY_OR_NULL;
    bool first = true;
    for (;;) {
      if (i < len && s[i] == '[') {
        if (!parseFlatJsonNumericArray(s, len, &i, first, &firstResult, outNum)) {
          return JSON_ARRAY_NOT_ARRAY;
        }
      } else if (parseJsonNullToken(s, len, &i)) {
        if (first) {
          firstResult = JSON_ARRAY_EMPTY_OR_NULL;
        }
      } else if (parseJsonNumberToken(s, len, &i, first ? outNum : NULL)) {
        if (first) {
          firstResult = JSON_ARRAY_VALUE;
        }
      } else {
        return JSON_ARRAY_NOT_ARRAY;
      }
      first = false;
      i = skipJsonWs(s, len, i);
      if (i >= len) {
        return JSON_ARRAY_NOT_ARRAY;
      }
      if (s[i] == ']') {
        i = skipJsonWs(s, len, i + 1);
        return (i == len) ? firstResult : JSON_ARRAY_NOT_ARRAY;
      }
      if (s[i] != ',') {
        return JSON_ARRAY_NOT_ARRAY;
      }
      i = skipJsonWs(s, len, i + 1);
    }
  }

  JsonArrayParseResult result = JSON_ARRAY_EMPTY_OR_NULL;
  if (!parseFlatJsonNumericArray(s, len, &i, true, &result, outNum)) {
    return JSON_ARRAY_NOT_ARRAY;
  }
  i = skipJsonWs(s, len, i);
  return (i == len) ? result : JSON_ARRAY_NOT_ARRAY;
}

// Validate a flat JSON array of strings/nulls at s[*pos] and, when captureFirst
// is true, decode the first element into (*outStr, *outLen) if it is a string.
static bool parseFlatJsonStringArray(const char *s, size_t len, size_t *pos, bool captureFirst,
                                     JsonArrayParseResult *outResult, char **outStr,
                                     size_t *outLen) {
  size_t i = skipJsonWs(s, len, *pos);
  if (i >= len || s[i] != '[') {
    return false;
  }
  i = skipJsonWs(s, len, i + 1);
  if (i < len && s[i] == ']') {
    *pos = i + 1;
    if (captureFirst) {
      *outResult = JSON_ARRAY_EMPTY_OR_NULL;
    }
    return true;
  }

  bool first = true;
  for (;;) {
    if (parseJsonNullToken(s, len, &i)) {
      if (captureFirst && first) {
        *outResult = JSON_ARRAY_EMPTY_OR_NULL;
      }
    } else {
      bool wantDecode = captureFirst && first;
      if (!parseJsonStringToken(s, len, &i, wantDecode ? outStr : NULL,
                                wantDecode ? outLen : NULL)) {
        return false;
      }
      if (wantDecode) {
        *outResult = JSON_ARRAY_VALUE;
      }
    }
    first = false;

    i = skipJsonWs(s, len, i);
    if (i >= len) {
      return false;
    }
    if (s[i] == ']') {
      *pos = i + 1;
      return true;
    }
    if (s[i] != ',') {
      return false;
    }
    i = skipJsonWs(s, len, i + 1);
  }
}

// Parse the first JSON string from a serialized JSON TAG/TEXT/GEO array —
// either flat ("[\"Shoes\",\"Gear\"]") or 1-level nested
// ("[[\"Shoes\",\"Gear\"]]"), matching jsonIterToValue's comparison value
// (Trio.Left). Strictly validates the entire string as a JSON array of
// strings/nulls so literal scalar strings like "[WIP]" return
// JSON_ARRAY_NOT_ARRAY and are left untouched.
static JsonArrayParseResult parseFirstJsonStringArrayValue(const char *s, size_t len,
                                                           char **outStr, size_t *outLen,
                                                           bool *outNested) {
  *outStr = NULL;
  *outLen = 0;
  *outNested = false;

  size_t i = skipJsonWs(s, len, 0);
  if (i >= len || s[i] != '[') {
    return JSON_ARRAY_NOT_ARRAY;
  }
  size_t afterOpen = skipJsonWs(s, len, i + 1);
  if (afterOpen < len && s[afterOpen] == '[') {
    *outNested = true;
    i = afterOpen;
    JsonArrayParseResult firstResult = JSON_ARRAY_EMPTY_OR_NULL;
    bool first = true;
    for (;;) {
      if (i < len && s[i] == '[') {
        if (!parseFlatJsonStringArray(s, len, &i, first, &firstResult, outStr, outLen)) {
          rm_free(*outStr);
          *outStr = NULL;
          return JSON_ARRAY_NOT_ARRAY;
        }
      } else if (parseJsonNullToken(s, len, &i)) {
        if (first) {
          firstResult = JSON_ARRAY_EMPTY_OR_NULL;
        }
      } else if (parseJsonStringToken(s, len, &i, first ? outStr : NULL, first ? outLen : NULL)) {
        if (first) {
          firstResult = JSON_ARRAY_VALUE;
        }
      } else {
        rm_free(*outStr);
        *outStr = NULL;
        return JSON_ARRAY_NOT_ARRAY;
      }
      first = false;
      i = skipJsonWs(s, len, i);
      if (i >= len) {
        rm_free(*outStr);
        *outStr = NULL;
        return JSON_ARRAY_NOT_ARRAY;
      }
      if (s[i] == ']') {
        i = skipJsonWs(s, len, i + 1);
        if (i != len) {
          rm_free(*outStr);
          *outStr = NULL;
          return JSON_ARRAY_NOT_ARRAY;
        }
        return firstResult;
      }
      if (s[i] != ',') {
        rm_free(*outStr);
        *outStr = NULL;
        return JSON_ARRAY_NOT_ARRAY;
      }
      i = skipJsonWs(s, len, i + 1);
    }
  }

  JsonArrayParseResult result = JSON_ARRAY_EMPTY_OR_NULL;
  if (!parseFlatJsonStringArray(s, len, &i, true, &result, outStr, outLen)) {
    rm_free(*outStr);
    *outStr = NULL;
    return JSON_ARRAY_NOT_ARRAY;
  }
  i = skipJsonWs(s, len, i);
  if (i != len) {
    rm_free(*outStr);
    *outStr = NULL;
    return JSON_ARRAY_NOT_ARRAY;
  }
  return result;
}

// Build the Trio.Middle value matching jsonIterToValue's serialized JSONPath
// output: if the shard sent an already-nested JSONPath array (DIALECT >= 3),
// reuse it; if the shard sent a flat array (DIALECT < 3), wrap it in `[...]`.
static RSValue *makeTrioMiddleValue(RSValue *origVal, const char *s, size_t len, bool wasNested) {
  if (wasNested || len > UINT32_MAX - 2) {
    RSValue_IncrRef(origVal);
    return origVal;
  }
  char *wrapped = rm_malloc(len + 3);
  wrapped[0] = '[';
  memcpy(wrapped + 1, s, len);
  wrapped[len + 1] = ']';
  wrapped[len + 2] = '\0';
  return RSValue_NewString(wrapped, (uint32_t)(len + 2));
}

// Align coordinator-side implicit fields (fetched from shards via LOAD) with
// standalone sorting-vector semantics:
//  - Move hidden control-field values transported under temporary wire aliases
//    into their hidden tailLookup keys and clear the temporary slots.
//  - Clear RSValue_NullStatic() so JSON null behaves as absent (exists()==0).
//  - Convert DIALECT < 3 JSON boolean TAG numbers (1/0) to "true"/"false"
//    (JSON TAG schemas reject numeric values, so numbers come only from bools).
//  - Fold case on non-UNF HASH TAG/TEXT SORTABLE fields using the same ICU
//    case-folding and NUL-stop contract as RSSortingVector.
//  - Unwrap JSON NUMERIC/TAG/TEXT/GEO arrays (both flat DIALECT < 3 arrays and
//    1-level nested DIALECT >= 3 JSONPath arrays) into a Trio matching
//    jsonIterToValue (or absent for empty/leading-null arrays).
//  - Coerce string-encoded NUMERIC fields (from older shards that do not
//    propagate QEXEC_F_TYPED onto hybrid subqueries) to numbers.
static void normalizeImplicitSortableFields(const HybridLookupContext *lookupCtx, RLookupRow *row) {
  const size_t n = array_len(lookupCtx->implicitSortableFields);
  for (size_t i = 0; i < n; i++) {
    const HybridImplicitSortableField *entry = &lookupCtx->implicitSortableFields[i];
    if (entry->wireKey) {
      RSValue *wireVal = RLookupRow_Get(entry->wireKey, row);
      if (wireVal) {
        RLookup_WriteKey(entry->key, row, wireVal);
        RLookupRow_ClearDynamicKey(entry->wireKey, row);
      }
    }
    if (!entry->isSortable) {
      continue;
    }

    RSValue *val = RLookupRow_Get(entry->key, row);
    if (!val) {
      continue;
    }
    if (val == RSValue_NullStatic()) {
      RLookupRow_ClearDynamicKey(entry->key, row);
      continue;
    }
    if (entry->convertJsonBoolTag && RSValue_IsNumber(val)) {
      const bool b = RSValue_Number_Get(val) != 0.0;
      const char *lit = b ? "true" : "false";
      const size_t litLen = b ? sizeof("true") - 1 : sizeof("false") - 1;
      RLookup_WriteOwnKey(entry->key, row, RSValue_NewString(rm_strndup(lit, litLen), litLen));
      continue;
    }
    if (entry->normalizeCase) {
      size_t len = 0;
      const char *s = RSValue_StringPtrLen(val, &len);
      if (s) {
        RSValue *normalized = RSSortingVector_NormalizeString(s, len);
        if (normalized) {
          RLookup_WriteOwnKey(entry->key, row, normalized);
        }
      }
      continue;
    }
    if (entry->unwrapJsonNumericArray) {
      size_t len = 0;
      const char *s = RSValue_StringPtrLen(val, &len);
      if (s && len >= 2) {
        double firstNum = 0;
        bool wasNested = false;
        JsonArrayParseResult parsed =
            parseFirstJsonNumericArrayValue(s, len, &firstNum, &wasNested);
        if (parsed == JSON_ARRAY_VALUE) {
          RSValue *left = RSValue_NewNumber(firstNum);
          RSValue *middle = makeTrioMiddleValue(val, s, len, wasNested);
          RSValue *trio = RSValue_NewTrio(left, middle, RSValue_NullStatic());
          RLookup_WriteOwnKey(entry->key, row, trio);
          continue;
        }
        if (parsed == JSON_ARRAY_EMPTY_OR_NULL) {
          RLookupRow_ClearDynamicKey(entry->key, row);
          continue;
        }
      }
    }
    if (entry->coerceNumeric && !RSValue_IsNumber(val)) {
      double d = 0.0;
      if (RSValue_ToNumber(val, &d)) {
        RLookup_WriteOwnKey(entry->key, row, RSValue_NewNumber(d));
      }
      continue;
    }
    if (entry->unwrapJsonTextArray) {
      size_t len = 0;
      const char *s = RSValue_StringPtrLen(val, &len);
      if (s && len >= 2) {
        char *firstStr = NULL;
        size_t firstLen = 0;
        bool wasNested = false;
        JsonArrayParseResult parsed =
            parseFirstJsonStringArrayValue(s, len, &firstStr, &firstLen, &wasNested);
        if (parsed == JSON_ARRAY_VALUE) {
          RSValue *left = RSValue_NewString(firstStr, (uint32_t)firstLen);
          RSValue *middle = makeTrioMiddleValue(val, s, len, wasNested);
          RSValue *trio = RSValue_NewTrio(left, middle, RSValue_NullStatic());
          RLookup_WriteOwnKey(entry->key, row, trio);
        } else if (parsed == JSON_ARRAY_EMPTY_OR_NULL) {
          RLookupRow_ClearDynamicKey(entry->key, row);
        }
      }
    }
  }
}

SearchResult* mergeSearchResults(HybridSearchResult *hybridResult, HybridScoringContext *scoringCtx,
                                 HybridLookupContext *lookupCtx, const HybridExplainContext *explainCtx) {
  RS_ASSERT(hybridResult && scoringCtx);

  // Pick the "primary" — first non-null source in index order. This biases
  // toward the text branch (SEARCH_INDEX=0) when both branches matched, so
  // the merged result keeps the search-side RSIndexResult.
  SearchResult *primary = NULL;
  int8_t targetIndex = -1;
  for (size_t i = 0; i < hybridResult->numSources; i++) {
    if (hybridResult->hasResults[i]) {
      RS_ASSERT(hybridResult->searchResults[i]);
      primary = hybridResult->searchResults[i];
      targetIndex = (int8_t)i;
      break;
    }
  }

  RS_ASSERT(primary && targetIndex != -1);

  // Snapshot per-source values as scalars before SearchResult_SetScore
  // overwrites the primary. For RRF these are 1-based ranks; for LINEAR they
  // are raw scores. Only needed (and only valid) when EXPLAINSCORE is on —
  // FT.HYBRID always pairs exactly two sub-queries (text + vector); the
  // generic N-upstream form has no EXPLAINSCORE rendering.
  double textValue = 0.0, vectorValue = 0.0;
  if (explainCtx) {
    RS_ASSERT(hybridResult->numSources == HYBRID_REQUEST_NUM_SUBQUERIES);
    if (hybridResult->hasResults[SEARCH_INDEX]) {
      textValue = SearchResult_GetScore(hybridResult->searchResults[SEARCH_INDEX]);
    }
    if (hybridResult->hasResults[VECTOR_INDEX]) {
      vectorValue = SearchResult_GetScore(hybridResult->searchResults[VECTOR_INDEX]);
    }
  }

  double finalScore = calculateHybridScore(hybridResult, scoringCtx);
  SearchResult_SetScore(primary, finalScore);

  for (size_t i = 0; i < hybridResult->numSources; i++) {
    if (hybridResult->hasResults[i] && i != targetIndex) {
      RS_ASSERT(hybridResult->searchResults[i]);
      SearchResult_MergeFlags(primary, hybridResult->searchResults[i]);
    }
  }

  // Build the wrapper before transferring ownership: it moves the search
  // sub-result's RSScoreExplain (if any) into one of its children.
  if (explainCtx) {
    RSScoreExplain *wrapper = buildHybridScoreExplain(hybridResult, scoringCtx, explainCtx,
                                                      textValue, vectorValue, finalScore);
    SearchResult_SetScoreExplain(primary, wrapper);
  }

  // Detach the primary so the dict destructor (HybridSearchResult_Free) does
  // not double-free it.
  hybridResult->searchResults[targetIndex] = NULL;
  hybridResult->hasResults[targetIndex] = false;
  // Use a temporary row in the merge to avoid modifying `primary` while we
  // still read from it.
  mergeRLookupRowsFromSourcesIntoTarget(hybridResult, lookupCtx, primary);

  // Reattach the primary result's sorting vector borrow that
  // hybridMergerStoreUpstreamResult dropped when rebuilding the row against
  // tailLookup. Doing this after merging source rows also keeps
  // RLookupRow_MoveFieldsFrom from cloning SVSRC values into dynamic slots.
  const RSDocumentMetadata *dmd = SearchResult_GetDocumentMetadata(primary);
  if (dmd) {
    RLookupRow_SetSortingVector(SearchResult_GetRowDataMut(primary), &dmd->sortVector);
  } else if (lookupCtx->implicitSortableFields) {
    normalizeImplicitSortableFields(lookupCtx, SearchResult_GetRowDataMut(primary));
  }
  return primary;
}

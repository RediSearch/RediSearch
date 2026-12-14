/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#ifndef SRC_SPELL_CHECK_H_
#define SRC_SPELL_CHECK_H_

#include "search_ctx.h"
#include "query.h"
#include "reply.h"

#define SPELL_CHECK_TERM_CONST "TERM"

#define SPELL_CHECK_FOUND_TERM_IN_INDEX "term exists in index"

typedef struct SpellCheckCandidate {
  double score;
  char *candidate;
  size_t len;
} SpellCheckCandidate;

typedef struct SpellCheckCandidates {
  Trie *candidatesTrie;
} SpellCheckCandidates;

typedef struct SpellCheckCtx {
  RedisSearchCtx *sctx;
  const char **includeDict;
  const char **excludeDict;
  long long distance;
  bool fullScoreInfo;
  size_t results;
  RedisModule_Reply *reply;
} SpellCheckCtx;

SpellCheckCandidates *SpellCheckCandidates_Create();
void SpellCheckCandidates_Add(SpellCheckCandidates *s, char *term, size_t len, double score,
                              int incr);
void SpellCheckCandidates_Free(SpellCheckCandidates *s);

SpellCheckCandidate **SpellCheckCandidates_GetSorted(SpellCheckCandidates *s);

SpellCheckCandidate *SpellCheckCandidate_Create(char *candidate, size_t len, double score);
int SpellCheckCandidate_Compare(const void *val1, const void *val2);
void SpellCheck_SendReplyOnTerm(RedisModule_Reply *reply, char *term, size_t len,
                                SpellCheckCandidates *s, uint64_t totalDocNumber);
void SpellCheck_Reply(SpellCheckCtx *ctx, QueryAST *q);

/**
 * Checks that every term of the parsed query is at least `minTermLen` bytes long, the same
 * minimum `MINPREFIX` applies to prefix expansions. On the first shorter term, sets an error
 * on `status` and returns REDISMODULE_ERR; otherwise returns REDISMODULE_OK.
 */
int SpellCheck_ValidateTermLengths(QueryAST *q, uint32_t minTermLen, QueryError *status);

#endif /* SRC_SPELL_CHECK_H_ */

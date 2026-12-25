/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include <string.h>
#include <limits.h>
#include <math.h>
#include <stdbool.h>
#include <strings.h>

#include "hybrid_callbacks.h"
#include "hybrid/hybrid_scoring.h"
#include "hybrid/hybrid_request.h"
#include "query_error_ffi.h"
#include "util/arg_parser.h"
#include "config.h"
#include "util/minmax.h"
#include "hybrid/parse/hybrid_optional_args.h"
#include "query_error.h"
#include "query_flags.h"
#include "rmalloc.h"
#include "rmutil/args.h"
#include "search_options.h"

#define HYBRID_MIN_RRF_CONSTANT 0.0
#define HYBRID_MAX_RRF_CONSTANT 100000.0 // 100K

static bool sliceHasWeights(const ArgsCursor *slice) {
  ArgsCursor rest = *slice;
  while (!AC_IsAtEnd(&rest)) {
    if (AC_AdvanceIfMatch(&rest, "WEIGHTS")) {
      return true;
    }
    AC_Advance(&rest);
  }
  return false;
}

static inline bool getVarArgsForClause(ArgsCursor* ac, ArgsCursor* target, const char *clause, QueryError* status) {
  unsigned int count = 0;
  int rc = AC_GetUnsigned(ac, &count, 0);
  if (rc == AC_ERR_NOARG) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Missing %s argument count", clause);
    return false;
  } else if (rc != AC_OK) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Invalid %s argument count, error: %s", clause, AC_Strerror(rc));
    return false;
  }

  rc = AC_GetSlice(ac, target, count);
  const bool hasWeights = rc == AC_OK && sliceHasWeights(target);
  // WEIGHTS is unstable surface. Checked here, before anything else in the block is parsed, so a
  // request that uses it gets the gate's error whatever else is wrong with it, on every node.
  if (hasWeights && !RSGlobalConfig.enableUnstableFeatures) {
    QueryError_SetError(status, QUERY_ERROR_CODE_INVAL,
                        "`WEIGHTS` is unavailable when `ENABLE_UNSTABLE_FEATURES` is off. "
                        "Enable it with `CONFIG SET search-enable-unstable-features yes`");
    return false;
  }
  // Every argument is a key/value pair except `WEIGHTS <n> <w1> ... <wn>`, which takes n + 2.
  if (count % 2 != 0 && !hasWeights) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "%s expects pairs of key value arguments, argument count must be an even number", clause);
    return false;
  }
  if (rc == AC_ERR_NOARG) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, "Not enough arguments", " in %s, specified %u but provided only %u", clause, count, AC_NumRemaining(ac));
    return false;
  } else if (rc != AC_OK) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, "Bad arguments", " in %s: %s", clause, AC_Strerror(rc));
    return false;
  }
  return true;
}

typedef enum { WEIGHTS_ANY_SIGN, WEIGHTS_NON_NEGATIVE } WeightsSign;

// Read `WEIGHTS <n> <w1> ... <wn>`, already sliced to its n values, into `out`: one finite weight
// per subquery, in command order. getVarArgsForClause has already applied the unstable gate.
static bool parseWeights(ArgsCursor *weights, double *out, size_t numSubqueries, WeightsSign sign,
                         QueryError *status) {
  const size_t given = AC_NumRemaining(weights);
  if (given != numSubqueries) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS,
                                     "WEIGHTS expects one weight per subquery: %zu given, %zu "
                                     "expected", given, numSubqueries);
    return false;
  }
  for (size_t i = 0; i < numSubqueries; i++) {
    if (AC_GetDouble(weights, &out[i], 0) != AC_OK || !isfinite(out[i])) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                          "Invalid WEIGHTS value: expected a finite number");
      return false;
    }
    if (sign == WEIGHTS_NON_NEGATIVE && out[i] < 0) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                          "Invalid WEIGHTS value: RRF weights cannot be negative");
      return false;
    }
  }
  return true;
}

static void parseLinearClause(ArgsCursor *ac, HybridLinearContext *linearCtx,
                              RSSearchOptions *searchOpts, size_t maxWindow,
                              QueryError *status) {
  // LINEAR 4 ALPHA 0.1 BETA 0.9 ...
  //        ^

  // Variables to hold parsed values
  double alphaValue = 0.0;
  double betaValue = 0.0;

  ArgsCursor linear = {0};
  if (!getVarArgsForClause(ac, &linear, "LINEAR", status)) {
    return;
  }

  // Create ArgParser for clean argument parsing
  ArgParser *parser = ArgParser_New(&linear, "LINEAR");
  if (!parser) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Failed to create LINEAR argument parser");
    return;
  }

  // Define the required arguments
  ArgParser_AddDouble(parser, "ALPHA", "Alpha weight value", &alphaValue);
  ArgParser_AddDouble(parser, "BETA", "Beta weight value", &betaValue);
  ArgsCursor weights = {0};
  ArgParser_AddSubArgs(parser, "WEIGHTS", "One weight per subquery", &weights, 1, -1);
  // Legacy (counted) form of YIELD_SCORE_AS: accepted inside the method argument
  // count for backward compatibility. The positional form (after the method
  // block) is handled in handleCombine.
  ArgParser_AddString(parser, "YIELD_SCORE_AS", "Alias for the combined score", &searchOpts->scoreAlias);

  // Clamp the default to maxWindow so an omitted WINDOW cannot exceed
  // min(MAX_HYBRID_WINDOW, MAXSEARCHRESULTS).
  unsigned long long windowValue = MIN(HYBRID_DEFAULT_WINDOW, maxWindow);
  ArgParser_AddULongLongV(parser, "WINDOW", "LINEAR window size (must be positive)",
                          &windowValue, ARG_OPT_OPTIONAL,
                          ARG_OPT_DEFAULT_ULONG_LONG, windowValue,
                          ARG_OPT_RANGE_ULONG_LONG, 1ULL, (unsigned long long)maxWindow,
                          ARG_OPT_END);

  // Parse the arguments
  ArgParseResult result = ArgParser_Parse(parser);
  if (!result.success) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, ArgParser_GetErrorString(parser));
    ArgParser_Free(parser);
    return;
  }

  bool hasAlpha = ArgParser_WasParsed(parser, "ALPHA");
  bool hasBeta = ArgParser_WasParsed(parser, "BETA");
  if (ArgParser_WasParsed(parser, "WEIGHTS")) {
    // ALPHA and BETA are the two-subquery spelling of WEIGHTS, so only one of them may be given.
    if (hasAlpha || hasBeta) {
      QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX,
                          "WEIGHTS cannot be combined with ALPHA or BETA");
    } else if (parseWeights(&weights, linearCtx->linearWeights, linearCtx->numWeights,
                            WEIGHTS_ANY_SIGN, status)) {
      linearCtx->window = windowValue;
    }
    ArgParser_Free(parser);
    return;
  }
  if (linearCtx->numWeights != HYBRID_REQUEST_NUM_SUBQUERIES) {
    // ALPHA, BETA and their defaults weigh exactly two subqueries.
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX,
                                     "LINEAR with %zu subqueries requires WEIGHTS",
                                     linearCtx->numWeights);
    ArgParser_Free(parser);
    return;
  }
  if (hasAlpha ^ hasBeta) { // all or none of ALPHA and BETA must be present
    if (hasAlpha) {
      QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Missing value for BETA");
    } else {
      QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Missing value for ALPHA");
    }
    ArgParser_Free(parser);
    return;
  }

  // Store the parsed values
  linearCtx->linearWeights[0] = hasAlpha ? alphaValue : HYBRID_DEFAULT_LINEAR_ALPHA;
  linearCtx->linearWeights[1] = hasBeta ? betaValue : HYBRID_DEFAULT_LINEAR_BETA;
  linearCtx->window = (size_t)windowValue;

  ArgParser_Free(parser);
}

static bool parseRRFArgs(ArgsCursor *ac, double *constant, size_t *window,
                         bool *hasExplicitWindow, ArgsCursor *weights, bool *hasWeights,
                         RSSearchOptions *searchOpts, size_t maxWindow, QueryError *status) {
  *hasExplicitWindow = false;
  ArgsCursor rrf = {0};
  if (!getVarArgsForClause(ac, &rrf, "RRF", status)) {
    return false;
  }

  ArgParser *parser = ArgParser_New(&rrf, "RRF");
  if (!parser) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Failed to create RRF argument parser");
    return false;
  }

  double defaultConstant = HYBRID_DEFAULT_RRF_CONSTANT;
  // Define the optional arguments with validation
  ArgParser_AddDoubleV(parser, "CONSTANT", "RRF constant value (must be positive)",
                       constant, ARG_OPT_OPTIONAL,
                       ARG_OPT_DEFAULT_DOUBLE, defaultConstant,
                       ARG_OPT_RANGE, (double)HYBRID_MIN_RRF_CONSTANT, (double)HYBRID_MAX_RRF_CONSTANT,
                       ARG_OPT_END);
  // Clamp the default to maxWindow so an omitted WINDOW cannot exceed
  // min(MAX_HYBRID_WINDOW, MAXSEARCHRESULTS).
  unsigned long long windowValue = MIN(HYBRID_DEFAULT_WINDOW, maxWindow);
  ArgParser_AddULongLongV(parser, "WINDOW", "RRF window size (must be positive)",
                          &windowValue, ARG_OPT_OPTIONAL,
                          ARG_OPT_DEFAULT_ULONG_LONG, windowValue,
                          ARG_OPT_RANGE_ULONG_LONG, 1ULL, (unsigned long long)maxWindow,
                          ARG_OPT_END);
  ArgParser_AddSubArgs(parser, "WEIGHTS", "One weight per subquery", weights, 1, -1);
  // Legacy (counted) form of YIELD_SCORE_AS: accepted inside the method argument
  // count for backward compatibility. The positional form (after the method
  // block) is handled in handleCombine.
  ArgParser_AddString(parser, "YIELD_SCORE_AS", "Alias for the combined score", &searchOpts->scoreAlias);

  // Parse the arguments
  ArgParseResult result = ArgParser_Parse(parser);
  if (!result.success) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, ArgParser_GetErrorString(parser));
    ArgParser_Free(parser);
    return false;
  }
  *hasExplicitWindow = ArgParser_WasParsed(parser, "WINDOW");
  *window = (size_t)windowValue;
  *hasWeights = ArgParser_WasParsed(parser, "WEIGHTS");
  ArgParser_Free(parser);
  return true;
}


// Parse the positional YIELD_SCORE_AS <alias> clause that may follow a COMBINE
// method. The alias is applied to the merged (tail) score, so it is stored in
// the tail search options rather than in either subquery.
//   COMBINE RRF|LINEAR ... YIELD_SCORE_AS <alias>
//                                         ^
static void parseCombineYieldScoreClause(ArgsCursor *ac, HybridParseContext *ctx, QueryError *status) {
  if (AC_IsAtEnd(ac)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Missing argument value for YIELD_SCORE_AS");
    return;
  }
  if (AC_GetString(ac, &ctx->searchopts->scoreAlias, NULL, 0) != AC_OK) {
    QueryError_SetError(status, QUERY_ERROR_CODE_BAD_VAL, "Invalid YIELD_SCORE_AS value");
    return;
  }
  // Mirror the SEARCH subquery path so the combined score is emitted as a field
  // and applyRichResultsOptimization does not skip collecting it.
  *ctx->reqFlags |= QEXEC_F_SEND_SCORES_AS_FIELD;
}

static void parseRRFClause(ArgsCursor *ac, HybridRRFContext *rrfCtx, size_t numSubqueries,
                           RSSearchOptions *searchOpts, size_t maxWindow, QueryError *status) {
  // RRF 4 CONSTANT 6 WINDOW 20 ...
  //     ^
  // RRF LIMIT

  // Variables to hold parsed values
  double constantValue = HYBRID_DEFAULT_RRF_CONSTANT;
  size_t windowValue = HYBRID_DEFAULT_WINDOW;
  bool hasExplicitWindow = false;
  ArgsCursor weights = {0};
  bool hasWeights = false;

  if (!parseRRFArgs(ac, &constantValue, &windowValue, &hasExplicitWindow, &weights, &hasWeights,
                    searchOpts, maxWindow, status)) {
    return;
  }
  if (hasWeights) {
    // Owned by the scoring context from here, so it is freed on an error too.
    rrfCtx->weights = rm_calloc(numSubqueries, sizeof(double));
    rrfCtx->numWeights = numSubqueries;
    // A negative weight would rank a document an arm returned below one it did not return.
    if (!parseWeights(&weights, rrfCtx->weights, numSubqueries, WEIGHTS_NON_NEGATIVE, status)) {
      return;
    }
  }

  // Store the parsed values
  rrfCtx->constant = constantValue;
  rrfCtx->window = windowValue;
  rrfCtx->hasExplicitWindow = hasExplicitWindow;
}

// COMBINE callback - implements exact ParseCombine behavior from hybrid_args.c
void handleCombine(ArgParser *parser, const void *value, void *user_data) {
  HybridParseContext *ctx = (HybridParseContext*)user_data;
  const char *method = *(const char**)value;
  QueryError *status = ctx->status;
  HybridScoringContext *combineCtx = ctx->hybridScoringCtx;
  ctx->specifiedArgs |= SPECIFIED_ARG_COMBINE;
  size_t numWeights = ctx->numSubqueries;

  // Exact implementation of ParseCombine from hybrid_args.c
  // Check if a specific method is provided
  HybridScoringType parsedScoringType;
  if (strcasecmp(method, "LINEAR") == 0) {
    parsedScoringType = HYBRID_SCORING_LINEAR;
  } else if (strcasecmp(method, "RRF") == 0) {
    parsedScoringType = HYBRID_SCORING_RRF;
  } else {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, "Unknown COMBINE method", " `%s`", method);
    return;
  }

  combineCtx->scoringType = parsedScoringType;
  ArgsCursor *ac = parser->cursor;
  const size_t maxWindow = MIN(MAX_HYBRID_WINDOW, *ctx->maxResults);
  // The method ArgParser writes the legacy "counted" YIELD_SCORE_AS (form A)
  // directly into searchopts->scoreAlias. Snapshot it so we can tell afterwards
  // whether form A consumed the alias, and reject a second (positional) one.
  const char *aliasBefore = ctx->searchopts->scoreAlias;
  if (parsedScoringType == HYBRID_SCORING_LINEAR) {
    combineCtx->linearCtx.linearWeights = rm_calloc(numWeights, sizeof(double));
    combineCtx->linearCtx.numWeights = numWeights;
    parseLinearClause(ac, &combineCtx->linearCtx, ctx->searchopts, maxWindow, status);
  } else if (parsedScoringType == HYBRID_SCORING_RRF) {
    parseRRFClause(ac, &combineCtx->rrfCtx, numWeights, ctx->searchopts, maxWindow, status);
  }
  if (QueryError_HasError(status)) {
    return;
  }
  bool yieldParsedInBlock = (ctx->searchopts->scoreAlias != aliasBefore);

  if (AC_AdvanceIfMatch(ac, "YIELD_SCORE_AS")) {
    // Positional form B. Reject if the alias was already given in the counted
    // form A (specified more than once).
    if (yieldParsedInBlock) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                          "YIELD_SCORE_AS specified more than once");
      return;
    }
    parseCombineYieldScoreClause(ac, ctx, status);
    if (QueryError_HasError(status)) {
      return;
    }
  } else if (yieldParsedInBlock) {
    // Form A: the alias was written to searchopts->scoreAlias by the method
    // ArgParser. Mirror the SEARCH subquery path so the combined score is
    // emitted as a field and applyRichResultsOptimization does not skip it.
    *ctx->reqFlags |= QEXEC_F_SEND_SCORES_AS_FIELD;
  }
}

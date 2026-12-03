/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// The priorities here are very important. please modify with care and test your changes!

%left LOWEST.

%left TEXTEXPR.

%left ORX.
%left OR.

%left ISMISSING.
%left MODIFIER NESTED_MODIFIER.

%left RP RB RSQB.

%left EXACT.
%left TERM.
%left QUOTE SQUOTE.
%left LP LB LSQB.

%left TILDE MINUS.
%left AND.

%left ARROW.
%left COLON.
%left NOT_EQUAL EQUALS.
%left GE GT LE LT.

%left NUMBER.
%left SIZE.
%left STAR.

%left TAGLIST.
%left TERMLIST.
%left PREFIX SUFFIX CONTAINS.
%left PERCENT.
%left ATTRIBUTE.
%left VERBATIM WILDCARD.

// Thanks to these fallback directives, Any "as" appearing in the query,
// other than in a vector_query, Will either be considered as a term,
// if "as" (for instance) is not a stop-word, Or be considered as a stop-word if it is a stop-word.
%fallback TERM EXACT AS_T ISMISSING.

%token_type {QueryToken}

%name RSQueryParser_v2_

%stack_size 256

%stack_overflow {
  QueryError_SetError(ctx->status, QUERY_ERROR_CODE_SYNTAX,
    "Parser stack overflow. Try moving nested parentheses more to the left");
}

%syntax_error {
  QueryError_SetWithUserDataFmt(ctx->status, QUERY_ERROR_CODE_SYNTAX,
    "Syntax error", " at offset %d near %.*s",
    TOKEN.pos, TOKEN.len, TOKEN.s);
}

%include {

#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <assert.h>

#include "../parse.h"
#include "config.h"
#include "util/arr/arr.h"

// How many TAG values a `@field[…]…:[…]` condition on the COMPOSITE field `fs` gives.
static size_t compositeNumTags(const FieldSpec *fs) {
  const CompositeDef *def = fs->compositeOpts.def;
  size_t n = 0;
  for (size_t i = 0; i < def->numAttributes; i++) {
    n += def->attributes[i].type == INDEXFLD_T_TAG;
  }
  return n;
}

// Unescape a field name into a parse-owned copy: the query text belongs to the caller.
static void unescapeFieldName(QueryParseCtx *ctx, QueryToken *tok) {
  if (memchr(tok->s, '\\', tok->len)) {
    char *unescaped = rm_strndup(tok->s, tok->len);
    tok->len = QueryParse_UnescapeFieldName(unescaped, tok->len);
    tok->s = unescaped;
    array_ensure_append_1(ctx->unescapedNames, unescaped);
  }
}

// reduce B and C to a single intersection node
// if one of them is a phrase node, we will use it as the base node and add the other as a child.
// if some of them is Null, we will return the other one.
static inline struct RSQueryNode* intersection_step(struct RSQueryNode* B, struct RSQueryNode* C) {
    struct RSQueryNode* A;
    if (B && C) {
        struct RSQueryNode* child;
        if (B->type == QN_PHRASE && B->pn.exact == 0 && B->opts.fieldMask == RS_FIELDMASK_ALL) {
            A = B;
            child = C;
        } else if (C->type == QN_PHRASE && C->pn.exact == 0 && C->opts.fieldMask == RS_FIELDMASK_ALL) {
            A = C;
            child = B;
        } else {
            A = NewPhraseNode(0);
            QueryNode_AddChild(A, B);
            child = C;
        }
        // Handle child
        QueryNode_AddChild(A, child);
    } else {
        A = B ?: C;
    }
    return A;
}

// reduce B and C to a single union node
// if one of them is a union node, we will use it as the base node and add the other as a child.
// if some of them is Null, we will return the other one.
static inline struct RSQueryNode* union_step(struct RSQueryNode* B, struct RSQueryNode* C) {
    struct RSQueryNode* A;
    if (B && C) {
        struct RSQueryNode* child;
        if (B->type == QN_UNION && B->opts.fieldMask == RS_FIELDMASK_ALL) {
            A = B;
            child = C;
        } else if (C->type == QN_UNION && C->opts.fieldMask == RS_FIELDMASK_ALL) {
            A = C;
            child = B;
        } else {
            A = NewUnionNode();
            QueryNode_AddChild(A, B);
            child = C;
        }
        // Handle child
        QueryNode_AddChild(A, child);
    } else {
        A = B ?: C;
    }
    return A;
}

// optimize NOT nodes: NOT(NOT(A)) = A
// if the child is a NOT node, return its child instead of creating a double negation
static inline struct RSQueryNode* not_step(struct RSQueryNode* child) {
    if (!child) {
        return NULL;
    }

    // If the child is a NOT node, return its child (double negation elimination)
    if (child->type == QN_NOT) {
        struct RSQueryNode* grandchild = child->children[0];
        // Detach the grandchild from its parent to prevent it from being freed
        child->children[0] = NULL;
        // Free the NOT node (the parent)
        QueryNode_Free(child);
        return grandchild;
    }

    // Otherwise, create a new NOT node
    return NewNotNode(child);
}

static void setup_trace(QueryParseCtx *ctx) {
#ifdef PARSER_DEBUG
  void RSQueryParser_Trace(FILE*, char*);
  ctx->trace_log = fopen("/tmp/lemon_query.log", "w");
  RSQueryParser_Trace(ctx->trace_log, "tr: ");
#endif
}

static void reportSyntaxError(QueryError *status, QueryToken* tok, const char *msg) {
  if (tok->type == QT_TERM || tok->type == QT_TERM_CASE) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, msg,
      " at offset %d near %.*s", tok->pos, tok->len, tok->s);
  } else if (tok->type == QT_NUMERIC) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, msg,
      " at offset %d near %f", tok->pos, tok->numval);
  } else {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, msg, " at offset %d", tok->pos);
  }
}

#define NESTED_UNSUPPORTED_CLAUSE \
  "This condition is not supported on a sub-field of a COMPOUND group: only TAG values and " \
  "prefixes, and NUMERIC ranges, are"

/* Report that the field `f` names does not have the `expected` type. Inside a NESTED group, only
 * a TAG clause on a NUMERIC sub-field, or the reverse, is a type mismatch: any other clause is
 * one a group does not support, whatever the sub-field's type. */
static void reportWrongFieldType(QueryParseCtx *ctx, FieldName *f, const char *expected,
                                 const char *msg) {
  bool groupType = !strcmp(expected, SPEC_TAG_STR) || !strcmp(expected, SPEC_NUMERIC_STR);
  const char *subType = !f->sub                         ? NULL
                        : f->sub->type == INDEXFLD_T_TAG ? SPEC_TAG_STR
                                                         : SPEC_NUMERIC_STR;
  if (subType && (!groupType || !strcmp(subType, expected))) {
    reportSyntaxError(ctx->status, &f->tok, NESTED_UNSUPPORTED_CLAUSE);
  } else {
    reportSyntaxError(ctx->status, &f->tok, msg);
  }
}

#define REPORT_WRONG_FIELD_TYPE(F, type_literal) \
  reportWrongFieldType(ctx, &(F), type_literal, "Expected a " type_literal " field")

/* Whether `n`, the inner expression of a NESTED group, is built only of what a group answers:
 * AND, OR and NOT over TAG and NUMERIC clauses on its sub-fields. */
static bool nestedGroupIsSupported(const struct RSQueryNode *n) {
  switch (n->type) {
    case QN_TAG:
    case QN_NUMERIC:
      return true;
    case QN_PHRASE:
      if (n->pn.exact) return false;
      // fallthrough
    case QN_UNION:
    case QN_NOT:
      for (size_t i = 0; i < QueryNode_NumChildren(n); i++) {
        if (!nestedGroupIsSupported(n->children[i])) return false;
      }
      return true;
    default:
      return false;
  }
}

/* Whether the field `F` names has type `T`. Inside a NESTED group `F` names a sub-field, and the
 * sub-field's type is checked. */
#define FIELD_NAME_IS(F, T) ((F).sub ? (F).sub->type == (T) : FIELD_IS((F).fs, T))

/* A numeric node on the field `f` names, reading its sub-field inside a NESTED group. */
static struct RSQueryNode *fieldNumericNode(QueryParseCtx *ctx, QueryParam *qp, FieldName *f) {
  // `f->fs` is only assigned by the `modifier` rule when `ctx->sctx->spec` is set;
  // otherwise it is uninitialised parser-stack garbage, not NULL.
  struct RSQueryNode *node = NewNumericNode(qp, ctx->sctx->spec ? f->fs : NULL);
  if (ctx->sctx->spec && f->sub) {
    node->nn.subField = f->subField;
  }
  return node;
}

/* Build the expression for `@field:>{v}` and friends.
 *
 * `lower` picks the side the bound closes (true for `>`/`>=`), `inclusive`
 * whether the bound itself is in range.
 *
 * The range hangs off a tag node, which is what routes it to the tag index's
 * value trie. Without a spec the node is still built and the field left
 * unchecked, as the other field clauses do, since the coordinator may parse
 * without one. */
static struct RSQueryNode *lex_range_step(QueryParseCtx *ctx, FieldName *field, QueryToken *bound,
                                          bool lower, bool inclusive) {
  if (ctx->sctx->spec && !FIELD_IS(field->fs, INDEXFLD_T_TAG)) {
    REPORT_WRONG_FIELD_TYPE((*field), SPEC_TAG_STR);
    return NULL;
  }

  // `field->fs` is only assigned by the `modifier` rule when `ctx->sctx->spec` is
  // set; otherwise it is uninitialised parser-stack garbage, not NULL.
  struct RSQueryNode *tag = NewTagNode(ctx->sctx->spec ? field->fs : NULL);
  QueryNode_AddChild(tag, NewLexRangeNode_WithParams(ctx, bound, lower, inclusive));
  return tag;
}

//! " # % & ' ( ) * + , - . / : ; < = > ? @ [ \ ] ^ ` { | } ~
static const char ToksepParserMap_g[256] = {
    [' '] = 1, ['\t'] = 1, [','] = 1,  ['.'] = 1, ['/'] = 1, ['('] = 1, [')'] = 1, ['{'] = 1,
    ['}'] = 1, ['['] = 1,  [']'] = 1,  [':'] = 1, [';'] = 1, ['~'] = 1, ['!'] = 1, ['@'] = 1,
    ['#'] = 1,             ['%'] = 1,  ['^'] = 1, ['&'] = 1, ['*'] = 1, ['-'] = 1, ['='] = 1,
    ['+'] = 1, ['|'] = 1,  ['\''] = 1, ['`'] = 1, ['"'] = 1, ['<'] = 1, ['>'] = 1, ['?'] = 1,
};

/**
 * Copy of toksep.h function to use a different map
 * Function reads string pointed to by `s`, up to `end` or a NUL, and indicates the
 * length of the next token in `tokLen`. `s` is set to NULL if this is the last token.
 */
static inline const char *toksep2(const char **s, const char *end, size_t *tokLen) {
  const uint8_t *pos = (const uint8_t *)*s;
  const char *orig = *s;
  int escaped = 0;
  for (; (const char *)pos < end && *pos; ++pos) {
    if (ToksepParserMap_g[*pos] && !escaped) {
      *s = (const char *)++pos;
      *tokLen = ((const char *)pos - orig) - 1;
      if ((const char *)pos == end || !*pos) {
        *s = NULL;
      }
      return orig;
    }
    escaped = !escaped && *pos == '\\';
  }

  // Didn't find a terminating token. Use a simpler length calculation
  *s = NULL;
  *tokLen = (const char *)pos - orig;
  return orig;
};

} // END %include

%extra_argument { QueryParseCtx *ctx }
%default_type { QueryToken }
%default_destructor { }

// Notice about the %destructor directive:
// If a non-terminal is used by C-code, e.g., expr(A)
// then %destructor code will not be called for it
// (C-code is responsible for destroying it)
// Unless during error handling

%type expr { QueryNode * }
%destructor expr { QueryNode_Free($$); }

%type attribute { QueryAttribute }
%destructor attribute { rm_free((char*)$$.value); }

%type attribute_list {QueryAttribute *}
%destructor attribute_list { array_free_ex($$, rm_free((char*)((QueryAttribute*)ptr )->value)); }

%type affix { QueryNode * }
%destructor affix { QueryNode_Free($$); }

%type suffix { QueryNode * }
%destructor suffix { QueryNode_Free($$); }

%type contains { QueryNode * }
%destructor contains { QueryNode_Free($$); }

%type verbatim { QueryNode * }
%destructor verbatim { QueryNode_Free($$); }

%type tag_termlist { QueryNode * }
%destructor tag_termlist { QueryNode_Free($$); }

%type union { QueryNode *}
%destructor union { QueryNode_Free($$); }

%type text_union { QueryNode *}
%destructor text_union { QueryNode_Free($$); }

%type text_expr { QueryNode * }
%destructor text_expr { QueryNode_Free($$); }

%type fuzzy { QueryNode *}
%destructor fuzzy { QueryNode_Free($$); }

%type tag_list { QueryNode *}
%destructor tag_list { QueryNode_Free($$); }

%type geo_filter { QueryParam *}
%destructor geo_filter { QueryParam_Free($$); }

%type geometry_query { QueryNode *}
%destructor geometry_query { QueryNode_Free($$); }

%type vector_query { QueryNode *}
%destructor vector_query { QueryNode_Free($$); }

%type vector_command { QueryNode *}
%destructor vector_command { QueryNode_Free($$); }

%type vector_range_command { QueryNode *}
%destructor vector_range_command { QueryNode_Free($$); }

%type vector_attribute { SingleVectorQueryParam }
// This destructor is commented out because it's not reachable: every vector_attribute that created
// successfully can successfully be reduced to vector_attribute_list.
// %destructor vector_attribute { rm_free((char*)($$.param.value)); rm_free((char*)($$.param.name)); }

%type vector_attribute_list { VectorQueryParams }
%destructor vector_attribute_list {
  array_free($$.needResolve);
  array_free_ex($$.params, {
    rm_free((char*)((VecSimRawParam*)ptr)->value);
    rm_free((char*)((VecSimRawParam*)ptr)->name);
  });
}

%type modifier { FieldName }

%type nested_open { FieldName }

%type composite_keys { QueryToken * }
%destructor composite_keys { array_free($$); }

%type modifierlist { FieldName* }
%destructor modifierlist {
  array_free($$);
}

%type num { RangeNumber }

%type numeric_range { QueryParam * }
%destructor numeric_range {
  QueryParam_Free($$);
}

query ::= expr(A) . {
  setup_trace(ctx);
  ctx->root = A;
}

query ::= . {
  ctx->root = NULL;
}

query ::= star . {
  setup_trace(ctx);
  ctx->root = NewWildcardNode();
}

star ::= STAR.

star ::= LP star RP.

// This rule switches from text context to regular context.
// In general, we want to stay in text context as long as we can (mostly for use of field modifiers).
expr(A) ::= text_expr(B). [TEXTEXPR] {
  A = B;
}

/////////////////////////////////////////////////////////////////
// AND Clause / Phrase
/////////////////////////////////////////////////////////////////

expr(A) ::= expr(B) expr(C) . [AND] {
  A = intersection_step(B, C);
}

// This rule is needed for queries like "hello (world @loc:[15.65 -15.65 30 ft])", when we discover too late that
// inside the parentheses there is expr and not text_expr. this can lead to right recursion ONLY with parentheses.
expr(A) ::= text_expr(B) expr(C) . [AND] {
  A = intersection_step(B, C);
}

expr(A) ::= expr(B) text_expr(C) . [AND] {
  A = intersection_step(B, C);
}

// This rule is identical to "expr ::= expr expr",  "expr ::= text_expr expr", "expr ::= expr text_expr",
// but keeps the text context
text_expr(A) ::= text_expr(B) text_expr(C) . [AND] {
  A = intersection_step(B, C);
}

/////////////////////////////////////////////////////////////////
// Unions
/////////////////////////////////////////////////////////////////

expr(A) ::= union(B) . [ORX] {
  A = B;
}

union(A) ::= expr(B) OR expr(C) . [OR] {
  A = union_step(B, C);
}

union(A) ::= union(B) OR expr(C). [OR] {
  A = union_step(B, C);
}

// This rule is needed for queries like "hello|(world @loc:[15.65 -15.65 30 ft])", when we discover too late that
// inside the parentheses there is expr and not text_expr. this can lead to right recursion ONLY with parentheses.
union(A) ::= text_expr(B) OR expr(C) . [OR] {
  A = union_step(B, C);
}

union(A) ::= expr(B) OR text_expr(C) . [OR] {
  A = union_step(B, C);
}

text_expr(A) ::= text_union(B) . [ORX] {
  A = B;
}

// This rule is identical to "union ::= expr OR expr", but keeps the text context.
text_union(A) ::= text_expr(B) OR text_expr(C) . [OR] {
  A = union_step(B, C);
}

text_union(A) ::= text_union(B) OR text_expr(C). [OR] {
  A = union_step(B, C);
}

/////////////////////////////////////////////////////////////////
// Text Field Filters
/////////////////////////////////////////////////////////////////

expr(A) ::= modifier(B) COLON text_expr(C) . {
  if (ctx->sctx->spec && !FIELD_IS(B.fs, INDEXFLD_T_FULLTEXT)) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_TEXT_STR);
    QueryNode_Free(C);
    A = NULL;
  } else if (C == NULL) {
    A = NULL;
  } else {
    if (ctx->sctx->spec) {
      QueryNode_SetFieldMask(C, FIELD_BIT(B.fs));
    }
    A = C;
  }
}

expr(A) ::= modifierlist(B) COLON text_expr(C) . {
  if (C == NULL) {
    array_free(B);
    A = NULL;
  } else {
    t_fieldMask mask = 0;
    if (ctx->sctx->spec) {
      for (int i = 0; i < array_len(B); i++) {
        mask |= FIELD_BIT(B[i].fs);
      }
    }
    array_free(B);
    QueryNode_SetFieldMask(C, mask);
    A=C;
  }
}

expr(A) ::= LP expr(B) RP . {
  A = B;
}

text_expr(A) ::= LP text_expr(B) RP . {
  A = B;
}

/////////////////////////////////////////////////////////////////
// Attributes
/////////////////////////////////////////////////////////////////

attribute(A) ::= ATTRIBUTE(B) COLON param_term(C). {
  const char *value = C.s;
  size_t value_len = C.len;
  if (C.type == QT_PARAM_TERM) {
    size_t found_value_len;
    const char *found_value = Param_DictGet(ctx->opts->params, C.s, C.len, &found_value_len, ctx->status);
    if (found_value) {
      value = found_value;
      value_len = found_value_len;
    }
  }
  value = rm_strndup(value, value_len);
  A = (QueryAttribute){ .name = B.s, .namelen = B.len, .value = value, .vallen = value_len };
}

attribute_list(A) ::= attribute(B) . {
  A = array_new(QueryAttribute, 2);
  array_append(A, B);
}

attribute_list(A) ::= attribute_list(B) SEMICOLON attribute(C) . {
  array_append(B, C);
  A = B;
}

attribute_list(A) ::= attribute_list(B) SEMICOLON . {
  A = B;
}

attribute_list(A) ::= . {
  A = NULL;
}

expr(A) ::= expr(B) ARROW LB attribute_list(C) RB . {
  if (B && C) {
    QueryNode_ApplyAttributes(B, C, array_len(C), ctx->status);
  }
  array_free_ex(C, rm_free((char*)((QueryAttribute*)ptr )->value));
  A = B;
}

text_expr(A) ::= text_expr(B) ARROW LB attribute_list(C) RB . {
  if (B && C) {
    QueryNode_ApplyAttributes(B, C, array_len(C), ctx->status);
  }
  array_free_ex(C, rm_free((char*)((QueryAttribute*)ptr )->value));
  A = B;
}

/////////////////////////////////////////////////////////////////
// Term Lists
/////////////////////////////////////////////////////////////////

text_expr(A) ::= EXACT(B) . [TERMLIST] {
  const char *str = B.s;
  const char *end = B.s + B.len;

  A = NewPhraseNode(0);

  while (str != NULL) {
    // get the next token
    size_t tokLen = 0;
    const char *tok = toksep2(&str, end, &tokLen);
    if(tokLen > 0) {
      QueryNode *C = NewTokenNode(ctx, rm_normalize(tok, tokLen), -1);
      QueryNode_AddChild(A, C);
    }
  }

  A->pn.exact = 1;
  A->opts.flags |= QueryNode_Verbatim;
}

text_expr(A) ::= param_term(B) . [LOWEST]  {
  // `sctx` may be NULL for a parse with no index at all.
  if (ctx->inNestedGroup && ctx->sctx && ctx->sctx->spec) {
    // Rejected here rather than at evaluation, where a stopword would already be gone.
    reportSyntaxError(ctx->status, &B, NESTED_UNSUPPORTED_CLAUSE);
    A = NULL;
  } else if (B.type == QT_TERM && StopWordList_Contains(ctx->opts->stopwords, B.s, B.len)) {
    A = NULL;
  } else {
    A = NewTokenNode_WithParams(ctx, &B);
  }
}

text_expr(A) ::= affix(B) . [PREFIX]  {
  A = B;
}

text_expr(A) ::= verbatim(B) . [VERBATIM]  {
  A = B;
}

// Tag evaluation normalizes the words once, per the field's case sensitivity.
tag_termlist(A) ::= param_term_case(B) param_term_case(C). [TERMLIST]  {
  A = NewPhraseNode(0);
  QueryNode_AddChild(A, NewTokenNode_WithParams(ctx, &B));
  QueryNode_AddChild(A, NewTokenNode_WithParams(ctx, &C));
}

tag_termlist(A) ::= tag_termlist(B) param_term_case(C) . [TERMLIST] {
  A = B;
  QueryNode_AddChild(A, NewTokenNode_WithParams(ctx, &C));
}

/////////////////////////////////////////////////////////////////
// Negative Clause
/////////////////////////////////////////////////////////////////

expr(A) ::= MINUS expr(B) . {
  A = not_step(B);
}

text_expr(A) ::= MINUS text_expr(B) . {
  A = not_step(B);
}

/////////////////////////////////////////////////////////////////
// Optional Clause
/////////////////////////////////////////////////////////////////

expr(A) ::= TILDE expr(B) . {
  if (B) {
    A = NewOptionalNode(B);
  } else {
    A = NULL;
  }
}

text_expr(A) ::= TILDE text_expr(B) . {
  if (B) {
    A = NewOptionalNode(B);
  } else {
    A = NULL;
  }
}

/////////////////////////////////////////////////////////////////
// Prefix expressions
/////////////////////////////////////////////////////////////////

affix(A) ::= PREFIX(B) . {
  A = NewPrefixNode_WithParams(ctx, &B, true, false);
}

affix(A) ::= SUFFIX(B) . {
  A = NewPrefixNode_WithParams(ctx, &B, false, true);
}

affix(A) ::= CONTAINS(B) . {
  A = NewPrefixNode_WithParams(ctx, &B, true, true);
}

// verbatim(A) ::= VERBATIM(B) . {
//   A = NewVerbatimNode_WithParams(ctx, &B);
// }

verbatim(A) ::= WILDCARD(B) . {
  A = NewWildcardNode_WithParams(ctx, &B);
}

/////////////////////////////////////////////////////////////////
// Fuzzy terms
/////////////////////////////////////////////////////////////////

text_expr(A) ::=  PERCENT param_term(B) PERCENT. [PREFIX] {
  A = NewFuzzyNode_WithParams(ctx, &B, 1);
}

text_expr(A) ::= PERCENT PERCENT param_term(B) PERCENT PERCENT. [PREFIX] {
  A = NewFuzzyNode_WithParams(ctx, &B, 2);
}

text_expr(A) ::= PERCENT PERCENT PERCENT param_term(B) PERCENT PERCENT PERCENT. [PREFIX] {
  A = NewFuzzyNode_WithParams(ctx, &B, 3);
}

/////////////////////////////////////////////////////////////////
// Field Modifiers
/////////////////////////////////////////////////////////////////

modifier(A) ::= MODIFIER(B) . {
  unescapeFieldName(ctx, &B);
  A.tok = B;
  A.sub = NULL;
  if (ctx->sctx->spec && ctx->nestedField) {
    // Inside a group, a name is one of the group's sub-fields, never a top-level field.
    const NestedDef *def = ctx->nestedField->nestedOpts.def;
    A.fs = ctx->nestedField;
    for (uint8_t i = 0; i < def->numSubFields; i++) {
      if (strlen(def->subFields[i].name) == B.len && !memcmp(def->subFields[i].name, B.s, B.len)) {
        A.sub = &def->subFields[i];
        A.subField = i;
      }
    }
    if (!A.sub) {
      reportSyntaxError(ctx->status, &A.tok, "Unknown sub-field of the COMPOUND group");
    }
  } else if (ctx->sctx->spec) {
    A.fs = IndexSpec_GetFieldWithLength(ctx->sctx->spec, B.s, B.len);
    if (!A.fs) {
      reportSyntaxError(ctx->status, &A.tok, "Unknown field");
    }
  }
}

/////////////////////////////////////////////////////////////////
// NESTED groups: `@items:( @color:{red} @price:[0 10] )`
/////////////////////////////////////////////////////////////////

// The lexer emits NESTED_MODIFIER for a NESTED field followed by `:(` (see
// QueryParseCtx_OpensNestedGroup). Reducing this rule, before the first inner field name is
// reduced, opens the sub-field scope.
nested_open(A) ::= NESTED_MODIFIER(B) COLON LP . {
  unescapeFieldName(ctx, &B);
  A.tok = B;
  A.sub = NULL;
  // Without a spec (a coordinator-side parse) the field stays unresolved, as other clauses' do.
  A.fs = ctx->sctx && ctx->sctx->spec
             ? IndexSpec_GetFieldWithLength(ctx->sctx->spec, B.s, B.len)
             : NULL;
  if (ctx->inNestedGroup) {
    reportSyntaxError(ctx->status, &A.tok, "COMPOUND groups cannot be nested");
  } else {
    ctx->inNestedGroup = true;
    ctx->nestedField = A.fs;
  }
}

expr(A) ::= nested_open(B) expr(C) RP . {
  ctx->inNestedGroup = false;
  ctx->nestedField = NULL;
  if (C && ctx->sctx && ctx->sctx->spec && !nestedGroupIsSupported(C)) {
    // Text terms, prefixes, phrases and other clauses that are not on a sub-field.
    reportSyntaxError(ctx->status, &B.tok, NESTED_UNSUPPORTED_CLAUSE);
    QueryNode_Free(C);
    A = NULL;
  } else {
    A = C ? NewNestedNode(B.fs, C) : NULL;
  }
}

/////////////////////////////////////////////////////////////////
// Bracket shorthand: `@field[tag]…:[min max]`
/////////////////////////////////////////////////////////////////

// The lexer emits `MODIFIER COMPOSITE_KEY…` for `@field[key]…` (see
// RSQuery_ParseCompositeKeys_v2), one COMPOSITE_KEY per bracket.
composite_keys(A) ::= COMPOSITE_KEY(B). {
  A = array_new(QueryToken, NESTED_MAX_SUBFIELDS);
  array_append(A, B);
}

composite_keys(A) ::= composite_keys(B) COMPOSITE_KEY(C). {
  A = B;
  array_append(A, C);
}

// Dispatches on the field's type. On a COMPOSITE field it is one node over the field's tuple tree,
// a bracket per TAG attribute. On a COMPOUND field it is the group with a TAG clause per bracket,
// on the routing levels in order, and the range on the terminal.
expr(A) ::= modifier(B) composite_keys(C) COLON numeric_range(D). {
  A = NULL;
  const size_t numKeys = array_len(C);
  const bool composite =
      ctx->sctx->spec && !B.sub && B.fs && FIELD_IS(B.fs, INDEXFLD_T_COMPOSITE);
  const NestedDef *def = ctx->sctx->spec && !B.sub && B.fs && FIELD_IS(B.fs, INDEXFLD_T_NESTED)
                             ? B.fs->nestedOpts.def
                             : NULL;
  if (ctx->inNestedGroup) {
    reportSyntaxError(ctx->status, &B.tok, NESTED_UNSUPPORTED_CLAUSE);
    QueryParam_Free(D);
  } else if (composite) {
    if (numKeys != compositeNumTags(B.fs)) {
      // Every TAG attribute is given, in order: none can be left out or left open.
      QueryError_SetWithUserDataFmt(ctx->status, QUERY_ERROR_CODE_SYNTAX,
        "Wrong number of COMPOSITE key values", " for `%.*s`: got %zu",
        (int)B.tok.len, B.tok.s, numKeys);
      QueryParam_Free(D);
    } else if (D) {
      A = NewCompositeNode_WithParams(ctx, C, numKeys, D, B.fs);
    }
  } else if (ctx->sctx->spec && !def) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_COMPOSITE_STR " or " SPEC_COMPOUND_STR);
    QueryParam_Free(D);
  } else if (def && def->subFields[def->levels[def->numLevels - 1]].type != INDEXFLD_T_NUMERIC) {
    QueryError_SetWithUserDataFmt(ctx->status, QUERY_ERROR_CODE_SYNTAX,
      "The bracket form needs a NUMERIC last level", " on `%.*s`", (int)B.tok.len, B.tok.s);
    QueryParam_Free(D);
  } else if (numKeys >= NESTED_MAX_SUBFIELDS || (def && numKeys != def->numLevels - 1u)) {
    // Every routing level is given, in order: none can be left out or left open.
    QueryError_SetWithUserDataFmt(ctx->status, QUERY_ERROR_CODE_SYNTAX,
      "Wrong number of COMPOUND key values", " for `%.*s`: got %zu",
      (int)B.tok.len, B.tok.s, numKeys);
    QueryParam_Free(D);
  } else if (D) {
    // `B.fs` is only assigned by the `modifier` rule when `ctx->sctx->spec` is set;
    // otherwise it is uninitialised parser-stack garbage, not NULL.
    const FieldSpec *fs = def ? B.fs : NULL;
    struct RSQueryNode *inner = NewPhraseNode(0);
    for (size_t i = 0; i < numKeys; i++) {
      struct RSQueryNode *tag = NewTagNode(fs);
      if (def) {
        tag->tag.subField = def->levels[i];
      }
      QueryNode_AddChild(tag, NewTokenNode_WithParams(ctx, &C[i]));
      QueryNode_AddChild(inner, tag);
    }
    struct RSQueryNode *range = NewNumericNode(D, fs);
    if (def) {
      range->nn.subField = def->levels[numKeys];
    }
    QueryNode_AddChild(inner, range);
    A = NewNestedNode(fs, inner);
  }
  array_free(C);
}

modifierlist(A) ::= modifier(B) OR term(C). {
  unescapeFieldName(ctx, &C);
  if (ctx->sctx->spec) {
    if (!FIELD_IS(B.fs, INDEXFLD_T_FULLTEXT)) {
      REPORT_WRONG_FIELD_TYPE(B, SPEC_TEXT_STR);
      A = NULL;
    } else {
      FieldName second = { .tok = C, .fs = IndexSpec_GetFieldWithLength(ctx->sctx->spec, C.s, C.len) };
      if (!second.fs) {
        reportSyntaxError(ctx->status, &second.tok, "Unknown field");
        A = NULL;
      } else if (!FIELD_IS(second.fs, INDEXFLD_T_FULLTEXT)) {
        REPORT_WRONG_FIELD_TYPE(second, SPEC_TEXT_STR);
        A = NULL;
      } else {
        A = array_new(FieldName, 2);
        array_append(A, B);
        array_append(A, second);
      }
    }
  } else {
    A = array_new(FieldName, 2);
    array_append(A, B);
    FieldName second = { .tok = C };
    array_append(A, second);
  }
}


modifierlist(A) ::= modifierlist(B) OR term(C). {
  unescapeFieldName(ctx, &C);
  if (ctx->sctx->spec) {
    FieldName second = { .tok = C, .fs = IndexSpec_GetFieldWithLength(ctx->sctx->spec, C.s, C.len) };
    if (!second.fs) {
      reportSyntaxError(ctx->status, &second.tok, "Unknown field");
      array_free(B);
      A = NULL;
    } else if (!FIELD_IS(second.fs, INDEXFLD_T_FULLTEXT)) {
      REPORT_WRONG_FIELD_TYPE(second, SPEC_TEXT_STR);
      array_free(B);
      A = NULL;
    } else {
      A = B;
      array_append(A, second);
    }
  } else {
    A = B;
    FieldName second = { .tok = C };
    array_append(A, second);
  }
}

expr(A) ::= ISMISSING LP modifier(B) RP . {
  if (ctx->sctx->spec && B.sub) {
    reportSyntaxError(ctx->status, &B.tok, NESTED_UNSUPPORTED_CLAUSE);
    A = NULL;
  } else if (ctx->sctx->spec && !FieldSpec_IndexesMissing(B.fs)) {
    reportSyntaxError(ctx->status, &B.tok, "'ismissing' requires defining the field with '" SPEC_INDEXMISSING_STR "'");
    A = NULL;
  } else {
    // `B.fs` is only assigned by the `modifier` rule when `ctx->sctx->spec` is set;
    // otherwise it is uninitialised parser-stack garbage, not NULL.
    A = NewMissingNode(ctx->sctx->spec ? B.fs : NULL);
  }
}

/////////////////////////////////////////////////////////////////
// Tag Lists - curly braces separated lists of words
/////////////////////////////////////////////////////////////////

expr(A) ::= modifier(B) COLON LB tag_list(C) RB . {
  A = NULL;
  if (ctx->sctx->spec && !FIELD_NAME_IS(B, INDEXFLD_T_TAG)) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_TAG_STR);
    QueryNode_Free(C);
  } else if (C) {
    // `B.fs` is only assigned by the `modifier` rule when `ctx->sctx->spec` is set;
    // otherwise it is uninitialised parser-stack garbage, not NULL.
    A = NewTagNode(ctx->sctx->spec ? B.fs : NULL);
    if (ctx->sctx->spec && B.sub) {
      A->tag.subField = B.subField;
    }
    QueryNode_AddChildren(A, C->children, QueryNode_NumChildren(C));

    // Set the children count on C to 0 so they won't get recursively free'd
    QueryNode_ClearChildren(C, 0);
    QueryNode_Free(C);
  }
}

tag_list(A) ::= param_term_case(B) . [TAGLIST] {
  A = NewPhraseNode(0);
  QueryNode_AddChild(A, NewTokenNode_WithParams(ctx, &B));
}

tag_list(A) ::= affix(B) . [TAGLIST] {
  A = NewPhraseNode(0);
  QueryNode_AddChild(A, B);
}

tag_list(A) ::= verbatim(B) . [TAGLIST] {
  A = NewPhraseNode(0);
  QueryNode_AddChild(A, B);
}

tag_list(A) ::= tag_termlist(B) . [TAGLIST] {
  A = NewPhraseNode(0);
  QueryNode_AddChild(A, B);
}

tag_list(A) ::= tag_list(B) OR param_term_case(C) . [TAGLIST] {
  QueryNode_AddChild(B, NewTokenNode_WithParams(ctx, &C));
  A = B;
}

tag_list(A) ::= tag_list(B) OR affix(C) . [TAGLIST] {
  QueryNode_AddChild(B, C);
  A = B;
}

tag_list(A) ::= tag_list(B) OR verbatim(C) . [TAGLIST] {
  QueryNode_AddChild(B, C);
  A = B;
}

tag_list(A) ::= tag_list(B) OR tag_termlist(C) . [TAGLIST] {
  QueryNode_AddChild(B, C);
  A = B;
}

/////////////////////////////////////////////////////////////////
// Numeric Ranges
/////////////////////////////////////////////////////////////////

expr(A) ::= modifier(B) COLON numeric_range(C). {
  A = NULL;
  if (ctx->sctx->spec && !FIELD_NAME_IS(B, INDEXFLD_T_NUMERIC)) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_NUMERIC_STR);
    QueryParam_Free(C);
  } else if (C) {
    // we keep the capitalization as is
    A = fieldNumericNode(ctx, C, &B);
  }
}

numeric_range(A) ::= LSQB param_num(B) param_num(C) RSQB. [NUMBER]{
  if (B.type == QT_PARAM_NUMERIC) {
    B.type = QT_PARAM_NUMERIC_MIN_RANGE;
  }
  if (C.type == QT_PARAM_NUMERIC) {
    C.type = QT_PARAM_NUMERIC_MAX_RANGE;
  }
  A = NewNumericFilterQueryParam_WithParams(ctx, &B, &C, 1, 1);
}

numeric_range(A) ::= LSQB exclusive_param_num(B) param_num(C) RSQB. [NUMBER]{
  if (B.type == QT_PARAM_NUMERIC) {
    B.type = QT_PARAM_NUMERIC_MIN_RANGE;
  }
  if (C.type == QT_PARAM_NUMERIC) {
    C.type = QT_PARAM_NUMERIC_MAX_RANGE;
  }
  A = NewNumericFilterQueryParam_WithParams(ctx, &B, &C, 0, 1);
}

numeric_range(A) ::= LSQB param_num(B) exclusive_param_num(C) RSQB. [NUMBER]{
  if (B.type == QT_PARAM_NUMERIC) {
    B.type = QT_PARAM_NUMERIC_MIN_RANGE;
  }
  if (C.type == QT_PARAM_NUMERIC) {
    C.type = QT_PARAM_NUMERIC_MAX_RANGE;
  }
  A = NewNumericFilterQueryParam_WithParams(ctx, &B, &C, 1, 0);
}

numeric_range(A) ::= LSQB exclusive_param_num(B) exclusive_param_num(C) RSQB. [NUMBER]{
  if (B.type == QT_PARAM_NUMERIC) {
    B.type = QT_PARAM_NUMERIC_MIN_RANGE;
  }
  if (C.type == QT_PARAM_NUMERIC) {
    C.type = QT_PARAM_NUMERIC_MAX_RANGE;
  }
  A = NewNumericFilterQueryParam_WithParams(ctx, &B, &C, 0, 0);
}

numeric_range(A) ::= LSQB param_num(B) RSQB. [NUMBER]{
  A = NewNumericFilterQueryParam_WithParams(ctx, &B, &B, 1, 1);
}

expr(A) ::= modifier(B) NOT_EQUAL param_num(C) . {
  if (ctx->sctx->spec && !FIELD_NAME_IS(B, INDEXFLD_T_NUMERIC)) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_NUMERIC_STR);
    A = NULL;
  } else {
    QueryParam *qp = NewNumericFilterQueryParam_WithParams(ctx, &C, &C, 1, 1);
    QueryNode* E = fieldNumericNode(ctx, qp, &B);
    A = not_step(E);
  }
}

expr(A) ::= modifier(B) EQUALS param_num(C) . {
  if (ctx->sctx->spec && !FIELD_NAME_IS(B, INDEXFLD_T_NUMERIC)) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_NUMERIC_STR);
    A = NULL;
  } else {
    QueryParam *qp = NewNumericFilterQueryParam_WithParams(ctx, &C, &C, 1, 1);
    A = fieldNumericNode(ctx, qp, &B);
  }
}

expr(A) ::= modifier(B) GT param_num(C) . {
  if (ctx->sctx->spec && !FIELD_NAME_IS(B, INDEXFLD_T_NUMERIC)) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_NUMERIC_STR);
    A = NULL;
  } else {
    QueryParam *qp = NewNumericFilterQueryParam_WithParams(ctx, &C, NULL, 0, 1);
    A = fieldNumericNode(ctx, qp, &B);
  }
}

expr(A) ::= modifier(B) GE param_num(C) . {
  if (ctx->sctx->spec && !FIELD_NAME_IS(B, INDEXFLD_T_NUMERIC)) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_NUMERIC_STR);
    A = NULL;
  } else {
    QueryParam *qp = NewNumericFilterQueryParam_WithParams(ctx, &C, NULL, 1, 1);
    A = fieldNumericNode(ctx, qp, &B);
  }
}

expr(A) ::= modifier(B) LT param_num(C) . {
  if (ctx->sctx->spec && !FIELD_NAME_IS(B, INDEXFLD_T_NUMERIC)) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_NUMERIC_STR);
    A = NULL;
  } else {
    QueryParam *qp = NewNumericFilterQueryParam_WithParams(ctx, NULL, &C, 1, 0);
    A = fieldNumericNode(ctx, qp, &B);
  }
}

expr(A) ::= modifier(B) LE param_num(C) . {
  if (ctx->sctx->spec && !FIELD_NAME_IS(B, INDEXFLD_T_NUMERIC)) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_NUMERIC_STR);
    A = NULL;
  } else {
    QueryParam *qp = NewNumericFilterQueryParam_WithParams(ctx, NULL, &C, 1, 1);
    A = fieldNumericNode(ctx, qp, &B);
  }
}

/////////////////////////////////////////////////////////////////
// Lexicographic Ranges (TAG fields)
/////////////////////////////////////////////////////////////////

// Gated: `RSQuery_ParseFieldColonOp_v2` only emits the operator token when
// ENABLE_UNSTABLE_FEATURES is on.

expr(A) ::= modifier(B) COLON GT tag_bound(C) . {
  A = lex_range_step(ctx, &B, &C, true, false);
}

expr(A) ::= modifier(B) COLON GE tag_bound(C) . {
  A = lex_range_step(ctx, &B, &C, true, true);
}

expr(A) ::= modifier(B) COLON LT tag_bound(C) . {
  A = lex_range_step(ctx, &B, &C, false, false);
}

expr(A) ::= modifier(B) COLON LE tag_bound(C) . {
  A = lex_range_step(ctx, &B, &C, false, true);
}

// Braces delimit the bound, as they do for an ordinary tag clause.
//
// The bound is exactly one token, so `@city:>{New York}` is a syntax error. A
// quoted bound is how you write one holding a space, and is accepted: it arrives
// as EXACT, which the `%fallback` directive re-reads as TERM in this state, so
// `@city:>{"New York"}` is a single bound of `New York`.
//
// `param_term_case` keeps the bound's case; the tag evaluator normalizes it at
// evaluation, per the field's CASESENSITIVE.
tag_bound(A) ::= LB param_term_case(B) RB . {
  A = B;
}

/////////////////////////////////////////////////////////////////
// Geo Filters
/////////////////////////////////////////////////////////////////

expr(A) ::= modifier(B) COLON geo_filter(C). {
  A = NULL;
  if (ctx->sctx->spec && !FIELD_IS(B.fs, INDEXFLD_T_GEO)) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_GEO_STR);
    QueryParam_Free(C);
  } else if (C) {
    // we keep the capitalization as is
    // `B.fs` is only assigned by the `modifier` rule when `ctx->sctx->spec` is set;
    // otherwise it is uninitialised parser-stack garbage, not NULL.
    GeoFilter_SetField(C->gf, ctx->sctx->spec ? B.fs : NULL);
    A = NewGeofilterNode(C);
  }
}

geo_filter(A) ::= LSQB param_num(B) param_num(C) param_num(D) param_term(E) RSQB. [NUMBER] {
  if (B.type == QT_PARAM_NUMERIC)
    B.type = QT_PARAM_GEO_COORD;
  if (C.type == QT_PARAM_NUMERIC)
    C.type = QT_PARAM_GEO_COORD;

  if (E.type == QT_PARAM_TERM)
    E.type = QT_PARAM_GEO_UNIT;

  A = NewGeoFilterQueryParam_WithParams(ctx, &B, &C, &D, &E);
}

/////////////////////////////////////////////////////////////////
// Geometry Queries
/////////////////////////////////////////////////////////////////
expr(A) ::= modifier(B) COLON geometry_query(C). {
  A = NULL;
  if (C && C->type == QN_SPARSE_VECTOR) {
    // `@field:[SPARSE $q]` shares the `[TERM ATTRIBUTE]` shape of a geoshape query.
    if (ctx->sctx->spec && !FIELD_IS(B.fs, INDEXFLD_T_SPARSE_VECTOR)) {
      REPORT_WRONG_FIELD_TYPE(B, SPEC_SPARSE_VECTOR_STR);
      QueryNode_Free(C);
    } else {
      // `B.fs` is only assigned by the `modifier` rule when `ctx->sctx->spec` is set.
      C->svn.fieldIndex = ctx->sctx->spec ? B.fs->index : RS_INVALID_FIELD_INDEX;
      A = C;
    }
  } else if (ctx->sctx->spec && !FIELD_IS(B.fs, INDEXFLD_T_GEOMETRY)) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_GEOMETRY_STR);
    QueryNode_Free(C);
  } else if (C) {
    // we keep the capitalization as is
    // `B.fs` is only assigned by the `modifier` rule when `ctx->sctx->spec` is set;
    // otherwise it is uninitialised parser-stack garbage, not NULL.
    GeometryQuery_SetField(C->gmn.geomq, ctx->sctx->spec ? B.fs : NULL);
    A = C;
  }
}


geometry_query(A) ::= LSQB TERM(B) ATTRIBUTE(C) RSQB . {
  if (B.len == strlen("SPARSE") && !strncasecmp("SPARSE", B.s, B.len)) {
    if (!RSGlobalConfig.enableUnstableFeatures) {
      // `SPARSE` was never a geoshape predicate, so this query was an error before the feature
      // existed too; only the message changes, to say how to enable it.
      QueryError_SetError(ctx->status, QUERY_ERROR_CODE_SYNTAX, SPARSE_VECTOR_UNSTABLE_ERR);
      A = NULL;
    } else {
      // The query vector is binary, so it is always a parameter.
      A = NewSparseVectorNode_WithParams(ctx, NULL, &C);
    }
  } else {
    // Geometry param is actually a case sensitive term
    C.type = QT_PARAM_TERM_CASE;
    A = NewGeometryNode_FromWkt_WithParams(ctx, B.s, B.len, &C);
    if (!A) {
      reportSyntaxError(ctx->status, &C, "Syntax error: Expecting a geoshape predicate");
    }
  }
}

/////////////////////////////////////////////////////////////////
// Vector Queries
/////////////////////////////////////////////////////////////////

// expr(A) ::= expr(B) ARROW LSQB vector_query(C) RSQB. {} // main parse, hybrid case.

// expr(A) ::= STAR ARROW LSQB vector_query(B) RSQB . { // main parse, simple vecsim search as subquery case.
//   switch (B->vn.vq->type) {
//     case VECSIM_QT_KNN:
//       B->vn.vq->knn.order = BY_ID;
//       break;
//   }
//   A = B;
// }

query ::= expr(A) ARROW LSQB vector_query(B) RSQB . { // main parse, hybrid query as entire query case.
  setup_trace(ctx);
  RS_LOG_ASSERT(B->vn.vq->type == VECSIM_QT_KNN, "vector_query must be KNN");
  ctx->root = B;
  if (A) {
    QueryNode_AddChild(B, A);
  }
}

query ::= text_expr(A) ARROW LSQB vector_query(B) RSQB . { // main parse, hybrid query as entire query case.
  setup_trace(ctx);
  RS_LOG_ASSERT(B->vn.vq->type == VECSIM_QT_KNN, "vector_query must be KNN");
  ctx->root = B;
  if (A) {
    QueryNode_AddChild(B, A);
  }
}

query ::= star ARROW LSQB vector_query(B) RSQB . { // main parse, simple vecsim search as entire query case.
  setup_trace(ctx);
  RS_LOG_ASSERT(B->vn.vq->type == VECSIM_QT_KNN, "vector_query must be KNN");
  B->vn.vq->knn.order = BY_SCORE;

  ctx->root = B;
}

// Vector query opt. 1 - full query.
vector_query(A) ::= vector_command(B) vector_attribute_list(C) vector_score_field(D). {
  if (B->vn.vq->scoreField) {
    rm_free(B->vn.vq->scoreField);
    B->vn.vq->scoreField = NULL;
  }
  B->params = array_grow(B->params, 1);
  memset(&array_tail(B->params), 0, sizeof(*B->params));
  QueryNode_SetParam(ctx, &(array_tail(B->params)), &(B->vn.vq->scoreField), NULL, &D);
  B->vn.vq->params = C;
  A = B;
}

// Vector query opt. 2 - score field only, no params.
vector_query(A) ::= vector_command(B) vector_score_field(D). {
  if (B->vn.vq->scoreField) {
    rm_free(B->vn.vq->scoreField);
    B->vn.vq->scoreField = NULL;
  }
  B->params = array_grow(B->params, 1);
  memset(&array_tail(B->params), 0, sizeof(*B->params));
  QueryNode_SetParam(ctx, &(array_tail(B->params)), &(B->vn.vq->scoreField), NULL, &D);
  A = B;
}

// Vector query opt. 3 - no score field, params only.
vector_query(A) ::= vector_command(B) vector_attribute_list(C). {
  B->vn.vq->params = C;
  A = B;
}

// Vector query opt. 4 - no score field and no params.
vector_query(A) ::= vector_command(B). {
  A = B;
}

as ::= AS_T.

vector_score_field(A) ::= as param_term_case(B). {
  A = B;
}

// Use query attributes syntax
query ::= expr(A) ARROW LSQB vector_query(B) RSQB ARROW LB attribute_list(C) RB. {
  setup_trace(ctx);
  RS_LOG_ASSERT(B->vn.vq->type == VECSIM_QT_KNN, "vector_query must be KNN");
  ctx->root = B;
  if (B && C) {
    QueryNode_ApplyAttributes(B, C, array_len(C), ctx->status);
  }
  array_free_ex(C, rm_free((char*)((QueryAttribute*)ptr)->value));

  if (A) {
    QueryNode_AddChild(B, A);
  }
}

query ::= text_expr(A) ARROW LSQB vector_query(B) RSQB ARROW LB attribute_list(C) RB. {
  setup_trace(ctx);
  RS_LOG_ASSERT(B->vn.vq->type == VECSIM_QT_KNN, "vector_query must be KNN");
  ctx->root = B;
  if (B && C) {
     QueryNode_ApplyAttributes(B, C, array_len(C), ctx->status);
  }
  array_free_ex(C, rm_free((char*)((QueryAttribute*)ptr )->value));

  if (A) {
    QueryNode_AddChild(B, A);
  }
}

query ::= star ARROW LSQB vector_query(B) RSQB ARROW LB attribute_list(C) RB. {
  setup_trace(ctx);
  RS_LOG_ASSERT(B->vn.vq->type == VECSIM_QT_KNN, "vector_query must be KNN");
  B->vn.vq->knn.order = BY_SCORE;

  ctx->root = B;
  if (B && C) {
     QueryNode_ApplyAttributes(B, C, array_len(C), ctx->status);
  }
  array_free_ex(C, rm_free((char*)((QueryAttribute*)ptr )->value));

}

// Every vector query will have basic command part.
// It is this rule's job to create the new vector node for the query.
vector_command(A) ::= TERM(T) param_size(B) modifier(C) ATTRIBUTE(D). {
  if (ctx->sctx->spec && !FIELD_IS(C.fs, INDEXFLD_T_VECTOR)) {
    REPORT_WRONG_FIELD_TYPE(C, SPEC_VECTOR_STR);
    A = NULL;
  } else if (T.len == strlen("KNN") && !strncasecmp("KNN", T.s, T.len)) {
    D.type = QT_PARAM_VEC;
    A = NewVectorNode_WithParams(ctx, VECSIM_QT_KNN, &B, &D);
    // `C.fs` is only assigned by the `modifier` rule when `ctx->sctx->spec` is set — unset
    // when the coordinator parses a KNN clause with no local spec, purely to read
    // `k`/`shardWindowRatio` for shard-fanout planning (prepareOptionalTopKCase); the node
    // itself is never evaluated. Otherwise `C.fs` is uninitialised parser-stack garbage, not
    // NULL - only pass it through under the same condition already guarding `FIELD_IS` above.
    VectorQuery_SetField(A->vn.vq, ctx->sctx->spec ? C.fs : NULL);
    VectorQuery_SetDefaultScoreField(A->vn.vq, C.tok.s, C.tok.len);
  } else {
    reportSyntaxError(ctx->status, &T, "Syntax error: Expecting Vector Similarity command");
    A = NULL;
  }
}

vector_attribute(A) ::= TERM(B) param_term(C). {
  const char *value = rm_strndup(C.s, C.len);
  const char *name = rm_strndup(B.s, B.len);
  A.param = (VecSimRawParam){ .name = name, .nameLen = B.len, .value = value, .valLen = C.len };
  if (C.type == QT_PARAM_TERM) {
    A.needResolve = true;
  }
  else { // if C.type == QT_TERM
    A.needResolve = false;
  }
}

vector_attribute_list(A) ::= vector_attribute_list(B) vector_attribute(C). {
  array_append(B.params, C.param);
  array_append(B.needResolve, C.needResolve);
  A.params = B.params;
  A.needResolve = B.needResolve;
}

vector_attribute_list(A) ::= vector_attribute(B). {
  A.params = array_new(VecSimRawParam, 1);
  A.needResolve = array_new(bool, 1);
  array_append(A.params, B.param);
  array_append(A.needResolve, B.needResolve);
}

/*** Vector range queries ***/
expr(A) ::= modifier(B) COLON LSQB vector_range_command(C) RSQB. {
  A = NULL;
  if (ctx->sctx->spec && !FIELD_IS(B.fs, INDEXFLD_T_VECTOR)) {
    REPORT_WRONG_FIELD_TYPE(B, SPEC_VECTOR_STR);
    QueryNode_Free(C);
  } else if (C) {
    // `B.fs` is only assigned by the `modifier` rule when `ctx->sctx->spec` is set — see the
    // `vector_command` rule above for when it is not.
    VectorQuery_SetField(C->vn.vq, ctx->sctx->spec ? B.fs : NULL);
    A = C;
  }
}

vector_range_command(A) ::= TERM(T) param_num(B) ATTRIBUTE(C). {
  if (T.len == strlen("VECTOR_RANGE") && !strncasecmp("VECTOR_RANGE", T.s, T.len)) {
    C.type = QT_PARAM_VEC;
    A = NewVectorNode_WithParams(ctx, VECSIM_QT_RANGE, &B, &C);
  } else {
    reportSyntaxError(ctx->status, &T, "Syntax error: expecting vector similarity range command");
    A = NULL;
  }
}

/////////////////////////////////////////////////////////////////
// Primitives - numbers and strings
/////////////////////////////////////////////////////////////////

num(A) ::= SIZE(B). {
  A.num = B.numval;
}

num(A) ::= NUMBER(B). {
  A.num = B.numval;
}

num(A) ::= MINUS num(B). {
  B.num = -B.num;
  A = B;
}

term(A) ::= TERM(B) . {
  A = B;
  A.type = QT_TERM;
}

term(A) ::= NUMBER(B) . {
  A = B;
  A.type = QT_NUMERIC;
}

term(A) ::= SIZE(B). {
  A = B;
  A.type = QT_SIZE;
}

///////////////////////////////////////////////////////////////////////////////////
// Parameterized Primitives (actual numeric or string, or a parameter/placeholder)
///////////////////////////////////////////////////////////////////////////////////

param_term(A) ::= term(B). {
  A = B;
}

param_term(A) ::= ATTRIBUTE(B). {
  A = B;
  A.type = QT_PARAM_TERM;
}

param_term_case(A) ::= term(B). {
  A = B;
  A.type = QT_TERM_CASE;
}

param_term_case(A) ::= ATTRIBUTE(B). {
  A = B;
  A.type = QT_PARAM_TERM_CASE;
}

param_size(A) ::= SIZE(B). {
  A = B;
  A.type = QT_SIZE;
}

param_size(A) ::= ATTRIBUTE(B). {
  A = B;
  A.type = QT_PARAM_SIZE;
}

param_num(A) ::= ATTRIBUTE(B). {
  A = B;
  A.type = QT_PARAM_NUMERIC;
}

param_num(A) ::= MINUS ATTRIBUTE(B). {
  A = B;
  A.sign = -1;
  A.type = QT_PARAM_NUMERIC;
}

param_num(A) ::= num(B). {
  A.numval = B.num;
  A.type = QT_NUMERIC;
}

exclusive_param_num(A) ::= LP num(B). {
  A.numval = B.num;
  A.type = QT_NUMERIC;
}

exclusive_param_num(A) ::= LP ATTRIBUTE(B). {
  A = B;
  A.type = QT_PARAM_NUMERIC;
}

exclusive_param_num(A) ::= LP MINUS ATTRIBUTE(B). {
  A = B;
  A.type = QT_PARAM_NUMERIC;
  A.sign = -1;
}

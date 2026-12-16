/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#ifndef TOKENIZE_CN_H__
#define TOKENIZE_CN_H__

#include <stdint.h>

#include "tokenize.h"

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Allocate a Chinese (friso) tokenizer; release it through its `Free` callback.
 *
 * The tokenizer borrows `stemmer` and `stopwords` until it is destroyed. Documents passed to
 * its `Start` callback must be NUL-terminated at their length.
 */
RSTokenizer *NewChineseTokenizer(Stemmer *stemmer, StopWordList *stopwords, uint16_t opts);

#ifdef __cplusplus
}
#endif

#endif  // TOKENIZE_CN_H__

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#ifndef CNDICT_DATA_H
#define CNDICT_DATA_H

#include <stddef.h>
#include "friso/friso.h"

extern const char ChineseDict[];
extern const size_t ChineseDictCompressedLength;
extern const size_t ChineseDictFullLength;

/* Apply the built-in settings generated alongside the dictionary data. */
void ChineseDictConfigure(friso_t, friso_config_t);

#endif

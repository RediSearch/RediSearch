/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#ifndef NESTED_FIELD_H__
#define NESTED_FIELD_H__

// Kept out of field_spec.h, which bindgen reads: these return a type from a generated header.

#include "field_spec.h"
#include "compound_field_index_ffi.h"

#ifdef __cplusplus
extern "C" {
#endif

/* The number of routing levels of a NESTED field: every sub-field but the last. */
size_t FieldSpec_NestedNumLevels(const FieldSpec *fs);

/* The terminal kind of a NESTED field, set by its last sub-field. */
NestedTerminalKind FieldSpec_NestedTerminalKind(const FieldSpec *fs);

#ifdef __cplusplus
}
#endif

#endif  // NESTED_FIELD_H__

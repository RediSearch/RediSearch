/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef SRC_FIELD_SPEC_H_
#define SRC_FIELD_SPEC_H_

#include "redisearch.h"
#include "query_error_ffi.h"
#include "vecsim/vec_sim.h"
#include "geometry/geometry_types.h"
#include "info/index_error.h"
#include "obfuscation/hidden.h"
#include "rejson_api.h"
#include "sparse_vector_index.h"

struct TagIndex;
struct NumericRangeTree;
struct SparseVectorIndex;
struct CompositeIndex;
struct NestedIndex;

#ifdef __cplusplus
#define RS_ENUM_BITWISE_HELPER(T)   \
  inline T operator|=(T a, int b) { \
    return (T)((int)a | b);         \
  }
#else
#define RS_ENUM_BITWISE_HELPER(T)
#endif

typedef enum {
  // Newline
  INDEXFLD_T_FULLTEXT = 0x01,
  INDEXFLD_T_NUMERIC = 0x02,
  INDEXFLD_T_GEO = 0x04,
  INDEXFLD_T_TAG = 0x08,
  INDEXFLD_T_VECTOR = 0x10,
  INDEXFLD_T_GEOMETRY = 0x20,
  INDEXFLD_T_SPARSE_VECTOR = 0x40,
  INDEXFLD_T_COMPOSITE = 0x80,
  // Past 8 bits: `FieldSpec.types` is a 16-bit bitfield.
  INDEXFLD_T_NESTED = 0x100,
} FieldType;

#define INDEXFLD_NUM_TYPES 9

// clang-format off
// otherwise, it looks h o r r i b l e
#define INDEXTYPE_TO_POS(T)              \
  (T == INDEXFLD_T_FULLTEXT       ? 0 :  \
  (T == INDEXFLD_T_NUMERIC        ? 1 :  \
  (T == INDEXFLD_T_GEO            ? 2 :  \
  (T == INDEXFLD_T_TAG            ? 3 :  \
  (T == INDEXFLD_T_VECTOR         ? 4 :  \
  (T == INDEXFLD_T_GEOMETRY       ? 5 :  \
  (T == INDEXFLD_T_SPARSE_VECTOR  ? 6 :  \
  (T == INDEXFLD_T_COMPOSITE      ? 7 :  \
  (T == INDEXFLD_T_NESTED         ? 8 : -1)))))))))

#define INDEXTYPE_FROM_POS(P) (1<<(P))
// clang-format on

#define IXFLDPOS_FULLTEXT INDEXTYPE_TO_POS(INDEXFLD_T_FULLTEXT)
#define IXFLDPOS_NUMERIC INDEXTYPE_TO_POS(INDEXFLD_T_NUMERIC)
#define IXFLDPOS_GEO INDEXTYPE_TO_POS(INDEXFLD_T_GEO)
#define IXFLDPOS_TAG INDEXTYPE_TO_POS(INDEXFLD_T_TAG)
#define IXFLDPOS_VECTOR INDEXTYPE_TO_POS(INDEXFLD_T_VECTOR)
#define IXFLDPOS_GEOMETRY INDEXTYPE_TO_POS(INDEXFLD_T_GEOMETRY)
#define IXFLDPOS_SPARSE_VECTOR INDEXTYPE_TO_POS(INDEXFLD_T_SPARSE_VECTOR)
#define IXFLDPOS_COMPOSITE INDEXTYPE_TO_POS(INDEXFLD_T_COMPOSITE)

// A COMPOSITE field is one to three TAG attributes, then one NUMERIC one.
#define COMPOSITE_MAX_TAGS 3
#define COMPOSITE_MAX_ATTRIBUTES (COMPOSITE_MAX_TAGS + 1)

/* One attribute of a COMPOSITE field's records, such as `$.metric AS metric TAG`. */
typedef struct CompositeAttribute {
  char *name;
  // Evaluated on the record, e.g. `$.metric`, where `$` is the record itself. NULL for the KEY
  // attribute, which is the member name of the record instead of anything inside it.
  char *path;
  // Compiled `path`; NULL until compiled, which needs RedisJSON.
  JSONPath compiledPath;
  // INDEXFLD_T_TAG or INDEXFLD_T_NUMERIC.
  FieldType type;
  // TAG: CASESENSITIVE.
  bool caseSensitive;
  // Declared as `KEY`: the record is a member of an object, and this attribute is its name.
  bool isKey;
} CompositeAttribute;

/* A COMPOSITE field's definition. The attributes are in declaration order, which is the order of
 * the key. */
typedef struct CompositeDef {
  CompositeAttribute attributes[COMPOSITE_MAX_ATTRIBUTES];
  uint8_t numAttributes;
  // Whether one of the attributes is the KEY: the records are the members of an object.
  bool keyed;
} CompositeDef;

#define IXFLDPOS_NESTED INDEXTYPE_TO_POS(INDEXFLD_T_NESTED)

// The most sub-fields a NESTED field declares: the routing levels (`MAX_LEVELS` of the
// `compound_index` crate) plus the terminal.
#define NESTED_MAX_SUBFIELDS 4

/* One attribute of a NESTED field's elements, such as `$.color AS color TAG`. */
typedef struct NestedSubField {
  char *name;
  // Relative to the element, e.g. `$.color`, or `SPEC_NESTED_KEY_STR` for the KEY sub-field.
  char *path;
  // Compiled `path`; NULL until compiled, which needs RedisJSON.
  JSONPath compiledPath;
  // INDEXFLD_T_TAG or INDEXFLD_T_NUMERIC.
  FieldType type;
  // TAG: CASESENSITIVE.
  bool caseSensitive;
  // TAG: MAXCARD, 0 when unset.
  size_t maxCardinality;
  // NUMERIC: RANGE, when `hasRange`.
  bool hasRange;
  double rangeMin;
  double rangeMax;
  // `path` is `SPEC_NESTED_KEY_STR`: each element is a member of an object, and this sub-field is
  // its name. Derived from `path`, which is what is persisted.
  bool isKey;
} NestedSubField;

/* A NESTED field's definition: its sub-fields and their `INDEX` order. */
typedef struct NestedDef {
  // The sub-fields, in declaration order.
  NestedSubField subFields[NESTED_MAX_SUBFIELDS];
  uint8_t numSubFields;
  // `INDEX` order: an index into `subFields` per level, the terminal last.
  uint8_t levels[NESTED_MAX_SUBFIELDS];
  uint8_t numLevels;
  // One sub-field is the KEY: the elements are the members of the objects the path selects.
  bool keyed;
} NestedDef;

RS_ENUM_BITWISE_HELPER(FieldType)


typedef enum {
  FieldSpec_Sortable = 0x01,
  FieldSpec_NoStemming = 0x02,
  FieldSpec_NotIndexable = 0x04,
  FieldSpec_Phonetics = 0x08,
  FieldSpec_Dynamic = 0x10,
  FieldSpec_UNF = 0x20,
  FieldSpec_WithSuffixTrie = 0x40,
  FieldSpec_UndefinedOrder = 0x80,
  FieldSpec_IndexEmpty = 0x100,       // Index empty values (i.e., empty strings)
  FieldSpec_IndexMissing = 0x200,     // Index missing values (non-existing field)
} FieldSpecOptions;

RS_ENUM_BITWISE_HELPER(FieldSpecOptions)

// Flags for tag fields
typedef enum {
  TagField_CaseSensitive = 0x01,
  TagField_TrimSpace = 0x02,
  TagField_RemoveAccents = 0x04,
} TagFieldFlags;

#define TAG_FIELD_IS(f, t) (FIELD_IS((f), INDEXFLD_T_TAG) && (((f)->tagOpts.tagFlags) & (t)))

RS_ENUM_BITWISE_HELPER(TagFieldFlags)

/*
The fieldSpec represents a single field in the document's field spec.
Each field has a unique id that's a power of two, so we can filter fields
by a bit mask.
*/
typedef struct FieldSpec {
  HiddenString *fieldName;
  HiddenString *fieldPath;
  FieldType types : 16;
  FieldSpecOptions options : 16;

  /** If this field is sortable, the sortable index. Otherwise -1 */
  int16_t sortIdx;

  /** Unique field index. Each field has a unique index regardless of its type */
  // We rely on the index starting from 0 and being sequential
  t_fieldIndex index;

  union {
    struct {
      // Flags for tag options
      TagFieldFlags tagFlags : 16;
      char tagSep;
      struct TagIndex *tagIndex;
    } tagOpts;
    struct {
      // Vector similarity index parameters.
      VecSimParams vecSimParams;
      // expected size of vector blob.
      size_t expBlobSize;
      VecSimIndex *vecSimIndex;
      // Disk index params. A non-NULL diskCtx.indexName means the field is
      // disk-backed; it is set once the field's storage is opened, or
      // earlier by FieldSpec_RdbLoad so that the disk teardown path is
      // selected even if the load aborts before storage is bound. While a
      // new field is still being parsed it is NULL even on a disk index.
      // diskCtx.storage is non-NULL only once the field's storage is open.
      VecSimDiskContext diskCtx;
    } vectorOpts;
    struct {
      // Geometry index parameters
      GEOMETRY_COORDS geometryCoords;
      GeometryIndex *geometryIndex;
    } geometryOpts;
    struct {
      // Size of the dimension space; valid dimension IDs are 0 .. dim-1.
      uint64_t dim;
      // Fixed at creation.
      SparseMetric metric;
      // The field's posting lists, created on the first write. Opaque Rust object.
      struct SparseVectorIndex *sparseVecIndex;
    } sparseVecOpts;
    struct {
      // The definition, on the heap so the union stays as small as for other types. Set as soon
      // as the field is known to be COMPOSITE, before anything else is parsed or loaded.
      struct CompositeDef *def;
      // The records' tree and the dictionaries of their TAG values. Opaque Rust object, built
      // with the field.
      struct CompositeIndex *compositeIndex;
    } compositeOpts;
    struct {
      // The definition, on the heap so the union stays as small as for other types. Set as soon
      // as the field is known to be NESTED, before anything else is parsed or loaded.
      struct NestedDef *def;
      // The routing levels and terminals. Opaque Rust object, built with the field.
      struct NestedIndex *nestedIndex;
    } nestedOpts;
  };

  // TODO: Move into union above when we stop supporting multi-type fields
  struct NumericRangeTree *tree;
  // weight in frequency calculations
  double ftWeight;
  // ID used to identify the field within the field mask
  t_fieldId ftId;

  // The index error for this field
  IndexError indexError;

  // Owned indexing path; NULL for HASH, invalid paths, and snapshots.
  JSONPath compiledPath;
} FieldSpec;

#define FIELD_IS(f, t) (((f)->types) & (t))
#define FIELD_CHKIDX(fmask, ix) (fmask & ix)

#define TAG_FIELD_DEFAULT_FLAGS (TagFieldFlags)(TagField_TrimSpace | TagField_RemoveAccents);
#define TAG_FIELD_DEFAULT_HASH_SEP ','
#define TAG_FIELD_DEFAULT_JSON_SEP '\0' // by default, JSON fields have no separator

#define FieldSpec_IsSortable(fs) ((fs)->options & FieldSpec_Sortable)
#define FieldSpec_IsNoStem(fs) ((fs)->options & FieldSpec_NoStemming)
#define FieldSpec_IsPhonetics(fs) ((fs)->options & FieldSpec_Phonetics)
#define FieldSpec_IsIndexable(fs) (0 == ((fs)->options & FieldSpec_NotIndexable))
#define FieldSpec_IsIndexableText(fs) (FIELD_IS((fs), INDEXFLD_T_FULLTEXT) && FieldSpec_IsIndexable(fs))
#define FieldSpec_HasSuffixTrie(fs) ((fs)->options & FieldSpec_WithSuffixTrie)
#define FieldSpec_IsUndefinedOrder(fs) ((fs)->options & FieldSpec_UndefinedOrder)
#define FieldSpec_IndexesEmpty(fs) ((fs)->options & FieldSpec_IndexEmpty)
#define FieldSpec_IndexesMissing(fs) ((fs)->options & FieldSpec_IndexMissing)
#define FieldSpec_IsUnf(fs) ((fs)->options & FieldSpec_UNF)

void FieldSpec_SetSortable(FieldSpec* fs);
void FieldSpec_Cleanup(FieldSpec* fs);

/* Mark `fs` as a COMPOSITE field and give it an empty definition. Call it before parsing or loading
 * the definition, so a failure part-way is freed correctly by FieldSpec_Cleanup. */
void FieldSpec_InitComposite(FieldSpec *fs);

/* Build a COMPOSITE field's index from its attributes, replacing any existing one.
 * Returns false, with a NUL-terminated reason in `err`, when they do not make a key. */
bool FieldSpec_BuildCompositeIndex(FieldSpec *fs, char *err, size_t errLen);

/* Compile every attribute path of a COMPOSITE field that is not compiled yet. Needs RedisJSON.
 * Returns false when a path does not parse. */
bool FieldSpec_CompileCompositePaths(FieldSpec *fs);
/* Mark `fs` as a NESTED field and give it an empty definition. Call it before parsing or loading
 * the definition, so a failure part-way is freed correctly by FieldSpec_Cleanup. */
void FieldSpec_InitNested(FieldSpec *fs);

/* Build a NESTED field's index from its sub-fields and levels, replacing any existing one.
 * Returns false, with a NUL-terminated reason in `err`, when the levels are rejected. */
bool FieldSpec_BuildNestedIndex(FieldSpec *fs, char *err, size_t errLen);

/* Compile every sub-field path of a NESTED field that is not compiled yet. Needs RedisJSON.
 * Returns false when a path does not parse. */
bool FieldSpec_CompileNestedPaths(FieldSpec *fs);

/* The sparse vector field's index, created first if `create_if_missing` and there is none.
 * Returns NULL only when the index does not exist and `create_if_missing` is false. */
struct SparseVectorIndex *FieldSpec_OpenSparseVectorIndex(FieldSpec *fs, bool create_if_missing);
/**
 * Convert field type given by integer to the name type in string form.
 */
const char *FieldSpec_GetTypeNames(int idx);

char *FieldSpec_FormatName(const FieldSpec *fs, bool obfuscate);
char *FieldSpec_FormatPath(const FieldSpec *fs, bool obfuscate);

/**
 * True iff `name` is the document field this FieldSpec is fed from.
 *
 * Compares against `fieldPath`, not `fieldName`: a changed field is the hash field the command
 * wrote, which is the path. `fieldName` is the `AS` alias, so comparing that would find no
 * match on an aliased schema. `IndexSpec_CreateField` points `fieldPath` at `fieldName` when
 * `AS` is absent, so unaliased schemas are unaffected.
 */
static inline bool FieldSpec_PathEquals(const FieldSpec *fs, const char *name, size_t len) {
  return HiddenString_CompareC(fs->fieldPath, name, len) == 0;
}

/**
 * True iff `changedFields` names the document field `fs` is fed from
 */
bool FieldSpec_IsInChangeSet(const FieldSpec *fs, RedisModuleString **changedFields,
                             size_t numChangedFields);

/**Adds an error message to the IndexError of the FieldSpec.
 * This function also updates the global field's type index error counter.
 */
void FieldSpec_AddError(FieldSpec *, ConstErrorMessage withoutUserData, ConstErrorMessage withUserData, RedisModuleString *key);

static inline void FieldSpec_AddQueryError(FieldSpec *fs, const QueryError *queryError, RedisModuleString *key) {
  FieldSpec_AddError(fs, QueryError_GetDisplayableError(queryError, true), QueryError_GetDisplayableError(queryError, false), key);
}

size_t FieldSpec_GetIndexErrorCount(const FieldSpec *);

#endif /* SRC_FIELD_SPEC_H_ */

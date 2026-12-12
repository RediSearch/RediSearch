/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef __RS_DOCUMENT_H__
#define __RS_DOCUMENT_H__
#include <pthread.h>
#include "redismodule.h"
#include "search_ctx.h"
#include "redisearch.h"
#include "concurrent_ctx.h"
#include "rmutil/args.h"
#include "json.h"
#include "ttl_table.h"

typedef struct RSTokenizer RSTokenizer;
typedef struct VarintVectorWriter VarintVectorWriter;

// Forward declaration of the C-side write-batch wrapper (defined in search_disk.h).
// Forward-declared here to avoid pulling the entire disk-API surface into document.h.
typedef struct SearchDiskWriteBatchHandle SearchDiskWriteBatchHandle;

typedef struct QueryError QueryError;

#ifdef __cplusplus
extern "C" {
#endif

////////////////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////////////////
/// General Architecture                                                     ///
////////////////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////////////////

/**
 * To index a document, call Document_PrepareForAdd on the document itself.
 * This initializes the Document structure for indexing purposes. Once the
 * document has been prepared, acquire a new RSAddDocumentCtx() by calling
 * NewAddDocumentCtx().
 *
 * Once the new context has been received, call AddDocumentCtx_Preprocess() to
 * tokenize and parse the fields; it needs the GIL but not the spec lock. Then,
 * holding the spec write lock, call
 * AddDocumentCtx_Submit() to write the document into the index. You may free
 * the RSAddDocumentCtx structure by calling AddDocumentCtx_Free().
 *
 * See document.c for the internals.
 */

typedef enum {
  // Newline
  FLD_VAR_T_RMS = 0x01,
  FLD_VAR_T_CSTR = 0x02,
  FLD_VAR_T_NUM = 0x04,
  FLD_VAR_T_GEO = 0x08,
  FLD_VAR_T_ARRAY = 0x10,
  FLD_VAR_T_BLOB_ARRAY = 0x20,
  FLD_VAR_T_GEOMETRY = 0x40,
  FLD_VAR_T_NULL = 0x80,
} FieldVarType;

typedef struct DocumentField {
  const HiddenString *docFieldName;
  union {
    // TODO: consider removing RMS altogether
    RedisModuleString *text;
    struct {
      char *strval;
      size_t strlen;
    };
    struct {
      char *blobArr;
      size_t blobSize;
      size_t blobArrLen;
    };
    double numval;
    arrayof(double) arrNumval;
    struct {
      double lon, lat;
    };
    struct {
      char **multiVal;
      size_t arrayLen; // for multiVal TODO: use arr.h
    };
  };
  RSValue *multisv; // sortable value for multi value (pre-calculated during ingestion)
  FieldVarType unionType;
  FieldType indexAs;
} DocumentField;

typedef struct Document {
  RedisModuleString *docKey;
  DocumentField *fields;
  uint32_t numFields;
  RSLanguage language;
  float score;
  t_docId docId;
  t_expirationTimePoint docExpirationTime;
  FieldExpirations fieldExpirations;
  const char *payload;
  size_t payloadSize;
  uint32_t flags;
  DocumentType type;
} Document;

/**
 * Document should decrement the reference count to the contained strings. Used
 * when the user does not want to retain his own reference to them. It effectively
 * "steals" a reference.
 *
 * This only applies to _values_; not keys. Used internally by the C API
 */
#define DOCUMENT_F_OWNREFS 0x01

/**
 * Indicates that the document owns a reference to the field contents,
 * the language string, and the payload.
 *
 * The document always owns the field array, though.
 */
#define DOCUMENT_F_OWNSTRINGS 0x02

#define UNDERSCORE_KEY "__key"
#define UNDERSCORE_SCORE "__score"
#define UNDERSCORE_PAYLOAD "__payload"
#define UNDERSCORE_LANGUAGE "__language"

// What this update knows about whether a field's value was changed.
typedef enum {
  // Changed. Must stay zero: the per-field array is `rm_calloc`'d, so this is also what a field
  // nothing was recorded for reads as.
  ChangedFieldInd_VerifiedYes = 0,
  // Not known either way.
  ChangedFieldInd_Unverified,
  // Unchanged.
  ChangedFieldInd_VerifiedNo,
} ChangedFieldInd;

struct RSAddDocumentCtx;

typedef void (*DocumentAddCompleted)(struct RSAddDocumentCtx *, RedisModuleCtx *, void *);

typedef struct {
  uint32_t options;            // DOCUMENT_ADD_XXX
  RSLanguage language;         // Language document should be indexed as
  RedisModuleString *payload;  // Arbitrary payload provided on return with WITHPAYLOADS
  arrayof(RedisModuleString *) fieldsArray;  // Field, Value, Field Value
  size_t numFieldElems;                      // Number of elements
  double score;                              // Score of the document
  const char *evalExpr;         // Only add the document if this expression evaluates to true.
  DocumentAddCompleted donecb;  // Callback to invoke when operation is done

  RedisModuleString *keyStr;       // key name for HSET
  RedisModuleString *scoreStr;     // score string for HSET
  RedisModuleString *languageStr;  // Language string for HSET
} AddDocumentOptions;

// When indexing the document we are okay with open key returning null
// If the fields lazily expire then we simply don't index them
#define DOCUMENT_OPEN_KEY_INDEXING_FLAGS REDISMODULE_READ | REDISMODULE_OPEN_KEY_NOEFFECTS
// When loading the document we are after the iterators phase, where we already verified the expiration time of the field and document
// We don't allow any lazy expiration to happen here
#define DOCUMENT_OPEN_KEY_QUERY_FLAGS REDISMODULE_READ | REDISMODULE_OPEN_KEY_NOEFFECTS | REDISMODULE_OPEN_KEY_NOEXPIRE | REDISMODULE_OPEN_KEY_ACCESS_EXPIRED | REDISMODULE_OPEN_KEY_ACCESS_TRIMMED

// Returns the absolute expiration time of an already-opened key as a
// t_expirationTimePoint, or {0,0} if the key has no TTL. Wraps
// RedisModule_GetAbsExpire so callers share a single ms->timespec conversion.
t_expirationTimePoint GetKeyExpirationTime(RedisModuleKey *openedKey);

void Document_AddField(Document *d, const char *fieldname, RedisModuleString *fieldval,
                       uint32_t typemask);

/**
 * Add a simple char buffer value. This creates an RMString internally, so this
 * must be used with F_OWNSTRINGS
 */
void Document_AddFieldC(Document *d, const char *fieldname, const char *val, size_t vallen,
                        uint32_t typemask);

/**
 * Load Document Field with a numeric value.
 */
void Document_AddNumericField(Document *d, const char *fieldname,
                              double val, uint32_t typemask);

/**
 * Load Document Field with a longitude and latitude values.
 */
void Document_AddGeoField(Document *d, const char *fieldname,
                          double lon, double lat, uint32_t typemask);

/**
 * Initialize document structure with the relevant fields. numFields will allocate
 * the fields array, but you must still actually copy the data along.
 *
 * Note that this function assumes that the pointers passed in will remain valid
 * throughout the lifetime of the document. If you need to make independent copies
 * of the data within the document, call Document_Detach on the document (after
 * calling this function).
 */
void Document_Init(Document *doc, RedisModuleString *docKey, double score, RSLanguage lang, DocumentType type);

/**
 * Make the document the owner of the strings it contains
 */
void Document_MakeStringsOwner(Document *doc);

/**
 * Make the document object steal references to the document's strings.
 */
void Document_MakeRefOwner(Document *doc);

/**
 * Clear the document of its fields. This does not free the document
 * or clear its name
 */
void Document_Clear(Document *doc);

/**
 * Load all fields specified in the schema to the document. Note that
 * the document must then be freed using Document_Free().
 *
 * The document must already have the docKey set
 *
 * `openKey` is an optional already-open handle for the document key. Pass it when
 * the caller already holds the key open and pinned (e.g. the async scan key
 * callback) so the load reuses the handle instead of opening the same key a second
 * time, which is unsafe while the caller's handle is live; pass NULL otherwise. The
 * caller retains ownership of `openKey` and must keep it valid for the duration of
 * the call.
 */
int Document_LoadSchemaFieldHash(Document *doc, RedisSearchCtx *sctx, RedisModuleKey *openKey,
                                 QueryError* status);
int Document_LoadSchemaFieldJson(Document *doc, RedisSearchCtx *sctx, RedisModuleKey *openKey,
                                 QueryError* status);

// Outcome of Document_ProbeFieldsPresent. Kept distinct from a bool so a probe that could not
// be resolved is never mistaken for confirmed absence.
typedef enum {
  // At least one of the probed fields is present.
  DOCUMENT_FIELDS_PRESENT,
  // Every probed field is confirmed absent.
  DOCUMENT_FIELDS_ABSENT,
  // Presence could not be determined (unexpected key type, RedisJSON unavailable, or the
  // JSON root could not be read off the key). Callers must not treat this as absence.
  DOCUMENT_FIELDS_PROBE_FAILED,
} DocumentFieldsProbeResult;

/**
 * Checks whether `key` (already open, of `type`) has at least one of spec->fields[start, end)
 * present, without loading or validating field values. Resolves each field the same way full
 * field loading does -- Hash via FieldSpec.fieldPath and RedisModule_HashGet (as in
 * Document_LoadSchemaFieldHash), JSON via FieldSpec.fieldPath and the RedisJSON API (as in
 * Document_LoadSchemaFieldJson) -- so Hash aliases and nested/multi-value JSONPaths resolve
 * the same way here as they do for the full load.
 */
DocumentFieldsProbeResult Document_ProbeFieldsPresent(const IndexSpec *spec, RedisModuleKey *key,
                                                      DocumentType type, t_fieldIndex start,
                                                      t_fieldIndex end);

/**
 * Append a `FieldExpiration` entry for `field` (at position `ii` in
 * `spec->fields`) to `*out` when the hash key has a TTL on that field; no-op
 * otherwise. Calling this in `spec->fields` order keeps `*out` sorted by
 * `t_fieldIndex`, which is the invariant the TTL table relies on.
 */
void Document_LoadHashFieldExpiration(RedisModuleKey *k, const FieldSpec *field,
                                      size_t ii, FieldExpirations *out);

/**
 * Load all the fields into the document.
 */
int Document_LoadAllFields(Document *doc, RedisModuleCtx *ctx);

void Document_LoadPairwiseArgs(Document *doc, RedisModuleString **args, size_t nargs);

/**
 * Free any copied data within the document. anyCtx is any non-NULL
 * RedisModuleCtx. The reason for requiring a context is more related to the
 * Redis Module API requiring a context for AutoMemory purposes, though in
 * this case, the pointers are already removed from AutoMemory management
 * anyway.
 *
 * This function also calls Document_Free
 */
void Document_FreeDetached(Document *doc, RedisModuleCtx *anyCtx);

/**
 * Free the document's internals (like the field array).
 */
void Document_Free(Document *doc);

#define DOCUMENT_ADD_REPLACE 0x01
#define DOCUMENT_ADD_PARTIAL 0x02
#define DOCUMENT_ADD_NOSAVE 0x04
#define DOCUMENT_ADD_NOCREATE 0x08  // Don't create document if not exist (replace ONLY)

struct ForwardIndex;
struct FieldIndexerData;

// The context has had an error and should not be processed further
#define ACTX_F_ERRORED 0x02

// The content has sortable fields
#define ACTX_F_SORTABLES 0x10

#define ACTX_F_NOFREEDOC 0x80

/** Context used when indexing documents */
typedef struct RSAddDocumentCtx {
  Document *doc;                   // Document which is being indexed
  RedisSearchCtx *sctx;

  IndexSpec *spec;
  HiddenString *specName;
  size_t specNameLen;

  // Forward index. This contains all the terms found in the document
  struct ForwardIndex *fwIdx;

  // Sorting vector for the document. If the document has sortable fields, they
  // are added to here as well
  RSSortingVector sv;

  // Byte offsets for highlighting. If term offsets are stored, this contains
  // the field byte offset for each term.
  struct RSByteOffsetsBuilder *byteOffsets;
  VarintVectorWriter *offsetsWriter;

  // Information about each field in the document. This is read from the spec
  // and cached, so that we can look it up without holding the GIL
  FieldSpec *fspecs;
  RSTokenizer *tokenizer;

  // New flags to assign to the document
  RSDocumentFlags docFlags;

  // Scratch space used by per-type field preprocessors (see the source)
  struct FieldIndexerData *fdatas;

  /** Whether each VECTOR or GEOSHAPE field's value was changed by this update.
   *  Schema-indexed rather than living in `fdatas` because
   *  `Indexer_HandleReplacedDocVectorAndGeometry` walks the schema, not the document: a
   *  field absent from this version of the document still has an old entry to
   *  drop, and would not be reachable through a document-field-indexed array.
   */
  ChangedFieldInd *fieldChanges;

  /** The doc-id this key mapped to before this update, or 0 if it was not
   *  indexed. */
  t_docId oldDocId;
  /** Schema index of the field whose preprocessor failed, or `RS_INVALID_FIELD_INDEX`. Set by
   *  `AddDocumentCtx_Preprocess`; `AddDocumentCtx_Submit` reports it under the write lock. */
  t_fieldIndex preprocessFailedField;
  QueryError status;     // Error message is placed here if there is an error during processing
  uint32_t totalTokens;  // Number of tokens, used for offset vector
  uint32_t numTextFields;  // Document fields indexed as TEXT, all written in one pass
  uint32_t specFlags;    // Cached index flags
  uint8_t options;       // Indexing options - i.e. DOCUMENT_ADD_xxx
  uint8_t stateFlags;    // Indexing state, ACTX_F_xxx
  DocumentAddCompleted donecb;
  void *donecbData;

  // Disk-mode-only state. `batch` is NULL outside disk mode; the other fields
  // are unused there.
  struct {
    SearchDiskWriteBatchHandle *batch;
    uint32_t oldDocLen;
    // Length staged into the new doc-table row; `applyDocTable` records the same value in
    // DocIdMeta and the scoring stats.
    uint32_t docLen;
    // Optional already-open key handle for the document, supplied by the caller
    // (e.g. the async scan key callback, where the engine hands us an open,
    // pinned key). When non-NULL, applyDocTable updates the DocIdMeta mapping
    // through this handle (DocIdMeta_SetWithOpenKey) instead of reopening the key by
    // name. The caller retains ownership; it must outlive AddDocumentCtx_Submit.
    RedisModuleKey *openKey;
  } disk;
} RSAddDocumentCtx;

// Whether schema field `f_idx`'s value was changed by this update. A NULL aCtx or an unmarked
// update reads as `ChangedFieldInd_VerifiedYes`: no mark means no basis for a move.
static inline ChangedFieldInd AddDocumentCtx_FieldChange(const RSAddDocumentCtx *aCtx,
                                                      t_fieldIndex f_idx) {
  if (!aCtx || !aCtx->fieldChanges) return ChangedFieldInd_VerifiedYes;
  return aCtx->fieldChanges[f_idx];
}

/**
 * Whether field `f_idx`'s existing vector or geometry entry is to be moved onto this update's
 * new doc-id, rather than re-added.
 */
bool AddDocumentCtx_ShouldRelabelField(const RSAddDocumentCtx *aCtx, t_fieldIndex f_idx);

/**
 * Creates a new context used for adding documents. Once created, call
 * AddDocumentCtx_Preprocess and then AddDocumentCtx_Submit on it.
 *
 * - client is a blocked client which will be used as the context for this
 *   operation.
 * - sp is the index that this document will be added to
 * - base is the document to be indexed. The context will take ownership of the
 *   document's contents (but not the structure itself). Thus, you should not
 *   call Document_Free on the document after a successful return of this
 *   function.
 *
 * When done, call AddDocumentCtx_Free
 */
RSAddDocumentCtx *NewAddDocumentCtx(IndexSpec *sp, Document *base, QueryError *status);

/**
 * Run each field's preprocessor: tokenize text into the forward index, split tags, parse
 * numeric, geo and vector values, and fill the sorting vector.
 *
 * The caller must hold the GIL and must not hold the spec lock. The work writes to `aCtx`
 * and its document, and reads the spec's schema, its stopword list and the global
 * configuration. All of these change only under the GIL, so index readers on worker
 * threads can run meanwhile. `NewAddDocumentCtx`, which precedes this call, also updates
 * the spec's synonym-map copy and uses global pools that only the GIL protects. Neither
 * function is safe to call without the GIL.
 *
 * A field that fails to preprocess leaves its error in `aCtx->status`;
 * `AddDocumentCtx_Submit` records it on the spec. Always call `AddDocumentCtx_Submit` next.
 */
void AddDocumentCtx_Preprocess(RSAddDocumentCtx *aCtx, RedisSearchCtx *sctx, uint32_t options);

/**
 * Write a document preprocessed by `AddDocumentCtx_Preprocess` into the index, or, if its
 * preprocessing failed, record the error and delete the document's old version. The caller
 * holds the spec write lock. The context takes over from the caller and is finished here.
 */
void AddDocumentCtx_Submit(RSAddDocumentCtx *aCtx);

/**
 * Indicate that processing is finished on the current document
 */
void AddDocumentCtx_Finish(RSAddDocumentCtx *aCtx);
/**
 * Free the AddDocumentCtx. Should be done once AddDocumentCtx_Submit() completes; or
 * when the client is unblocked.
 */
void AddDocumentCtx_Free(RSAddDocumentCtx *aCtx);

/* Evaluate an IF expression (e.g. IF "@foo == 'bar'") against a document, by getting the
 * properties from the sorting table or from the hash representation of the document.
 *
 * NOTE: This is disconnected from the document indexing flow, and loads the document and discards
 * of it internally
 *
 * Returns  REDISMODULE_ERR on failure, OK otherwise*/
int Document_EvalExpression(RedisSearchCtx *sctx, RedisModuleString *key, const HiddenString *expr,
                            int *result, QueryError *err);

// Don't create document if it does not exist. Replace only
#define REDIS_SAVEDOC_NOCREATE 0x01
/**
 * Save a document in the index. Used for returning contents in search results.
 */
int Redis_SaveDocument(RedisSearchCtx *ctx, const AddDocumentOptions *opts, QueryError *status);

/* Serialize the document's fields to a redis client */
int Document_ReplyAllFields(RedisModuleCtx *ctx, IndexSpec *spec, RedisModuleString *id);

DocumentField *Document_GetField(Document *d, const char *fieldName);

/* return value as c string (if array - return the first entry)*/
const char *DocumentField_GetValueCStr(const DocumentField *df, size_t *len);

/* return an array value as c string */
const char *DocumentField_GetArrayValueCStr(const DocumentField *df, size_t *len, size_t index);

/* return the sum of all c string lengths in array */
size_t DocumentField_GetArrayValueCStrTotalLen(const DocumentField *df);

// Document add functions:
int RSAddDocumentCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int RS_AddDocument(RedisSearchCtx *sctx, RedisModuleString *name, const AddDocumentOptions *opts,
                   QueryError *status);

void freeGlobalAddStrings();

#ifdef __cplusplus
}
#endif
#endif

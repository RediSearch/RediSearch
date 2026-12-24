# Numeric fields for filtered KNN

## Schema and configuration

An indexed HASH NUMERIC field accepts DENSE on creation or addition. FT.INFO
reports the option. JSON, disk indexes and NOINDEX are excluded. The option
does not imply SORTABLE. Existing fields require a new index to opt in.

RDB encoding 34 stores the hint in bit 16 of the field options word. Older
encodings default to off. Only the request is persisted. Reload rebuilds
values through indexing. Replicas need a parser that supports the new option.

Both search-enable-unstable-features and search-_dense-numeric-knn default
to off. Request creation snapshots whether both are enabled before handing
work to a worker. Changing either switch affects subsequent queries only.
Indexing maintains eligible columns independently of the query switches.

## Predicate API

The query evaluator consumes a resolved QueryNodeRef. It accepts scalar ranges,
non-exact intersections, unions and negation. SimplePredicate keeps one or two
ranges inline. NumericPredicate binds distinct schema fields in first-use
order and owns the expression. Its caller supplies values by ordinal. No parser,
index or vector pointer escapes into the expression.

## Document storage

The Rust `dense_numeric` crate implements `Column<T>` with fixed-size boxed
blocks. The store uses it for numeric values and opaque document owners.
It never dereferences an owner. Only the document table updates metadata.
Schema ordinals map to a compact list of numeric columns, so row operations
visit only registered fields. Callers must release borrowed column handles
before mutation or unlocking the spec.

An in-memory HASH index registers each selected column when its schema
batch commits or loads from RDB. Each row number follows the full document
metadata struct so compaction can update the row while a loader borrows the
struct. One shared owner column stores a borrowed pointer to the document
metadata for each row.
Deletion moves the last row into the hole and returns the moved owner to
the document table so it can update the row number. Each block holds
512 owner pointers or 512 numeric values. A missing field reads as NaN.
Numeric insertion returns the value visible to posting readers. Indexing
copies it into the row only if the tree accepted the insert.

FT.ALTER grows the field directory when needed and preserves existing columns.
Under the spec write lock each new column allocates blocks for the live rows
and fills those rows with NaN. The cost is linear in the number of live
rows per added column. Older columns may still own empty blocks waiting
for GC. New columns do not allocate those blocks until they need them.

Documents indexed before the first DENSE field have no row number. The
store records the current maximum document ID at creation. IDs at or below
that cutoff read as missing in every column. This avoids resizing metadata
that loaders may still hold. New documents and replacements receive fresh
IDs and compact rows.

The existing ALTER scan backfills values through normal document replacement.
A selective scan can leave documents missing the added fields untouched.
SORTABLE and INDEXMISSING still require a full scan. SKIPINITIALSCAN leaves
old values missing until a later write or rebuild indexes the document.

Live writes and background scans use the same append path. At each 512-row
boundary, the owner and value columns each reuse their next block or allocate
one. The block pointer vectors retain their capacity across collection.
There is no separate DENSE memory limit.

Before either GC policy applies its posting threshold, the parent counts
empty DENSE blocks under the spec read lock. If the owner column has no
empty blocks, the check ends immediately. Otherwise the initial count across
columns bounds the work for this pass, even if more rows are deleted.

When there is work, GC reserves a reusable Rust batch outside the spec
lock. The batch has separate directories for value blocks and owner blocks.
Each write lock acquisition rechecks the live row count and detaches at
most 64 empty blocks across all columns. GC detaches owner blocks last so
the owner column always has at least as many blocks as every value column,
even after a partial batch. The worker releases the spec lock before freeing
the detached blocks and reacquires it for the next batch. Periodic GC defers
remaining work if either lock is busy. Forced GC waits for the locks.

With GC off, empty blocks remain available until reuse or index teardown.
FT.INFO counts blocks while they belong to the document table. This stage leaves query execution unchanged.

## Synchronous label predicates

VecSim accepts a borrowed label callback for one batch or exact scan. It never
retains the callback or stores document values. HNSW tests external labels
at layer zero before heap admission. Rejected nodes remain traversable but
do not count toward ef. A selective query can visit the whole reachable graph.
The FLAT buffer supplies matching candidates before the tier merge, so a
migrating label can be tested twice before deduplication. Eligibility must remain
stable until reset. Standalone FLAT still filters after batch selection.
Cancellation discards the partial reply.

Exact scans test each eligible external label before computing its distance.
The tiered scan uses the ad-hoc lock order and gives the buffer precedence
when a label is also present in the graph. Unsupported indexes can decline
the scan before touching the posting child.

## Document predicates for hybrid KNN

Prepare the resolved numeric filter before evaluating the child. Keep the
child for estimates, unsupported execution paths and resumption. Bind each
field to its document column under the spec lock. Simple ranges, pairs and
Boolean expressions all resolve the candidate label to a row once. A visible
document without a row reads as missing, including under negation. The source
drops every binding before suspension releases the spec lock.

Both query switches must be enabled. The fast path requires a single-value
RAM FLOAT32 FLAT or tiered HNSW index, K from 1 through 128 and a complete
scalar DENSE child. Use postings if a clause yields a value, scoring needs
the child records, or the table tracks expirations or pending slot deletions.

AUTO makes its initial choice using the posting estimate. Once HNSW starts
filtered traversal, it requests the remaining K matches unless the user set
a batch size. VecSim expands rejected nodes internally, so a short reply
does not measure selectivity. Continue to K or iterator exhaustion without
switching to an exact rescan. This also applies while the FLAT buffer holds
all vectors in a tiered index.

Standalone FLAT AUTO can filter before scoring. Its batch path still filters
raw candidates and can switch to an exact scan after releasing the iterator.
A quantized backend can filter batches but declines the exact scan. The
posting child remains available for that case. An exact DENSE scan examines
all vector labels, which may cost more than postings on a selective filter.

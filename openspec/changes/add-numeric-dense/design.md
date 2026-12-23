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

An in-memory HASH index registers each selected column when its schema
batch commits or loads from RDB. Each row number follows the full document metadata allocation
so compaction never writes into metadata borrowed by a loader. The reverse
directory lets a deletion move the last row into the hole and repair its
owner immediately. Each column allocates blocks of 512 doubles. A missing
field reads as NaN. Numeric insertion returns the value visible to posting
readers. Indexing copies it into the row only if the tree accepted the insert.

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

Live writes and background scans use the same append path. The owner
directory doubles when full. At each 512-row boundary, each column reuses
its next block or allocates one. There is no separate DENSE memory limit.

Before either GC policy applies its posting threshold, the parent counts
empty DENSE blocks under the spec read lock. If the oldest column has no
empty blocks, the check ends immediately. Otherwise the initial count across
columns bounds the work for this pass, even if more rows are deleted.

Each write lock acquisition rechecks the live row count and detaches at
most 64 empty blocks across all columns. GC detaches from the oldest column
last to preserve the fast check after a partial batch. The worker releases
the spec lock before freeing the detached blocks and reacquires it for the
next batch. Periodic GC defers remaining work if either lock is busy.
Forced GC waits for the locks.

Directory capacity is retained. With GC off, empty blocks remain available
until reuse or index teardown. FT.INFO counts blocks while they belong to
the document table. This stage leaves query execution unchanged.

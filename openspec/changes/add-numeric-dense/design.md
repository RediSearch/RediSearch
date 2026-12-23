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

An in-memory HASH index registers its selected columns before adding its
first row. Each row number follows the full document metadata allocation
so compaction never writes into metadata borrowed by a loader. The reverse
directory lets a deletion move the last row into the hole and repair its
owner immediately. Each column allocates blocks of 512 doubles. A missing
field reads as NaN. Numeric insertion returns the value visible to posting
readers. Indexing copies it into the row only if the tree accepted the insert.

A field added to a populated table has no complete column until a rebuild
or until the table empties. When the schema width changes, the next insert
into the empty table frees the old store and registers all current DENSE
fields. An unchanged schema reuses the existing store.

Live writes and background scans use the same append path. The owner
directory doubles when full. At each 512-row boundary, each column reuses
its next block or allocates one. There is no separate DENSE memory limit.

Empty value blocks remain available for reuse. Before either GC policy
applies its posting threshold, the parent checks for empty blocks under
the spec read lock. Periodic trims try both locks without waiting and retry
on the next cycle if either is busy. Forced cycles wait for the locks.
Under the spec write lock it frees only blocks beyond the current row
count. Directory capacity is retained. With GC off, empty blocks remain
available until reuse, a schema rebuild or index teardown. FT.INFO includes
allocated DENSE storage in document table memory. This stage leaves query
execution unchanged.

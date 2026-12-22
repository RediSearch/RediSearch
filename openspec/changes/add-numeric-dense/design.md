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

## Physical storage

Each eligible single-value FLOAT32 vector index owns a column per opted-in
numeric field. FLAT and the unquantized HNSW buffer and graph use physical
vector slots. No array is indexed by the document ID. Each value costs eight
bytes plus block rounding and metadata. NaN denotes a missing field.

The shared C store in src/dense_numeric/columns.h owns fields and compact
rows. It uses 512 doubles (4 KiB) per block. The caller owns row identity,
locking, allocation and the optional payload budget. A borrowed column is
valid only until the next mutation. An owner must populate every registered
field before exposing the row to readers.

VecSim maps labels to rows separately for each tier. A future numeric
SORTABLE consumer could provide a different row mapping and allocator.
This change leaves the per-document sorting vector and its encoding intact.

The DENSE vector indexes share a 32 MiB
payload budget. New blocks are refused when the budget would be exceeded
or the Redis memory estimate indicates pressure. Servers without the
estimate API still enforce the payload budget. Incomplete coverage causes
queries to use the original filter.

The indexer writes the posting encoder's scalar after applying the document
fields. It handles partial writes and relabeling. VecSim transfers values
when a buffered row moves into the graph and moves the last row into a
deleted slot during compaction. Allocation failures disable direct reads
from an incomplete column.

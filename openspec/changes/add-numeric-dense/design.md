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

VecSim allocates blocks of 512 doubles (4 KiB). All indexes share a 32 MiB
payload budget. New blocks are refused when the budget would be exceeded
or the Redis memory estimate indicates pressure. Servers without the
estimate API still enforce the payload budget. Incomplete coverage causes
queries to use the original filter.

The indexer writes the posting encoder's scalar after applying the document
fields. It handles partial writes and relabeling. VecSim transfers values
when a buffered row moves into the graph and moves the last row into a
deleted slot during compaction. Allocation failures disable direct reads
from an incomplete column. The storage layer offers exact scans, label
membership masks and a batch predicate under the relevant tier guards.

## Execution

Only the final integration selects the alternative plan. Use the resolved child
for in-memory HASH KNN with K from 1 through 128, no TTL or pending slot
deletions and no downstream demand for rich records. Always build the original
iterator. FLAT uses a direct exact scan in automatic mode. HNSW BATCHES keeps
the original traversal budget and checks membership by slot. ADHOC_BF scans
both tiers under the index guards. AUTO can restart as an exact scan.
Suspend discards direct access before releasing the spec lock. FT.PROFILE
reports direct scans, candidate probes and bound fields when used.

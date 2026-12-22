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

## Storage ownership

The in-memory document table of an opted-in HASH index owns one set of
numeric columns. Each document has a row number after its metadata and
the table keeps a reverse array of row owners. Deletion moves the last
row into the hole and updates one owner. Vector fields share the row.
Row positions are independent of document IDs, graph positions and tier
migration. Value blocks hold 512 doubles. Missing values use NaN.
Numeric values use the same representation as the posting encoder.

The table can activate row storage only when empty. A new field on a
populated table stays on postings unless complete coverage is available.
The process reserves up to 32 MiB for column payloads. Allocation refusal
disables direct reads for the affected table. Metadata and the reverse
directory are additional. The directory retains capacity after deletions.
RDB persists the field option and rebuilds rows through normal indexing.

## Batch filtering

The query evaluator prepares a complete numeric child before ordinary
iterator construction. It binds each participating field to a complete
column while the spec read lock protects document metadata. Suspension
drops the bindings. Unsupported filters, field expiration data, pending
slot deletion, K outside 1 through 128 and requests needing rich results
keep ordinary filtering.

VecSim accepts a synchronous predicate on external labels. It merges the
ordinary batch first, then tests labels and compacts passing results in
place. It retains no callback or document pointer. This preserves graph
navigation, duplicate handling, batch consumption and the document ID
domain. An empty filtered reply can still be followed by more batches.
The callback adds a document lookup per candidate and avoids numeric
work on discarded graph nodes. Exact ADHOC_BF and automatic switches
to it still use the ordinary child. FT.PROFILE reports DENSE callback probes.

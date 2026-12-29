# Read per-match document scalars from a dense store on RAM queries

## Why

A RAM query that matches many documents and returns a few reads the document
metadata (DMD) of every match. The scorer needs three numbers from it (the
document score, its length and its highest term frequency), and the visibility
check needs a liveness test. The rest of the 64 B DMD matters only for the rows
that are returned. Each DMD is a separate allocation reached through a bucket
array, so on scattered ids every match costs about two cache misses and a pair
of reference-count atomics.

That read is most of the CPU on the workloads where Redis trails OpenSearch:
BM25 over large result sets (MOD-20708), integer and keyword filters, and the
count part of numeric range filters (MOD-20504). Locally, on the cloud
benchmark datasets, OpenSearch is 10.8x ahead on BM25 parity 1M with exact
totals (47.6x in the ticket's capped-totals mode) and 5.6x ahead on integer
filter-only.

A prototype that reads these scalars from a dense store instead roughly doubles
throughput on those workloads with identical replies. This proposal turns that
prototype into a reviewable stack.

## What Changes

- A RAM DocTable keeps a second, compact copy of each live document's scorer
  scalars: one 16 B record per document id, in 4 KiB pages of 256 ids. Rust owns
  the store. The DMD keeps all its fields, so nothing that reads it changes.
- The query root checks liveness in the store and, when the pipeline needs
  nothing else, emits an ID-only row carrying the scalars. The full DMD is read,
  and referenced, only for rows a later stage keeps (the sorter's heap, loaders,
  cursors).
- Documents with a TTL keep today's path: their deadline stays in the DMD.
- A hidden config, `_DOC_TABLE_HOT_BYPASS` (`search-_doc-table-hot-bypass`),
  default on, sends every RAM query back to the metadata path at runtime.

Who sees what:

- **RAM indexes:** queries with a thousand to hundreds of thousands of scattered
  matches and a small `LIMIT` get faster, about 2x on BM25, integer and keyword
  filters. Replies, totals, ordering, errors and `FT.PROFILE` output are
  unchanged.
- **Memory:** about 16 B more per live document until the scalars leave the DMD,
  a deferred task in `tasks.md`. `FT.INFO` reports it with the DocTable.
- **Scoring extensions:** no change. They keep the metadata path and the same
  `RSDocumentMetadata`.
- **Flex (disk) and the coordinator:** no change.
- **`_FT.DEBUG DOCINFO`:** `ref_count` no longer counts candidates a running
  query is only looking at.

No new command, option, persistence format or RDB change.

### Non-goals

- Slimming the DMD, putting the TTL deadline in the store, per-field columns,
  rewriting the DocTable and porting the per-match loop to Rust.
- Range filter-only gains. Its cost is the numeric union and decode, not the
  DMD read.

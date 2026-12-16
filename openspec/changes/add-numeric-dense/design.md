## Schema and persistence

```
FT.CREATE products ON HASH SCHEMA price NUMERIC DENSE rating NUMERIC SORTABLE DENSE year NUMERIC
FT.ALTER products SCHEMA ADD weight NUMERIC DENSE
```

Accept the option on in-memory HASH indexes. JSON arrays can emit a single posting even when the indexer supplies an array. Reject the option on JSON until the two representations can be reconciled.

Encoding 32 stores the request in bit 16 of the unsigned field options word. Readers with the older 16-bit field layout discard this optional hint and still see the ordinary numeric field. A rollback followed by a save loses the hint. The in-memory flag is separate because older Rust readers reject unknown low bits. Older schemas have the bit clear. Report the request in `FT.INFO` even when the column is unavailable. Rebuild the data during ordinary indexing, including initial scans and reload. `FT.ALTER` accepts the option when adding a field. Existing fields require a new index to change the option.

`SORTABLE` stores sort keys per document. Making it imply a dense column would charge existing schemas for an extra copy. Explicit opt-in lets each field pay for the capabilities it uses.

## FLAT vector indexes

A schema with a single-value FLOAT32 FLAT vector field uses vector-aligned storage. Each eligible vector field owns one independent column per opted-in numeric field. Different embeddings can cover different documents and assign them different slots. Each value costs eight bytes per vector, rounded to whole blocks per column, plus block metadata. Width is fixed when the column is created. For example, two numeric fields on two complete million-vector indexes use about 30.5 MiB of values. All columns share the existing 32 MiB budget for dense payloads. VecSim accounts for their actual allocations, including the directory. The directory can retain capacity after the data blocks shrink.

The index write lock covers both the vector operation and the numeric refresh. Resolve each field once its numeric tree has encoded the posting. A missing field contributes NaN. The vector is located using the existing label lookup. Refresh the row even when the update only relabels an unchanged vector. Updating an existing vector alone can keep the row. Adding a vector to a document without one requires a full index update. Deletion copies the last row to the vacated slot and releases an empty tail block immediately. The highest document ID does not determine capacity.

For AUTO KNN with a single scalar range or two ranges joined by AND or OR, the planner passes the bounds by value. The locked scan checks the predicate in physical order, skips rejected distances and skips NaN distances and retains the best candidates by distance and document ID. Only scores and logical IDs leave the scan. It runs in linear time in the vector count, so selective filters may favor postings. A caller can still force ADHOC_BF or BATCHES. The query profile and the VecSim last-search mode report `FLAT-DENSE-NUMERIC` for a completed fused scan. Concurrent queries publish that diagnostic atomically. Equal distances break ties by the lowest logical document ID. After swap-delete, a batch search can return a different equally close document at the cutoff.

Keep the child iterator available for unsupported or incomplete coverage. The fast path declines after a lock release, for expiration or pending slot deletion, for rich results, and for a missing column. Adding the first eligible FLAT field detaches document-ordered columns only after schema validation succeeds. A parked reader can retain the old allocation until it releases its handle. Adding a numeric field to an already populated FLAT index can require a rebuild. Memory pressure disables partial columns. Ordinary filters continue to use numeric postings, including for documents without vectors. In mixed schemas HNSW uses the ordinary plan when there is no document-ordered column. Extending the slot plan to tiered indexes would require coordinating migrations and background deletions.

## Document-ordered columns

Schemas without an eligible FLAT field retain the existing KNN access path.


Create a column with the numeric tree. Its width comes from `search-_dense-numeric-chunk-size` at creation. Store the same encoded numeric value as the posting. Allocate pages on demand, mark missing or retired slots with NaN and clear obsolete IDs on update and delete. GC frees fully empty pages under the index write lock. The directory can grow with the highest document ID. Changing the default width affects future trees.

Readers share a column handle. A scan takes a read guard for a bounded range of IDs, so a paused cursor leaves the column writable and collectable. An iterator that resumes after a domain change can use its retained postings iterator.

## Failure and rollout

The shared budget counts the directory and values of document-ordered columns. Only these columns have the 8 million document ID limit. A repeated ID for a multivalued field or a failed allocation check disables the column for that tree. The regular index remains complete. Starting again partway through indexing would omit older values.

`search-enable-unstable-features` and `search-_dense-numeric-knn` control the KNN plan. Index maintenance is independent of either switch so toggling them cannot create gaps. A query never backfills a column.

Review the persisted bit, command grammar and mixed-version deployment behavior before release. Nodes that parse the new schema must understand the keyword. The current planner does not accelerate non-vector queries.

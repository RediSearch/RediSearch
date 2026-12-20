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

For AUTO KNN the locked scan checks the predicate in physical order, computes distances for accepted slots, skips NaN distances and retains the best candidates by distance and document ID. Only scores and logical IDs leave the scan. It runs in linear time in the vector count, so selective filters may favor postings. A caller can still force ADHOC_BF or BATCHES. The query profile and the VecSim last-search mode report `FLAT-DENSE-NUMERIC` for a completed fused scan. Concurrent queries publish that diagnostic atomically. Equal distances break ties by the lowest logical document ID. After swap-delete, a batch search can return a different equally close document at the cutoff.

Keep the child iterator available for unsupported or incomplete coverage. The fast path declines after a lock release, for expiration or pending slot deletion, for rich results, and for a missing column. Adding the first eligible vector field detaches document-ordered columns only after schema validation succeeds. A parked reader can retain the old allocation until it releases its handle. Adding a numeric field to an already populated FLAT index can require a rebuild. Memory pressure disables partial columns. Ordinary filters continue to use numeric postings, including for documents without vectors. A mixed schema gives each eligible vector field its own columns.

## Numeric predicate ownership

RediSearch prepares the resolved filter once, before building the ordinary child iterator. A single range or a pair joined by AND or OR still uses inline VecSim comparisons. For other supported filters, copy the numeric bounds and Boolean structure into an immutable query-owned expression. Its leaves call the same numeric range check as postings. AND and OR short-circuit in query order. A missing value fails a range, so a negated range can match a document missing that field. The ordinary iterator continues to supply the planner estimate and the fallback path.

Each unique field gets one ordinal. VecSim checks complete coverage and binds the corresponding columns under each tier's guard. The expression can only read those values at the current slot. It keeps no column pointers or parser nodes between calls. A query with P predicates over F fields uses O(P + F) additional query memory. Checking one candidate costs O(P) in the worst case and allocates nothing. No additional data is stored per indexed document.

The score source owns the expression until the last batch iterator drops, including on suspension. The profile reports `VecSim AST fields` for an executed expression. Unsupported nodes, multi-valued columns, or incomplete coverage disable the whole expression. Document-ordered DENSE and SORTABLE retain their existing simple-filter limits.

## Document-ordered columns

Schemas without an eligible vector field retain the document-ordered implementation. This includes HNSW indexes with other element types or quantization when there is no eligible vector field.

Create a column with the numeric tree. Its width comes from `search-_dense-numeric-chunk-size` at creation. Store the same encoded numeric value as the posting. Allocate pages on demand, mark missing or retired slots with NaN and clear obsolete IDs on update and delete. GC frees fully empty pages under the index write lock. The directory can grow with the highest document ID. Changing the default width affects future trees.

Readers share a column handle. A scan takes a read guard for a bounded range of IDs, so a paused cursor leaves the column writable and collectable. An iterator that resumes after a domain change can use its retained postings iterator.

## HNSW batches and exact scans

Single-value unquantized FLOAT32 tiered HNSW indexes store one column per opted-in field in each tier. Both tiers use the same block container as FLAT. No document-ordered column is allocated in these schemas. Each physical vector slot costs eight bytes per field, rounded up by block per tier, including graph tombstones until physical removal. During migration a vector can temporarily own two rows. Multiple embeddings multiply the storage cost.

The indexer fills numeric slots after the posting encoder has processed the row. A foreground write updating just the vector uses full reindexing so that changed slots receive the numeric payload. New slots start missing. An insert job transfers the buffered values into the graph before releasing the frontend guard, while the graph data guard still pins the new node. A job can also finish first. The indexer looks up both tiers and updates all live copies, including relabeled rows. Swaps in either tier move the last numeric row to the vacated slot. Removing the last row in a block returns its reservation to the shared budget.

For BATCHES, check the predicate while the buffer or graph still knows the physical slot. A read guard pins the corresponding column while each child scans. Carry the decision in the low bit of a temporary heap key, shifting the original label left one bit. This preserves label ordering. Index labels and external results retain the original IDs. If the locked maximum document ID needs the high bit, use full-width label lookup instead.

A rejected node can still be a useful neighbor. It participates in navigation, candidate queues, tier merging and the ordinary batch budget. Only after choosing the original batch does VecSim remove rejected results and decode the retained IDs. Progress counts the whole batch even if zero hits survive. This prevents the filter from changing graph reachability, policy decisions or EF. The usual visibility checks still run on returned IDs. A full batch can be returned unfiltered if a column loses coverage.

For exact scans with one range or a pair joined by AND or OR, the graph scan reads up to 64 consecutive slots per column within the current storage block. It keeps the decisions in a temporary stack buffer and checks cancellation before consuming each slot. All other filters and the write buffer use single-slot checks.

The full-width fallback resolves groups of up to 64 IDs via the existing label maps. An iterator can retain the main graph guard across batches. This fallback only tries the frontend guard without waiting, then acquires the label and graph data guards. If any slot cannot be read, retry the original group through postings.

For ADHOC_BF, including a switch from AUTO, release the batch iterator and discard its partial heap first. Take shared buffer, main, label and graph data guards in that order. Validate both columns before scanning either tier. Scan values in physical order and score only matches within the visibility bound. Skip tombstones and give the buffer precedence when both copies of a label exist. Keep at most K results ordered by distance and document ID. Check for cancellation throughout the scan. An unavailable scan leaves the original child available for ordinary execution. A complete scan pins both tiers and the spec read lock, so a large or selective search can still delay writes.

The predicate must cover the entire metric-free child. The scalar ranges, AND or OR, K up to 128, expiration and pending-deletion restrictions apply as for FLAT. Missing values fail the corresponding range. The child supplies the original estimate. Explicit BATCHES and BATCH_SIZE retain their meanings. Suspension and revalidation discard the predicate and all borrowed pointers. A later collection uses the revalidated child.

FT.PROFILE reports `VecSim numeric probes` for logical batch candidates covered by the predicate, including the `VecSim fused candidates` processed without label lookup. These counts describe the original batch sizes. The traversal may examine more nodes. `VecSim numeric scans` identifies the physical ADHOC_BF scan. `Dense numeric probes` covers the document-ordered implementation.

## Reusing numeric sort keys in batches

When an eligible HNSW batch with one range or a pair joined by AND or OR lacks a complete set of numeric columns at planning time, try the existing sorting vector. Require every clause to reference an indexed scalar `NUMERIC SORTABLE` field on a HASH index. Otherwise use the original child. The planner never combines a partial set of columns with sort keys. The two experimental switches still apply.

The iterator stores only the bounds, sort slot indices and each tree's encoding mode. After VecSim returns candidates, borrow the visible document's sorting vector once per ID under the existing spec read lock. Filter against the posting encoder's representation of the original number. A missing slot fails its own clause. No row pointer survives the check. The lookup adds no document lock or metadata reference. Time spent following pointers still contributes to the duration of the spec read lock and may delay writers.

A sorting vector can be installed before all posting writes succeed. On a failed in-memory bulk add, disable sortable probes for the whole spec until rebuild. Resetting error counters cannot restore eligibility. Complete dense columns remain eligible. This conservative fallback avoids tracking validity per document.

`FT.PROFILE` reports `Sortable numeric probes` only when this path consumes candidates. FLAT scans, ad hoc iteration and ordinary numeric filtering keep their existing implementations.

## Failure and rollout

The shared budget counts the directory and values of document-ordered columns. Only these columns have the 8 million document ID limit. A repeated ID for a multivalued field or a failed allocation check disables the column for that tree. The regular index remains complete. Starting again partway through indexing would omit older values.

`search-enable-unstable-features` and `search-_dense-numeric-knn` control the KNN plan. Index maintenance is independent of either switch so toggling them cannot create gaps. A query never backfills a column.

Review the persisted bit, command grammar and mixed-version deployment behavior before release. Nodes that parse the new schema must understand the keyword. The current planner does not accelerate non-vector queries.

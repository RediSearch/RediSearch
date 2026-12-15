## Schema and persistence

```
FT.CREATE products ON HASH SCHEMA price NUMERIC DENSE rating NUMERIC SORTABLE DENSE year NUMERIC
FT.ALTER products SCHEMA ADD weight NUMERIC DENSE
```

Store the opt-in bit in the existing field options word. Older schemas have the bit clear. Report the request in `FT.INFO` even when the column is unavailable. Rebuild the data during ordinary indexing, including initial scans and reload. `FT.ALTER` accepts the option when adding a field. Existing fields require a new index to change the option.

`SORTABLE` stores sort keys per document. Making it imply a dense column would charge existing schemas for an extra copy. Explicit opt-in lets each field pay for the capabilities it uses.

## Lifetime

Create a column with the numeric tree. Its width comes from `search-_dense-numeric-chunk-size` at creation. Store the same encoded numeric value as the posting. Allocate pages on demand, mark missing or retired slots with NaN and clear obsolete IDs on update and delete. GC frees fully empty pages under the index write lock. The directory can grow with the highest document ID. Changing the default width affects future trees.

Readers share a column handle. A scan takes a read guard for a bounded range of IDs, so a paused cursor leaves the column writable and collectable. An iterator that resumes after a domain change can use its retained postings iterator.

## Failure and rollout

Keep the existing shared 32 MiB budget for directories and values and the 8 million document ID limit. A repeated ID for a multivalued field or a failed allocation check disables the column for that tree. The regular index remains complete. Starting again partway through indexing would omit older values.

`search-enable-unstable-features` and `search-_dense-numeric-knn` control the KNN plan. Index maintenance is independent of either switch so toggling them cannot create gaps. A query never backfills a column.

Review the persisted bit, command grammar and mixed-version deployment behavior before release. Nodes that parse the new schema must understand the keyword. The current planner does not accelerate non-vector queries.

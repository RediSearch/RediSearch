# Update numeric sort values without rebuilding the document

## Why

A hash update can change the value used by `SORTBY` while leaving all searchable content intact. Today, changing a `NUMERIC SORTABLE NOINDEX` field can still tokenize the text again, replace the document ID and leave stale postings for garbage collection. The cost grows with the amount of indexed content even when the sort value is only a few bytes.

## What changes

For an already indexed document, Search could update an existing numeric sorting value in place when the changed hash field serves only that purpose. Sorting and aggregation should immediately see the new value. Document membership and postings should stay stable, including the BM25 scores that can currently fluctuate between a rebuild and garbage collection.

Eligibility must account for every alias of the changed field, index filters, metadata fields, expirations and schema alterations. Deletes, invalid numbers, and documents that still require a full indexing pass should retain their existing behavior. The existing partial-update configuration should control this optimization.

The requested maintainer decision is whether stable scores across these writes are the desired behavior. See [the proposal issue](https://github.com/RediSearch/RediSearch/issues/12916).

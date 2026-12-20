## Why

The first eligible filtered KNN query can pay for a full walk of the numeric postings to build a column. Users who know which fields they frequently filter on can trade indexing work and memory for predictable query setup.

## What Changes

Allow `DENSE` on individual indexed `NUMERIC` fields in in-memory HASH indexes. JSON remains on the ordinary indexing path. The indexer populates a chunked column for each eligible FLAT or tiered HNSW vector field. Without such a field it maintains one document-ordered column per opted-in numeric field. Queries can use it immediately. Existing schemas keep their regular numeric indexes and allocate no chunks. Users can combine `SORTABLE` and `DENSE` when they need both capabilities.

Use the resolved RediSearch query tree for nested AND, OR and NOT over scalar numeric ranges in vector-aligned columns. Keep direct comparisons for a single range or two ranges joined by AND or OR. The experimental KNN planner keeps its current switches and checks for complete column coverage. Standalone numeric searches continue to use postings.

Check the filter while VecSim still has the HNSW candidate slot. Keep rejected nodes available for navigation. For exact ad hoc searches, scan the write buffer and graph columns directly and compute distances for matches. Preserve the original document-ordered implementation for schemas without an eligible slot layout. If the columns cannot cover the complete predicate, allow the experimental planner to read existing HASH numeric sort keys for the simple shapes when they cover every clause. Leave graph traversal, candidate counts and hybrid policy selection with the existing planner.

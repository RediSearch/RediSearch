# Implementation sequence

1. Add schema parsing, field persistence and query configuration.
2. Extract an owned numeric predicate from a resolved query node.
3. Store scalar numeric values once per document table and report their memory.
4. Compact rows on deletion and release empty owner and value blocks during index GC.
5. Register columns on schema changes and backfill existing hashes through the ALTER scanner.
6. Add synchronous VecSim label predicates for batches and exact scans.
7. Bind DENSE fields in hybrid KNN and preserve the posting child for fallback.

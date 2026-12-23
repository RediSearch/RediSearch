# Implementation sequence

1. Add schema parsing, field persistence and query configuration.
2. Extract an owned numeric predicate from a resolved query node.
3. Store scalar numeric values once per document table and report their memory.
4. Compact rows on deletion and release empty value blocks during index GC.
5. Integrate a query consumer separately.

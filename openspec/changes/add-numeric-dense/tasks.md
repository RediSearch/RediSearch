# Implementation sequence

1. Add schema parsing, field persistence and query configuration.
2. Extract an owned numeric predicate from a resolved query node.
3. Assign compact rows in the document table and store one numeric column per opted-in field.
4. Expose a synchronous label predicate on VecSim batch results.
5. Bind complete numeric predicates for KNN batches and keep the ordinary iterator for exact searches and fallback.
6. Compare throughput, write latency, memory and recall against postings, SORTABLE and vector-aligned DENSE.

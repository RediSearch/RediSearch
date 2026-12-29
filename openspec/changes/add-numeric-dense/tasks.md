# Implementation sequence

1. Add schema parsing, field persistence and query configuration.
2. Extract an owned numeric predicate from a resolved query node.
3. Implement direct document ID addressing, lazy numeric columns and memory accounting.
4. Seed live IDs on the first DENSE registration and use the existing scanner to fill values.
5. Reclaim empty chunks once a newer chunk exists, in batches of up to 64.
6. Add synchronous VecSim label predicates for batches and exact scans.
7. Bind resolved predicates to provider keys and test both column and row layouts.
8. Connect DENSE to hybrid KNN and retain the posting child for fallback.

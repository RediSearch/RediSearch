# Implementation sequence

1. Add schema parsing, field persistence and query configuration.
2. Extract an owned numeric predicate from a resolved query node.
3. Implement option C with direct document ID addressing, lazy numeric columns and memory accounting.
4. Seed live IDs on the first DENSE registration and use the existing scanner to fill values.
5. Reclaim empty chunks once a newer chunk exists, in batches of up to 64.
6. Integrate a query consumer separately.

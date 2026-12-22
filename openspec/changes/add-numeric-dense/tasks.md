# Implementation sequence

1. Add schema parsing, field persistence and query configuration.
2. Extract an owned numeric predicate from a resolved query node.
3. Account for vector-aligned column memory and maintain values across writes and tier changes.
4. Connect the predicate to vector execution with postings fallback.

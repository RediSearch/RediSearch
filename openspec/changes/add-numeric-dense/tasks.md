# Implementation sequence

1. Add schema parsing, field persistence and query configuration.
2. Extract an owned numeric predicate from a resolved query node.
3. Provide shared numeric columns and maintain VecSim rows across writes and tier changes.
   - Keep label translation, filter evaluation and tier guards in VecSim.
   - Exercise allocation, transfer and compaction independently of a vector index.
4. Connect the predicate to vector execution with postings fallback.

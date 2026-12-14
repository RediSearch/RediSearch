---
name: vector-tests
description: Write and review HNSW and SVS tests for concurrent indexing, graph traversal and recall.
---

# Vector tests

Classify each assertion by the behavior under test. A test can cover several phases.

- Concurrent indexing, repair, migration or reload. Validate the original execution mode,
  count for a stable page, distinct live labels, filters, radius, finite scores in requested order
  and per-label distances. For multi-value labels use the minimum distance.
  Keep job, repair, GC and index-size checks.
- Ownership and persistence. Check expected labels independently through FLAT or filtered
  ADHOC_BF where supported. A wildcard checks documents only. A subset check alone accepts
  an empty index. Keep exact assertions while all data is in a flat frontend.
- Exact graph traversal. Fix vectors, ties, insertion order, level generation and job order.
  Assert directed reachability from the entry point and sufficient traversal before expecting
  specific neighbors. Prefer a serial C++ fixture. Check graph identity separately for serialization.
- Recall quality. Compare representative queries to brute force and justify tolerances
  from the representation or measured quality distribution.

After replacing a vector, check each score against the current value for its label and probe
the replacement directly. A missing self-match cannot prove deletion. Reject arbitrary recall
cutoffs and equality between independently rebuilt graphs.

A seed controls random draws. Draining waits for completion. Neither fixes scheduling.
WORKERS 0 can leave maintenance workers active. Local edge integrity does not prove
reachability. Large EF_RUNTIME, EPSILON or K cannot cross disconnected components.

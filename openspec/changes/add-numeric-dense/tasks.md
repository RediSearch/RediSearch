## 1. Field configuration

- [x] Parse and validate the per-field option, expose it in index information and restore it on reload.

## 2. Column lifetime

- [x] Populate columns during indexing, retire old IDs and allow GC while cursors are parked.
- [x] Use only complete columns in the KNN planner and preserve the postings fallback.

- [x] Keep independent vector-aligned columns consistent on insertion, replacement, relabel and deletion.
- [x] Score only matching slots in eligible FLAT scans and retain the regular iterator for fallback.

- [x] Check HNSW batch candidates against complete document-ordered columns and report probe counts.
- [x] Move eligible HNSW numeric rows with frontend migration, relabels and graph swaps.
- [x] Check candidates in VecSim and retry incomplete groups through the original child.
- [x] Evaluate by slot without changing graph navigation, batch boundaries or the result label domain.
- [x] Scan both tiers for exact matches on initial or switched ADHOC_BF execution.
- [x] Retain the child for fallback and discard the predicate on lock release.
- [x] Probe existing scalar HASH sort keys when they cover the entire HNSW filter.
- [x] Reuse the resolved numeric tree for slot membership and keep inline comparisons for simple filters.

## 3. Verification

- [x] Compare nested filters, negation, repeated fields and incomplete coverage with postings.
- [x] Add tests for field selection, reload, updates, cursor handling, GC and budget exhaustion.
- [x] Verify batch continuation, policy changes, timeouts and lock release.
- [x] Verify compressed values, absent slots, updates, partial writes and JSON fallback.
- [ ] Complete schema compatibility review, including mixed-version replication, before release.

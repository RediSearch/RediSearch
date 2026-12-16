## 1. Field configuration

- [x] Parse and validate the per-field option, expose it in index information and restore it on reload.

## 2. Column lifetime

- [x] Populate columns during indexing, retire old IDs and allow GC while cursors are parked.
- [x] Use only complete columns in the KNN planner and preserve the postings fallback.

- [x] Keep independent vector-aligned columns consistent on insertion, replacement, relabel and deletion.
- [x] Score only matching slots in eligible FLAT scans and retain the regular iterator for fallback.

## 3. Verification

- [x] Add tests for field selection, reload, updates, cursor handling, GC and budget exhaustion.
- [ ] Complete schema compatibility review, including mixed-version replication, before release.

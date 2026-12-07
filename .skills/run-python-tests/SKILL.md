---
name: run-python-tests
description: Run Python end-to-end tests after build and Rust tests pass. Use to verify behavioral changes.
---

# Run Python Tests

`$ARGUMENTS`: empty for all, `<file>` for a module, space-separated files, or `<file>:<test>` for one function. Omit `.py` from names under `tests/pytests/`.

```bash
./build.sh RUN_PYTEST ENABLE_ASSERT=1 TEST_TIMEOUT=20
# Optional: TEST="test_crash test_gc" or TEST="test_crash:test_query_thread_crash"
```

Always start with `TEST_TIMEOUT=20`. For timed-out tests relevant to the change, rerun only those with `TEST_TIMEOUT` omitted (default 300 seconds); if relevance is unclear, ask whether to rerun them.

Report passed/failed/skipped counts. For each failure include Python-side error, the runner-reported log path under `tests/pytests/logs` (relative to repo), and server stack: Rust panic + backtrace from `# search_rust_backtrace`, or just the C backtrace for a C crash. Log names change each run; use the path printed by that run.

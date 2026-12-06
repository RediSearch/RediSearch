---
name: change-hygiene
description: Keep a change minimal and non-duplicating — search for an existing helper before adding one, keep one source of truth, delete what the change makes dead, keep hot paths lean, and keep the PR to its stated purpose. Use while writing any C, Rust, Python, CI or skill change, and as review criteria.
---

# Change hygiene

Together these were the most common review corrections: 59 threads across 48 PRs on
duplicating something that already exists, 33 on dead or redundant code, 30 on hot-path waste,
16 on duplicated state. Agents see only the files they open, so they re-create what exists
elsewhere. The fix is to search first.

## Before adding anything

1. **Search for an existing helper, constant, type or mechanism first, and reuse it.**
   Examples of things reviewers had to point out: `rs_timersub`/`rs_timer_ms` for timespec math,
   `AC_GetSlice`, `MRIterator_GetPrivateData`, `SharedValue::new_array`, the safe dict wrapper,
   `ThinVec::has_allocated`, `common.py`'s `waitForRdbSaveToFinish`, gtest `ExitedWithCode`,
   `sbin/get-platform`, `check_min_version`. Grep `src/`, `src/redisearch_rs/`,
   `tests/pytests/common.py` and `.install/` for the behavior, not just the name.
   (PRs 10107, 10615, 10066, 12315, 11475, 11791, 8077, 10133, 10073, 10518, 10205, 12372, 12314)
2. **Extend an existing mechanism instead of adding a parallel API.** Reuse VecSim's opaque
   timeout callback, the allocator-callback pattern of the disk API, and the existing debug
   command. (PRs 12379, 10578, 11921, 12356)
3. **When porting, use the Rust implementation that already exists** (`rqe_wildcard`,
   `rqe_core::FieldIndex`) and reference C constants through the ffi bindings rather than
   redeclaring them. (PRs 10748, 11606, 12032, 10326, 10879)
4. **Paths that must agree share one helper.** GC snapshot and scan used separate run selection
   and diverged; two tag walks had already diverged on null posting lists.
   (PRs 12032, 12034, 12086, 10548, 10032, 10740)

## One source of truth

5. **When a new field supersedes an old one, delete the old one in the same PR.** Don't keep
   `AREQ.cursor_id` next to `cursorInfo.id`. (PRs 10877, 12048, 10204, 10336, 10107)
6. **Derive counts from the owning structure** (`nkeys`, `specDict_g`) instead of keeping a
   parallel counter. (PRs 10536, 11364)
7. **Don't take a parameter the callee can derive** from data it already has. Callers will pass
   inconsistent values. (PRs 11069, 10561, 12388)

## Delete what the change makes dead

8. **Remove fields with no reader, parameters that are always zero, switch cases for events no
   longer subscribed, functions with no caller, and flags with no supported off-state.**
   (PRs 10561, 12079, 12295, 11791, 11874, 11575, 11287, 10450, 10376, 11794)
9. **Remove checks that a compile-time guarantee or an upstream check already covers.**
   (PRs 10118, 10204, 11525, 9602, 11069, 10900)
10. **Keep test-only code out of production.** Use `#[cfg(test)]` or a test feature in Rust, no
    `#ifdef REDISEARCH_UNIT_TESTS` branches in C, and name debug-only C functions with a `Debug`
    infix. (PRs 9447, 11051, 11364, 10961)

## Hot paths

Query, GC, reducer and indexing loops run per document or per row.

11. **Decide per-pipeline capabilities once, at construction**, not on every `Next()`.
    (PRs 12354, 11556)
12. **Hoist loop-invariant branches; don't recompute per record, rescan, or iterate twice.**
    Reuse the value you already hold. (PRs 9976, 11662, 12086, 11990, 10261, 10961, 10536, 12638, 10981)
13. **Gate per-document work behind a cheap check** before calling FFI or allocating a job.
    (PRs 9600, 10561)
14. **Back every performance claim with a benchmark of that change alone, including the adverse
    case.** One bundled "optimization" shrank to two attributes once measured.
    (PRs 11990, 12086, 10263, 12030, 12070, 11691)

## Scope and traceability

15. **Keep the PR to its stated change.** Move self-contained fixes to their own PR, and don't
    carry formatting or line-ending churn. (PRs 10107, 10561, 11364, plus 11 more)
16. **No Jira ticket IDs anywhere in source, comments, TODOs or test names.** Describe the
    behavior, and for a TODO say what condition ends it. The ticket belongs in the PR and commit
    message. (PRs 10337, 10370, 10190, 10338, 10251, 10731, 11852)

## Enforcement

| Rule | Level | Mechanism | Matches when written |
|---|---|---|---|
| 1, 2, 3, 4 | docs (+ static analysis aid) | Discoverability can't be linted. A clone detector (jscpd) on the diff can flag candidates; a test asserting Rust string constants equal the C ones closes the drift case | — |
| 5, 6 | architecture | Remove the old field, or put it behind one accessor, so a second copy can't exist; bundle arrays with their count in one type | — |
| 7 | docs | Needs knowing what is derivable | — |
| 8, 9 | static analysis | `-Wunused-function -Wunused-parameter -Wunused-but-set-variable` as errors in C; rustc `dead_code`; a script listing struct fields and function-pointer fields with no reader | — |
| 10 | static analysis | **Enforced (C):** check `unit-test-ifdef`. Rust: `unreachable_pub` in a non-test build, proposed | 0 |
| 11, 12, 13 | test | A unit test asserting the decision is made once, for example the threshold field stays zero on a RAM root; `/run-rust-benchmarks` for the rest | — |
| 14 | docs | PR template field for benchmark numbers on perf-motivated changes | — |
| 15 | docs | Covered by `commit-guidelines`; no mechanical check | — |
| 16 | static analysis | **Enforced on added lines:** checks `ticket-id` (`src/`, `tests/`) and `ticket-test-name` | 50 in src, 79 test names, left as they are |

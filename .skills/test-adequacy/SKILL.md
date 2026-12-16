---
name: test-adequacy
description: Decide whether a test actually proves the change — modes covered, exact oracle, a witness that the path ran, deterministic timing, real cross-shard placement, and a red run with the fix reverted. Use when writing or reviewing tests in any language (flow, C++, Rust); complements write-flow-tests and write-rust-tests, which cover mechanics.
---

# Test adequacy

Reviewers asked for these in 112 threads across 87 PRs. The recurring failure is a test that
passes without proving anything: it passes on master too, passes if both paths break the same
way, or passes because a timer fired late.

## Does it test the change?

1. **Revert the fix and watch the test fail before calling it a regression test.** Say in the
   PR that you did. Reviewers repeatedly found new tests that pass on master: the input missed
   the bug, or the asserted error came from a later check.
   (PRs 10071, 10543, 10870, 11273, 12048)
2. **Assert a witness that the code path ran**, not only the end state. That means a counter, an
   FT.PROFILE field or a log marker. Silent fallbacks produce the same final result: delete plus
   insert instead of relabel, swapdb instead of diskless load, a background free.
   (PRs 9014, 10870, 11795, 11928)
3. **Pin exact expected values.** `.noError()`, parity between two code paths, and comparing only
   keys are not enough. Seed rows the filter must reject, and assert every cursor read's total.
   (PRs 9014, 9913, 10112, 10151, 11928)
4. **Assert what the name claims, and keep it valid across retunes.** Derive thresholds from the
   constant, match the specific error variant, and don't test states production can't reach.
   (PRs 10981, 8076, 12566, 10590)
5. **Don't assert an iteration order unless it is a documented contract.** Compare as sets or
   sort first. (PRs 10227, 11023)

## Does it cover what the diff touches?

6. **Cover every mode or branch the diff touches.** That includes JSON next to hash, Flex next
   to RAM, the public command next to the internal one, HPEXPIRE (stack strings) next to HSET,
   score-sorted next to lex-sorted, case-insensitive and PARAMS tag paths, and multi-value JSON
   paths. (PRs 10073, 10082, 10151, 10543, 10752, 10761, 10900, 11861, 11277)
7. **Cover the error branches too.** In Rust, the mock iterator can make `validate()`/`read()` fail.
   (PRs 10761, 10900, 10758, 11001, 10613)
8. **Test resumable code at its boundaries.** Mutate the structure under the cursor, delete the
   first run or the whole run, and start at a non-zero index. (PRs 12032, 12086)
9. **Use edge inputs:**
   - Strings: interior NUL, 4-byte and ZWJ UTF-8, RTL scripts, and a near-miss negative for
     each positive.
   - Numbers: empty, sign-only, NaN in both orders, ±inf, overflow, ties.
   - Arguments: `LIMIT 1 0`, an explicit FALSE, a missing optional argument.

   Make sure a proptest generator can reach the edge case.
   (PRs 9947, 10753, 11023, 8076, 11661, 11662, 9975, 10109, 10731, 9963, 10469)
10. **When review settles an intended behavior, add a test that pins it.**
    (PRs 10870, 10561, 11270)

## Is it deterministic and honest?

11. **Replace sleeps, timer windows and repro loops with deterministic hooks:** `_FT.DEBUG`
    sync points, `paused_workers`, `CLIENT UNBLOCK`, `GC_WAIT_FOR_JOBS`. Assert setup
    preconditions, such as a cursor id != 0. (PRs 9014, 10228, 10251, 10747, 10774)
12. **Don't loosen a bound, add an `RS_TEST_ENTERPRISE` gate, or patch the test when it exposes a
    real failure.** (PRs 10205, 10228)
13. **In cluster tests, check that the scenario really spans shards.** In the standard split,
    `{s0}` and `{s1}` both land on shard 2, and the coordinator process is also shard 1.
    (PRs 10233, 10771, 11270, 12650)
14. **Justify each skip gate.** Shard-local fixes get `@skip(cluster=True)`; coordinator changes
    run in cluster; add no `redis_less_than` gate the test doesn't need.
    (PRs 10233, 10251, 10394, 11861)
15. **For query-syntax changes, loop DIALECT 1..`set_max_dialect(env)`.** Never hard-code the
    deprecated DIALECT 3. (PRs 10031, 11907, 11993)
16. **Test at the layer that owns the behavior.** Don't build a C++ harness or a debug-command
    test for what a flow test of the real command covers. (PRs 10312, 10354, 11364, 11787, 11852)

## Enforcement

| Rule | Level | Mechanism | Matches when written |
|---|---|---|---|
| 1 | test (process) | `/adversarial-review` runs the new test against the pre-fix commit; a PR-template checkbox. CI can't revert the fix | — |
| 2, 3, 4, 6–10, 12, 14, 16 | docs | Oracle strength and mode coverage are semantic. `/check-flow-coverage` and `/check-rust-coverage` surface uncovered new lines, not missing modes | — |
| 3 | static analysis (partial) | Flag a bare `.noError()` with no later assertion on the same reply | — |
| 4 | types | Make tuning constants `pub(crate)` so tests reference them; an RAII guard for global test state | — |
| 9 | architecture | One shared corpus of tricky strings and numbers, reused across string, trie, RDB and parser tests | — |
| 11 | static analysis | CI grep on **added** lines in `tests/pytests`: `sleep(` and retry loops, pointing to the sync-point helpers | 144 existing (new lines only) |
| 13 | architecture | A `common.py` helper that picks hash tags for N distinct shards via `CLUSTER KEYSLOT` and asserts placement, replacing hand-picked tags | — |
| 15 | static analysis | CI grep on added lines for `'DIALECT', 3` | 165 existing (new lines only) |
| 17 (`write-flow-tests`) | static analysis | CI grep on added lines for `assertTrue(False`, pointing to `env.expect(...).error()` | 53 existing |

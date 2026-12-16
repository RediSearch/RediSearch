---
name: improve-flow-coverage
description: Find and close C flow-coverage gaps using check-flow-coverage and write-flow-tests.
---

# Improve Flow Coverage

`$ARGUMENTS`: one or more C source paths, relative to repo or absolute. Ask if empty; redirect Rust paths to `check-rust-coverage`.

## Step 1: Get the coverage report

Run [`check-flow-coverage`](../check-flow-coverage/SKILL.md) on those paths for a fresh full-suite baseline.

## Step 2: Triage the gaps

Group standard-command-reachable gaps by feature. Present each feature, related line ranges/descriptions, target test file, and proposed new/extended test. Also identify unreachable defensive paths eligible for assertions below. **Ask which testable gaps to address before editing.**

## Step 3: Replace unreachable defensive code with assertions

After selection, replace impossible-condition fallbacks with assertions rather than testing them:
- Prefer `RS_ASSERT(condition)` for invariants; it is debug-only (`ENABLE_ASSERT`).
- Exhaustive switch defaults/fallthroughs and truly impossible paths use `RS_ABORT("reason")`; keep an unreachable return if the compiler needs it.
- Internal guaranteed-non-NULL results and impossible node-type checks qualify; allocation failures do not.
- Use always-on `RS_ASSERT_ALWAYS` sparingly, only where violating an invariant is worse than crashing production. Macros live in `deps/rmutil/rm_assert.h`.
- Retain cleanup/resource-management defensive blocks under `LCOV_EXCL_LINE` or `LCOV_EXCL_START`…`LCOV_EXCL_STOP` when an assertion cannot safely replace them; this includes small fixed-size allocation-failure guards (`malloc`/`calloc`/iterator creation).
- Neither exclude nor replace disk-only (`diskSpec`/`SearchDisk`, tested separately), C-API-only (LLAPI-tested), untested-but-testable, or user-reachable error paths.

Example cleanup exclusion:

```c
if (!it) { // LCOV_EXCL_START — defensive allocation failure
    rm_free(its);
    return NULL;
} // LCOV_EXCL_STOP
```

## Step 4: Write or extend tests

Follow [`write-flow-tests`](../write-flow-tests/SKILL.md) and nearby file patterns for the selected gaps.

## Step 5: Verify coverage improvement

1. If C changed, rebuild `./build.sh COV=1`.
2. Create/print a fresh unique marker (`mktemp /tmp/cov_start_marker.XXXXXX`). Shell variables do not persist: reuse its literal path in later calls.
3. Run added/modified tests **once for both pass/fail and coverage**, allowing at least 300000ms (five minutes) of execution:

   ```bash
   set -o pipefail
   LOG=$(mktemp /tmp/pytest_cov.XXXXXX.log)
   echo "Log: $LOG"
   ./build.sh RUN_PYTEST COV=1 TEST="<test_file>" 2>&1 | tee "$LOG" | tail -80
   ```

   `TEST` accepts `module` or `module.function`, **not a bare function** (interpreted as a file). `COV=1` resets counters, captures baseline and coverage automatically.
4. Require `bin/flow_standalone.info` to exist and be newer than the marker (`test … -nt <marker>`), then remove the marker. If stale/missing, rebuild `COV=1 FORCE` and retry.
5. Re-extract with `check-flow-coverage` step 3, judging **only targeted lines**, not overall coverage from a subset run.
6. Report newly covered lines and remaining gaps. Return to step 2 if substantial gaps remain; note but do not chase just two or three scattered error/edge lines.

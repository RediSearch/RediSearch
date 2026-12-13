---
name: bisect-perf-regression
description: Attribute an end-to-end performance regression between refs to commits using repeated, interleaved cold benchmarks. Use for measurable CI/customer benchmark regressions.
---

# Bisect a performance regression

## Arguments

`$ARGUMENTS`: good/bad refs, reproducible workload/parameters (size, dataset, mode), and expected gap for early stopping. Build a harness if needed.

## Instructions

### 1. Reproduce the gap stably before bisecting

- Restart the server/system per iteration for cold state, round-robin across labels to cancel drift, and report each label's median + CV. Never run all A iterations before B.
- Pin CPU count (e.g. Docker `--cpus=8`) on a quiet Linux host; shared/laptop Docker/CI is generally too noisy for sub-3% deltas.
- Start `N_RUNS=3`, then adapt to maximum per-label CV:
  - ≤1.5%: accept three-run medians.
  - 1.5–2.5%: rerun suspect labels with five runs.
  - 2.5–4%: use eight runs; trust only deltas ≥2 × max CV.
  - >4%: fix noise before bisection; if still >4% at eight runs, increase workload or fix processes/governor/thermal/neighbour-VM noise.
- A real step's median gap exceeds max(3%, 2 × max CV of the pair). Prove endpoints distinguishable before bisecting.

### 2. Bracket with version tags first, then commits

1. Run **all released tags** between endpoints in one interleaved three-run sweep. Choose the largest adjacent jump as `[lo, hi]`.
2. Within it, sweep evenly spaced first-parent code-touching commits (`src/*`, `deps/*` or relevant subtrees), skipping pure CI/docs/vendoring. Include both endpoints; escalate runs per CV.
3. Recurse on the largest adjacent step until one commit remains or the interval falls below noise.

### 3. Watch for compounding / multi-step regressions

Print the **full ladder with adjacent deltas**, not just endpoints; preserve separate/compounding steps.

### 3a. Isolating residuals with the "fix-on-commit" technique

If an in-flight fix neutralizes a dominant known cost, apply it atop **every** historical commit measured (`fix-on-<sha>` branches), build/bench identically, and examine residual steps. If signatures/context shift, use an idempotent marker-detecting injector locating the function by signature regex, balancing braces and inserting at a known anchor; do not rely on ambiguous static `git apply` context/`--ignore-whitespace`.

### 4. Confirm the offender

- Read its diff for a plausible cost (syscalls, allocations, FFI calls).
- Run `[<commit>^, <commit>]`: start at five iterations, escalate to eight if max CV >2.5%. Require a delta matching the ladder step within 2 × max CV.
- Where possible, revert only that commit atop `<bad>` and confirm a return to `<lo>` performance.

### 5. Honest reporting

Report endpoint medians/CV, full ladder/adjacent percentages, implicated commits (short SHA, PR link, title, author), confirmation-pair numbers, a one-line diff-grounded cause **hypothesis**, and residual gap/noise floor plus evidence needed to attribute it. Do not round, collapse steps into one cause, or skip confirmation.

## Common pitfalls

- Prebuild **all** artifacts before timing (pulls/compiler warm-up otherwise pollute the first run).
- Run each label against the runtime/base image it was compiled for; bypass auto-loading entrypoints so only the intended component loads.
- Wrap historical builds in a script applying per-tag compatibility patches/toolchain pins when newer host/compiler/library APIs require them.

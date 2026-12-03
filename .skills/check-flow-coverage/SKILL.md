---
name: check-flow-coverage
description: Check which C source lines are not covered by Python flow tests. Use this when you want to ensure your C code changes are exercised by end-to-end Python tests. For Rust coverage, use /check-rust-coverage instead.
---

# Check Flow Coverage

## Arguments
- `<path>`: Path to a C source file.
- `<path 1> <path 2>`: Multiple C source file paths.

Paths can be relative to the repository root. E.g. `src/module.c` or `src/query.c`.

Arguments provided: `$ARGUMENTS`

## Instructions

If no arguments were provided (`$ARGUMENTS` is empty), stop and ask the user to provide one or
more source file paths. Example usage: `/check-flow-coverage src/module.c src/query.c`

If the user provides a Rust file path (e.g., under `src/redisearch_rs/`), stop and redirect
them to use `/check-rust-coverage` instead — this skill's gcov/lcov pipeline does not capture
Rust coverage data.

Follow these steps in order.

### Step 1: Ensure a coverage build exists

Always create a unique freshness marker, even when no rebuild is needed:

```bash
COV_MARKER=$(mktemp /tmp/cov_start_marker.XXXXXX)
echo "Using marker: $COV_MARKER"
```

Reuse the printed **literal** path across calls; shell variables do not persist. Use platform-independent globs to check both module and instrumentation:

```bash
ls bin/*-debug-cov/search-community/redisearch.so 2>/dev/null && \
find bin/*-debug-cov -name '*.gcno' -print -quit 2>/dev/null
```

If the `.so` or `.gcno` instrumentation is missing, rebuild. Save output per root *Running Expensive Commands*:

```bash
set -o pipefail
./build.sh COV=1 FORCE 2>&1 | tee /tmp/build_cov.log | tail -20
```

This compiles C code with `--coverage` (gcov). The build flavor is `debug-cov` and artifacts
go under `bin/<platform>-debug-cov/`.

### Step 2: Run Python tests with coverage

Run the **full suite**, never `TEST=...` or a pre-existing report. Allow at least 600000ms (ten minutes) of execution. `COV=1` resets counters/captures baseline via `prepare_coverage_capture`, then captures coverage even if tests fail; no manual lcov preparation is needed. Retain step 1's marker.

```bash
PYTEST_LOG=$(mktemp /tmp/pytest_cov.XXXXXX.log)
echo "Using log: $PYTEST_LOG"
set -o pipefail
./build.sh RUN_PYTEST COV=1 2>&1 | tee "$PYTEST_LOG" | tail -80
```

After the run, verify that the coverage file was produced **and** is newer than the start
marker. Substitute the literal marker path from Step 1:

```bash
if [ -f bin/flow_standalone.info ] && [ bin/flow_standalone.info -nt /tmp/cov_start_marker.XXXXXX ]; then
    echo "FRESH — coverage file updated successfully"
    ls -la bin/flow_standalone.info
else
    echo "STALE or MISSING — coverage capture failed"
    ls -la bin/flow_standalone.info 2>/dev/null || echo "File does not exist"
fi
rm -f /tmp/cov_start_marker.XXXXXX
```

If the file is stale or missing, the coverage build may not be instrumented correctly —
go back to Step 1 and rebuild with `COV=1 FORCE`.

### Step 3: Extract uncovered lines for target files

Parse the lcov info file to find coverage data for the target files:

```bash
python3 -c "
import sys, os

info_file = 'bin/flow_standalone.info'
if not os.path.exists(info_file):
    print(f'Error: {info_file} not found. Run Step 2 first to generate coverage data.')
    sys.exit(1)
target_files = sys.argv[1:]

repo_root = os.getcwd()
targets = []
for t in target_files:
    if os.path.isabs(t):
        targets.append(os.path.realpath(t))
    else:
        targets.append(os.path.realpath(os.path.join(repo_root, t)))

with open(info_file) as f:
    lines = f.readlines()

target_set = set(targets)
current_file = None
current_real = None
uncovered = {}
file_stats = {}

for line in lines:
    line = line.strip()
    if line.startswith('SF:'):
        current_file = line[3:]
        current_real = os.path.realpath(current_file)
    elif line.startswith('DA:') and current_real in target_set:
        parts = line[3:].split(',')
        line_no = int(parts[0])
        hit_count = int(parts[1])
        target = current_real
        if target not in uncovered:
            uncovered[target] = []
            file_stats[target] = [0, 0]
        file_stats[target][1] += 1
        if hit_count == 0:
            uncovered[target].append(line_no)
        else:
            file_stats[target][0] += 1

for target in targets:
    if target in uncovered:
        covered, total = file_stats[target]
        pct = (covered / total * 100) if total > 0 else 0
        print(f'\n=== {target} ({covered}/{total} lines covered, {pct:.1f}%) ===')
        if uncovered[target]:
            nums = sorted(uncovered[target])
            ranges = []
            start = nums[0]
            end = nums[0]
            for n in nums[1:]:
                if n == end + 1:
                    end = n
                else:
                    ranges.append((start, end))
                    start = n
                    end = n
            ranges.append((start, end))
            for s, e in ranges:
                if s == e:
                    print(f'  Line {s}')
                else:
                    print(f'  Lines {s}-{e}')
        else:
            print('  Fully covered!')
    else:
        print(f'\n=== {target} ===')
        print('  No coverage data found. Ensure the file is compiled into the module.')
" $ARGUMENTS
```

### Step 4: Read the uncovered lines

Read all uncovered source ranges for path context. For scattered gaps, read 500–800-line contiguous sections rather than many tiny reads; files over ~1500 lines need 2–4 chunks.

### Step 5: Classify and report coverage gaps

Based on the uncovered code paths, classify each gap into one of these categories:

1. **Non-testable gaps** — silently discard these without presenting them to the user:
   - **Disk-only**: Code behind `diskSpec`/`SearchDisk` checks — requires disk indexing enabled.
   - **API-only**: Code reachable only through the C module API, not through any `FT.*`
     command syntax. Tested by C++ LLAPI unit tests instead.
   - **Unreachable defensive code**: Dead code, abort branches, allocation-failure guards,
     exhaustive switch default/fallthrough arms that exist only for compiler completeness.

2. **Testable gaps** — code paths reachable via standard Redis commands
   (`FT.CREATE`, `FT.SEARCH`, `FT.AGGREGATE`, `FT.EXPLAIN`, etc.) in Python flow tests.

**Present the testable coverage gaps to the user** as a structured report, grouped by
feature or logical area. Many uncovered lines belong to the same feature spread across
multiple functions (e.g., creation, evaluation, freeing, and debug-dump of a single query
node type). Grouping them helps the user see the full picture.

For each group, include:
- Feature/area name (e.g., "Geometry queries", "Tag prefix edge cases")
- All related line ranges under that feature, with brief descriptions
- Which test file would be the natural home for new tests

This skill is **analysis only** — do not write tests or modify source code. If the user
wants to improve coverage, direct them to `/improve-flow-coverage`.

## Notes

- LTO is disabled in coverage builds.
- Coverage data only tracks C source code under `src/` and `deps/thpool/`. Test files under `tests/` are excluded.

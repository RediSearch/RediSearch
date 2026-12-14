---
name: planning
description: Plans a RediSearch C-to-Rust port. Load before investigating the module or recording its plan.
---

# Plan the port

Load `port-c-module`, `rust-review`, `rust-docs-guidelines`, `rust-tests-guidelines`, `check-flow-coverage`, `improve-flow-coverage` and `write-flow-tests`, once each. The plugin and planned checks replace `open-pr`, `adversarial-review`, `verify`, `build`, `lint` and `run-*` skills during this job.

Read the module, callers and tests. Before `port_plan`, measure the module's `.c` files with `check-flow-coverage`. Follow `improve-flow-coverage` without asking which gaps to address: test every testable gap through observable command results, and assert unreachable defensive paths or use LCOV exclusions where they free resources. Leave disk-only, API-only, cluster and coordinator paths unchanged: standalone coverage cannot establish that they are unreachable. The coverage stage changes no reachable behavior.

## Record with `port_plan`

The plan is the plugin record, not a file. Supply these fields:

- `repository`: `owner/name`; `remote`: publication remote; `baseBranch`: target branch; `branchPrefix`: a module-based name, not a person's. Stage branches are `<branchPrefix>-<stage>`. Once PRs exist these publication coordinates are fixed.
- `module`: C sources and headers the swap deletes. List only the module's own headers; a module whose functions a shared header such as `redisearch.h` declares lists just its sources.
- `contract`: `{ behavior, tests: [{ path, name, stage }] }` entries naming caller-visible behavior. Tests must exist from their cited stage onward and run in claims that rely on them. Put each test where it will stay; existing tests cite the earliest stage, except as follows. Coverage tests pin C behavior and cite `coverage`. The pure crate implements every behavior, so each item also cites a test at exactly `rust` in the pure crate that stage's `paths` name, even one that already exists. The FFI crate may only convert between C and Rust types, errors and status codes included, check pointers, read globals and configuration to pass them as arguments, own and free resources, hold a pure-crate value between callbacks, and write outputs. Positions, counters, option and threshold decisions, and calls into other crates' logic are behavior. Contract items an amendment leaves unchanged keep the rules they were admitted under, unless it changes the `rust` stage's `paths`. Add `boundary`, with the reason, only to an item that the C ABI alone can observe, such as a struct layout, a callback or which allocator frees a buffer; its tests may then live in the FFI crate.
- `divergences`: `{ behavior, c, rust, why, test: { path, name, stage } }` entries. An empty list promises indistinguishable behavior. A divergence's test shows Rust behavior and cites `rust` or later. Every PR presents divergences for human review; behavior outside the contract may change only when recorded here too.
- `symbols`: every function declared by the module's headers, or, without them, defined non-static by its sources, as `{ c, rust }` or `{ c, retired }`. A Rust replacement is exported under the original C name. Retired functions must disappear from generated headers. Retire test-only APIs and migrate their needed tests to Rust instead of exporting them.
- `replacedTests`: every C/C++ test deleted by the swap, as `{ path, name, by: { path, name } }`; `by` identifies a contract or divergence test. Use `Suite.name` for gtests and the registered function name for C tests. Only the swap deletes C tests, only listed tests may go, and their files belong in swap paths. Use an empty list if none go.
- `structure`: shared structure, dependencies and stage handoffs; `interfaces`: names, types, ownership and signatures the swap relies on.
- `stages`: `coverage`, `rust`, `swap`, each with `deliverable`, `paths`, `checks`, `title`, `body`. Each changed crate gets its own path; do not use a directory spanning crates. Generated headers and lock files need no path. PR bodies use `.github/pull_request_template.md` with the applicable release-notes box selected.

Name tests after behavior, not artifacts such as `contract`, `ABI`, `boundary` or `compat`.

`coverage` adds flow tests, assertions and exclusions. If there is no coverage gap, cite no new coverage-stage tests and claim the base revision; the plugin skips the stage and stacks Rust onto the target branch. `rust` and `swap` deliver the Rust and swap PRs described by `port-c-module`. `rust` writes the whole pure crate, so reviewers read it in one PR; the swap's paths may name that crate's tests and benches, never the crate itself.

## Planned checks

`checks` is an array of cost-ordered groups of `{ kind, command }` checks. Put cheap formatting and lint checks first, tests and mutants next, Miri later, and benchmarks alone last. Checks run sequentially; every check in a group runs, then the plugin stops if that group failed. Commands run from the workspace root with `CLAIM_BASE` and `CLAIM_CANDIDATE`; chain commands with `&&` so a failure cannot be hidden. Make them match CI as `port-c-module`'s verification guidance describes.

- `test`: Rust tests for touched crates and Python/C tests cited by the contract. Coverage runs the full flow suite with `./build.sh RUN_PYTEST COV=1`, without `TEST=` or `QUICK=1`; add `./build.sh RUN_UNIT_TESTS DEBUG=1` if assertions guard paths C unit tests reach. Coverage has no other check. Later stages run the cited flow tests with `TEST=`; only coverage measures flow coverage. Rust still leaves C serving commands.
- `miri` in Rust and swap: tests of every added or changed crate, using the nightly pinned by `.rust-nightly`, as CI does. Commands name the pinned runner and package selections, never a thread count: the plugin sets parallelism through `NEXTEST_TEST_THREADS`. Make fixtures efficient under Miri; do not suppress slow tests or override parallelism to evade the check. If every test needs foreign C that Miri cannot execute, exclude them with `cfg(not(miri))`, explain that in the plan, and opt into an empty suite with `--no-tests=pass` in a check of its own. That run must still report a nextest summary, skip no tests, be the command's only nextest run, and select packages only with `-p`.
- `mutants` in Rust, and in swap when it adds Rust beyond `unsafe extern` exports: use the claim revisions as the diff range. A run finding no mutants supplies no coverage.
- `lint`: `make lint && make fmt CHECK=1`, plus `cargo hakari generate --diff` and `cargo hakari manage-deps --dry-run` in the Cargo workspace.
- `bench` in Rust: every benchmark in `<module>_bencher`, with matching `c` and `rust` functions for each group. Keep Criterion's default output path. Avoid regressions against C; use measurements, not the acceptance boundary, to guide optimization, and load `rust-port:profiling` to find the cause of a slow group. Swap deletes the C functions and linking, keeping the Rust benchmarks.

## Design review and amendments

`port_plan` waits while reviewers challenge ownership, placement, interfaces and justified deferrals. Their findings block the stage they name. Fix them in that stage or amend the plan; reviewers reassess it and findings they no longer raise close. A reviewed design is not proof that its implementation is correct.

Amend with `port_amend({ reason, header?, stages? })` when the work reveals a missing path, broken command or misplaced test. `header` contains every plan field except `stages`; each supplied header or stage replaces that part completely. The plugin records the reason and amendment on the PRs, preserves admissions before the earliest changed part, and tells you which stages need claiming again. Do not weaken checks, cite fewer tests or amend merely to erase review constraints.

---
name: verify
description: Verify changes before committing or opening a PR, including bootstrap/dependency lifecycle checks when prerequisites change.
---

# Verify

For prerequisites/toolchains/CI provisioning/`.install/` changes, first follow [`build` § Bootstrap and Dependency Changes](../build/SKILL.md#bootstrap-and-dependency-changes).

## C changes

Run in order:

```bash
./build.sh
./build.sh RUN_UNIT_TESTS ENABLE_ASSERT=1
```

Use [`run-c-unit-tests`](../run-c-unit-tests/SKILL.md) for selection and VecSim requirements: vector changes also need `make vecsim-tests`; optional SVS guards need enabled and `USE_SVS=OFF` builds.

For command handlers/query execution/indexing/RDB changes, run `./build.sh RUN_PYTEST ENABLE_ASSERT=1`. For memory changes, ASan is recommended: `./build.sh RUN_UNIT_TESTS SAN=address`; claimed safety fixes also need the executed before/after repro below.

For `src/coord/` (including hybrid/rmr) changes, run the full three-shard suite:

```bash
./build.sh RUN_PYTEST ENABLE_ASSERT=1 REDIS_STANDALONE=0 SHARDS=3
```

## Rust changes

Run in order, fixing errors/warnings/formatting (`make fmt`) before proceeding:

```bash
make fmt CHECK=1
make lint
./build.sh
cargo nextest run --manifest-path src/redisearch_rs/Cargo.toml
```

If both languages changed, run both sets. Significant changes in either require `./build.sh RUN_PYTEST ENABLE_ASSERT=1`. To demonstrate real-server behavior or reproduce a report manually, use [`drive-redisearch`](../drive-redisearch/SKILL.md).

## Memory-safety fixes (either language)

An OOB/UAF/etc. fix requires an **executed** sanitizer repro on unchanged code (expected report) and the same case clean after the fix, not a predicted report.

- C: extract `git show HEAD:src/<file>.c` for an uncommitted fix, or `<fix-commit>^:src/<file>.c` for a committed one. Compile the repro against it with `clang -fsanitize=address -g -O0`; supply include paths/minimal stubs for heavyweight dependencies (`rm_malloc`, `RS_ABORT`, module headers). Extract changed headers/macros/inlines at the **same pre-fix revision**, never mix old C with fixed headers. For more than a few dependencies, use a pre-fix worktree.
- Rust: use a pre-fix tree (Cargo builds the whole crate), not merely Miri on the current fixed checkout. For example `git worktree add --detach <prefix-tree> HEAD` or `<fix-commit>^`. Copy only any newly added regression test into it. Run `cargo +nightly miri test --manifest-path <prefix-tree>/src/redisearch_rs/Cargo.toml -p <crate>`; use ASan for cases Miri cannot reach (FFI/foreign memory). Compare with the fixed checkout; remove the temporary worktree via `git worktree remove --force <prefix-tree>`.

## Quick Verification

Minor Rust-only:

```bash
(cd src/redisearch_rs && cargo fmt --check && cargo clippy --all-targets && cargo nextest run)
```

Minor C-only: `./build.sh && ./build.sh RUN_UNIT_TESTS ENABLE_ASSERT=1`.

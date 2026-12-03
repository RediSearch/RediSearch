---
name: build
description: Build and validate RediSearch after code, dependency, bootstrap, toolchain, or build-system changes. Use before end-to-end tests and whenever build or test prerequisites change.
---

# Build Skill

## Instructions

### Local sccache Environment
Enable installed sccache for C/C++ and Rust in the **same shell invocation** as the build. This is Bash/POSIX; on native Windows use Git Bash/WSL or equivalent environment settings.
```bash
if command -v sccache >/dev/null 2>&1; then
  repo_root="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
  repo_parent="$(cd "$repo_root/.." && pwd)"
  export SCCACHE_CACHE_SIZE="${SCCACHE_CACHE_SIZE:-30G}"
  export SCCACHE_BASEDIRS="${SCCACHE_BASEDIRS:-$repo_parent}"
  if SCCACHE_PROBE_OUTPUT="$(sccache --show-stats 2>&1)"; then
    export RUSTC_WRAPPER="${RUSTC_WRAPPER:-sccache}"
  else
    echo "WARNING: sccache server failed to start; building Rust without sccache" >&2
    echo "$SCCACHE_PROBE_OUTPUT" >&2
    case "${RUSTC_WRAPPER-}" in
      sccache|*/sccache) unset RUSTC_WRAPPER ;;
    esac
  fi
fi
```
`build.sh` sets CMake's C/C++ wrapper; `RUSTC_WRAPPER` adds Rust. The parent-directory base normalizes sibling worktrees; override for worktrees elsewhere using sccache's OS-specific separator for multiple bases.

If verifying cache use, run:
```bash
sccache --show-stats
```
Check `Base directories`/`Max cache size` match exports. If stale, restart once after exporting, **only if no other build may be active**:
```bash
sccache --stop-server || true
sccache --start-server
```

Set `CARGO_INCREMENTAL=0` only to improve Rust cache reuse across clean worktrees, not by default for local iteration.

### Bootstrap and Dependency Changes

When changing `.install/`, bootstrap targets, tool versions, CI provisioning, or build/test
dependencies, inspect the canonical behavior in [`Makefile`](../../Makefile), the
[installer entrypoint](../../.install/install_script.sh), and the
[shared dependency-mode helpers](../../.install/deps_lib.sh). Do not restate their package or
platform logic in this skill.

Consider every affected lifecycle mode: dependency reporting, dry-run, real bootstrap, normal
and feature-gated builds, and the test target that consumes the dependency. Validate that
non-mutating modes remain non-mutating, dry-run output is shell-valid, and real bootstrap leaves
the subsequent build and relevant tests usable. For versioned dependencies, cover missing,
outdated, and sufficient states on the supported platforms where behavior differs.

Use a disposable environment for installation and version-state checks. `make bootstrap` may
modify the system or invoke `sudo`, so run it only when authorized. Prefer the narrowest test
target that exercises the dependency; reserve `make test` for changes that can affect all test
families.

### Full Build (C + Rust)
```bash
./build.sh
```
Use this when you modified C code, or when building for the first time.

### Debug Build (recommended for development)
```bash
./build.sh DEBUG=1
```
Enables debug symbols and additional assertions. Use this when developing or debugging.

### Rust-Only Build (faster iteration)
```bash
cargo build --manifest-path src/redisearch_rs/Cargo.toml
```
Only use after the C code has been built at least **once** with `./build.sh`.
If you update C code, run `./build.sh` again before the Rust-only build.

### Build with Tests
```bash
./build.sh TESTS
```
Compiles test binaries (C/C++ unit tests) alongside the module. Required before
running individual test binaries directly (e.g., `rstest --gtest_filter=...`).

### If Build Fails

Check C includes/pointer types/implicit declarations (warnings promoted to errors), or Rust FFI signature mismatches after C-header changes. Fix and rebuild.

## Clean Build

If you encounter strange build errors (stale artifacts, CMake cache issues):
```bash
./build.sh FORCE
```

For Rust only:
```bash
(cd src/redisearch_rs && cargo clean && cargo build)   # subshell keeps clean+build co-located
```

### VecSim component tooling

VecSim is in-tree under `src/vecsim`; build the Search module normally to verify
its integration. Component units are covered by
[/run-c-unit-tests](../run-c-unit-tests/SKILL.md). `make vecsim-python` builds the
optional developer bindings; it is not required for the shipped module or C++
benchmarks. Dataset-backed benchmarks use `make vecsim-benchmark-data
BM_FILTER=<suite>` followed by `make vecsim-benchmarks BM_FILTER=<suite>`;
see [the benchmark guide](../../docs/vecsim/benchmarks.md).

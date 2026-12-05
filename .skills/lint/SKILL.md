---
name: lint
description: Check formatting and code quality before committing changes.
---

# Lint

## C Code

Run `clang-format --dry-run -Werror <modified .c/.h files>`; fix failures with `clang-format -i <files>`. Then `./build.sh` checks compiler warnings promoted to errors (notably pointer types and implicit declarations).

## VecSim formatting

Preserve scoped four-space `.clang-format` files, including relocated tests/benchmarks. `make vecsim-format` checks; `make vecsim-format FIX=1` fixes. Use **18.1.8** (`CLANG_FORMAT` may point to it), never root Search formatting or a newer formatter.

## Rust Code

Run `make lint`, fix Clippy errors/warnings, then `make fmt CHECK=1` (`make fmt` to fix). Add missing licenses with `(cd src/redisearch_rs && cargo license-fix)`; this custom subcommand has no `--manifest-path`. Follow root Rust rules for safety comments/lint suppressions.

Quick Rust-only lint: `cargo clippy --manifest-path src/redisearch_rs/Cargo.toml --all-targets --all-features`.

---
name: run-rust-tests
description: Run Rust tests after changing Rust code, selecting affected crates by default.
---

# Run Rust Tests

`$ARGUMENTS`: `all`, `<crate>`, or `<crate> <test>`. With no arguments, inspect `git status`/`git diff --name-only` under `src/redisearch_rs/`, map files to crates, and select every affected crate. If none changed or the mapping is unclear, run all.

```bash
cargo nextest run --manifest-path src/redisearch_rs/Cargo.toml # all
# Add -p <crate> (repeat for multiple crates), then an optional <test> filter.
cargo +nightly miri test --manifest-path src/redisearch_rs/Cargo.toml # UB checks
```

Diagnose failures, fix the code/tests and rerun to verify.

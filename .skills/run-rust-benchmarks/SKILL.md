---
name: run-rust-benchmarks
description: Benchmark Rust against C during migration to check for performance regressions.
---

# Rust Benchmarks

`$ARGUMENTS`: `<crate> [<bench>]`, e.g. `rqe_iterators_bencher "Iterator - InvertedIndex - Numeric - Read Dense"`.

```bash
cargo bench --manifest-path src/redisearch_rs/Cargo.toml -p <crate> # append optional quoted bench filter
```

Run once, saving output per `AGENTS.md` § *Running Expensive Commands*; extract truncated timings from the log, never rerun merely to recover output. Summarize average Rust/C runtimes. Ask whether the user wants a copyable Markdown table for the PR; if yes, re-emit it in a fenced `markdown` block.

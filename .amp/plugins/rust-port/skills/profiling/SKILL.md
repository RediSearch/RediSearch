---
name: profiling
description: Profiles a benchmark's C and Rust functions to find where Rust spends its time. Load when a bench check is too slow or before arguing that code is kept for speed.
---

# Profile a benchmark

Find the cause in a profile before changing code: compare where the `c` and `rust` functions of the slow group spend their time, then optimize what differs. Never run a profile while `port_claim` runs; profile one benchmark at a time. Write profiles to a scratch directory such as `$(mktemp -d)`, never under `.amp/rust-port/`, and delete them when done: one perf recording can exceed 100 MB.

## Build the benchmark

The benchers link the C release library, so run `./build.sh` first if `cargo bench` reports `Static library not found`. From the Cargo workspace, `cargo bench -p <module>_bencher --no-run` builds without measuring and prints an `Executable benches/<target>.rs (<path>)` line per bench target; `<path>` is relative to the workspace. Pick the one whose `<exe> --bench --list` lists the benchmark. Rust and the linked C both carry debug info, so frames have names and lines.

Run the executable with `--bench --profile-time 5 --exact '<id>'`, where `<id>` is the full benchmark ID that `--list` prints, such as `<group>/rust`. `--exact` keeps a filter from also matching other benchmarks; Criterion then repeats only that function for five seconds, without analysis or iteration counts.

## Count instructions with callgrind

Callgrind works in every orb and counts instructions, which do not vary with machine load:

```sh
valgrind --tool=callgrind --callgrind-out-file="$out/rust.cg" "$exe" --bench --profile-time 5 --exact '<group>/rust'
valgrind --tool=callgrind --callgrind-out-file="$out/c.cg" "$exe" --bench --profile-time 5 --exact '<group>/c'
callgrind_annotate --inclusive=yes --tree=caller "$out/rust.cg" | less
callgrind_annotate --auto=yes "$out/rust.cg" <file.rs> | less
```

Never compare the two files' totals: each run executes as many iterations as fit in the time, and totals include Criterion and the benchmark's setup. Compare the cost of one iteration instead: the inclusive count of the function under test divided by its number of calls, which `--tree=caller` prints beside each caller, such as `(2,063,773x)`. Criterion's `Bencher::iter` often inlines the benchmarked Rust function; then use the first callee that keeps its own frame, such as `<f64 as FromStr>::from_str`, and its call count. Follow its callees to see what Rust does that C does not: allocations, copies, bounds checks in loops, hashing, formatting, dynamic dispatch, or work C does outside the loop. `valgrind --tool=cachegrind --cache-sim=yes` adds cache misses when the instruction counts match but times differ.

## Sample time with perf

When the orb allows `perf_event_open`, perf measures real time, including memory stalls that instruction counts miss. Without hardware counters it samples `task-clock`, which still ranks functions by time:

```sh
perf record -g --call-graph dwarf -o "$out/rust.perf" "$exe" --bench --profile-time 5 --exact '<group>/rust'
perf report -i "$out/rust.perf" --stdio -g none --percent-limit 2
```

`-g none` prints the flat list of functions by share of samples; drop it to see each function's call chains. If perf is missing or reports that it lacks permission, use callgrind; do not change kernel settings.

## Use the result

Change the code the profile points at, rerun `cargo bench -p <module>_bencher -- '<group>'` to confirm the gain, then claim. A profile guides optimization; it is not a file `port_close` can cite. When keeping code for speed, state in the reason what the profile showed, such as the disputed function's share of the benchmark's cost; the plugin still measures the claim itself.

# Reproduce the RAM HNSW AUTO policy

New AUTO combines a fitted initial decision tree, a fitted brute-force latency model, and a runtime switching rule. The fitter regenerates the tree and latency coefficients. The switching rule's thresholds live in the Rust implementation.

## Regenerate the checked-in calibration

Run from the repository root. The reference run used Python 3.12 and NumPy 2.5.5.

```sh
benchmark_dir=scripts/ram_hnsw_auto_benchmark
fit_output=$(mktemp -d)
python3 -m venv "$fit_output/venv"
"$fit_output/venv/bin/python" -m pip install 'numpy==2.5.5'
OPENBLAS_NUM_THREADS=1 "$fit_output/venv/bin/python" "$benchmark_dir/reproduce.py" \
  --output-dir "$fit_output"
diff -u src/redisearch_rs/vector_score_source/src/ram_switch/calibration.rs \
  "$fit_output/calibration.rs"
```

The archive contains the original synthetic timing samples and planner estimates from RediSearch commit `507481a`. It covers 16 shapes, 10,080 filter/K groups, and 70,560 paired query/EF cases. The expected output is depth 4, five split nodes, six leaves, and an empty diff. The fitter also emits `tree.json` with the split thresholds and holdout results and `calibration.json` with the coefficients and held-out prediction ratios. [Training samples](training-samples.csv.gz) · [Fitter](reproduce.py)

## How the fit works

- **Initial tree.** Each query/EF pair compares the mean of three forced `ADHOC_BF` trials with the mean of three forced `BATCHES` trials. The objective is elapsed latency. An unsuccessful trial costs at least the 30,000 ms timeout. The tree uses the planner's estimated matches and estimated matches divided by the vector count. Each split must leave at least 336 paired cases on each side. The fitter tries depths 1 through 4 with one whole index shape held out at a time, selects the shallowest depth within 1% of the best mean latency, then refits on the full matrix. The original search considered additional features. Restricting it to the two runtime inputs reproduces the shipped tree.
- **Brute-force latency model.** The target is the log median of the three successful forced `ADHOC_BF` times in milliseconds. Fit separate Huber-weighted least squares models for TAG, NOT, intersection, and union roots. The coefficient order is intercept, log(vector count / 1M), log(dimension / 128), log(actual filter fraction), and log(K). The model uses actual selectivity for training and a planner- and yield-based estimate at runtime. The JSON report gives the 10th, 50th, and 90th percentiles of predicted divided by measured latency across held-out shapes.

The switch starts considering a restart after two batches and 32 candidates, or after four batches. It uses the larger of recent and cumulative smoothed pass rates, each computed as `(accepted + 1) / (candidates + 2)`, and the lower of recent and cumulative milliseconds per candidate. It uses the estimated fraction directly for a TAG root. For other roots it limits that fraction to `min(estimated_fraction, max(4 × pass_rate, 0.02 × estimated_fraction))`. The brute-force model floors the resulting fraction at 0.001 before taking its log. New AUTO switches when projected remaining BATCHES time exceeds **1.35 × estimated full brute-force time + 0.10 ms**. These observation gates, smoothing terms, and switch margins are hand-set parameters. Change them in the switch implementation and assess them with a paired replay. [Runtime switch](../../src/redisearch_rs/vector_score_source/src/ram_switch.rs)

## Refresh the training measurements

1. Build in-memory FLOAT32 cosine HNSW indexes with M=16 and EF_CONSTRUCTION=96. The reference matrix crosses 1M, 10M, 25M, and 50M vectors with 128D, 256D, 512D, and 1024D. Use fully indexed, stable graphs and run both forced policies on the same graph, query vectors, and filters.
2. Cross global selectivity of 0.1%, 1%, 10%, 25%, 50%, 90%, and 99% with near, far, and independent filter favor. For each group use single TAG, NOT, two-term AND, two-term OR, two-term XOR, and three-term odd parity. Confirm that the six predicates return the same eligible set within a favor/selectivity group. Run each predicate at K of 1, 5, 10, 50, and 100. Time one forced `ADHOC_BF` action and forced `BATCHES` at EF_RUNTIME of 8, 16, 32, 64, 128, 256, and 512. Repeat each action three times, serialize requests, and rotate action order. Record wall time in milliseconds, including elapsed time for failures.
3. Record the planner estimate separately from actual selectivity. In a build of this PR, an eligible New AUTO query's `FT.PROFILE` reports `RAM tree estimated matches`. Collect that profile separately from the timed attempts. The historical archive reconstructed the estimate from term posting counts using the planner rules at its benchmark revision.
4. Write one CSV row per shape, favor, selectivity, filter form, K, policy, and EF setting, using the header below. Set `favor` to `near`, `far`, or `independent`. Use a fraction for `selectivity`, such as `0.001` for 0.1%. Use `single`, `not`, `and2`, `or2`, `xor2`, and `xor3` for `form`. Leave `ef_runtime` empty for `ADHOC_BF`. Trial statuses are `ok`, `timeout`, `socket_timeout`, and `incomplete`. Brute-force calibration requires three successful brute-force trials per group.

```csv
n,dim,favor,selectivity,form,k,estimated_matches,policy,ef_runtime,ms_1,status_1,ms_2,status_2,ms_3,status_3
```

The reference fixture used NumPy seed `736741`, blocks of 1,000 documents with one occurrence per rank, and Gaussian FLOAT32 vectors. It shifted one query-axis coordinate by `4 × (0.5 − (rank + 0.5) / 1000)`. Near and far filters used the low and high ends of those ranks. Independent filters used a separate rank permutation. Selectivity and favor describe the synthetic membership rules. The archived timings are the inputs for exact regeneration.

With redis-py, a timed batches request has this form. Use the same arguments with `HYBRID_POLICY ADHOC_BF` and omit `EF_RUNTIME` for the brute-force action.

```python
query = f"({predicate})=>[KNN {k} @v $q HYBRID_POLICY BATCHES EF_RUNTIME {ef} AS dist]"
reply = client.execute_command(
    "FT.SEARCH", index, query, "SORTBY", "dist", "ASC",
    "NOCONTENT", "LIMIT", 0, k, "PARAMS", 2, "q", vector_bytes,
    "DIALECT", 2, "TIMEOUT", 30000,
)
```

## Refit and validate

Pass the refreshed CSV or gzip-compressed CSV to the same fitter.

```sh
OPENBLAS_NUM_THREADS=1 "$fit_output/venv/bin/python" "$benchmark_dir/reproduce.py" \
  --training /path/to/new-measurements.csv.gz --output-dir "$fit_output/refit"
diff -u src/redisearch_rs/vector_score_source/src/ram_switch/calibration.rs \
  "$fit_output/refit/calibration.rs"
```

Review the held-out tree latency and the calibration error by iterator root. To test a candidate, replace `src/redisearch_rs/vector_score_source/src/ram_switch/calibration.rs` with the generated file and rebuild. Run the config flow test and the vector score source crate tests. Set `cmake_build_dir` to the release CMake build directory containing `src/libredisearch_c_bundle.a`.

```sh
./build.sh RUN_PYTEST ENABLE_ASSERT=1 TEST=test_ram_hnsw_auto_policy.py
BINDIR="$cmake_build_dir" cargo test --release --manifest-path src/redisearch_rs/Cargo.toml \
  -p vector_score_source
```

Replay the same held-out queries against each policy using a single loaded module and graph. Omit `HYBRID_POLICY` to issue AUTO queries. Set `CONFIG SET search-_ram-hnsw-auto-policy no` for **Old AUTO** and `CONFIG SET search-_ram-hnsw-auto-policy yes` for **New AUTO**. Interleave the policy order and retain the three samples per query. Compare mean, p95, and per-case latency, including regressions and failed attempts. Check the route and switch counters with `FT.PROFILE` outside timed trials. Update the benchmark table and retain the new training CSV with the calibration so someone else can rerun the fit.

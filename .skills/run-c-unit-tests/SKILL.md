---
name: run-c-unit-tests
description: Run C/C++ unit tests after C changes, including separate VecSim component tests when applicable.
---

# Run C/C++ Unit Tests

`$ARGUMENTS`: empty for all, or test name/gtest filter.

```bash
./build.sh RUN_UNIT_TESTS ENABLE_ASSERT=1
./build.sh RUN_UNIT_TESTS SAN=address           # memory errors/leaks
./build.sh RUN_UNIT_TESTS DEBUG=1 ENABLE_ASSERT=1
```

For vector integration changes, **also** run sequentially:

```bash
make vecsim-tests
make vecsim-tests SAN=address
```

- Select component tests with `CTEST_ARGS='-R <regex>'`; check the test count (empty selections prove nothing).
- For SVS guard changes, use a distinct build folder and verify both enabled and disabled, e.g. `make vecsim-tests BINROOT=/tmp/vecsim-no-svs VECSIM_CMAKE_ARGS=-DUSE_SVS=OFF`.
- `make vecsim-coverage` writes `bin/vecsim.info`. Search flow coverage excludes VecSim instrumentation for SVS timeouts; Search ASan integration still instruments it.

## Direct binaries and debugging

First `./build.sh TESTS` (add `DEBUG=1` for gdb/lldb). Find `<target>` with `ls bin/` (e.g. `linux-x64`).

```bash
bin/<target>/search-community/tests/cpptests/rstest --gtest_filter='InvertedIndexTest.*'
bin/<target>/search-community/tests/cpptests/rstest --gtest_list_tests
bin/<target>/search-community/tests/ctests/test_<name>
```

Filters may select a suite, `Suite.Test`, or wildcard `*NumericRange*`. Debug either binary with gdb/lldb; for gtest, `run --gtest_filter='<failing_test>'`.

Report passed/failed/skipped counts; failing suite/test, assertion file:line and expected/actual values with relevant output; sanitizer findings if enabled. Google Test marks PASSED/FAILED/DISABLED; C binaries normally emit assertions on stderr and fail nonzero.

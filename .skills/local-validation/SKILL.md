---
name: local-validation
description: Validate a change locally while PR CI is switched off — lint, spellcheck, C/C++ and Rust unit tests, and the standalone and coordinator flow tests, run in the CI container. Use before declaring a PR ready to merge, and put the result table in the PR description.
---

# Local validation (temporary stand-in for PR CI)

PR CI is switched off, so the run described here is the merge gate. Delete this
skill and its `AGENTS.md` pointer when CI is back.

It reproduces the `basic-test`, `lint` and `spellcheck` jobs of
`.github/workflows/event-pull_request.yml` at their PR settings: an
`ubuntu:latest` container, `ENABLE_ASSERT=1`, `QUICK=1`. When this file and a
workflow disagree, the workflow is right.

**Not reproduced:** coverage, sanitizers, Miri, other platforms. List them as
not run in the report. For a change to `unsafe` Rust, [/verify](../verify/SKILL.md)
still applies.

## What to run

Scope by `git diff --name-only $(git merge-base origin/master HEAD)`, following
`.github/workflows/task-check-changes.yml`:

| The diff touches only | Run |
|---|---|
| Docs, `*.md`, `.skills/` and the other `files_ignore` paths | Spellcheck |
| Test files under `tests/pytests/` (no shared helper) | Spellcheck + those files, standalone and coordinator |
| Anything else under `tests/pytests/` | Spellcheck + both flow suites |
| `tests/cpptests/` | Spellcheck + C/C++ unit |
| Anything else | Everything |

"Everything" is spellcheck → lint → build → C/C++ unit → VecSim unit → Rust unit
→ flow standalone → flow coordinator. If `.github/` changed, also run `zizmor` on it.

## Setup

Everything runs in containers, on macOS and Linux alike, so the toolchain is
CI's. Use the host's native architecture.

There is one provisioned image per machine and one container per worktree.
Worktrees must not share a container: its login profile activates the `.venv`
of one checkout only. A container each also keeps the Redis ports of concurrent
flow runs apart. That way several worktrees validate independently, at the same
time if needed.

### Once per machine

The repository's `Dockerfile` is the image CI builds: base dependencies, the
Rust toolchain and the Rust test tools. Its build context is `.install/` only.
Add Redis at the ref CI tests against, which is the `pinned-ref` default in
`.github/workflows/task-get-redis-tag.yml`; when that is empty, use the latest
`redis/redis` release tag.

```bash
docker build --build-arg BASE_IMAGE=ubuntu:latest -t redisearch-validate-base .
REDIS_REF=$(awk '/pinned-ref:/{f=1} f && /default:/{print $2; exit}' .github/workflows/task-get-redis-tag.yml | tr -d "'\"")
docker run --name redisearch-validate-base -e REDIS_REF="$REDIS_REF" redisearch-validate-base bash -lc '
set -eo pipefail
git init -q /opt/redis
git -C /opt/redis fetch -q --depth 1 https://github.com/redis/redis "$REDIS_REF"
git -C /opt/redis checkout -q FETCH_HEAD
make -C /opt/redis -j"$(nproc)" BUILD_TLS=yes install
'
docker commit redisearch-validate-base redisearch-validate && docker rm redisearch-validate-base
```

Redo this when `.install/` or the Redis ref changes.

### Once per worktree

```bash
MAIN=$(cd "$(git rev-parse --git-common-dir)/.." && pwd)
C=redisearch-validate-$(basename "$PWD")
docker run -d --name "$C" --init -v "$MAIN":"$MAIN" -v "$C-bin":"$PWD/bin" \
  redisearch-validate sleep infinity
docker exec -w "$PWD" "$C" bash -lc '
set -eo pipefail
git config --global --add safe.directory "*"
.install/test_deps/install_python_deps.sh
. .venv/bin/activate
python3 -m pip install -r .codespell/requirements.txt
'
```

The main checkout is mounted at its host path because a worktree's `.git` file
points there by absolute path. A worktree outside the main checkout needs its
own `-v` in the same form; a checkout that is a submodule needs its
superproject's root mounted instead.

`install_python_deps.sh` recreates `.venv` in the worktree, replacing one made
on the host.

`bin/`, where every build output goes, is a named volume rather than part of
the shared checkout. Compiling through the file share is slow, and on Apple
Silicon cargo there fails with `can't find crate for <X>` on a different crate
each run. The volume keeps the build incremental when the container is
recreated. The cost is that build output counts against Docker's disk limit and
is not visible on the host; `docker cp` what is needed out.

When the worktree is retired:

```bash
docker rm -f "$C" && docker volume rm "$C-bin"
```

## Running

Every command goes through the same wrapper, from the worktree being validated.
The login shell is what puts cargo and the venv on `PATH`.

```bash
docker exec -w "$PWD" "redisearch-validate-$(basename "$PWD")" bash -lc '<command>'
```

After a reboot, `docker start` the container.

| Suite | `<command>` |
|---|---|
| Spellcheck | `codespell --config .codespell/.codespellrc $(git diff --name-only --diff-filter=d "$(git merge-base origin/master HEAD)")` |
| Lint, x86_64 | `make lint && git diff --exit-code && make license-check && make fmt CHECK=1 && python3 scripts/check_links.py . --local-only` |
| Lint, arm64 | the same, with `make lint` replaced as shown below |
| Lint, when `Cargo.toml` or `Cargo.lock` is in the diff | the advisory, licence and workspace-hack steps of `.github/workflows/task-lint.yml` |
| Build | `ENABLE_ASSERT=1 make build TESTS=1` |
| C/C++ unit | `ENABLE_ASSERT=1 make unit-tests` |
| VecSim unit | `make vecsim-tests` |
| Rust unit | `ENABLE_ASSERT=1 make rust-tests` |
| Flow, standalone | `ENABLE_ASSERT=1 REQUIRE_MEMORY_API=1 REDIS_STANDALONE=1 make pytest QUICK=1` |
| Flow, coordinator | `ENABLE_ASSERT=1 REQUIRE_MEMORY_API=1 REDIS_STANDALONE=0 make pytest QUICK=1` |
| Flow, selected files | either flow command plus `TEST="test_a test_b"` |

On arm64 (Apple Silicon), plain `make lint` fails on code the diff never
touched: `c_char` is unsigned there, so clippy calls casts that x86_64 needs
`unnecessary_cast`, and CI only lints on x86_64. Run the target's own commands
with that one lint allowed:

```bash
make -n lint | sed 's/-- -D warnings/& -A clippy::unnecessary_cast/' | bash -e
```

Spellcheck takes the files in the diff, not the tree: a whole-tree run flags
fixtures CI does not, because the skip list in `.codespell/.codespellrc` only
matches paths given without a leading `./`.

`git diff --exit-code` after `make lint` is the stale-generated-headers check:
a diff means `make generate-rust-headers` output was not committed.

Tee long runs to a log and read the log instead of re-running; see *Running
Expensive Commands* in [AGENTS.md](../../AGENTS.md).

## Keeping it fast

- **Never pass `FORCE` between runs, and keep `ENABLE_ASSERT=1` on every
  command.** The first run in a worktree builds the module and RedisJSON from
  scratch; every later one is incremental as long as the build flags stay the
  same.
- **Spellcheck and lint first.** They fail in minutes.
- **Install `sccache` in the base image.** `build.sh` uses it for C/C++ when it
  is on `PATH`; [/build](../build/SKILL.md) has the Rust side.
- **Do not mix native macOS runs and container runs in one worktree.** `.venv`
  is shared between the two and each side invalidates the other's.
- **Reuse the RedisJSON build.** The first flow run builds RedisJSON and prints
  `RedisJSON module built and is available at <path>`; export that as
  `REJSON_PATH` afterwards.
- **While fixing a failure, rerun only that test**
  (`TEST="test_file:test_name"` on a flow command, `make rust-tests
  TEST=<test name>`, `rstest --gtest_filter=...`), then the whole suite once at
  the end.
- **Worktrees validating at the same time share the cores.** Set `PARALLEL` so
  the flow suites together stay near the core count.
- Docker Desktop: give the VM most of the host's cores and 16 GB or more.

For planning: on a 14-core Apple Silicon host the per-machine step took about
6 minutes and a first full run about 25, of which lint 2, build 3, VecSim unit
3.5, Rust unit 2, standalone flow 4 and coordinator flow 10.

## When a suite fails

- **Cargo `can't find crate for <X>` in a dependency, gone on the next run.**
  `bin/` is on the file share instead of its volume: check `mount` in the
  container against the per-worktree `docker run`. Rerunning the same command
  resumes where it stopped.
- **Coordinator tests time out.** Each worker starts its own multi-shard
  cluster, and the default is one worker per core. Rerun the failed tests
  alone; if they pass, set `PARALLEL=<half the cores>` for the next full run
  and report them as "failed under load, passed alone".
- **A test unrelated to the diff fails.** CI filters known-flaky tests from a
  database a workstation cannot reach, so this can be a known flake. Rerun it
  alone twice. If it still fails, report it as failing; do not waive it.
- **`failed to write compressed diff` or `No space left on device`.** The Docker
  disk or the host disk is full. Check `docker system df`. The image is about
  8 GB and a worktree's build volume about 45 GB after a full run, all inside
  Docker's disk. On Docker Desktop raise its limit under Settings → Resources.
- Server logs for each flow test are under `tests/pytests/logs/`.

## Report

The validated commit must be the PR head: any later code change means the
affected suites run again. Put this in the PR description:

```markdown
## Local validation
Commit `<sha>` · `ubuntu:latest` · `<arch>` · Redis `<ref>`

| Suite | Result |
|---|---|
| Spellcheck | pass |
| Lint | pass |
| C/C++ unit | `<n>` passed |
| VecSim unit | `<n>` passed |
| Rust unit | `<n>` passed |
| Flow, standalone | `<n>` passed, `<n>` skipped |
| Flow, coordinator | `<n>` passed, `<n>` skipped |

Not run: coverage, sanitizers, Miri, other platforms.
```

Give real counts from the logs. A suite skipped by the scope table is listed as
"not needed" with the reason; a failure is listed as a failure with the test
name, never left out.

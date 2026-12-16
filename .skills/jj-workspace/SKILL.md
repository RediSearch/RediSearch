---
name: jj-workspace
description: Create or delete a jj workspace for side-by-side work with independent build output. Use when a second checkout is needed, not merely to branch.
---

# jj Workspaces

A workspace shares the jj repository but has its own `@`, `build/`, `bin/` and Cargo `target/`. Builds may run concurrently across workspaces, not within one. Use `jj new` merely to branch.

## Requirements

Check for jj ≥0.46.0 and Git ≥2.42.0. On older jj, stop and ask for an upgrade.

## Why the workspace must be a git worktree

jj ignores submodules; builds need all five listed below. Use `jj workspace add --colocate` for an independent Git HEAD/index/modules tree. Never point `.git` at the shared Git directory: that rewires other checkouts' submodules and uses the wrong gitlinks/version stamp. Never use `--no-colocate` or rely on `git.colocate` defaults: without `.git`, Git walks into an ancestor repository. Older workspaces made by staging a real Git worktree need no migration if `jj git colocation status` confirms colocation.

## Naming and location

Create siblings of the repo root, preserving its capitalization: prefer `RediSearch-<lowercase-kebab-feature>` for a task, otherwise `RediSearch-<N>` with the lowest free integer. Numbered general-purpose workspaces stay until the user requests removal; task-scoped cleanup follows [When to delete a workspace](#when-to-delete-a-workspace).

## Creating a workspace

Run snippets as Bash scripts or quoted heredocs, not pasted into fish/an interactive shell or single-quoted `bash -c`. Initialize variables per invocation; shell state does not persist.

### 1. Create the workspace

```bash
repo_root="$(jj workspace root)"
name="RediSearch-<name>"
ws_path="$(dirname "$repo_root")/$name"
jj workspace list | grep -q "^$name:" && {
    echo "REFUSING: workspace name already exists" >&2; exit 1; }
[ ! -e "$ws_path" ] || {
    echo "REFUSING: path already exists; ask before reusing it" >&2; exit 1; }
jj workspace add --colocate --revision master --sparse-patterns full "$ws_path"
```

Require `Created Git worktree for the new workspace.`; ignored-submodule messages are expected. Ask a human before reusing leftover directories.

`--revision` sets the new commit's **parents**: `master` for standalone work, `@` to stack, or omit the flag for a sibling sharing `@`'s parents. Ask if unclear; omission is not an empty revision. Keep `--sparse-patterns full` in every form, not the default `copy` of possibly narrowed patterns.

### 2. Initialise the submodules

```bash
name="RediSearch-<name>"
ws_path="$(jj workspace root --name "$name")" || exit 1
(cd "$ws_path" && git submodule update --init --recursive -- \
    deps/ScalableVectorSearch deps/googletest deps/hiredis deps/libuv deps/snowball)
```

Require success; on `fatal: not a git repository`, stop and diagnose step 1. Explicit paths prevent `submodule.active` from silently omitting dependencies.

### 3. Verify

```bash
name="RediSearch-<name>"
repo_root="$(jj workspace root)"
ws_path="$(jj workspace root --name "$name")" || exit 1
(cd "$ws_path" && jj git colocation status | grep -F "Workspace '$name' is currently colocated with Git.") || exit 1
(cd "$ws_path" && jj status) || exit 1
[ -z "$(cd "$ws_path" && jj log -r @ --no-graph -T 'if(empty, "", "x")')" ] || exit 1
subs="$(git -C "$ws_path" submodule status --recursive)" || exit 1
printf '%s\n' "$subs" | grep -E '^[-+U]' && exit 1
git -C "$repo_root" status --short
```

Require colocation (ignore its `Hint:`), empty `@`, no `-`/`+`/`U` submodules, and a healthy source checkout (no fatal errors). `jj status`'s exit code and `ls` on dependency directories cannot prove this. Then `/build` fully; if checks passed, diagnose fresh dependency failures against the selected base/toolchain rather than assuming broken workspace setup.

## Working in a workspace

- Inspect with `jj status`/`jj diff`. Git is for submodules/version stamping; its detached HEAD is `@-`. Do not mutate with `git add`, `checkout`, `stash`, or `reset`.
- Commits are visible across the shared repository. After external rewrites, run `jj workspace update-stale` inside stale workspaces.

## Keeping git state in sync after `@-` moves

jj updates HEAD/index for local working-copy changes, but never updates submodules (`make build` does not run `make fetch`). External rewrites also leave HEAD/index stale; `status`, `git export/import`, and `update-stale` do not re-export them. Before trusting a build's version stamp/dependencies after `@-` moves, run inside the workspace:

```bash
jj new && jj edit @-
git submodule update --init --recursive -- \
    deps/ScalableVectorSearch deps/googletest deps/hiredis deps/libuv deps/snowball
```

The empty-child round trip preserves `@`'s identity/content without rewriting files and re-exports HEAD/index. Never substitute `git update-ref HEAD … && git reset` (jj imports it as an external change, replacing `@`). Update submodules **after** HEAD/index; when unsure, run both.

## When to delete a workspace

Delete only workspaces this skill created. Task-scoped ones may be auto-removed after work is durable elsewhere (described and squashed into the stack, pushed, or merged), never when their `@` is the only copy. Report removal in the final answer.

Ask instead if user-created/pre-existing, repurposed/holding unrelated work, unfinished/still needing user inspection, used by a running process/build/test, or of uncertain status.

## Deleting a workspace

`jj workspace remove` deletes the worktree, submodule metadata and build output. Run steps 1–4 as **one Bash script from another workspace**, initializing variables here so every `exit 1` aborts removal.

### 1. Establish the variables

```bash
name="RediSearch-<name>"
ws_path="$(jj workspace root --name "$name")" || exit 1
[ "$ws_path" != "$(jj workspace root)" ] || exit 1
```

Derive the path from jj, never manually. On a missing/unreachable-path warning, stop for user confirmation of the directory.

### 2. Check nothing is lost

```bash
(cd "$ws_path" && jj status && jj log -r '@ | @-') || exit 1
[ -z "$(cd "$ws_path" && jj log -r @ --no-graph -T 'if(empty, "", "x")')" ] || {
    echo "REFUSING: unfinished working copy; show it and ask the user" >&2; exit 1; }
found="$(git -C "$ws_path" submodule foreach --recursive --quiet \
    'git status --porcelain | sed "s|^|$displaypath: |"')" || exit 1
subs="$(git -C "$ws_path" submodule status --recursive)" || exit 1
found="$found$(printf '%s\n' "$subs" | grep -E '^[-+U]' || true)"
[ -z "$found" ] || {
    printf '%s\n' "$found"
    echo "REFUSING: submodule work would be lost" >&2; exit 1; }
```

Keep every abort: failed inspection is not clean state; `jj status` does not check emptiness; capture submodule status before filtering so errors cannot disappear. Refuse `-` (uninitialized, skipped by `foreach`), `+` (unpinned commit despite clean submodule status), `U` (conflict), or dirt. Ask before deleting unfinished/undescribed/unpushed/unmerged work; jj may preserve it only as an orphaned commit and ignores submodule work entirely.

Submodules are build inputs, not work areas. These checks miss work parked on a local branch after returning to its pin; push/copy such work out first. Do not substitute remote-reachability checks: legitimate pins may be unreachable from remote refs. Never run `git submodule deinit`; it strips shared config and unwires other checkouts.

### 3. Refuse a locked worktree

```bash
git worktree list --porcelain |
    awk -v p="$ws_path" '/^worktree /{w=(substr($0,10)==p)} w && $1=="locked"{f=1} END{exit f}' || {
    echo "REFUSING: locked worktree; ask the user" >&2; exit 1; }
```

jj 0.46 ignores Git locks; unlocking is the user's call. Keep the full-path comparison (`substr`, not `$2`) for paths containing spaces.

### 4. Remove it

```bash
jj workspace remove "$name"
```

Require both `Removed Git worktree` and `Removed workspace directory`. Use `remove`, not `forget` (leaves an untracked directory without `.git`). Never follow with global `git worktree prune`: it can destroy other stale workspaces' submodule metadata/refs.

### 5. Verify

```bash
jj workspace list
git worktree list
git status --short
```

Require absence from both lists and a healthy current checkout (no fatal errors).

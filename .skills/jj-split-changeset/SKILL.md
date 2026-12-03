---
name: jj-split-changeset
description: Split jj changesets by file or hunk without interactive commands, with operation-log rollback and user-approved grouping/validation. Use for splitting commits or stacked PRs.
---

# Splitting a jj Changeset

Split `$ARGUMENTS`; ask for a revset if empty. Follow `commit-guidelines` for grouping and history-rewrite permission.

## 1. Core Safety Principle: Record the Operation First

Before mutation, record the operation and original **commit** IDs (step 5). On failure/unexpected state, ask before rollback. `jj op restore` restores the **whole shared repository view**, including other workspaces' commits/descriptions/bookmarks/workspaces and remote-tracking bookmarks. Audit operations first without snapshotting/reconciling:

```bash
jj op log --at-op=@ --ignore-working-copy --no-graph \
  -T 'id.short() ++ " " ++ time.start() ++ " " ++ description ++ "\n"' | sed '/^<op-id>/q'
```

If all intervening operations are yours for this split, `jj op restore <op-id>` is safe after approval. If anything was pushed/fetched, add `--what repo` to preserve remote-tracking bookmarks. If others intervened, tell the user which operations are not yours and instead `jj op revert <your-op-id>` newest first.

## 2. Workflow Overview

Inspect → agree grouping/descriptions/validation → record → split → describe → verify → confirm/rebase dependents → clean up/restore working copy.

## 3. Inspect the Changeset

```bash
jj diff -r <revset> --stat
jj diff -r <revset> --git
jj log -r <revset>
```

Summarize file count, related files, and proposed intent groups.

## 4. Plan with the User

Always ask for agreement on all three before splitting:

### 4.1. How to group the changes

Show files and suggested groups. Flag mixed-file hunks, present them, and ask which group owns each.

### 4.2. What description each changeset should get

Suggest messages; let the user confirm/override.

### 4.3. How to validate each changeset

Ask for checks **beyond diffstats**, possibly different per group (build, tests, lint/format, or explicitly diff-only). Save the agreed plan.

## 5. Record the Repo State

```bash
jj st
jj log -r @ --no-graph -T 'change_id.short() ++ " " ++ description.first_line() ++ "\n"'
```

Remember `@` for restoration. If it contains unrelated work, ask what to do **before recording**: jj snapshots it, and `jj new` leaves it on the old stack.

```bash
jj op log -n1 --no-graph -T 'id.short() ++ "\n"'
jj log -r <revset> --no-graph -T 'commit_id.short() ++ "\n"'
```

Use `<orig-commit>` for original content throughout, not its change ID or a moving revset such as `@`/a bookmark. A rewrite changes what those resolve to.

## 6. Split the Changeset

Never use `jj split -i` or commands that open editors.

### 6.1. File-Path Split (When Each File Belongs to One Group)

```bash
jj split -r <rev> -m "<description>" <paths...>
```

Selected paths form the first commit and keep the original change ID; the remainder gets a new change ID and the original description/bookmarks/descendants. Always pass `-m` to avoid an editor. Repeat on the reported remainder for more groups.

### 6.2. Hunk-Level Split (When a File Has Mixed Changes)

Reconstruct a chain without modifying the original; abandon it only after verification/approval:

```bash
jj log -r '<orig-commit>-' --no-graph -T 'change_id.short() ++ "\n"'
jj new <parent>
jj log -r @ --no-graph -T 'change_id.short() ++ "\n"'
jj restore --from <orig-commit> <whole-files-for-group-1>
jj diff -r <orig-commit> --git <mixed-path>
jj file show -r <parent> <mixed-path>
```

For mixed files, read the parent and original diff, apply **only** agreed group-1 hunks with the file editor, and inspect the resulting content. Then `jj new <group-1-change-id>`, restore group-2 whole files, and apply its remaining hunks on top of group 1. Repeat for later groups. Always read originals via the recorded commit, never a positional revset that `jj new` moves.

### 6.3. Ordering Matters

Both methods create a parent→child chain; extract prerequisites first (e.g. refactor before dependent feature).

## 7. Set Descriptions

`jj describe -r <group-change-id> -m "<agreed-description>"` for each group. Refer to split groups by **change** IDs: describing rewrites their commit IDs and descendants.

## 8. Verify the Split

### 8.1. Verify Completeness — No Changes Lost

```bash
jj diff --from <orig-commit> --to <last-split-change-id>
```

Require **no output**. Do not use `jj interdiff` (also compares descriptions) or concatenate per-commit diffs (different order/hunk boundaries). Compare trees using the original commit ID.

### 8.2. Verify Individual Changesets — Stat Review

Show `jj diff -r <group-change-id> --stat` for every group.

### 8.3. Run User-Defined Validation

Check out each state with `jj new <group-change-id>` and run its agreed checks. On failure, report and ask how to proceed; do not continue or abandon the original. Offer audited rollback (step 1). Summarize all results and obtain confirmation before proceeding.

## 9. Rebase Dependents (If Needed)

For file splits, `jj split` already moved descendants to the last group; inspect `jj log` to confirm that is what the user wants.

For hunk splits, after successful verification/user confirmation, inspect `jj log -r '<orig-commit>+'`. Show children, ask which split group each should follow, then `jj rebase -s <dependent> -o <chosen-parent>` as directed.

## 10. Clean Up

File splits require no abandonment. Hunk splits require explicit approval to abandon, and bookmark handling first:

```bash
jj bookmark list -r <orig-commit>
jj bookmark set <name> -r <chosen-group> --allow-backwards
```

Ask where each bookmark should move (usually the last group); sideways moves need `--allow-backwards`. `jj abandon` deletes bookmarks still pointing at the original. Require `jj log -r '<orig-commit>+'` to show no remaining children; if the user declined rebasing one, ask again before abandoning (otherwise it loses the original's changes). Then `jj abandon <orig-commit>`, never a moved bookmark/revset.

Restore the prior working-copy position:
- If `@` was the split original, `jj edit <last-group>`, not its recorded change ID (now partial/abandoned).
- Otherwise `jj edit <recorded-change-id>` if it still exists, including rebased dependents.
- If jj abandoned the old empty/undescribed change, `jj new <last-group>` rather than adding another head elsewhere.

If unhappy with the final result, offer rollback subject to step 1's audit/approval.

## 11. Key Commands Reference

`jj restore --from` copies file states; `jj file show` reads them; `jj diff --from/--to` compares trees. Commands and guards are beside their steps above.

## 12. When to Prompt the User

Approval gates are in steps 1, 4, 5, 8–10: grouping, messages, validation plan, unrelated dirt, validation failures, proceeding after verification, dependent rebases, bookmark moves, abandonment, and operation restore. Inspection, state recording and agreed validation need no extra permission.

## 13. Limitations

Hunk reconstruction needs content review as well as the completeness check. Keep operations non-interactive.

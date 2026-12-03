---
name: commit-guidelines
description: Dirty repo, uncommitted changes, commit, amend, split, changeset, PR history. Inspect repository state and prepare atomic Git commits or jj changesets. Use whenever the worktree is already dirty or you are about to commit or rewrite history.
---

# Commit Guidelines

Prefer atomic local checkpoints before risky edits/refactors/context switches. Verify each independently; if full [`verify`](../verify/SKILL.md) is too expensive or unavailable, use the narrowest relevant [`lint`](../lint/SKILL.md)/[`build`](../build/SKILL.md) check and state what remains unverified. Use follow-ups when history is no longer yours to reshape.

## Workflow

1. Inspect the repository state before changing anything else.
2. Decide whether existing uncommitted changes and the new task belong in the
   same revision.
3. Decide whether the target branch or changeset is already under review.
4. If either relationship is unclear, ask the user before mixing work or
   rewriting history.
5. Isolate one logical group.
6. Verify that group.
7. Create the commit or changeset.
8. Report what was committed and what verification ran.

## Inspect the starting state

Use jj if `.jj/` exists (including colocated checkouts); otherwise Git.

```bash
# jj (default)
jj status
jj diff
jj log

# Git (when .jj/ is absent)
git status --short
git diff
git diff --cached
git log --oneline -10
```

Inspect on inheriting dirt, not just before commits. Keep changes together only when they extend the same intent; otherwise separate them. Ask if unclear. Dirt is a grouping question, not a reason for another worktree (`AGENTS.md` § *Common Workflows*).

If the target revision or its ancestors are conflicted, resolve that first with
[/jj-fix-conflicts](../jj-fix-conflicts/SKILL.md) — reshaping a stack on top of
unresolved conflicts compounds them.

## When history may be rewritten

Before a PR, cleanup is allowed if useful and preserves user work. On an open PR (even draft), rewriting is allowed only until the first **human** review/comment. Thereafter use follow-up commits and regular pushes; amend/rebase/squash/force-push require an explicit user request to rewrite history. Bots do not close this window.

Get the inputs for the decision with:

```bash
gh pr view <number> --json comments,reviews,author
```

`comments[].author` has no bot marker. Recognized automation:

| Login | Posts |
|---|---|
| `sonarqubecloud` | static analysis results |
| `codecov` | coverage reports |
| `chatgpt-codex-connector` | automated review output |
| `fcostaoliveira` | **benchmark reports only** |

Read `fcostaoliveira` comments: only benchmark reports are automated; anything else counts as human. This list is not exhaustive; assume human when uncertain.

## Grouping rules

Group by intent, not by file type.

- Keep tests, docs, and config in the same revision when they are required to
  make the intent correct, verifiable, or understandable.
- Do not mix unrelated cleanup, formatting, refactors, and behavior changes.
- If a file contains mixed logical changes and the split is ambiguous, ask the
  user before assigning those hunks.
- Keep a Rust change and the `src/redisearch_rs/headers/` output it regenerates
  (`make generate-rust-headers`) in the same revision. Splitting them apart produces an
  intermediate revision where the C side no longer matches the Rust side and the build
  breaks.

## Jujutsu workflow

1. Ensure the target changeset contains only one intent.
2. If it mixes multiple intents, split it before describing it.
3. Verify the resulting changeset.
4. Set a concise description describing the single intent, with the same reference rules as
   a git commit message (see *Git workflow*).

```bash
jj diff -r <revset>
jj describe -r <rev> -m "<intent>"
```

To split a changeset — including hunk-level splits inside a single file — follow
[/jj-split-changeset](../jj-split-changeset/SKILL.md). Do not reach for `jj split`
directly; splitting the wrong way loses work, and that skill exists to prevent it.

## Git workflow

Use this only when `.jj/` is absent.

1. Stage only the intended files or hunks.
2. Inspect the staged result.
3. Run verification.
4. Commit with a concise message describing the single intent. Avoid `#N` and Jira keys
   that would link by accident (see [/open-pr](../open-pr/SKILL.md) § *Title and body*).

```bash
git add <paths...>
git diff --cached
# then /verify (or the narrowest relevant check)
git commit -m "<intent>"
```

## Output

Report:

- the revision you created or updated
- the intent it represents
- whether the repository had pre-existing changes
- whether those changes were kept together or separated
- what verification ran

Once the stack is atomic and verified, [/open-pr](../open-pr/SKILL.md) is the next step.

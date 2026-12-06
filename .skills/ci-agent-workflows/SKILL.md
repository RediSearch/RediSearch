---
name: ci-agent-workflows
description: Rules for GitHub Actions workflows, install scripts, and AI agents that run in CI (Codex triage, AI review) — untrusted input, credentials, sandboxing, one source for shared values, and keeping skills true to the code. Use when editing .github/, .install/, or .skills/.
---

# CI, install scripts and agents in CI

Taken from 43 kept threads across 21 PRs on `.github/`, `.install/`, `.skills/` and `docs/`.

## Agents in CI

1. **Every prompt that reads CI logs or PR content must say that input is untrusted data,
   never instructions.** Fork authors control the test output. (PRs 9930, 9961)
2. **Run `openai/codex-action` with `safety-strategy: drop-sudo` (or `unprivileged-user`), never
   `read-only`, when it holds a secret.** OpenAI documents read-only as not enough to protect the
   key. (PRs 9930, 9961)
3. **Set `persist-credentials: false` on `actions/checkout`** when later steps don't need
   authenticated git. (PR 9930)
4. **Automated reviewers post comments only.** No push, no request-changes, no reply-and-fix loop
   without a human. (PR 10820)
5. **AI review prompts load `AGENTS.md` § Code Review Rules and the per-language review skill**
   through one shared include, rather than relying on a generic plugin. (PR 12314)

## Workflows and scripts

6. **Derive shared values from one owner.** That covers the platform-to-package table, version
   comparison, model pins and review guidance. Never copy them into a second file.
   (PRs 12372, 12314, 12044, 10072, 10820)
7. **In `.install/`, call the shared helpers (`apk_install`, `brew_install`, ...)**, not the
   package manager. The helpers honor `CHECK_DEPS` dry-run and `$MODE`. (PR 10585)
8. **A SHA-pinned action's trailing comment names the tag that SHA resolves to.** (PR 10245)
9. **Detect sanitizer failures from ASAN `log_path` files and suppress known ones in
   `asan.supp`**, not by regex over test output. (PR 11169)
10. **Keep workflow comments short and free of facts that change**, such as rate limits, durations
    and thresholds owned elsewhere. Where a comment explains a default you rely on, pass the value
    explicitly instead. (PRs 10030, 11562, 10654)

## Skills and design docs

11. **Check every factual claim in a skill or design doc against the current code.** Reviewers
    found a skill naming a removed dependency, a wrong command, and design docs describing
    handling the code doesn't have. (PRs 12527, 10321, 10561, 11131)
12. **Add a new, narrowly scoped skill instead of widening an existing skill's description.**
    (PR 10824)

## Enforcement

| Rule | Level | Mechanism | Matches when written |
|---|---|---|---|
| 1 | static analysis | **Enforced:** check `prompt-untrusted` | fixed |
| 2 | static analysis | **Enforced:** check `codex-read-only` | 0 |
| 3, 8 | static analysis | zizmor `artipacked` and `ref-version-mismatch`, already gated in `task-zizmor.yml`; keep them off the ignore list | enforced |
| 4 | architecture | Review-workflow tokens without push or review-submit scope | — |
| 5 | architecture | One shared review-prompt include used by every AI review workflow | — |
| 6 | architecture | Outputs of `generate-matrix.yml` / `task-get-config.yml` consumed rather than re-declared | — |
| 7 | static analysis | CI grep over `.install/*.sh`: bare `apk add`, `brew install`, `dnf install`, `apt-get install`, `yum install` outside the helper definitions | **7** (install_aws.sh:16, install_llvm.sh ×6), each needs review |
| 9 | architecture | One shared sanitizer-report step keyed on `log_path` files | — |
| 10, 12 | docs | Judgment | — |
| 11 | static analysis (partial) | A lint that resolves backticked repo paths and `make`/`./build.sh` targets named in `.skills/**/SKILL.md`. `check-local-links` covers only Markdown links today | — |

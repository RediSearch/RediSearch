---
name: claiming
description: Prepares and claims a committed port stage. Load when the plugin directs work on the next pending stage.
---

# Work and claim

Run the narrowest tests that demonstrate the change while developing; `port_claim` runs the complete planned checks, so do not pre-run them all. Commit the stage, check out that commit with a clean tree, then call `port_claim` with `stage` and `revision`. Do not edit while it runs.

The plugin rejects scope violations, cosmetic blank-line-only files, missing cited tests, house-rule violations, lost fixes and project gate failures before assessment. Simplify the design instead of trimming to a gate. Restore files whose only remaining change is blank lines. Review every house rule yourself; pattern checks catch only what they can match. When the plan's owner or a maintainer approved an exception to a gate the refusal names, report the problem and who approved it with `port_blocked`; only an operator can waive a gate, for one exact revision.

Checks must pass before review. Each reviewer role keeps one thread across stages and amendments, so later review assesses changes since the prior review, and a patch-preserving rebase keeps its reviews. The swap also gets a fresh Correctness review, which blocks only on reproduced bugs. Admission opens or updates the stage's PR, stacked on the preceding non-skipped stage. Claim a stage with nothing to change at its base revision: it is skipped without checks, review or a PR, and the stage after it stands on the base branch wherever it moves, so a rebase never needs it claimed again. Once a stage's PR merges, even squashed, rebase the next stage onto the base branch and claim it; the merged stage cannot be claimed again. Reused passing evidence costs no assessment.

Preserve the reproducing test for a fixed finding when it belongs in the permanent behavioral suite. Every later candidate must retain the cited fix.

## Version control

If `.jj/` exists, use jj for version control, not git mutation commands. Give each stage a change with `jj new` and `jj describe`, amend using `jj edit` and `jj squash`, and rebase later stages with `jj rebase`. Leave an empty working-copy change above the stage, and claim `jj log -r @- --no-graph -T commit_id`. Never push stage bookmarks yourself; the plugin publishes and tracks them.

## RediSearch rules and swap

Follow `rust-review`'s house rules and `port-c-module`'s lint block for a new crate. A Miri exclusion needs an adjacent comment explaining why Miri cannot run it. Prefer smaller `cfg(miri)` inputs to disabling tests.

The swap changes no production code of the pure crate: when it must, make that change in the Rust commit, claim `rust` again, then rebase the swap onto it. The swap deletes every planned module source and header, defines every promised Rust replacement and exports it under its C name in generated headers. Retired functions disappear from generated headers. Delete every listed replaced C test and no other C test; leave no C ABI export used only by tests.

The plugin reports fresh module flow coverage for coverage claims. CI is a finding for `pr-validation`; Sonar and Codecov are advisory. Read local `gh` logs when needed, but leave publication, comment replies and finding tracking to the plugin.

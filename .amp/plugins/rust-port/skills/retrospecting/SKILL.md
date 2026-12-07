---
name: retrospecting
description: Records a port postmortem. Load once all stages are admitted, findings are closed and CI is green.
---

# Retrospective

Call `port_retro` only after every stage is admitted, nothing is outstanding and CI is green. It finishes the job and updates the PR records. This is a self-critical postmortem for the next port, not a recap or a list of successes. Read the delivered diff of every stage and identify code and process that could have been smaller or cheaper.

Each short, specific item cites `evidence`: files and lines (run logs under `.amp/rust-port/runs/` count), tests, or `{ finding: "F7" }`.

- `mistakes`: `{ what, cost, prevention, evidence }`. What went wrong, its cost in rounds, time or lines, and what would have prevented it. Include mistakes caught by reviewers, CI, humans and yourself, as well as those nobody caught.
- `cuts`: `{ what, lines, evidence }`. Unnecessary files, hunks, abstractions, tests and indirections, estimating lines that a better port would avoid. A file that did not need touching is a cut.
- `improvements`: `{ problem, proposal, target, evidence }`. Changes to reduce rounds, failures, wasted time or code. `target` is `plugin`, `policy`, `skills`, `checks` or `reviewers`. Explain what the change would have prevented and saved.

If CI is still pending, report that the thread must resume after it finishes; do not poll or claim monitoring that is not active. Never merge the stage PRs.

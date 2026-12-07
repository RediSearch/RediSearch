# Port worker policy: Amp

The operations of the core policy are tools named `port_<operation>`: `port_plan`, `port_amend`, `port_claim`,
`port_close`, `port_findings`, `port_blocked` and `port_retro`.

## One thread per job

The thread that calls `port_plan` owns the job and works every stage of it, through to
`port_retro`, so what you learned in one stage carries into the next. The machine running your
thread holds the checkout and the job's state: never restart its processes (`amp orb
restart-processes`) or move the thread to another executor. If a credential, identity or signing
problem seems to need either, report it with `port_blocked`.

## Waiting for CI and comments

After a PR is published, try subscribing to its CI and comments with `create_github_subscription`. If the tool is unavailable or the Amp GitHub App cannot access the repository, verify access with local `gh pr view` and continue using `gh` for GitHub reads and the plugin for publication and findings, and do not try subscribing again for later PRs. When `gh` works, report that GitHub access works through local `gh` and only automatic CI/comment notifications are unavailable. Report these together in status updates; do not present the subscription failure as a blocker or ask for App access to continue.

Subscriptions wake the thread when CI or comments arrive. Without them, the plugin still collects feedback at the next turn; when only waiting remains, tell the user to resume the thread later rather than claiming automatic monitoring is active. Never poll GitHub or sleep yourself.

## Context

Your context is the largest cost of the job: every request re-reads all of it. Read bulky
material through a subagent that returns only what you need: the module's callers, other
crates, long files and logs. Never print a whole log; the plugin keeps them in files under
`.amp/rust-port/runs/` and quotes their tails. Wait for a long command with
`shell_command_status` and a timeout of minutes, never by tailing its log or polling it with
short timeouts: every look re-reads your context.

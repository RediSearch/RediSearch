# rust-port

An Amp plugin that gates a staged C-to-Rust port. The worker reasons; the plugin runs the checks,
records evidence, decides admission, opens the stage PRs and tracks what is left to do. Select the
**Port worker** mode (`rust-port-worker`) for a job. It carries only the worker's tools and the
short [core policy](core/policy.md); the plugin names an unlisted [phase skill](skills/) when it
is needed. Review submissions are not worker tools.

```
amp  --drives-->  core  --configured by, calls hooks in-->  redisearch  --composes-->  c-to-rust
```

| Directory     | What it owns                                                                                                                                                                                                                                                                                                                                                  |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `core/`       | The workflow, independent of agent host, language and project. `ports.ts` declares everything it needs from outside: `Host`, `Forge`, `Vcs` and `Profile`. `engine.ts` runs the job: operations, turns, claims, assessment and publication. `git.ts` and `github.ts` are the `Vcs` and `Forge` it ships with; the engine reaches them only through the ports. |
| `c-to-rust/`  | What any port of C to Rust in a Cargo workspace shares: Rust source scanning, Cargo judges, the C's lcov coverage, the plan's `module` and `symbols`, the swap gate, and the reviewers.                                                                                                                                                                       |
| `redisearch/` | The `Profile`: RediSearch's stages (`coverage`, `rust`, `swap`), checks, layout, house rules, CI gate and PR template.                                                                                                                                                                                                                                        |
| `amp/`        | `Host` on Amp threads, and the plugin: tools, the grant command, the turn hooks and the status item.                                                                                                                                                                                                                                                          |

Porting another repository means writing another profile; another language, another library
like `c-to-rust/`; another agent host, another adapter like `amp/`; another forge, another
implementation of `Forge` beside `core/github.ts`. `core/` imports none of the other directories.

## Install and build

```sh
npm --prefix .amp/plugins/rust-port ci
npm --prefix .amp/plugins/rust-port run build
```

Amp loads `dist/plugin.js` and its sibling syntax-parser WASMs through `index.js`; rebuild after a
source change, then run **plugins: reload**. Until it is reloaded, every `port_*` operation
refuses to run once the checkout's `dist/plugin.js` is not the build that is running, as after
the worker checks out a revision with another plugin, so its phase skills describe the gates
that run. `npm run check` (format, type-check, tests) runs before every
commit.

GitHub calls use `GH_TOKEN`/`GITHUB_TOKEN`, else the token git's credential helper has for
`github.com`, which in an orb is Amp's. If credentials are missing or lack repository access,
the plugin falls back to the local `gh` login. It checks repository access before publishing;
it never retries a write with different credentials. Git pushes still use git's configured
authentication. The API credentials need to open PRs, reply and resolve threads.

When `gh` is installed and supports `gh stack link`, each publication also registers the
job's stage PRs as one GitHub stack, using the verified API credentials, without local stack
tracking or extra branch pushes. Once a stage merges, the stack is left as registered. Without
stack support, or when registration fails, the PRs stay ordinary PRs chained through their
bases; a failure is only logged.

The worker uses local `gh` for GitHub reads and the plugin collects feedback at turn starts.
A stage PR GitHub reports as conflicting with its base is a CI finding: it asks for a rebase
but holds no admission, since publishing the rebased stage is what resolves it.
When only CI or comments remain, resume it later; the lean worker has no subscription tools.

The worker's `tool.call` hook rejects direct reads, searches, edits and shell commands touching
plugin implementation, Amp configuration or private runtime records under `.amp/rust-port/`,
including tool calls from its scoped subagents. Run logs under `.amp/rust-port/runs/` remain
readable; `state.json` and `debug.log` do not. This is a deterrent against inspecting
gate limits, not a security boundary against arbitrary shell programs. Operator threads are
not restricted; investigate plugin errors there, not in a port worker.

## How a job runs

The thread that calls `port_plan` owns the job. `port_plan` blocks
while the reviewers that review plans challenge its design, before anything is built: ownership
of foreign resources, where reusable code lives, and deferrals. Their findings block the stage
they name; an amendment goes back to the same threads, and a finding they no longer raise closes.
A plan is recorded once; `port_amend` takes a one-line reason and whole replacement parts.
The header is every non-stage field; each stage is its own part. Reviewers receive only the reason
and changed-part diff. A claim under an unreviewed plan is refused. Each
`port_claim` of a committed, checked-out revision:

1. **Gates**, at no cost: the scope, blank-line-only files, the growth floor (a reviewed
   stage's own diff, tests included, may not grow in tokens, whatever happens to the stages
   before it), the house rules, the cited tests, fixes the candidate lacks, and the profile's own
   gates, such as everything the plan's `symbols` promise for the swap, and that the swap leaves
   the pure crate's production code to the Rust stage. An operator who accepts a
   refused revision's growth runs **rust-port: Waive the growth floor**, which lets that exact
   revision past the floor once and tells the worker to claim it again; every other gate, check
   and review still runs. Once admitted, even on reused evidence, its size is the stage's new
   floor, lowered only by later reviews. A waived revision held back by a failed check or finding
   keeps its waiver; a fix in a new revision needs another. A later revision that passes the
   floor withdraws the refusal from waiving. Any other gate problem the owner or a maintainer
   accepts, such as a house rule, the scope or a profile gate, an operator waives with
   **rust-port: Waive claim gates** in the worker's thread. It offers the problems of the last
   claim the gates refused, worded as reported, one or all of them, and requires the reason and
   who approved it. Claiming that exact revision again leaves out only those problems: every
   other gate, check, review and admission rule still runs, and the reviewers and the stage PR
   are told what was waived and why. A new revision, even a rebase, needs a new waiver, and a
   gate that stops early, as the scope does, may report more once waived. A refused worker
   reports an approved exception with `port_blocked`; a stopped job's notification names the
   operator commands that could unblock it. Waivers cover gates only: a failed check other than
   a benchmark slowdown, CI, and reviewer findings have no waiver.
2. **Checks**, in cost-ordered groups, one at a time: every check in a group runs and its failures
   are reported together, stopping before the next group if any failed. Bench runs alone, last;
   then every fixed finding's reproduction. A maintainer who accepts a benchmark slowdown, say to
   judge it with macro benchmarks instead, has an operator run **rust-port: Waive a benchmark
   regression** in the worker's thread. It offers the latest claim of a stage that failed only
   because a bench check measured Rust too slow, never a bench that crashed or measured
   incompletely, and records the reason given. Claiming that exact revision again runs every
   check; that bench command's slowdown stays a failure in the evidence, its finding closes as
   `waived`, not `passed`, and the cited tests, reproductions, reviewers and admission go on as
   usual. Reviewers and the PR are told it failed and why it was waived. A waiver covers one
   revision and one bench command: any other failure still holds the claim back, and a fix in
   a new revision, even a rebase, needs another.
3. **Reviewers**, if all passed: one thread per role for the whole job, including the plan and
   its amendments. Threads rotate near 200k context tokens with their role's open and closed
   findings. A finding blocks only if its failing test fails, its deletion keeps the tests
   passing, or it cites a rule. The final swap also gets a fresh Correctness read, which blocks
   only on reproduced bugs. Reviewers call `submit_review`; invalid findings throw for correction
   in the same turn. A turn ending without a submission gets one nudge, then fails on a second
   miss or after two minutes. Final messages are not parsed.
4. **Admission**, if the evidence passed and no blocking finding holds the stage: the stage PR is
   opened or updated, stacked on the one before it, and the same worker goes on to the next
   stage. A stage normally descends from the admitted one before it. Once that stage's PR has
   merged exactly its admitted head, a squash or rebase merge included, the next stage may
   instead be rebased onto the base branch carrying the merge commit. The merge is recorded, the
   merged stage can no longer be claimed, and its size still counts toward the stages after it.
   Publication never overwrites a PR head pushed outside the plugin; once an operator accepts
   such a push with **rust-port: Adopt a PR head pushed outside the plugin**, the next claim of
   that stage may replace it. Adopting admits nothing. A stage skipped for changing nothing
   holds nothing, so the stage after it stands on the base branch wherever it moves: rebasing
   the stack never needs the skipped stage claimed again.

Evidence is an append-only assessment history. A claim reuses the latest assessment matching its
stage, candidate, base and the hash of the header plus every stage up to that one. Amending a part
invalidates it and every later admission, preserving earlier evidence and reviewer threads. Every
PR records the reason and diff. Everything left to do is a finding; the worker closes
reviewer findings and comments, and failed checks and CI close themselves. A no-change of a
confirmed reviewer finding goes to the reviewer that raised it; if that reviewer rejects it or
cannot be asked, the finding blocks until an operator runs **rust-port: Settle a disputed
finding**, which dismisses it or upholds it for the worker to fix. A no-change that keeps code
for speed is measured first: the stage's bench check runs alternately with the code and with the
finding's deletion, judged by the same Criterion ratio as the benchmark gate. Only a speedup in
every run goes to the reviewer, who must also confirm the benchmark's input exercises the code;
an inconclusive measurement goes straight to the operator.

A `coverage` stage's test check reports each module source's flow test coverage and the lines
still uncovered on its PR, the same way.

Size pressure in `core/size.ts` spans the whole port, tests and benches included. The C allowance
is frozen at planning; the comparison follows rebases without charging upstream work. Every size
can be assessed and admitted; unusually large ports alert the operator and mark the PR for human
review. An operator who accepts a port's size runs **rust-port: Grant size budget**, which shows
the measurements and raises every limit by the tokens granted; agents cannot. A grant clears a
PR's over-budget mark when that PR is next published. Measurements stay in private state and
logs, not worker results or reviewer briefs.
The pinned grammar WASMs live in `syntax/`; their npm versions and shared MIT notice are in
`syntax/LICENSE`. Updating a grammar means replacing its WASM from that package. Only the runtime
is installed and bundled; no grammar source packages or native addons are needed.

The benchmark check saves each fresh C/Rust pair's Criterion medians and percentage time
difference with that evidence. The Rust PR shows the table outside the folded run record,
including when publication is retried or the retrospective updates it. C is the baseline:
`100 × (Rust / C − 1)`, negative for less time. The table describes microbenchmarks, not
end-to-end speedups; comparison-scope caveats belong in the planned PR body.

## State and debugging

`.amp/rust-port/state.json` holds the job, evidence and findings; `runs/` the diffs and check
logs; `debug.log` every step, also sent to Amp's log. Existing keyed evidence and reviewer labels
are converted when loaded. An unrecognized state format is refused: move it aside.

```sh
tail -f .amp/rust-port/debug.log
```

## Budget and continuation

A job runs 30 assessments; a rejected claim, a reviewer failure and reused evidence cost none.
After each turn the worker continues only while it has budget, has not reported a blocker with
`port_blocked`, and the last continued turn moved the job. A finished job waiting for CI sleeps
until its GitHub subscription wakes it. Otherwise it waits for a human, who can run **rust-port:
Grant assessments** from the command palette; agents cannot.

To measure a run, use `amp threads usage <id> --details` and `amp threads export <id>` for each
worker thread (`job.owner`) and each reviewer thread; reviewer thread IDs and check times are in
the evidence.

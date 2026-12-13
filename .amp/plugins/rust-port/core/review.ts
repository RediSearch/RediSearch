/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

/**
 * Reviewer threads: what they are told, how a stage's reviewers run, and the proposals they reply
 * with, which {@link confirmProposals} then tries.
 */
import type { CheckResult } from './checks.ts';
import type { FileRef, Finding, Measurement, Repro } from './job.ts';
import { describePlan, type Amendment, type Plan } from './plan.ts';
import type { Host, Profile, Stage } from './ports.ts';

const ROLE = `You are an independent, read-only reviewer.

Please review these changes carefully. They were written by my intern, who is a bad programmer
and was often drunk or high while working. Their code has broken production before. Do not
trust any of it: assume every line is wrong until you have checked it yourself. Anything you
miss ships.

The plugin runs the checks and judges their results; do not review check logs or build output,
unless a dispute names logs for you to judge.
Read the diff and the code it touches; follow callers and other modules only as far as a finding
needs, with Grep before Read, so your context holds the change rather than the codebase.
You cannot run commands; the plugin runs your reproductions for you.`;

export interface Reviewer {
  name: string;
  instructions: string;
  /**
   * What it challenges in the plan before any stage is implemented; reviewers without it do not
   * review the plan.
   */
  plan?: string;
  /** The stages it reviews; every stage when absent. */
  stages?: Stage[];
  /** Stages that also get an independent, fresh read of this role. */
  fresh?: Stage[];
}

/** A finding as a reviewer reported it, before the plugin checks its evidence. */
export interface Proposal {
  /** The stage a plan finding holds back. */
  stage?: Stage;
  location: string;
  scenario: string;
  correction: string;
  refs: FileRef[];
  repro?: Repro;
  deletion?: { patch: string };
}

export interface Review {
  role: string;
  stage: Stage;
  /** Independent read, with no role history; only reproduced bugs block. */
  fresh?: boolean;
  thread: string;
  proposals: Proposal[];
}

interface Run {
  owner: string;
  signal: AbortSignal;
  timeoutMs: number;
  threads: Record<string, string>;
  findings: Finding[];
  debug: (message: string) => void;
}

interface StageReview<X extends object> {
  plan: Plan<X>;
  profile: Profile<X>;
  stage: Stage;
  candidate: string;
  base: string;
  diff: string;
  stat: string;
  /** What the profile asks reviewers to look at in this diff. */
  notes?: string;
  /** Checks that failed on a slowdown an operator waived, so reviewers are not told they passed. */
  waived?: CheckResult[];
}

const at = (r: { path: string; line?: number }) => `${r.path}${r.line ? `:${r.line}` : ''}`;

/** The runners a reproduction may use, as the reviewers and the worker read them. */
export const runnerList = (profile: Pick<Profile, 'testRunners'>) =>
  profile.testRunners.map((r) => `\`${r}\``).join(', ');

const replyFormat = (profile: Pick<Profile, 'testRunners' | 'ruleFiles'>, fresh = false) => `
Call submit_review with:
{"findings": [{"location": "file:line or symbol",
  "scenario": "the input or state, and the wrong result it produces",
  "correction": "the smallest change that fixes it; prefer deleting code to adding it",
  "refs": [{"path": "file relative to the workspace root", "line": 12}],
  "repro": {"path": "test file", "test": "test name", "command": "runs that test from the root",
    "patch": "unified diff, as git apply takes it, adding the failing test"},
  "deletion": {"patch": "unified diff removing code the stage does not need"}}]}
\`refs\` cites where the defect is and, for a broken rule, the rule's line in ${profile.ruleFiles};
cite deleted code by its line in the diff file. A finding whose refs do not hold is discarded. A
finding blocks only when the plugin confirms it: its repro patch, touching tests only, applies and
its command (one of ${runnerList(profile)}) then fails.${
  fresh
    ? ' Rule citations, deletions and other concerns are suggestions.'
    : ' Its deletion patch also confirms it when, touching no test, it removes more than it adds and every test check still passes; or it cites a rule. Anything else is a suggestion.'
} Report each problem once; return
{"findings": []} when there is nothing to report. Your final message is not a submission.`;

/** The reviewers of `stage`. */
export const reviewersOf = (profile: Pick<Profile, 'reviewers'>, stage: Stage) =>
  profile.reviewers.filter((r) => !r.stages || r.stages.includes(stage));

/** How findings, logs and thread labels name a reviewer, e.g. `swap / Correctness`. */
export const reviewerLabel = (stage: Stage, role: string) => `${stage} / ${role}`;

/** What the stage's reviewers read first. */
export function reviewBrief<X extends object>(reviewer: Reviewer, o: StageReview<X>): string {
  const { deliverable, paths, checks } = o.plan.stages[o.stage];
  const stages = o.profile.stages.map((s) => s.name);
  const number = stages.indexOf(o.stage) + 1;
  const later = stages.slice(number).map((s) => `\`${s}\`: ${o.plan.stages[s].deliverable}`);
  return `# ${reviewerLabel(o.stage, reviewer.name)} review, stage ${number} of ${stages.length}

## This stage must deliver

${deliverable}

It may change only ${paths.map((p) => `\`${p}\``).join(', ')}.
Later stages: ${later.join(' ') || 'none'}

## Candidate

Revision \`${o.candidate}\` is checked out; read files from the working tree. Base \`${o.base}\`.
The full diff is in \`${o.diff}\`.

\`\`\`
${o.stat}
\`\`\`

These checks passed: ${checks
    .flat()
    .filter((c) => !o.waived?.some((w) => w.command === c.command))
    .map((c) => `\`${c.command}\``)
    .join(', ')}.
${(o.waived ?? []).map((w) => `\`${w.command}\` failed: ${w.problem} ${w.waived!.by} waived it: ${w.waived!.reason}\n`).join('')}${o.notes ? `\n${o.notes}\n` : ''}
Repository rules are in ${o.profile.ruleFiles}.

## The plan

The plan is the author's design, not a specification to accept: a defect it prescribes or defers
is still a defect, so raise it.

${describePlan(o.plan, o.profile)}
`;
}

const planReplyFormat = (stages: Stage[]) => `
Call submit_review with:
{"findings": [{"stage": "the stage the defect would be built in: one of ${stages.join(', ')}",
  "location": "the part of the plan, e.g. structure, interfaces or stages.<name>.body",
  "scenario": "what goes wrong if the stages are built as planned",
  "correction": "the smallest change to the plan that avoids it",
  "refs": [{"path": "file relative to the workspace root", "line": 12}]}]}
\`refs\` may be empty, but a ref that does not hold discards its finding. Each finding blocks its
stage until the author fixes it or amends the plan so you no longer raise it. Raise design defects,
not wording; report each once; return {"findings": []} when the plan holds.`;

/** A role can review both the design and code without changing agents between stages. */
function reviewerRole(
  reviewer: Reviewer,
  profile: Pick<Profile, 'stages' | 'testRunners' | 'ruleFiles'>,
  fresh: boolean,
) {
  return `${ROLE}\n\n## Code reviews\n\n${reviewer.instructions}\n${replyFormat(profile, fresh)}${reviewer.plan && !fresh ? `\n## Plan reviews\n\n${reviewer.plan}\n${planReplyFormat(profile.stages.map((s) => s.name))}` : ''}`;
}

/**
 * The plan reviews use the job's role threads, also used for code reviews, asked about each
 * amendment. A missing submission throws, because then the plan is unreviewed.
 */
export async function reviewPlan<X extends object>(
  host: Host,
  o: Run & { plan: Plan<X>; profile: Profile<X>; amendment?: Amendment },
): Promise<Review[]> {
  const prs = o.profile.stages.map(({ name }) => {
    const { deliverable, title, body } = o.plan.stages[name];
    return `### \`${name}\`: ${title}\n\n${deliverable}\n\nPR body:\n\n${body.replace(/^/gm, '> ')}`;
  });
  // What a plan reviewer reads first: the plan, with every stage's PR as it will be published.
  const brief = `# Plan review, before any stage is built

Review the design, not whether code will follow it: no code exists yet. Read the code the plan
ports from the working tree.

## Stages and their PRs

${prs.join('\n\n')}

## The plan

${describePlan(o.plan, o.profile)}
`;
  const stages = o.profile.stages.map((s) => s.name);
  return runReviewers(host, {
    ...o,
    stage: 'plan',
    planStages: stages,
    reviewers: o.profile.reviewers.filter((r) => r.plan),
    brief: () => brief,
    followUp:
      o.amendment &&
      `# Plan amended

${amendmentBrief(o.amendment)}

Raise again any earlier finding this does not settle, worded as before, and drop those it does.
Raise new findings only on what changed. Call submit_review with your findings.`,
    unrecorded: 'The plan change was not recorded; call it again.',
  });
}

/**
 * What a reviewer is asked once the author answered it: the change since, not the stage again, so
 * findings do not trickle in round after round. `delta` is absent after a rebase.
 */
export function followUpBrief(o: {
  previous: string;
  candidate: string;
  diff: string;
  delta?: string;
  /** What the profile asks reviewers to look at in the whole stage diff. */
  notes?: string;
  amendments?: Amendment[];
}) {
  const [previous, candidate] = [o.previous, o.candidate].map((c) => c.slice(0, 10));
  const change = o.delta
    ? `What changed since: \`${o.delta}\`. The whole stage diff: \`${o.diff}\`.`
    : `It was rebased, so compare its whole diff, \`${o.diff}\`, with the version you reviewed.`;
  return `# Re-review: ${candidate}

The author answered your review of ${previous} and claims ${candidate}. ${change}

Review the change, not the whole stage again:
- Check that each fix does what it says; raise it again only if it does not, and say why.
- Raise a new finding only on lines the change touches${o.amendments?.length ? ' or unchanged implementation affected by the amended plan requirements below' : ''}, unless it crashes, is undefined behavior,
  breaks memory safety or loses data: raise those wherever they are.
- If a fix draws a new problem in the same hunk, raise it once as a design decision, naming the
  trade-off, rather than a third variation of the same concern.
${o.notes ? `\n${o.notes}\n` : ''}
${o.amendments?.map(amendmentBrief).join('\n') ?? ''}
Call submit_review with your findings. An empty list is a good outcome.
`;
}

/** What changed in the plan since this reviewer last read it. */
function amendmentBrief(a: Amendment): string {
  return `Reason: ${a.reason}\nChanged parts: ${a.parts.join(', ')}\n\n\`\`\`diff\n${a.diff}\n\`\`\``;
}

/**
 * What the reviewer that raised a confirmed finding is asked when the author proposes to leave
 * it unchanged. It gets one exchange: a rejection goes to a human, not back to the author.
 */
export function disputeBrief(f: Finding): string {
  const { evidence, reason, performance: p } = f.dispute!;
  const cited = evidence.map((r) => `\`${at(r)}\`${r.test ? ` (${r.test})` : ''}`);
  return `# Dispute: ${f.id}, ${f.title}

You raised this finding, and the plugin confirmed it:

${f.body}

The author proposes to change nothing:

> ${reason}

They cite ${cited.join(', ')}. Read what they cite and check the claim yourself. Accept only if
the finding does not apply as you raised it; a reason that only asserts a benefit, without
evidence you can check, is not enough. If you reject it, a human decides; the author does not
answer again.
${p ? measurementSection(p) : ''}
Call submit_review with {"accept": true or false, ${p ? '"exercised": true or false, ' : ''}"reason": "one or two sentences"}
`;
}

function measurementSection(p: Measurement) {
  const values = (v: number[]) => v.map((x) => x.toPrecision(4)).join(', ');
  return `
## Measurement

The author keeps the code for speed. The plugin ran \`${p.benchmark}\` ${p.kept.length} times with
the code and ${p.removed.length} times with your deletion applied, alternating, reading the statistic
the benchmark gate judges (lower is faster): with the code ${values(p.kept)}; without it
${values(p.removed)}. Every run with the code was faster than every run without it.

The author says the input at \`${at(p.input)}\` exercises the code. Trace it: set
"exercised" to true only if that input reaches the code your deletion removes, on the path the
author says it speeds up; an input that leaves that path early does not. For this dispute you may
read the benchmark logs: ${p.logs.map((l) => `\`${l}\``).join(', ')}.
`;
}

/** A reviewer's submission to {@link disputeBrief}; invalid input stays with the reviewer. */
export function validateVerdict(input: unknown): {
  accept: boolean;
  exercised?: boolean;
  reason: string;
} {
  const json = object(input, 'verdict');
  if (typeof json.accept !== 'boolean') throw new Error('the reply has no accept verdict');
  requiredText(json.reason, 'reason');
  if (json.exercised !== undefined && typeof json.exercised !== 'boolean')
    throw new Error('exercised must be a boolean');
  const exercised = typeof json.exercised === 'boolean' ? json.exercised : undefined;
  return { accept: json.accept, exercised, reason: String(json.reason ?? '').trim() };
}

function object(input: unknown, name: string): Record<string, any> {
  if (!input || typeof input !== 'object' || Array.isArray(input))
    throw new Error(`${name} must be an object`);
  return input;
}

function requiredText(input: unknown, name: string) {
  if (typeof input !== 'string' || !input.trim()) throw new Error(`${name} must be nonempty text`);
}

/** Validates the entire submission before any finding is accepted. */
export function validateProposals(input: unknown, stages?: Stage[]): Proposal[] {
  const { findings } = object(input, 'review');
  if (!Array.isArray(findings)) throw new Error('findings must be an array');
  for (const [i, input] of findings.entries()) {
    const f = object(input, `findings[${i}]`);
    for (const key of ['location', 'scenario', 'correction']) requiredText(f[key], key);
    if (stages && !stages.includes(f.stage))
      throw new Error(`stage must be one of ${stages.join(', ')}`);
    if (!Array.isArray(f.refs)) throw new Error('refs must be an array');
    for (const input of f.refs) {
      const ref = object(input, 'ref');
      requiredText(ref.path, 'ref.path');
      if (ref.line !== undefined && (!Number.isSafeInteger(ref.line) || ref.line < 1))
        throw new Error('ref.line must be a positive integer');
      if (ref.test !== undefined) requiredText(ref.test, 'ref.test');
    }
    if (f.repro !== undefined) {
      const repro = object(f.repro, 'repro');
      for (const key of ['path', 'test', 'patch', 'command'])
        requiredText(repro[key], `repro.${key}`);
    }
    if (f.deletion !== undefined)
      requiredText(object(f.deletion, 'deletion').patch, 'deletion.patch');
  }
  return findings;
}

/**
 * The stage's reviews use the job's role threads; configured stages also get a fresh read. A
 * missing submission throws, because that says nothing about the candidate.
 */
export async function reviewStage<X extends object>(
  host: Host,
  o: StageReview<X> &
    Run & { delta?: string; prior?: { candidate: string }; amendments?: Amendment[] },
): Promise<Review[]> {
  return runReviewers(host, {
    ...o,
    reviewers: reviewersOf(o.profile, o.stage),
    brief: (r: Reviewer) => reviewBrief(r, o),
    followUp: o.prior && followUpBrief({ ...o, previous: o.prior.candidate }),
    unrecorded: 'Nothing was charged; claim again.',
  });
}

/**
 * Runs the job's role threads side by side, rotating large contexts with their finding history.
 * A missing submission fails the assessment rather than admitting an unreviewed candidate.
 */
async function runReviewers(
  host: Host,
  o: Run & {
    profile: Pick<Profile, 'stages' | 'testRunners' | 'ruleFiles'>;
    reviewers: Reviewer[];
    stage: Stage;
    brief: (reviewer: Reviewer) => string;
    followUp?: string;
    unrecorded: string;
    planStages?: Stage[];
  },
): Promise<Review[]> {
  const { stage, owner, signal, timeoutMs, followUp } = o;
  const runs = o.reviewers.flatMap((reviewer) =>
    (reviewer.fresh?.includes(stage) ? [false, true] : [false]).map((fresh) => ({
      reviewer,
      fresh,
    })),
  );
  const reviews = await Promise.allSettled(
    runs.map(async ({ reviewer, fresh }): Promise<Review> => {
      const role = `${fresh ? 'Fresh ' : ''}${reviewer.name}`;
      const label = reviewerLabel(stage, role);
      let thread = fresh ? undefined : o.threads[reviewer.name];
      if (thread && (await host.reviewerTokens(thread).catch(() => Infinity)) >= 200_000) {
        o.debug(`rotating ${reviewer.name} reviewer ${thread}`);
        thread = undefined;
      }
      const handoff = !fresh
        ? `\n\n## Reviewer handoff\n\nEarlier findings for this role (open and closed):\n${JSON.stringify(
            o.findings
              .filter((f) => f.reviewer?.role === reviewer.name)
              .map(({ id, stage, title, body, closed, dispute }) => ({
                id,
                stage,
                title,
                body,
                closed,
                dispute,
              })),
            null,
            2,
          )}`
        : '';
      const message = thread ? (followUp ?? o.brief(reviewer)) : o.brief(reviewer) + handoff;
      try {
        if (!thread) {
          const slug = `${fresh ? 'fresh-' : ''}${reviewer.name}`
            .toLowerCase()
            .replace(/[^a-z0-9]+/g, '-');
          thread = await host.startReviewer({
            parent: owner,
            labels: [stage, slug],
            role: reviewerRole(reviewer, o.profile, fresh),
          });
          if (!fresh) o.threads[reviewer.name] = thread;
        }
        const proposals = await host.ask(thread, message, {
          ...{ signal, timeoutMs },
          validate: (input) => validateProposals(input, o.planStages),
        });
        o.debug(`${label} reviewer ${thread}: ${proposals.length} proposals`);
        return { role, stage, fresh, thread, proposals };
      } catch (error) {
        throw new Error(`${label} reviewer failed (${error})`);
      }
    }),
  );
  signal.throwIfAborted();
  const failed = reviews.filter((r) => r.status === 'rejected');
  if (failed.length) throw new Error(`${failed.map((r) => r.reason).join('; ')}. ${o.unrecorded}`);
  return reviews.flatMap((r) => (r.status === 'fulfilled' ? [r.value] : []));
}

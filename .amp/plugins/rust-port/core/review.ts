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
import { sizeClass } from './diff.ts';
import type { FileRef, Finding, Measurement, Repro } from './job.ts';
import { describePlan, type Plan } from './plan.ts';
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
  /** A fresh correctness read can block only on a reproduced bug. */
  blocking?: 'reproduced';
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
  reviewer: Reviewer;
  label: string;
  thread?: string;
  error?: string;
  proposals: Proposal[];
}

type Run = Pick<Options, 'owner' | 'signal' | 'timeoutMs'> & {
  threads: Record<string, string>;
  findings: Finding[];
  debug: (message: string) => void;
};

interface StageReview<X extends object> {
  plan: Plan<X>;
  profile: Profile<X>;
  stage: Stage;
  candidate: string;
  base: string;
  diff: string;
  stat: string;
  lines: number;
  /** What the profile asks reviewers to look at in this diff. */
  notes?: string;
}

const at = (r: { path: string; line?: number }) => `${r.path}${r.line ? `:${r.line}` : ''}`;

/** The runners a reproduction may use, as the reviewers and the worker read them. */
export const runnerList = (profile: Pick<Profile, 'testRunners'>) =>
  profile.testRunners.map((r) => `\`${r}\``).join(', ');

const replyFormat = (
  profile: Pick<Profile, 'testRunners' | 'ruleFiles'>,
  blocking?: Reviewer['blocking'],
) => `
Reply with only a JSON object:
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
  blocking === 'reproduced'
    ? ' Rule citations, deletions and other concerns are suggestions.'
    : ' Its deletion patch also confirms it when, touching no test, it removes more than it adds and every test check still passes; or it cites a rule. Anything else is a suggestion.'
} Report each problem once; return
{"findings": []} when there is nothing to report.`;

/** The reviewers of `stage`. */
export const reviewersOf = (profile: Pick<Profile, 'reviewers'>, stage: Stage) =>
  profile.reviewers.filter((r) => !r.stages || r.stages.includes(stage));

/** How findings, logs and thread labels name a reviewer, e.g. `swap / Correctness`. */
export const reviewerLabel = (stage: Stage, reviewer: Reviewer) => `${stage} / ${reviewer.name}`;

/** What the stage's reviewers read first. */
export function reviewBrief<X extends object>(reviewer: Reviewer, o: StageReview<X>): string {
  const { deliverable, paths, checks } = o.plan.stages[o.stage];
  const stages = o.profile.stages.map((s) => s.name);
  const number = stages.indexOf(o.stage) + 1;
  const big = sizeClass(o.lines);
  const later = stages.slice(number).map((s) => `\`${s}\`: ${o.plan.stages[s].deliverable}`);
  return `# ${reviewerLabel(o.stage, reviewer)} review, stage ${number} of ${stages.length}

## This stage must deliver

${deliverable}

It may change only ${paths.map((p) => `\`${p}\``).join(', ')}, and adds ${o.lines} lines.${big ? ` ${big.note}` : ''}
Later stages: ${later.join(' ') || 'none'}

## Candidate

Revision \`${o.candidate}\` is checked out; read files from the working tree. Base \`${o.base}\`.
The full diff is in \`${o.diff}\`.

\`\`\`
${o.stat}
\`\`\`

These checks passed: ${checks.map((c) => `\`${c.command}\``).join(', ')}.
${o.notes ? `\n${o.notes}\n` : ''}
Repository rules are in ${o.profile.ruleFiles}.

## The plan

The plan is the author's design, not a specification to accept: a defect it prescribes or defers
is still a defect, so raise it.

${describePlan(o.plan, o.profile)}
`;
}

const planReplyFormat = (stages: Stage[]) => `
Reply with only a JSON object:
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
) {
  return `${ROLE}\n\n## Code reviews\n\n${reviewer.instructions}\n${replyFormat(profile, reviewer.blocking)}${reviewer.plan ? `\n## Plan reviews\n\n${reviewer.plan}\n${planReplyFormat(profile.stages.map((s) => s.name))}` : ''}`;
}

/**
 * The plan reviews use the job's role threads, also used for code reviews.
 */
export async function reviewPlan<X extends object>(
  host: Host,
  o: Run & { plan: Plan<X>; profile: Profile<X> },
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
  return runReviewers(host, {
    ...o,
    stage: 'plan',
    reviewers: o.profile.reviewers.filter((r) => r.plan),
    brief: () => brief,
    role: (r) => reviewerRole(r, o.profile),
    followUp: `# Plan amended

The author amended the plan; all of it follows. Raise again, worded as before, each of your
earlier findings it does not address, and drop those it does. Raise new findings only on what
changed. Reply in the same JSON format.

${brief}`,
    unrecorded: 'The plan was not recorded; call it again.',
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
}) {
  const [previous, candidate] = [o.previous, o.candidate].map((c) => c.slice(0, 10));
  const change = o.delta
    ? `What changed since: \`${o.delta}\`. The whole stage diff: \`${o.diff}\`.`
    : `It was rebased, so compare its whole diff, \`${o.diff}\`, with the version you reviewed.`;
  return `# Re-review: ${candidate}

The author answered your review of ${previous} and claims ${candidate}. ${change}

Review the change, not the whole stage again:
- Check that each fix does what it says; raise it again only if it does not, and say why.
- Raise a new finding only on lines the change touches, unless it crashes, is undefined behavior,
  breaks memory safety or loses data: raise those wherever they are.
- If a fix draws a new problem in the same hunk, raise it once as a design decision, naming the
  trade-off, rather than a third variation of the same concern.
${o.notes ? `\n${o.notes}\n` : ''}
Reply in the same JSON format. An empty list is a good outcome.
`;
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
Reply with only a JSON object: {"accept": true or false, ${p ? '"exercised": true or false, ' : ''}"reason": "one or two sentences"}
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

/** A reviewer's answer to {@link disputeBrief}; throws if it holds no readable verdict. */
export function parseVerdict(text: string): {
  accept: boolean;
  exercised?: boolean;
  reason: string;
} {
  const json = JSON.parse(text.slice(text.indexOf('{'), text.lastIndexOf('}') + 1));
  if (typeof json.accept !== 'boolean') throw new Error('the reply has no accept verdict');
  const exercised = typeof json.exercised === 'boolean' ? json.exercised : undefined;
  return { accept: json.accept, exercised, reason: String(json.reason ?? '').trim() };
}

/** The proposals in a reviewer's reply; throws if it holds no readable verdict. */
export function parseProposals(text: string): Proposal[] {
  const json = text.slice(text.indexOf('{'), text.lastIndexOf('}') + 1);
  // Malformed proposals are kept for the plugin to drop and log, so one does not fail the rest.
  return JSON.parse(json).findings.map((f: Proposal): Proposal => {
    const { path, test, patch, command } = f.repro ?? {};
    const given = (v: unknown) => typeof v === 'string' && v !== '';
    const repro = [path, test, patch, command].every(given) ? f.repro : undefined;
    const deletion = given(f.deletion?.patch) ? f.deletion : undefined;
    return { ...f, refs: Array.isArray(f.refs) ? f.refs : [], repro, deletion };
  });
}

interface Options {
  reviewer: Reviewer;
  /** What the reviewer's thread is told it is. */
  role: string;
  stage: Stage;
  owner: string;
  brief: string;
  /** The reviewer's earlier thread and what to ask it, to review the change since. */
  resume?: { thread: string; message: string };
  signal: AbortSignal;
  timeoutMs: number;
}

/**
 * Runs a read-only reviewer thread, or resumes its earlier one, and parses what it proposes. A
 * failed thread is retried once with a fresh one, unless the review was cancelled.
 */
export async function runReviewer(host: Host, o: Options): Promise<Review> {
  const resumed = o.resume && (await tryReviewer(host, o, o.resume));
  if (resumed && (!resumed.error || o.signal.aborted)) return resumed;
  const first = await tryReviewer(host, o);
  return first.error && !o.signal.aborted ? tryReviewer(host, o) : first;
}

async function tryReviewer(host: Host, o: Options, resume?: Options['resume']): Promise<Review> {
  const name = reviewerLabel(o.stage, o.reviewer);
  let thread = resume?.thread;
  try {
    const slug = o.reviewer.name.toLowerCase().replace(/[^a-z0-9]+/g, '-');
    thread ??= await host.startReviewer({ parent: o.owner, labels: [o.stage, slug], role: o.role });
    const text = await host.ask(thread, resume?.message ?? o.brief, o);
    return { reviewer: o.reviewer, label: name, thread, proposals: parseProposals(text) };
  } catch (error) {
    return { reviewer: o.reviewer, label: name, thread, error: String(error), proposals: [] };
  }
}

/**
 * The stage's reviews use the job's role threads; configured stages also get a fresh read.
 */
export async function reviewStage<X extends object>(
  host: Host,
  o: StageReview<X> & Run & { delta?: string; prior?: { candidate: string } },
): Promise<Review[]> {
  const options = {
    ...o,
    brief: (r: Reviewer) => reviewBrief(r, o),
    role: (r: Reviewer) => reviewerRole(r, o.profile),
    followUp: o.prior && followUpBrief({ ...o, previous: o.prior.candidate }),
    unrecorded: 'Nothing was charged; claim again.',
  };
  const reviewers = reviewersOf(o.profile, o.stage);
  const fresh = reviewers
    .filter((r) => r.fresh?.includes(o.stage))
    .map((r) => ({
      ...r,
      name: `Fresh ${r.name}`,
      plan: undefined,
      fresh: undefined,
      blocking: 'reproduced' as const,
      freshRead: true,
    }));
  return runReviewers(host, { ...options, reviewers: [...reviewers, ...fresh] });
}

/**
 * Runs the job's role threads side by side, rotating large contexts with their finding history.
 * A missing review fails the assessment rather than admitting an unreviewed candidate.
 */
async function runReviewers(
  host: Host,
  o: Run & {
    reviewers: (Reviewer & { freshRead?: boolean })[];
    stage: Stage;
    brief: (reviewer: Reviewer) => string;
    role: (reviewer: Reviewer) => string;
    followUp?: string;
    unrecorded: string;
  },
): Promise<Review[]> {
  const { stage, owner, signal, timeoutMs, followUp } = o;
  const reviews = await Promise.all(
    o.reviewers.map(async (reviewer) => {
      let thread = reviewer.freshRead ? undefined : o.threads[reviewer.name];
      if (thread && (await host.reviewerTokens(thread).catch(() => 200_000)) >= 200_000) {
        o.debug(`rotating ${reviewer.name} reviewer ${thread}`);
        thread = undefined;
      }
      const handoff =
        !thread && !reviewer.freshRead
          ? `\n\n## Reviewer handoff\n\nEarlier findings for this role (open and closed):\n${JSON.stringify(
              o.findings
                .filter((f) => f.reviewer?.label.endsWith(` / ${reviewer.name}`))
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
      const review = await runReviewer(host, {
        ...{ reviewer, stage, owner, signal, timeoutMs },
        ...{ brief: o.brief(reviewer) + handoff, role: o.role(reviewer) },
        resume: thread ? { thread, message: followUp ?? o.brief(reviewer) } : undefined,
      });
      if (review.thread && !reviewer.freshRead) o.threads[reviewer.name] = review.thread;
      o.debug(
        `${review.label} reviewer ${review.thread ?? ''} ${review.error ? `failed: ${review.error}` : `${review.proposals.length} proposals`}`,
      );
      return review;
    }),
  );
  signal.throwIfAborted();
  const failed = reviews.filter((r) => r.error);
  if (failed.length)
    throw new Error(
      `${failed.map((r) => `${r.label} reviewer failed (${r.error})`).join('; ')}. ${o.unrecorded}`,
    );
  return reviews;
}

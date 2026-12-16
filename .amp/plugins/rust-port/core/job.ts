/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

/**
 * The job and everything it remembers: the plan, the evidence of each assessment, and the
 * findings, which are everything left to do. Functions here only read and change that state.
 */
import { createHash } from 'node:crypto';
import { fails, type CheckResult } from './checks.ts';
import type { Band } from './size.ts';
import { planParts, type Amendment, type Plan } from './plan.ts';
import type { PR, Stage } from './ports.ts';

/** Assessments a job may run before an operator grants more. */
export const BUDGET = 30;

export const TARGETS = ['plugin', 'policy', 'skills', 'checks', 'reviewers'] as const;
/** Each retro list and the text fields its items need, besides their evidence. */
export const RETRO = {
  mistakes: ['what', 'cost', 'prevention'],
  cuts: ['what', 'lines'],
  improvements: ['problem', 'proposal', 'target'],
} as const;

export interface State<X = {}> {
  job: Job<X>;
  /** Completed assessments in order; retries append rather than replacing earlier attempts. */
  evidence: Evidence[];
  findings: Record<string, Finding>;
}

export interface Job<X = {}> {
  /** The worker thread, which drives the job from its plan to its retrospective. */
  owner: string;
  plan: Plan<X>;
  /** Hash of the last successfully reviewed plan; empty until the first review completes. */
  planHash: string;
  /** Frozen before the first stage; amendments cannot buy more room, only {@link sizeGrants}. */
  sourceTokens: number;
  /** Tokens operators added to every size limit. */
  sizeGrants: { tokens: number; at: string; by: string }[];
  /**
   * Revisions operators let grow past their reviewed stage's floor, once each. `applied` is set
   * when the waived revision is admitted: its size becomes the stage's floor, lowered only by
   * reviews from the `evidence` count on.
   */
  floorWaivers: {
    stage: Stage;
    candidate: string;
    /** Absent from waivers recorded before floor waivers took a reason. */
    reason?: string;
    at: string;
    by: string;
    applied?: { tokens: number; evidence: number };
  }[];
  /**
   * Benchmark slowdowns operators accepted, each for one bench `command` of one revision of a
   * stage, with the failure they saw. Claiming that revision again runs every check, and lets that
   * command's slowdown through, as a failure, to the cited tests, reproductions and reviewers.
   */
  benchWaivers: {
    stage: Stage;
    candidate: string;
    command: string;
    problem: string;
    reason: string;
    at: string;
    by: string;
  }[];
  /**
   * Gate problems operators accepted, each for one revision of a stage, worded exactly as the gate
   * reported it. Claiming that revision again leaves only that problem out; every other gate,
   * check and review still runs.
   */
  gateWaivers: GateWaiver[];
  /** The last claim the floor refused, which an operator may waive. */
  floorRefusal?: { stage: Stage; candidate: string; tokens: number; floor: number };
  /** The gate problems of the last claim the gates refused, which an operator may waive. */
  gateRefusal?: { stage: Stage; candidate: string; problems: string[] };
  /** The size band of the last measured claim, refused or not, and how often it repeated. */
  pressure?: { band: Band; repeats: number; stage: Stage; tokens: number };
  started: string;
  admitted: Partial<Record<Stage, { candidate: string; base: string; plan: string }>>;
  prs: Partial<Record<Stage, PR>>;
  /**
   * Admitted stages whose PR merged into the base branch, by the commit that brought them in, with
   * the size they carried, which the stages after them still count.
   */
  merged?: Partial<Record<Stage, { number: number; commit: string; tokens: number }>>;
  /** PR heads pushed outside the plugin that an operator accepted as published. */
  adopted?: { stage: Stage; head: string; replaced: string; at: string; by: string }[];
  /** Assessments run; grants extend {@link BUDGET}. */
  used: number;
  grants: { amount: number; at: string; by: string }[];
  /** Number of the last finding created, and of the last one shown to the worker. */
  created: number;
  delivered: number;
  /** IDs of the comments the plugin posted, which feedback collection leaves out. */
  posted: number[];
  /**
   * Each stage PR's comment holding the full diffs of the amendments that changed that stage: the
   * PR it is on, and how many amendments it was last written with. A PR that replaces the stage's
   * gets a comment of its own.
   */
  amendmentComments?: Partial<
    Record<Stage, { pr: number; id: number; url: string; amendments: number }>
  >;
  /** A blocker the worker reported; its next claim clears it. */
  blocked?: string;
  /** One thread per reviewer role, shared by plan reviews and every stage of this job. */
  reviewers?: Record<string, string>;
  amendments?: Amendment[];
  /** {@link progressMark} at the last automatic continuation. */
  continued?: string;
  retro?: Retro;
}

export interface GateWaiver {
  stage: Stage;
  candidate: string;
  problem: string;
  reason: string;
  at: string;
  by: string;
}

/** What one assessment of a candidate showed, bound to its stage, base and plan. */
export interface Evidence {
  stage: Stage;
  candidate: string;
  base: string;
  plan: string;
  /** {@link patchId} of the stage's diff: equal for the same change rebased. */
  patch: string;
  checks: CheckResult[];
  /** Historical thread links, not the job's current role registry. Empty when checks failed. */
  reviewers: string[];
  /** Number of amendments the reviewers had seen for this assessment. */
  amendments?: number;
  tokens: number;
  /** The stage's own growth over its base, which its growth floor bounds. */
  stageTokens?: number;
}

/** A file in the workspace, a line of it, or a test it names, as evidence the plugin checks. */
export interface FileRef {
  path: string;
  line?: number;
  test?: string;
}
export type Ref = FileRef | { finding: string };

/** A failing test as a patch adding it to `path`, and the command that runs it. */
export interface Repro {
  path: string;
  test: string;
  patch: string;
  command: string;
}

/**
 * Who closes a finding: the worker closes reviewer findings, plan review findings and review
 * comments; failed checks and CI close themselves once they pass. A plan finding also closes once
 * the plan is amended and its reviewer no longer raises it.
 */
export type FindingSource = 'review' | 'plan' | 'comment' | 'check' | 'ci';

export interface Finding {
  readonly id: string;
  /** Identity of what was reported; exact duplicates share it. */
  readonly key: string;
  readonly source: FindingSource;
  readonly stage: Stage;
  /** The revision it was raised against. */
  readonly revision: string;
  readonly blocking: boolean;
  readonly title: string;
  readonly body: string;
  /** The failing test that reproduced it, which every later claim re-runs. */
  readonly repro?: Repro;
  /** The deletion patch that confirmed it: every test check passed without the code. */
  readonly deletion?: string;
  /** The reviewer that raised it, whose thread decides a no-change of a confirmed finding. */
  readonly reviewer?: { role: string; thread?: string };
  /** The worker's no-change for a confirmed reviewer finding, until it is closed. */
  dispute?: Dispute;
  links: string[];
  /** The forge comments to answer and threads to resolve; each is dropped once done. */
  replies?: { pr: number; comment?: number; thread?: string }[];
  /** The PRs a reply was posted on. */
  answered?: number[];
  closed?: {
    /**
     * `superseded`: the same failure was reported again on a newer revision. `waived`: the check
     * failed again, but an operator, `approvedBy`, accepted its slowdown for the `reason` given.
     */
    resolution: 'fixed' | 'no-change' | 'passed' | 'superseded' | 'waived';
    reason?: string;
    evidence?: FileRef[];
    /** Who accepted the no-change of a confirmed reviewer finding: its reviewer or a human. */
    approvedBy?: string;
  };
}
export type NewFinding = Omit<Finding, 'id'>;

/**
 * A no-change the worker proposed for a confirmed reviewer finding. Its reviewer gets one
 * exchange; when it rejects or cannot answer, a human rules, and the finding blocks until then.
 */
export interface Dispute {
  reason: string;
  evidence: FileRef[];
  /** The plugin's measurement, when the reason is performance. */
  performance?: Measurement;
  /** Why a human must rule: the reviewer's rejection, or why it could not be asked. */
  escalated?: string;
  /** The human who ruled that the finding stands, so it must be fixed. */
  upheld?: string;
}

/**
 * A benchmark run alternately with the disputed code and with its confirmed deletion applied,
 * each value the statistic the benchmark gate judges, lower meaning faster.
 */
export interface Measurement {
  benchmark: string;
  /** Where the benchmark's input is, which the author says reaches the disputed code. */
  input: FileRef;
  kept: number[];
  removed: number[];
  verdict: 'faster' | 'slower' | 'inconclusive';
  logs: string[];
}

/** Whether a no-change needs its reviewer's or a human's approval: a confirmed reviewer finding. */
export const needsApproval = (f: Finding) =>
  (f.source === 'review' || f.source === 'plan') && f.blocking;

/** Whether a finding waits for a human to rule on its dispute. */
export const awaitsRuling = (f: Finding) =>
  !f.closed && !!f.dispute?.escalated && !f.dispute.upheld;

/** A postmortem about the next iteration: what went wrong, what to cut, what to change. */
export interface Retro {
  mistakes: { what: string; cost: string; prevention: string; evidence: Ref[] }[];
  cuts: { what: string; lines: string; evidence: Ref[] }[];
  improvements: {
    problem: string;
    proposal: string;
    target: (typeof TARGETS)[number];
    evidence: Ref[];
  }[];
}

/** A short digest of `parts`, independent of the order of keys in any object among them. */
export function hash(...parts: unknown[]): string {
  const sorted = (_: string, value: unknown) =>
    value && typeof value === 'object' && !Array.isArray(value)
      ? Object.fromEntries(Object.entries(value).sort(([a], [b]) => a.localeCompare(b)))
      : value;
  return createHash('sha256').update(JSON.stringify(parts, sorted)).digest('hex').slice(0, 16);
}

export function newState<X extends object>(owner: string, plan: Plan<X>): State<X> {
  const job: Job<X> = {
    ...{ owner, plan, planHash: '', started: new Date().toISOString() },
    ...{ sourceTokens: 0, sizeGrants: [], floorWaivers: [], benchWaivers: [], gateWaivers: [] },
    ...{ admitted: {}, prs: {}, used: 0, grants: [], created: 0, delivered: 0, posted: [] },
  };
  return { job, evidence: [], findings: {} };
}

export const budget = (job: Job) => job.grants.reduce((sum, g) => sum + g.amount, BUDGET);

/** Tokens operators granted on top of the size allowance. */
export const sizeGranted = (job: Job) => job.sizeGrants.reduce((sum, g) => sum + g.tokens, 0);

/** Why the job may not go on without a human, if it may not. */
export function stopReason(job: Job): string | undefined {
  if (job.blocked) return `blocked: ${job.blocked}`;
  if (job.used >= budget(job)) return `the assessment budget (${budget(job)}) is used up`;
}

/** Changes whenever a turn moved the job: an assessment, a finding raised or closed, an admission. */
export function progressMark(state: State): string {
  const closed = Object.values(state.findings).filter((f) => f.closed).length;
  const { used, created, admitted, retro, planHash } = state.job;
  return hash(used, created, closed, admitted, !!retro, planHash);
}

/** The plan's stages, in the profile's order, which the engine keeps them in. */
export const stageOrder = (job: Job): Stage[] => Object.keys(job.plan.stages);

export const previousStage = (job: Job, stage: Stage): Stage | undefined =>
  stageOrder(job)[stageOrder(job).indexOf(stage) - 1];

/** Admission depends on the header and the stage's prefix, never on a later part. */
export const stagePlanHash = (job: Job, stage: Stage): string => {
  const parts = planParts(job.plan);
  return hash(
    parts.header,
    ...stageOrder(job)
      .slice(0, stageOrder(job).indexOf(stage) + 1)
      .map((s) => parts[s]),
  );
};

/** Whether the stage was admitted with nothing to change, as its base. */
export const unchanged = (job: Job, stage: Stage): boolean =>
  !!job.admitted[stage] && job.admitted[stage].candidate === job.admitted[stage].base;

/**
 * The admitted revision `stage` is built on: that of the nearest earlier stage that changed
 * something, passing over skipped stages, which hold nothing. Undefined when the stage stands on
 * the base branch, wherever it is: no such stage remains, or the one reached merged into it.
 */
function builtOn(job: Job, stage: Stage): string | undefined {
  const prev = previousStage(job, stage);
  if (!prev || job.merged?.[prev]) return undefined;
  return unchanged(job, prev) ? builtOn(job, prev) : job.admitted[prev]!.candidate;
}

/**
 * A stage stays admitted while the plan and the admitted stage it was built on are unchanged. Once
 * that stage merged, the claim checked that the base carries its merge instead.
 */
export function isAdmitted(job: Job, stage: Stage): boolean {
  // A merged stage is final: no amendment can change what the base branch already carries.
  if (job.merged?.[stage]) return true;
  const admission = job.admitted[stage];
  const prev = previousStage(job, stage);
  if (admission?.plan !== stagePlanHash(job, stage)) return false;
  if (!prev) return true;
  if (!isAdmitted(job, prev)) return false;
  const base = builtOn(job, stage);
  return base === undefined || admission.base === base;
}

/** The latest assessment of exactly this stage, candidate, base and plan. */
export const evidenceFor = (
  state: State,
  stage: Stage,
  o: { candidate: string; base: string; plan: string },
) =>
  state.evidence.findLast(
    (e) =>
      e.stage === stage && e.candidate === o.candidate && e.base === o.base && e.plan === o.plan,
  );

/** Whether nothing in the evidence holds the stage back; a waived slowdown still shows as failed. */
export const passed = (evidence: Evidence) => !evidence.checks.some(fails);

/** The stage's reviewed evidence, including before amendments, oldest first. */
export const reviewedEvidence = (state: State, stage: Stage) =>
  state.evidence.filter((e) => e.stage === stage && e.reviewers.length);

/** The operator's waiver that still lets `candidate` of `stage` past its floor, if any. */
export const pendingWaiver = (job: Job, stage: Stage, candidate: string) =>
  job.floorWaivers.find((w) => w.stage === stage && w.candidate === candidate && !w.applied);

/**
 * The most tokens a reviewed stage's own diff may grow to: the size of its last admitted waived
 * revision, lowered by every review since, or before any, its smallest reviewed size; unbounded
 * before its first review. Being the stage's own, it holds whatever happens to the stages before
 * it. Evidence measured only for the whole port counts with that size.
 */
export function growthFloor(state: State, stage: Stage): number {
  const applied = state.job.floorWaivers
    .flatMap((w) => (w.stage === stage && w.applied ? [w.applied] : []))
    .sort((a, b) => a.evidence - b.evidence)
    .at(-1);
  const since = state.evidence.slice(applied?.evidence ?? 0);
  return Math.min(
    applied?.tokens ?? Infinity,
    ...since
      .filter((e) => e.stage === stage && e.reviewers.length)
      .map((e) => e.stageTokens ?? e.tokens),
  );
}

/**
 * The replies due on review threads: a no-change answer at once, a fix once its stage's PR moved
 * past the revision the finding was raised on, quoting the head that carries it.
 */
export function repliesDue(state: State): { finding: Finding; reply: string }[] {
  return Object.values(state.findings).flatMap((finding) => {
    const { closed, replies, stage, revision } = finding;
    if (!closed || !replies?.length) return [];
    if (closed.resolution !== 'fixed') return [{ finding, reply: closed.reason! }];
    const head = state.job.prs[stage]?.head;
    return head && head !== revision
      ? [{ finding, reply: `Fixed in ${head.slice(0, 10)}: ${closed.reason}` }]
      : [];
  });
}

export function outstanding(state: State): Finding[] {
  const stages = stageOrder(state.job);
  return Object.values(state.findings)
    .filter((f) => !f.closed)
    .sort((a, b) => stages.indexOf(a.stage) - stages.indexOf(b.stage) || seq(a) - seq(b));
}

/** CI runs only after publication, so its findings cannot hold back the admission that publishes. */
export const blocksAdmission = (f: Finding, stage: Stage) =>
  f.stage === stage && f.blocking && f.source !== 'ci';

/** Whether a closed finding still owes a reply, which a fix gets only once it is published. */
export const repliesOwed = (state: State): boolean =>
  Object.values(state.findings).some((f) => f.closed && f.replies?.length);

/** Every stage admitted, nothing outstanding and every reply posted: the retrospective is next. */
export const done = (state: State): boolean =>
  stageOrder(state.job).every((s) => isAdmitted(state.job, s)) &&
  !outstanding(state).length &&
  !repliesOwed(state);

const seq = (f: Finding) => Number(f.id.slice(1));

function insert(state: State, finding: NewFinding) {
  const id = `F${++state.job.created}`;
  state.findings[id] = { id, ...finding };
}

/**
 * Adds findings whose key is new. A duplicate merges into the existing finding: an open one gains
 * its links, and either gains its replies, so a comment on two stacked PRs is answered on both.
 */
export function addFindings(state: State, findings: NewFinding[]): void {
  const byKey = (key: string) => Object.values(state.findings).find((f) => f.key === key);
  for (const finding of findings) {
    const existing = byKey(finding.key);
    // The same comment again on a PR it was answered on is new feedback, such as a regression.
    const again =
      existing?.closed && finding.replies?.find((r) => existing.answered?.includes(r.pr));
    if (!existing) insert(state, finding);
    else if (again) {
      const key = `${finding.key}:${again.thread ?? again.comment}`;
      if (!byKey(key)) insert(state, { ...finding, key });
    } else {
      if (!existing.closed) existing.links = [...new Set([...existing.links, ...finding.links])];
      for (const reply of finding.replies ?? [])
        if (!existing.replies?.some((r) => r.comment === reply.comment))
          existing.replies = [...(existing.replies ?? []), reply];
    }
  }
}

/**
 * Replaces the open findings of one stage and source with the current failures. A failure reported
 * again on another revision, or with other details, supersedes the open one with a new finding,
 * so the worker hears of it.
 */
export function replaceFindings(
  state: State,
  stage: Stage,
  source: FindingSource,
  failures: NewFinding[],
) {
  const open = outstanding(state).filter((f) => f.stage === stage && f.source === source);
  for (const finding of open)
    if (!failures.some((f) => f.key === finding.key)) finding.closed = { resolution: 'passed' };
  for (const failure of failures) {
    const existing = open.find((f) => f.key === failure.key);
    if (existing?.revision === failure.revision && existing.body === failure.body) continue;
    if (existing) existing.closed = { resolution: 'superseded' };
    insert(state, failure);
  }
}

/**
 * Closes a finding the worker may close. On a review thread the reason becomes the reply. A
 * no-change of a confirmed reviewer finding closes only once `approvedBy` accepted it.
 */
export function closeFinding(
  state: State,
  id: string,
  resolution: 'fixed' | 'no-change',
  reason: string | undefined,
  evidence: FileRef[],
  approvedBy?: string,
): Finding {
  const finding = closable(state, id, resolution, reason, evidence);
  if (resolution === 'no-change' && needsApproval(finding) && !approvedBy)
    throw new Error(`${id} is a confirmed reviewer finding: its no-change needs approval`);
  finding.closed = { resolution, reason, evidence, ...(approvedBy && { approvedBy }) };
  return finding;
}

/**
 * Records the worker's no-change of a confirmed reviewer finding, which stays open until its
 * reviewer or a human accepts it. Refused once a human must rule, or ruled that it stands.
 */
export function proposeDismissal(
  state: State,
  id: string,
  reason: string | undefined,
  evidence: FileRef[],
): Finding {
  const finding = closable(state, id, 'no-change', reason, evidence);
  const { upheld, escalated } = finding.dispute ?? {};
  if (upheld) throw new Error(`${id} stands: ${upheld} ruled it must be fixed`);
  if (escalated) throw new Error(`${id} awaits a human ruling (${escalated}); fix it or wait`);
  finding.dispute = { reason: reason!, evidence };
  return finding;
}

/** A human's ruling on a disputed finding: `dismiss` closes it, `uphold` leaves it to be fixed. */
export function settleDispute(state: State, id: string, ruling: 'dismiss' | 'uphold', by: string) {
  const finding = state.findings[id];
  if (!finding || !awaitsRuling(finding)) throw new Error(`${id} awaits no ruling`);
  const { reason, evidence } = finding.dispute!;
  if (ruling === 'uphold') finding.dispute!.upheld = by;
  else closeFinding(state, id, 'no-change', reason, evidence, by);
  return finding;
}

function closable(...[state, id, resolution, reason, evidence]: Parameters<typeof closeFinding>) {
  const finding = state.findings[id];
  if (!finding || finding.closed) throw new Error(`${id} is not an outstanding finding`);
  if (finding.source === 'check' || finding.source === 'ci')
    throw new Error(`${id} closes itself once it passes`);
  if (!evidence.length) throw new Error('Cite evidence: the files, lines or tests that show it');
  if (resolution === 'no-change' && !reason?.trim())
    throw new Error('A no-change resolution needs the reason it does not apply');
  const oneLine = reason?.trim() && reason.length <= 280 && !reason.includes('\n');
  if (finding.replies?.length && !oneLine)
    throw new Error(`${id} is a review thread: give a one-line reason of at most 280 characters`);
  return finding;
}

/** Outstanding findings the worker has not been shown yet; marks them shown. */
export function takeNewFindings(state: State): Finding[] {
  const fresh = outstanding(state).filter((f) => seq(f) > state.job.delivered);
  state.job.delivered = state.job.created;
  return fresh;
}

/** The findings as a numbered to-do list, then how to close them with `closeTool`. */
export function formatFindings(findings: Finding[], closeTool: string): string {
  if (!findings.length) return '';
  const indent = (text: string) => text.replace(/^/gm, '   ');
  const dispute = ({ dispute: d }: Finding) =>
    d &&
    `Your no-change: ${d.reason} ${d.upheld ? `${d.upheld} ruled it stands: fix it.` : d.escalated ? `A human rules on it: ${d.escalated}` : ''}`;
  const items = findings.map((f, i) =>
    [
      `${i + 1}. ${f.id} · ${f.stage} · ${f.title}${f.blocking ? '' : ' · suggestion'}`,
      ...[f.body, dispute(f) || '', f.links.join(' ')].map(indent),
    ]
      .filter((line) => line.trim())
      .join('\n'),
  );
  const any = (test: (f: Finding) => unknown) => findings.some(test);
  const how = [
    any((f) => f.source === 'review' || f.source === 'plan' || f.source === 'comment') &&
      `Close reviewer findings and comments with ${closeTool}: fixed, or no-change with the reason, citing the files, lines or tests that show it.`,
    any((f) => f.source === 'plan') &&
      'A plan finding challenges the design: fix it in the stage, or amend the plan so its reviewer no longer raises it.',
    any(needsApproval) &&
      'A no-change of a confirmed reviewer finding goes to its reviewer, which must accept it; if it rejects it, a human rules.',
    any((f) => f.repro) &&
      "Every later claim re-runs a reproduced finding's test; commit it only if it is a regression test that belongs in the suite.",
    any((f) => f.replies?.length) &&
      'For a PR comment the reason is posted as the reply: one line of at most 280 characters.',
    any((f) => f.source === 'check' || f.source === 'ci') &&
      'Failed checks and CI close themselves once they pass.',
    any((f) => !f.blocking) && 'Suggestions do not hold admission but need closing.',
  ];
  return [...items, how.filter(Boolean).join(' ')].join('\n\n');
}

/** The run as a human reviewing its PRs reads it: its cost, its findings and its retrospective. */
export function runReport(state: State): string {
  const { job } = state;
  const findings = Object.values(state.findings);
  const tally = (key: (f: Finding) => string | undefined, keys: string[]) =>
    keys.map((k) => `${findings.filter((f) => key(f) === k).length} ${k}`).join(', ');
  const assessed = stageOrder(job).map((s) => {
    const claims = state.evidence.filter((e) => e.stage === s).length;
    const at = isAdmitted(job, s) ? job.admitted[s]!.candidate.slice(0, 10) : undefined;
    return `\`${s}\` assessed ${claims} times${at ? `, admitted at ${at}` : ''}`;
  });
  const reviewed = findings.filter((f) => f.source === 'review');
  const lines = [
    '### Run\n',
    `- Started ${job.started}; ${job.used} of ${budget(job)} assessments used, ${job.grants.length} grants.`,
    `- ${assessed.join('; ')}.`,
    `- ${findings.length} findings: ${tally((f) => f.source, ['review', 'plan', 'comment', 'check', 'ci'])}. ` +
      `${reviewed.filter((f) => f.blocking).length} of ${reviewed.length} reviewer findings confirmed or citing a rule.`,
    `- Closed: ${tally((f) => f.closed?.resolution, ['fixed', 'no-change', 'passed', 'superseded', 'waived'])}.`,
    ...job.floorWaivers.map(
      (w) =>
        `- \`${w.stage}\` at ${w.candidate.slice(0, 10)}: growth floor waived by ${w.by} on ${w.at}${w.reason ? `: ${w.reason}` : '.'}`,
    ),
    ...job.benchWaivers.map(
      (w) =>
        `- \`${w.stage}\` at ${w.candidate.slice(0, 10)}: benchmark regression waived by ${w.by} on ${w.at}: ${w.reason} The check \`${w.command}\` failed: ${w.problem}`,
    ),
    ...job.gateWaivers.map(
      (w) =>
        `- \`${w.stage}\` at ${w.candidate.slice(0, 10)}: gate waived by ${w.by} on ${w.at}: ${w.reason} The gate reported: ${w.problem}`,
    ),
    ...Object.entries(job.merged ?? {}).map(
      ([s, m]) => `- \`${s}\` merged as #${m!.number} in ${m!.commit.slice(0, 10)}.`,
    ),
    ...(job.adopted ?? []).map(
      (a) =>
        `- \`${a.stage}\` head ${a.head.slice(0, 10)}, pushed outside the plugin over ${a.replaced.slice(0, 10)}, adopted by ${a.by} on ${a.at}.`,
    ),
  ];
  if (job.retro)
    lines.push(
      '\n### Retrospective\n',
      ...job.retro.mistakes.map(
        (m) => `- Mistake: ${m.what} Cost: ${m.cost} Prevention: ${m.prevention}`,
      ),
      ...job.retro.cuts.map((c) => `- Cut: ${c.what} (${c.lines} lines)`),
      ...job.retro.improvements.map(
        (i) => `- Improve ${i.target}: ${i.problem} Proposal: ${i.proposal}`,
      ),
    );
  // Newest first, so a body cut to fit loses the oldest.
  if (job.amendments?.length)
    lines.push(
      '\n### Plan amendments, newest first\n',
      ...job.amendments.toReversed().map((a) => `- ${a.reason} (${amendedFields(a)})`),
    );
  return lines.join('\n');
}

/** The parts an amendment changed, each with its changed fields when they were recorded. */
const amendedFields = (a: Amendment) =>
  a.parts.map((p) => (a.fields?.[p]?.length ? `${p}: ${a.fields[p].join(', ')}` : p)).join('; ');

/** The amendments that changed `stage` or the header every stage shares, oldest first. */
export const stageAmendments = (job: Job, stage: Stage) =>
  (job.amendments ?? []).filter((a) => a.parts.includes(stage) || a.parts.includes('header'));

/**
 * The comment holding the full diffs of `amendments`, newest first, within `limit` characters.
 * A diff that does not fit is left out, and named, so a later smaller one still shows; names too
 * many to list are cut.
 */
export function amendmentsComment(amendments: Amendment[], limit: number): string {
  const leftOut = (skipped: Amendment[]) =>
    `\n_Left out to fit the comment limit:_\n\n${skipped.map((a) => `- ${a.reason}\n`).join('')}`;
  const room = limit - leftOut(amendments).length;
  let body =
    '### Plan amendments\n\nThe full diff of each amendment that changed this stage, newest first.\n';
  const skipped: Amendment[] = [];
  for (const a of [...amendments].reverse()) {
    const entry = `\n- ${a.reason} (${amendedFields(a)})\n\n\`\`\`diff\n${a.diff}\n\`\`\`\n`;
    if (body.length + entry.length > room) skipped.push(a);
    else body += entry;
  }
  const full = skipped.length ? body + leftOut(skipped) : body;
  return full.length <= limit ? full : full.slice(0, limit - CUT.length) + CUT;
}

const CUT = '\n_Cut to fit the comment limit._\n';

/** Every list has an item, every item its fields and evidence, every improvement a target. */
export function validateRetro(retro: Retro): string[] {
  const errors: string[] = [];
  for (const [list, fields] of Object.entries(RETRO)) {
    const items: any[] = Array.isArray((retro as any)?.[list]) ? (retro as any)[list] : [];
    if (!items.length) errors.push(`${list} needs at least one item`);
    for (const [i, item] of items.entries()) {
      for (const field of fields)
        if (typeof item?.[field] !== 'string' || !item[field].trim())
          errors.push(`${list}[${i}] needs ${field}`);
      if (!item?.evidence?.length) errors.push(`${list}[${i}] needs evidence`);
    }
  }
  for (const [i, item] of (retro?.improvements ?? []).entries())
    if (!TARGETS.includes(item?.target))
      errors.push(`improvements[${i}].target must be one of ${TARGETS.join(', ')}`);
  return errors;
}

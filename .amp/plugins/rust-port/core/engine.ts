/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

/**
 * The engine runs one job: a module ported as stacked PRs, one per stage of the profile.
 *
 * The worker drives it through the operations: it records a plan, then claims each stage with a
 * committed revision. A claim passes the gates, which cost nothing, then pays for an assessment
 * (checks, then reviewers) unless passing evidence for the same revision exists. A stage nothing
 * holds back is admitted and its PR published. One worker thread owns the job from the plan to the
 * retrospective, so what it learned in one stage stays with it in the next. Everything left to do
 * is a finding; forge feedback becomes findings at the start of every turn. After each turn the
 * engine decides whether the worker continues on its own. Once every stage is admitted and nothing
 * is outstanding, a retrospective finishes the job.
 *
 * The sections below follow that story: operations, turns, claiming, publishing, feedback, and the
 * messages the worker reads.
 */
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import {
  fails,
  readLog,
  runChecks,
  slowdown,
  testRan,
  type CheckEnv,
  type CheckResult,
} from './checks.ts';
import {
  confirmProposals,
  performanceVerdict,
  planFindings,
  runReproduction,
  withPatch,
} from './confirm.ts';
import { diffStat, parseDiff, patchId } from './diff.ts';
import { countTokens, measureSize, sizeBand, sizeLimits, sizePressure } from './size.ts';
import { checkClaim } from './gates.ts';
import {
  addFindings,
  amendmentsComment,
  awaitsRuling,
  blocksAdmission,
  budget,
  closeFinding,
  done,
  evidenceFor,
  formatFindings,
  hash,
  isAdmitted,
  stagePlanHash,
  needsApproval,
  newState,
  outstanding,
  passed,
  previousStage,
  proposeDismissal,
  settleDispute,
  sizeGranted,
  unchanged,
  progressMark,
  replaceFindings,
  repliesDue,
  repliesOwed,
  RETRO,
  pendingWaiver,
  growthFloor,
  reviewedEvidence,
  runReport,
  stageAmendments,
  stopReason,
  takeNewFindings,
  TARGETS,
  validateRetro,
  type Evidence,
  type FileRef,
  type Finding,
  type GateWaiver,
  type Measurement,
  type NewFinding,
  type Retro,
  type State,
} from './job.ts';
import {
  citedTests,
  planChange,
  pullRequest,
  validatePlan,
  type Amendment,
  type Plan,
} from './plan.ts';
import type { Forge, Host, Profile, Stage, Vcs } from './ports.ts';
import { checkRefs } from './refs.ts';
import { disputeBrief, validateVerdict, reviewPlan, reviewStage, type Review } from './review.ts';
import { stateFile } from './state-file.ts';

/** How long one assessment's checks and reviewers may take. */
const ASSESSMENT_MINUTES = 90;
/** How long a reviewer may take to decide a disputed finding. */
const DISPUTE_MINUTES = 20;
/** Runs of a disputed benchmark with the code, and as many with its deletion. */
const MEASUREMENT_ROUNDS = 3;
/** A no-change reason that rests on speed, which then needs a measurement. */
const PERFORMANCE_CLAIM =
  /\b(perf(ormance)?|fast(er)?|speed(s|up)?|slow(er|down)?|vectori[sz]\w*|simd|hot ?path|benchmark\w*|latency|throughput|cache)\b/i;

const REF_SCHEMA = {
  type: 'object',
  properties: { path: { type: 'string' }, line: { type: 'number' }, test: { type: 'string' } },
};
const EVIDENCE_SCHEMA = {
  type: 'array',
  items: { ...REF_SCHEMA, properties: { ...REF_SCHEMA.properties, finding: { type: 'string' } } },
};
const RETRO_SCHEMA = Object.fromEntries(
  Object.entries(RETRO).map(([list, fields]) => [
    list,
    {
      type: 'array',
      items: {
        type: 'object',
        properties: {
          ...Object.fromEntries(
            fields.map((f) => [f, { type: 'string', ...(f === 'target' && { enum: TARGETS }) }]),
          ),
          evidence: EVIDENCE_SCHEMA,
        },
        required: [...fields, 'evidence'],
      },
    },
  ]),
);

/** A blocker an operator may waive for one revision of a stage, titled as the operator reads it. */
export type Blocker = { stage: Stage; candidate: string; title: string } & (
  | { kind: 'gate'; problem: string }
  | { kind: 'floor' }
  | { kind: 'bench'; command: string; problem: string }
);

/** A blocker as the worker hears of it: a floor's measurements stay private. */
const toldWorker = (b: Blocker) =>
  b.kind === 'floor' ? `${b.stage} at ${b.candidate.slice(0, 10)}: the growth floor` : b.title;

/** What tells a blocker from every other, its title aside. */
const blockerKey = (b: Blocker) =>
  JSON.stringify([
    b.kind,
    b.stage,
    b.candidate,
    'problem' in b && b.problem,
    'command' in b && b.command,
  ]);

/** Something the worker can do, which the host offers as a tool named by {@link Host.toolName}. */
export interface Operation {
  name: string;
  description: string;
  schema: { type: 'object'; properties: Record<string, object>; required?: string[] };
  run(input: Record<string, unknown>, thread: string, signal: AbortSignal): Promise<string>;
}

export interface EngineOptions<X> {
  /** The checkout the job works in. */
  root: string;
  /** Where the job's state, run logs and debug log live. */
  dir: string;
  profile: Profile<X>;
  host: Host;
  vcs: Vcs;
  forge: (repository: string) => Forge;
  log: (message: string) => void;
  /** Called with the job's summary whenever its state is saved. */
  saved?: (summary: string) => void;
  /** Aborts every assessment, as when the host unloads the plugin. */
  disposed: AbortSignal;
}

export function engine<X extends object>(o: EngineOptions<X>) {
  const { root, profile, host, vcs } = o;
  const stages = profile.stages.map((s) => s.name);
  const { toolName: tool } = host;
  const prefix = `[${profile.name}]`;
  const guidance = (skill: string) => `Load ${profile.name}:${skill}.`;
  // The job's stage order is the profile's: every plan is recorded in it, and a state written
  // before that rule is brought into it when loaded.
  const inStageOrder = (plan: Plan<X>) => {
    plan.stages = Object.fromEntries(stages.map((s) => [s, plan.stages[s]]));
  };
  const { debug, load, loadQuietly, save, enqueue } = stateFile<X>({
    ...{ dir: o.dir, log: o.log },
    prepare: (state) => {
      inStageOrder(state.job.plan);
      // Whole-plan evidence from a running job also proves each prefix of that same plan.
      for (const stage of stages) {
        const admission = state.job.admitted[stage];
        if (admission?.plan === state.job.planHash)
          admission.plan = stagePlanHash(state.job, stage);
      }
      for (const evidence of state.evidence)
        if (evidence.plan === state.job.planHash)
          evidence.plan = stagePlanHash(state.job, evidence.stage);
    },
    saved: (state) => o.saved?.(summary(state)),
  });

  /** Initial plans and amendments pass the same local, remote and project checks. */
  async function checkPlan(plan: Plan<X>, fresh: boolean, recorded?: Plan<X>): Promise<string> {
    const errors = validatePlan(plan, profile);
    if (errors.length) throw new Error(errors.join('\n'));
    inStageOrder(plan);
    errors.push(
      ...(await o.forge(plan.repository).checkRemote({
        remote: plan.remote,
        branches: stages.map((s) => `${plan.branchPrefix}-${s}`),
        fresh,
      })),
    );
    const base = await vcs.fetchBranch(plan.remote, plan.baseBranch);
    errors.push(...((await profile.checkPlan?.(plan, { root, vcs, base, recorded })) ?? []));
    if (errors.length) throw new Error(errors.join('\n'));
    return base;
  }

  /** Failed operations retain role threads, but never an unreviewed plan or evidence. */
  async function withState<T>(state: State<X>, fn: () => Promise<T>): Promise<T> {
    try {
      const result = await fn();
      await save(state);
      return result;
    } catch (error) {
      const recorded = await load();
      if (recorded && hash(recorded.job.reviewers) !== hash(state.job.reviewers)) {
        recorded.job.reviewers = state.job.reviewers;
        await save(recorded);
      }
      throw error;
    }
  }

  function withOwnedJob<T>(name: string, thread: string, fn: (state: State<X>) => Promise<T>) {
    return enqueue(name, async () => {
      const state = await load();
      if (state?.job.owner !== thread)
        throw new Error(`This thread does not own a ${profile.name} job`);
      return withState(state, () => fn(state));
    });
  }

  // ## The worker's operations
  //
  // Every operation but `plan` acts on the job the calling thread owns, in the queue.

  const operations: Operation[] = [
    {
      name: 'plan',
      description: `${guidance('planning')} Record the plan once. Blocks for design review and returns findings. Use amend for later changes.`,
      schema: { type: 'object', properties: { plan: { type: 'object' } }, required: ['plan'] },
      run: (input, thread, signal) =>
        enqueue(tool('plan'), async () => {
          const plan = input.plan as Plan<X>;
          const recorded = await load();
          if (recorded && recorded.job.owner !== thread)
            throw new Error('Another thread owns the job');
          if (recorded) throw new Error('A plan is recorded; amend it.');
          const base = await checkPlan(plan, true);
          const state = newState(thread, plan);
          for (const path of new Set(profile.sizeSources(plan))) {
            const text = await vcs.readFileAt(base, path);
            if (text === undefined) throw new Error(`The module source ${path} is missing`);
            state.job.sourceTokens += await countTokens(text, path);
          }
          await reviewDesign(state, base, signal);
          await save(state);
          return newFindingsMessage(state, `${summary(state)} ${guidance('claiming')}`);
        }),
    },
    {
      name: 'amend',
      description: `${guidance('planning')} Amend the recorded plan with a one-line reason and whole replacement parts: header is every field except stages; stages names the complete stage parts to replace. Reviews only the changed parts. Invalidates the first changed part and every stage after it.`,
      schema: {
        type: 'object',
        properties: {
          reason: { type: 'string' },
          header: { type: 'object' },
          stages: {
            type: 'object',
            properties: Object.fromEntries(stages.map((s) => [s, { type: 'object' }])),
            additionalProperties: false,
          },
        },
        required: ['reason'],
      },
      run: (input, thread, signal) =>
        withOwnedJob(tool('amend'), thread, async (state) => {
          const { job } = state;
          const {
            reason,
            header,
            stages: replacements,
          } = input as {
            reason: string;
            header?: Omit<Plan<X>, 'stages'>;
            stages?: Plan<X>['stages'];
          };
          if (typeof reason !== 'string' || !reason.trim() || /[\r\n]/.test(reason))
            throw new Error('Give a one-line amendment reason');
          if (replacements && Object.keys(replacements).some((s) => !stages.includes(s)))
            throw new Error(`stages must name only ${stages.join(', ')}`);
          if (header && 'stages' in header) throw new Error('header excludes stages');
          const { stages: oldStages, ...oldHeader } = job.plan;
          const plan = {
            ...(header ?? oldHeader),
            stages: { ...oldStages, ...replacements },
          } as Plan<X>;
          const base = await checkPlan(plan, false, job.plan);
          const where = (p: Plan) => [p.repository, p.remote, p.baseBranch, p.branchPrefix];
          if (Object.keys(job.prs).length && hash(where(job.plan)) !== hash(where(plan)))
            throw new Error(
              'The stage PRs are open: repository, remote, baseBranch and branchPrefix are fixed',
            );
          const amendment = planChange(job.plan, plan, reason.trim());
          if (!amendment.parts.length) throw new Error('No plan parts changed');
          job.plan = plan;
          job.amendments = [...(job.amendments ?? []), amendment];
          await reviewDesign(state, base, signal, amendment);
          // Newly raised plan findings can require an otherwise-kept stage to be claimed again.
          for (const f of outstanding(state).filter((f) => f.source === 'plan' && f.blocking))
            delete job.admitted[f.stage];
          // A forge outage must not lose an already-reviewed amendment.
          await save(state);
          for (const stage of stages.filter((s) => job.prs[s]))
            await publish(state, stage, job.prs[stage]!.head);
          const surviving = stages.filter((s) => isAdmitted(job, s));
          return newFindingsMessage(
            state,
            `Amended ${amendment.parts.join(', ')} (${reason.trim()}). Kept: ${surviving.join(', ') || 'none'}. Claim again: ${stages.filter((s) => !isAdmitted(job, s)).join(', ') || 'none'}. ${summary(state)}`,
          );
        }),
    },
    {
      name: 'claim',
      description: `${guidance('claiming')} Claim a committed, checked-out stage revision. Blocks for checks and review; publishes on admission and returns findings.`,
      schema: {
        type: 'object',
        properties: {
          stage: { type: 'string', enum: stages },
          revision: {
            type: 'string',
            description: 'The checked-out commit; the tree must be clean',
          },
        },
        required: ['stage', 'revision'],
      },
      run: ({ stage, revision }, thread, signal) =>
        withOwnedJob(`${tool('claim')} ${stage} ${revision}`, thread, (state) =>
          claim(state, String(stage), String(revision), signal),
        ),
    },
    {
      name: 'blocked',
      description:
        'Report a blocker only a human can resolve, such as missing access or a plan that cannot work. Stops automatic continuation; your next claim clears it.',
      schema: { type: 'object', properties: { reason: { type: 'string' } }, required: ['reason'] },
      run: (input, thread) =>
        withOwnedJob(tool('blocked'), thread, async (state) => {
          state.job.blocked = String(input.reason);
          return 'Reported. Summarize where the work stands and end your turn.';
        }),
    },
    {
      name: 'close',
      description: `${guidance('resolving-findings')} Close a reviewer finding or comment with evidence. A confirmed finding's no-change needs reviewer acceptance or a human ruling. Checks and CI close themselves.`,
      schema: {
        type: 'object',
        properties: {
          id: { type: 'string' },
          resolution: { type: 'string', enum: ['fixed', 'no-change'] },
          reason: {
            type: 'string',
            description: 'Required for no-change and review threads: a short plain-line reply.',
          },
          evidence: { type: 'array', items: { ...REF_SCHEMA, required: ['path'] } },
          performance: {
            type: 'object',
            description:
              'Required when a no-change of a confirmed deletion rests on speed: the plugin benchmarks the code against its deletion. One assessment.',
            properties: {
              benchmark: {
                type: 'string',
                description: 'The benchmark of the stage bench check that measures the claim',
              },
              input: { ...REF_SCHEMA, description: "Where that benchmark's input is defined" },
            },
            required: ['benchmark', 'input'],
          },
        },
        required: ['id', 'resolution', 'evidence'],
      },
      run: (input, thread, signal) =>
        withOwnedJob(`${tool('close')} ${input.id} ${input.resolution}`, thread, async (state) => {
          const { id, resolution, reason, evidence, performance } = input as any;
          const problems = await checkRefs(root, evidence);
          if (problems.length)
            throw new Error(`The evidence does not hold:\n- ${problems.join('\n- ')}`);
          const open = state.findings[id];
          if (resolution === 'no-change' && open && !open.closed && needsApproval(open)) {
            if (!performance && PERFORMANCE_CLAIM.test(reason ?? ''))
              throw new Error(
                `The reason rests on performance: pass \`performance\` so the plugin measures it, or argue ${id} on other grounds`,
              );
            const finding = proposeDismissal(state, id, reason, evidence);
            if (performance)
              finding.dispute!.performance = await measure(state, finding, performance, signal);
            return dispute(state, finding, signal);
          }
          const finding = closeFinding(state, id, resolution, reason, evidence);
          // The admitted candidate does not contain the fix, so the stage must be claimed again.
          if (resolution === 'fixed') delete state.job.admitted[finding.stage];
          // A no-change answer goes out now; a fix is answered when it is published.
          if (resolution === 'no-change') await postReplies(state);
          return `Closed ${id}. ${outstanding(state).length} outstanding.`;
        }),
    },
    {
      name: 'retro',
      description: `${guidance('retrospecting')} Record an evidence-backed postmortem after all stages are admitted, findings closed and CI green. Finishes the job.`,
      schema: { type: 'object', properties: RETRO_SCHEMA, required: Object.keys(RETRO) },
      run: (input, thread) =>
        withOwnedJob(tool('retro'), thread, async (state) => {
          const pending = await collectFeedback(state);
          if (!done(state)) throw new Error('Not done: admit every stage and close every finding');
          if (pending) throw new Error('CI is still running; end your turn until it finishes');
          const retro = input as unknown as Retro;
          const errors = validateRetro(retro);
          if (!errors.length)
            for (const list of Object.keys(RETRO) as (keyof Retro)[])
              for (const [i, item] of retro[list].entries())
                for (const problem of await checkRefs(root, item.evidence, state.findings))
                  errors.push(`${list}[${i}]: ${problem}`);
          if (errors.length) throw new Error(errors.join('\n'));
          // The PRs carry the run's record, which now ends in the retrospective. A failed update
          // throws, and a failed call saves nothing, so the job stays unfinished until both show it.
          state.job.retro = retro;
          for (const stage of stages)
            await publish(state, stage, state.job.admitted[stage]!.candidate);
          return 'Recorded. The job is finished; end your turn.';
        }),
    },
    {
      name: 'findings',
      description: `${guidance('resolving-findings')} List every outstanding finding.`,
      schema: { type: 'object', properties: {} },
      run: (_, thread) =>
        withOwnedJob(tool('findings'), thread, async (state) => {
          const listed = formatFindings(outstanding(state), tool('close'));
          return `${summary(state)}\n\n${listed ? `${guidance('resolving-findings')}\n${listed}` : 'No outstanding findings.'}`;
        }),
    },
  ];

  // ## Turns
  //
  // A turn of the owner starts with what arrived since the last one. A finished turn continues on
  // its own only while the worker can act without a human.

  /** What a turn of the worker starts with: the job's state and its new findings. */
  async function startTurn(thread: string): Promise<string | undefined> {
    if ((await loadQuietly())?.job.owner !== thread) return;
    return enqueue('start', async () => {
      const state = (await load())!;
      await collectFeedback(state).catch((e) => debug(`forge feedback collection failed: ${e}`));
      const content = newFindingsMessage(state, `${prefix} ${summary(state)}`);
      await save(state);
      return content;
    });
  }

  /**
   * Whether the worker continues after a finished turn, and with what: only while it is not
   * blocked, has budget left, and the last continued turn moved the job. A finished job waiting
   * for CI is not continued either: its forge subscription wakes the worker when CI reports.
   */
  async function endTurn(
    thread: string,
  ): Promise<{ continue: string } | { stop: string } | undefined> {
    if ((await loadQuietly())?.job.owner !== thread) return;
    return enqueue('end', async () => {
      const state = (await load())!;
      const { job } = state;
      if (job.retro) return;
      if (stages.every((s) => isAdmitted(job, s))) {
        // An unreachable forge counts as pending only for a finished job, which then sleeps rather
        // than spins. An unfinished one is left to the no-progress guard, so the operator hears.
        const pending = await collectFeedback(state).catch((e) => {
          debug(`forge feedback collection failed: ${e}`);
          return done(state);
        });
        const actionable =
          repliesOwed(state) ||
          outstanding(state).some(
            (f) => f.source !== 'ci' || f.revision === job.prs[f.stage]?.head,
          );
        // A blocked or spent job stops rather than wait, unless it is finished: the retrospective
        // needs no assessment.
        const quiet = done(state) || !stopReason(job);
        if (pending && !actionable && quiet) return void (await save(state));
      }
      const now = progressMark(state);
      const disputed = outstanding(state).filter(awaitsRuling);
      const reason =
        stopReason(job) ??
        (disputed.length
          ? `${disputed.map((f) => f.id).join(', ')} await a human ruling on a disputed no-change`
          : job.continued === now
            ? 'the last continued turn made no progress'
            : '');
      if (reason) {
        debug(`stopped: ${reason}`);
        return { stop: reason };
      }
      job.continued = now;
      await save(state);
      return {
        continue: done(state)
          ? `Every stage is admitted, findings closed and CI green. ${guidance('retrospecting')} Write the retrospective with ${tool('retro')}.`
          : `Continue the ${profile.name} job.`,
      };
    });
  }

  // ## Claiming a stage
  //
  // A claim names a committed, checked-out revision. Gates reject it for free; otherwise it is
  // assessed, unless passing evidence for it exists, and admitted if nothing holds it back.

  async function claim(state: State<X>, stage: Stage, revision: string, signal: AbortSignal) {
    const { job } = state;
    const errors = validatePlan(job.plan, profile);
    if (errors.length)
      throw new Error(
        `The saved plan is no longer valid; amend it with ${tool('amend')} before claiming:\n${errors.join('\n')}`,
      );
    delete job.blocked;
    if (job.planHash !== hash(job.plan))
      throw new Error(
        `The plan has not been reviewed: use ${tool('amend')} to have its design reviewed before claiming`,
      );
    if (job.merged?.[stage])
      throw new Error(`${stage} merged as PR #${job.merged[stage].number}; claim the next stage`);
    const candidate = await vcs.resolveRevision(revision);
    if ((await vcs.currentRevision()) !== candidate)
      throw new Error(`Check out ${candidate} before claiming it`);
    const portBase = await vcs.mergeBase(
      candidate,
      await vcs.fetchBranch(job.plan.remote, job.plan.baseBranch),
    );
    const base = await stageBase(state, stage, candidate, portBase);
    const claimed = { root, vcs, profile, state, stage, base, candidate };
    const measured = await measureSize(vcs, profile, portBase, candidate);
    const { largest } = measured;
    // Merged stages are upstream now, but still count, so a merge neither frees room nor resets it.
    const tokens = measured.tokens + (await mergedTokens(state, stage, portBase));
    const own = (await measureSize(vcs, profile, base, candidate)).tokens;
    // An operator's waiver lets through only the exact problem it names, and only at this revision.
    const gateWaiver = (problem: string) =>
      job.gateWaivers.find(
        (w) => w.stage === stage && w.candidate === candidate && w.problem === problem,
      );
    const gatesWaived: GateWaiver[] = [];
    const problems: string[] = [];
    for (const problem of await checkClaim({ ...claimed, waived: (p) => !!gateWaiver(p) })) {
      const w = gateWaiver(problem);
      if (w) gatesWaived.push(w);
      else problems.push(problem);
    }
    if (gatesWaived.length)
      debug(`${stage} ${candidate} passes waived gates: ${gatesWaived.map((w) => w.problem)}`);
    if (problems.length) job.gateRefusal = { stage, candidate, problems: [...problems] };
    else if (job.gateRefusal?.stage === stage) delete job.gateRefusal;
    const gated = problems.length;
    // Evidence recorded before stage sizes were kept is measured from its own revisions, and kept
    // only once measured: one whose revisions are gone counts with the port's size until then.
    for (const e of reviewedEvidence(state, stage))
      if (e.stageTokens === undefined)
        try {
          e.stageTokens = (await measureSize(vcs, profile, e.base, e.candidate)).tokens;
        } catch (error) {
          debug(`${stage} at ${e.candidate} cannot be measured alone, so counts whole: ${error}`);
        }
    const floor = growthFloor(state, stage);
    const waiver = own > floor ? pendingWaiver(job, stage, candidate) : undefined;
    if (own > floor && !waiver) {
      job.floorRefusal = { stage, candidate, tokens: own, floor };
      problems.push(
        'this fix adds code to a reviewed stage. pay for it by deleting as much as you add',
      );
    } else {
      if (own > floor)
        debug(`${stage} ${candidate} grows past its floor of ${floor} under an operator waiver`);
      // A later revision of the stage got past the floor, so the refused one is not worth waiving.
      if (job.floorRefusal?.stage === stage) delete job.floorRefusal;
    }
    const granted = sizeGranted(job);
    const band = sizeBand(tokens, job.sourceTokens, granted);
    const prior = job.pressure;
    const repeats = prior?.band === band ? prior.repeats + 1 : 0;
    job.pressure = { band, repeats, stage, tokens };
    const pressure = sizePressure(largest, band, repeats);
    debug(
      `size ${stage} ${candidate}: ${JSON.stringify({ tokens, own, floor, largest, source: job.sourceTokens, granted, ratio: job.sourceTokens ? tokens / job.sourceTokens : null, band, repeats })}`,
    );
    if (band === 'far' && prior?.band !== 'far')
      await host
        .notify(`${profile.name}: ${stage} needs a human size review. ${pressure}`)
        .catch((e) => debug(`size notification failed: ${e}`));
    await save(state);
    if (problems.length) {
      const waivable = gated
        ? `\n\nFix these unless the plan's owner or a maintainer approved one as an exception; then report which, and who approved it, with ${tool('blocked')}. Only an operator can waive a gate, for this exact revision, with ${profile.name}: Waive a blocker.`
        : '';
      throw new Error(
        `${stage} at ${candidate} cannot be admitted:\n- ${problems.join('\n- ')}${waivable}${pressure ? `\n\n${pressure}` : ''}`,
      );
    }

    const admission = { candidate, base, plan: stagePlanHash(job, stage) };
    let evidence = evidenceFor(state, stage, admission);
    // A stage that changes nothing has nothing to check or review, and opens no PR.
    const empty = candidate === base;
    if (empty) debug(`${stage} changes nothing, so it is skipped`);
    else if (evidence && passed(evidence)) debug('reusing passing evidence');
    else {
      const reason = stopReason(job);
      if (reason)
        throw new Error(`Stopped: ${reason}. Report where the work stands and end your turn.`);
      const size = { tokens, own };
      const assessment = assess(state, stage, candidate, base, size, gatesWaived, signal);
      const result = await assessment.finally(discardCheckChanges);
      if ((await vcs.currentRevision().catch(() => '')) !== candidate)
        throw new Error('The checkout changed during assessment; its evidence was discarded');
      job.used++;
      evidence = result.evidence;
      state.evidence.push(evidence);
      // A waived slowdown failed again: its finding closes as waived, never as passed.
      for (const c of evidence.checks.filter((c) => c.waived))
        for (const f of outstanding(state))
          if (f.stage === stage && f.key === checkKey(stage, c))
            f.closed = { resolution: 'waived', reason: c.waived!.reason, approvedBy: c.waived!.by };
      replaceFindings(state, stage, 'check', await checkFailures(evidence));
      addFindings(state, result.findings);
      // Saved before the forge is asked, so a forge failure cannot lose the evidence.
      await save(state);
    }
    await collectFeedback(state);

    const holding = outstanding(state).filter((f) => blocksAdmission(f, stage));
    const admitted = (empty || passed(evidence!)) && !holding.length;
    debug(
      `${stage} ${admitted ? 'admitted' : 'not admitted'}, held by [${holding.map((f) => f.id)}]`,
    );
    if (admitted) {
      // Recorded first, so the PR's run record shows it; a failed publication throws, and a
      // failed call saves nothing.
      job.admitted[stage] = admission;
      // The operator accepted this size: it is the stage's floor from now on, however admitted.
      if (waiver) waiver.applied = { tokens: own, evidence: state.evidence.length };
      await publish(state, stage, candidate);
    }
    return newFindingsMessage(
      state,
      `${admitted ? `Stage ${stage} admitted at ${candidate}. ${empty ? 'It changes nothing, so it was skipped: it opens no PR, and the next stage opens below it.' : (job.prs[stage]?.url ?? '')}` : `Stage ${stage} at ${candidate} was not admitted.`} ` +
        pressure,
    );
  }

  /**
   * Has the reviewers that review plans challenge its design before any stage is built, or, after
   * an amendment, asks the same threads again. Their findings replace the open ones of the last
   * plan review: one a reviewer no longer raises closes.
   */
  async function reviewDesign(
    state: State<X>,
    base: string,
    signal: AbortSignal,
    amendment?: Amendment,
  ) {
    const { job } = state;
    const timeoutMs = ASSESSMENT_MINUTES * 60_000;
    const stop = AbortSignal.any([signal, o.disposed, AbortSignal.timeout(timeoutMs)]);
    const reviews = await reviewPlan(host, {
      ...{ plan: job.plan, profile, owner: job.owner },
      threads: (job.reviewers ??= {}),
      findings: Object.values(state.findings),
      amendment,
      ...{ signal: stop, timeoutMs, debug },
    });
    stop.throwIfAborted();
    const findings = await planFindings(root, reviews, {
      ...{ base, link: host.threadUrl, debug },
    });
    for (const stage of stages) {
      const raised = findings.filter((f) => f.stage === stage);
      replaceFindings(state, stage, 'plan', raised);
    }
    job.planHash = hash(job.plan);
  }

  /** The base the stage's diff starts from: the base branch, or the admitted stage before it. */
  async function stageBase(
    state: State<X>,
    stage: Stage,
    candidate: string,
    portBase: string,
  ): Promise<string> {
    const { admitted } = state.job;
    const prev = previousStage(state.job, stage);
    if (!prev) return portBase;
    if (!isAdmitted(state.job, prev)) throw new Error(`Get ${prev} admitted before ${stage}`);
    // A skipped stage holds nothing, so the next one stands where it would: on the stage before
    // it, or on the base branch wherever it is now, so a rebase needs no claim of the skipped one.
    if (unchanged(state.job, prev)) return stageBase(state, prev, candidate, portBase);
    const base = admitted[prev]?.candidate;
    if (base && (await descends(candidate, base))) return base;
    // A squash or rebase merge brings the admitted revision in as another commit; the stage then
    // stands on the base branch that carries it.
    if (await mergedInto(state, prev, portBase)) return portBase;
    throw new Error(
      `${candidate} does not descend from the admitted ${prev} revision ${base ?? state.job.merged?.[prev]?.commit}, nor from a merge of its PR into ${state.job.plan.baseBranch}`,
    );
  }

  const descends = async (revision: string, ancestor: string) =>
    (await vcs.mergeBase(ancestor, revision).catch(() => '')) === ancestor;

  /**
   * Whether `stage`'s PR merged exactly its admitted revision, by a commit `portBase` carries.
   * The forge's answer is recorded, with the size the stage carried, the first time it holds.
   */
  async function mergedInto(state: State<X>, stage: Stage, portBase: string): Promise<boolean> {
    const { job } = state;
    const recorded = job.merged?.[stage];
    if (recorded) return descends(portBase, recorded.commit);
    const pr = job.prs[stage];
    const admission = job.admitted[stage]!;
    if (!pr) return false;
    const pull = await o.forge(job.plan.repository).pull(pr.number);
    if (!pull.merged) return false;
    // Anything pushed to the PR after admission merged unreviewed, so it does not count.
    if (pull.head !== admission.candidate) {
      debug(`PR #${pr.number} merged ${pull.head}, not the admitted ${admission.candidate}`);
      return false;
    }
    if (!(await descends(portBase, pull.merged))) return false;
    // Without its size the stages after it would gain the room it took.
    const evidence = evidenceFor(state, stage, admission);
    if (!evidence) throw new Error(`No evidence is recorded for the admitted ${stage}`);
    const { tokens } = evidence;
    job.merged = { ...job.merged, [stage]: { number: pr.number, commit: pull.merged, tokens } };
    debug(`${stage} merged as PR #${pr.number} in ${pull.merged}`);
    return true;
  }

  /** The size the latest merged stage before `stage` carried into `portBase`, which still counts. */
  async function mergedTokens(state: State<X>, stage: Stage, portBase: string) {
    for (const s of stages.slice(0, stages.indexOf(stage)).reverse()) {
      const merge = state.job.merged?.[s];
      if (merge && (await descends(portBase, merge.commit))) return merge.tokens;
    }
    return 0;
  }

  /**
   * Runs the stage's checks, re-runs the reproductions of its fixed findings, and, if all pass,
   * the job's reviewers, asked about the change since their previous review. A rebase that leaves
   * the patch unchanged keeps its reviews. A failed reviewer or cancelled claim records no
   * evidence, because that says nothing about the candidate.
   */
  async function assess(
    state: State<X>,
    stage: Stage,
    candidate: string,
    base: string,
    size: { tokens: number; own: number },
    gatesWaived: GateWaiver[],
    signal: AbortSignal,
  ) {
    const { job } = state;
    const dir = join(o.dir, 'runs', `${job.used + 1}-${stage}`);
    await mkdir(dir, { recursive: true });
    // Reviewers read renames as such; the gates, which must see every path, do not.
    const text = await vcs.diff(base, candidate, { renames: true });
    const diff = join(dir, 'diff.patch');
    await writeFile(diff, text);
    const patch = patchId(text);
    const timeoutMs = ASSESSMENT_MINUTES * 60_000;
    const cancel = AbortSignal.any([signal, o.disposed]);
    const stop = AbortSignal.any([cancel, AbortSignal.timeout(timeoutMs)]);
    const env: CheckEnv = {
      ...{ root, dir, vcs, signal: stop, plan: job.plan, judges: profile.judges, debug },
      vars: { ...profile.checkEnv, CLAIM_BASE: base, CLAIM_CANDIDATE: candidate },
      waive: (c) => {
        const w = job.benchWaivers.find(
          (w) => w.stage === stage && w.candidate === candidate && w.command === c.command,
        );
        return w && { by: w.by, at: w.at, reason: w.reason };
      },
    };
    const planned = job.plan.stages[stage].checks;
    const checks: CheckResult[] = await runChecks(env, planned);
    cancel.throwIfAborted();
    const fail = (command: string, problem: string, exitCode: number | null = 0) =>
      checks.push({
        ...{ kind: 'tests', command, exitCode, started: Date.now() },
        ...{ ms: 0, log: '', problem },
      });
    // A failed check already rejects the candidate, and the checks after it ran none of their
    // tests, so neither the cited tests nor the fixes' reproductions are looked at.
    const rejected = checks.some(fails);
    if (!rejected) {
      const logs = (await Promise.all(checks.map((c) => readLog(c.log)))).join('\n');
      const unrun = citedTests(job.plan, stage).filter((t) => !testRan(logs, t.name));
      if (unrun.length)
        fail(
          'the tests the plan cites',
          `never ran ${unrun.map((t) => `${t.path}::${t.name}`).join(', ')}`,
        );
    }
    // A fix stands only while its reproduction passes: a later candidate can bring the failure back.
    let n = 0;
    for (const f of rejected ? [] : Object.values(state.findings)) {
      if (f.stage !== stage || f.closed?.resolution !== 'fixed' || !f.repro) continue;
      const result = await runReproduction(env, f.repro, `fix-${++n}`);
      const exitCode = typeof result === 'string' ? 1 : result.exitCode;
      if (exitCode !== 0)
        fail(f.repro.command, `does not fix ${f.id}: its reproduction still fails`, exitCode);
    }

    const earlier = reviewedEvidence(state, stage);
    const failing = checks.some(fails);
    const same = failing
      ? undefined
      : earlier.find((e) => e.patch === patch && e.plan === stagePlanHash(job, stage));
    const prior = earlier.at(-1);
    let reviews: Review[] = [];
    if (same) debug(`reusing the reviews of ${same.candidate}, whose patch is the same`);
    else if (!failing) {
      // After a rebase the change since is not a diff of the two candidates.
      const delta = prior?.base === base ? join(dir, 'delta.patch') : undefined;
      if (delta)
        await writeFile(delta, await vcs.diff(prior!.candidate, candidate, { renames: true }));
      reviews = await reviewStage(host, {
        ...{ plan: job.plan, profile, stage, owner: job.owner },
        threads: (job.reviewers ??= {}),
        findings: Object.values(state.findings),
        ...{ candidate, base, diff, delta, prior },
        amendments: job.amendments?.slice(prior?.amendments ?? 0),
        stat: diffStat(parseDiff(text)),
        notes:
          [
            profile.describeChange?.(parseDiff(text)),
            gatesWaived.length &&
              `An operator waived these gates for this revision; a finding that only restates one is no finding:\n${gatesWaived.map((w) => `- ${w.problem} (${w.by}: ${w.reason})`).join('\n')}`,
          ]
            .filter(Boolean)
            .join('\n\n') || undefined,
        waived: checks.filter((c) => c.waived),
        ...{ signal: stop, timeoutMs, debug },
      });
    }
    cancel.throwIfAborted();
    const evidence: Evidence = {
      ...{ stage, candidate, base, plan: stagePlanHash(job, stage), patch, checks },
      ...{ tokens: size.tokens, stageTokens: size.own },
      amendments: job.amendments?.length,
      reviewers: same?.reviewers ?? reviews.map((r) => r.thread),
    };
    const findings = await confirmProposals(env, profile, reviews, {
      ...{ stage, candidate, tests: planned.flat().filter((c) => c.kind === 'test') },
      link: host.threadUrl,
    });
    // Timed-out trials would weaken findings to suggestions, so a timeout discards the assessment.
    stop.throwIfAborted();
    return { evidence, findings };
  }

  /**
   * Failed checks, as findings that only a later passing assessment, or the operator's waiver of
   * the same revision's slowdown, closes.
   */
  async function checkFailures(evidence: Evidence): Promise<NewFinding[]> {
    const { stage, candidate } = evidence;
    return Promise.all(
      evidence.checks.filter(fails).map(async (c) => {
        const tail = (await readLog(c.log)).trimEnd().split('\n').slice(-20).join('\n');
        const waivable =
          slowdown(c) &&
          `Only an operator can accept this slowdown for this exact revision, with ${profile.name}: Waive a blocker; if a maintainer accepted it, report that with ${tool('blocked')}.`;
        return {
          ...{ key: checkKey(stage, c), source: 'check' as const, stage },
          ...{ revision: candidate, blocking: true, title: `${c.kind} check ${c.problem}` },
          body: [c.log && `Log: ${c.log}`, 'Fix the failure and claim again.', waivable, tail]
            .filter(Boolean)
            .join('\n'),
          links: [],
        };
      }),
    );
  }

  /** What identifies a check's failure across claims of its stage. */
  const checkKey = (stage: Stage, c: CheckResult) => `check:${stage}:${c.kind}:${c.command}`;

  /**
   * Puts back what an assessment changed or created, such as the sources `cargo mutants
   * --in-place` mutates when killed; the claim started from a clean tree. Ignored files stay.
   */
  async function discardCheckChanges() {
    if (!(await vcs.discardChanges())) return;
    debug('restored the files the assessment changed or created');
    throw new Error('The checks changed files, now restored; the evidence was discarded');
  }

  // ## Publishing

  /**
   * Opens or updates the stage's PR, stacked on the closest stage before it that has one, and
   * answers what it fixed. A stage that changes nothing has no PR to open.
   */
  async function publish(state: State<X>, stage: Stage, candidate: string) {
    const { job } = state;
    const branch = (s: Stage) => `${job.plan.branchPrefix}-${s}`;
    if (unchanged(job, stage)) return void debug(`${stage} changes nothing, so it has no PR`);
    const prev = stages
      .slice(0, stages.indexOf(stage))
      .findLast((s) => job.prs[s] && !unchanged(job, s) && !job.merged?.[s]);
    const admission = job.admitted[stage];
    const evidence = admission && evidenceFor(state, stage, admission);
    const here = (w: { stage: Stage; candidate: string }) =>
      w.stage === stage && w.candidate === candidate;
    const waivers = [
      ...job.floorWaivers
        .filter(here)
        .map(
          (w) =>
            `**Growth floor waived.** ${w.by} waived it on ${w.at}${w.reason ? `: ${w.reason}` : '.'}`,
        ),
      ...job.gateWaivers
        .filter(here)
        .map((w) => `**Gate waived.** ${w.problem} ${w.by} waived it on ${w.at}: ${w.reason}`),
    ];
    const reports = [
      ...waivers,
      ...(evidence?.checks ?? []).flatMap((c) => [
        c.waived &&
          `**Benchmark regression waived.** \`${c.command}\` failed: ${c.problem} ${c.waived.by} waived it on ${c.waived.at}: ${c.waived.reason}`,
        c.report,
      ]),
    ]
      .filter(Boolean)
      .join('\n\n');
    const overBudget =
      evidence && sizeBand(evidence.tokens, job.sourceTokens, sizeGranted(job)) === 'far';
    const forge = o.forge(job.plan.repository);
    // The full amendment diffs would outgrow the body, so they live in a comment of their own,
    // on the PR it was written on: a PR that replaces it gets its own, which the body links from
    // the publication after the one that posted it.
    const amended = stageAmendments(job, stage);
    const onPr = (n?: number) => {
      const c = job.amendmentComments?.[stage];
      return c && c.pr === n ? c : undefined;
    };
    const linked = onPr(job.prs[stage]?.number);
    // First, so a record cut to fit keeps it.
    const record =
      (amended.length
        ? `The full diff of each amendment that changed this stage is in ${linked ? `[a comment](${linked.url})` : 'a comment'} on this PR.\n\n`
        : '') + runReport(state);
    const flag = overBudget ? '**Over budget — human size review required.**\n\n' : '';
    const limit = forge.bodyLimit - flag.length;
    const pr = pullRequest(job.plan, profile, stage, record, reports, limit);
    job.prs[stage] = await forge.publish({
      ...{ ...pr, body: flag + pr.body },
      ...{ remote: job.plan.remote, branch: branch(stage), candidate, existing: job.prs[stage] },
      base: prev ? branch(prev) : job.plan.baseBranch,
    });
    // Every stage PR goes in, later ones included, since a stack update may not drop a member. The
    // stack only helps reviewers, so failing to record it does not hold the job back.
    await forge
      .linkStack({ base: job.plan.baseBranch, prs: stages.flatMap((s) => job.prs[s] ?? []) })
      .catch((e) => debug(`registering the stage PRs as a stack failed: ${e}`));
    await postReplies(state);
    // The diffs only help reviewers, so failing to write them is retried at the next publication.
    const number = job.prs[stage]!.number;
    const diffs = onPr(number);
    if (amended.length && diffs?.amendments !== amended.length)
      try {
        const body = amendmentsComment(amended, forge.bodyLimit);
        const { id, url } = await forge.comment(number, body, diffs?.id);
        if (id !== diffs?.id) job.posted.push(id);
        (job.amendmentComments ??= {})[stage] = {
          ...{ pr: number, id, url },
          amendments: amended.length,
        };
      } catch (e) {
        debug(`writing ${stage}'s amendment diffs failed: ${e}`);
      }
  }

  // ## Waivers
  //
  // An operator may let one revision of a stage past a blocker an owner or maintainer accepted:
  // a gate problem, the growth floor, or a benchmark slowdown. Each applies where its blocker
  // fires, and only to that revision.

  /**
   * Every blocker an operator may waive: the problems of the last claim the gates refused, the
   * last claim the floor refused, and the slowdowns of each stage's latest claim, when they are
   * all that failed it. A later claim of the stage replaces each, whatever its outcome.
   */
  function blockers(state: State<X>): Blocker[] {
    const { job } = state;
    const where = (stage: Stage, candidate: string) => `${stage} at ${candidate.slice(0, 10)}`;
    const found: Blocker[] = [];
    const gates = job.gateRefusal;
    // A gate may report the same problem twice, such as two cited tests in one missing file.
    for (const problem of new Set(gates?.problems)) {
      const { stage, candidate } = gates!;
      found.push({
        kind: 'gate',
        stage,
        candidate,
        problem,
        title: `${where(stage, candidate)}: ${problem}`,
      });
    }
    if (job.floorRefusal) {
      const { stage, candidate, tokens, floor } = job.floorRefusal;
      const title = `${where(stage, candidate)}: grows the reviewed stage to ${tokens} tokens, past its floor of ${floor}; once admitted, its size is the new floor`;
      found.push({ kind: 'floor', stage, candidate, title });
    }
    const latest = stages
      .map((s) => state.evidence.findLast((e) => e.stage === s))
      .filter((e) => e !== undefined);
    for (const { stage, candidate, checks } of latest) {
      const failed = checks.filter(fails);
      if (!failed.length || !failed.every(slowdown)) continue;
      for (const { command, problem } of failed)
        if (
          !job.benchWaivers.some(
            (w) => w.stage === stage && w.candidate === candidate && w.command === command,
          )
        )
          found.push({
            ...{ kind: 'bench', stage, candidate, command, problem: problem! },
            title: `${where(stage, candidate)}: \`${command}\` ${problem}`,
          });
    }
    return found;
  }

  // ## Disputed findings
  //
  // The worker may not dismiss a confirmed reviewer finding on its own say-so: the reviewer that
  // raised it gets one exchange, and a rejection or an unreachable reviewer goes to a human.

  /** Asks the finding's reviewer to accept the worker's proposed no-change, recorded on `f`. */
  async function dispute(state: State<X>, f: Finding, signal: AbortSignal): Promise<string> {
    const escalate = (why: string) => {
      f.dispute!.escalated = why;
      debug(`${f.id} escalated: ${why}`);
      return `${f.id} stays open and blocking: ${why}. A human rules on it; meanwhile fix it, or work on what it does not block.`;
    };
    const p = f.dispute!.performance;
    // Only a speedup is put to the reviewer: an inconclusive measurement is not one.
    if (p && p.verdict !== 'faster')
      return escalate(
        `the plugin's measurement of ${p.benchmark} is ${p.verdict}, not a speedup (with the code ${p.kept.join(', ')}; without ${p.removed.join(', ')})`,
      );
    const reviewer = f.reviewer;
    const thread = reviewer && (state.job.reviewers?.[reviewer.role] ?? reviewer.thread);
    if (!thread) return escalate('no reviewer thread is on record for it');
    let verdict;
    try {
      const timeoutMs = DISPUTE_MINUTES * 60_000;
      const cancel = AbortSignal.any([signal, o.disposed]);
      verdict = await host.ask(thread, disputeBrief(f), {
        signal: cancel,
        timeoutMs,
        validate: validateVerdict,
      });
      cancel.throwIfAborted();
    } catch (error) {
      if (signal.aborted || o.disposed.aborted) throw error;
      return escalate(`its reviewer could not be asked (${error})`);
    }
    if (!verdict.accept) return escalate(`its reviewer rejected it: ${verdict.reason}`);
    if (p && verdict.exercised !== true)
      return escalate(
        `its reviewer did not find that the benchmark input exercises the code: ${verdict.reason}`,
      );
    const { reason, evidence } = f.dispute!;
    closeFinding(state, f.id, 'no-change', reason, evidence, host.threadUrl(thread));
    return `Closed ${f.id}: its reviewer accepted the no-change (${verdict.reason}). ${outstanding(state).length} outstanding.`;
  }

  /**
   * Measures a performance claim against the finding's confirmed deletion: the stage's bench
   * check, run alternately with the code and without it, read through the judge the benchmark
   * gate uses. Costs one assessment.
   */
  async function measure(
    state: State<X>,
    f: Finding,
    claim: { benchmark?: unknown; input?: unknown },
    signal: AbortSignal,
  ): Promise<Measurement> {
    const { job } = state;
    const benchmark = typeof claim?.benchmark === 'string' ? claim.benchmark.trim() : '';
    if (!benchmark) throw new Error('performance needs the benchmark that measures the claim');
    const problems = await checkRefs(root, [claim?.input]);
    if (problems.length)
      throw new Error(
        `performance needs the input that exercises the code: ${problems.join('; ')}`,
      );
    if (!f.deletion)
      throw new Error(
        `${f.id} records no deletion to measure, so its no-change cannot rest on speed`,
      );
    const bench = job.plan.stages[f.stage].checks.filter((g) => g[0].kind === 'bench');
    if (!bench.length) throw new Error(`${f.stage} has no bench check to measure with`);
    const stopped = stopReason(job);
    if (stopped)
      throw new Error(`Stopped: ${stopped}. Fix ${f.id} or report where the work stands.`);
    const candidate = await vcs.currentRevision();
    const timeout = AbortSignal.timeout(ASSESSMENT_MINUTES * 60_000);
    const stop = AbortSignal.any([signal, o.disposed, timeout]);
    const base = join(o.dir, 'runs', `${job.used + 1}-${f.id}-performance`);
    const kept: number[] = [];
    const removed: number[] = [];
    const logs: string[] = [];
    const run = async (side: string, i: number) => {
      const dir = join(base, `${side}-${i}`);
      await mkdir(dir, { recursive: true });
      const env: CheckEnv = {
        ...{ root, dir, vcs, signal: stop, plan: job.plan, judges: profile.judges, debug },
        vars: { ...profile.checkEnv, CLAIM_BASE: f.revision, CLAIM_CANDIDATE: candidate },
      };
      const results =
        side === 'kept' ? await runChecks(env, bench) : await withPatch(env, f.deletion!, bench);
      stop.throwIfAborted();
      if (typeof results === 'string') throw new Error(`${f.id}'s deletion: ${results}`);
      // A stage may have several bench checks; the claim names a benchmark of any of them.
      const result = results.find((r) => r.measurements?.[benchmark] !== undefined);
      if (!result) {
        const problems = results.flatMap((r) =>
          r.problem ? [`${r.kind} (${r.log}): ${r.problem}`] : [],
        );
        throw new Error(
          `Bench checks measured no ${benchmark}${problems.length ? ` (${problems.join('; ')})` : ''}; name a benchmark they measure`,
        );
      }
      logs.push(result.log);
      return result.measurements![benchmark];
    };
    await (async () => {
      for (let i = 0; i < MEASUREMENT_ROUNDS; i++) {
        kept.push(await run('kept', i));
        removed.push(await run('removed', i));
      }
    })().finally(discardCheckChanges);
    job.used++;
    const verdict = performanceVerdict(kept, removed);
    debug(`${f.id} ${benchmark}: kept [${kept}], removed [${removed}]: ${verdict}`);
    return { benchmark, input: claim.input as FileRef, kept, removed, verdict, logs };
  }

  // ## Forge feedback
  //
  // Comments and CI on the stage PRs become findings; closed comment findings are answered.

  /** Takes in the feedback on every PR and answers what is due; returns whether CI is pending. */
  async function collectFeedback(state: State<X>): Promise<boolean> {
    const { job } = state;
    const forge = o.forge(job.plan.repository);
    let pending = false;
    for (const stage of stages) {
      if (!job.prs[stage]) continue;
      const { number, head } = job.prs[stage];
      const feedback = await forge.fetchFeedback({ stage, number, posted: job.posted, head });
      const ci = feedback.findings.filter((f) => f.source === 'ci');
      const comments = feedback.findings.filter((f) => f.source !== 'ci');
      debug(
        `PR #${number}: ${comments.length} comments, CI ${feedback.pending ? 'pending' : 'reported'}`,
      );
      pending ||= feedback.pending;
      addFindings(state, comments);
      // CI still running on a new head has not passed yet, so its finding stays open. A conflict
      // is known now, whatever CI says, so it stays open only while the forge still reports it.
      const running = feedback.pending
        ? outstanding(state).filter(
            (f) => f.stage === stage && f.source === 'ci' && !f.key.startsWith('conflict:'),
          )
        : [];
      replaceFindings(state, stage, 'ci', [...ci, ...running]);
    }
    await postReplies(state);
    return pending;
  }

  /**
   * Posts the {@link repliesDue} and resolves their threads, once on each PR a comment was posted
   * on. One that fails stays due, so the next collection retries it.
   */
  async function postReplies(state: State<X>) {
    const replies = repliesDue(state);
    if (!replies.length) return;
    const forge = o.forge(state.job.plan.repository);
    for (const { finding: f, reply } of replies)
      for (const r of [...f.replies!])
        try {
          if (r.comment) state.job.posted.push(await forge.replyToComment(r.pr, r.comment, reply));
          delete r.comment;
          if (r.thread) await forge.resolveThread(r.thread);
          f.answered = [...new Set([...(f.answered ?? []), r.pr])];
          f.replies = f.replies!.filter((other) => other !== r);
        } catch (error) {
          debug(`answering ${f.id} on PR #${r.pr} failed: ${error}`);
        }
  }

  // ## What the worker reads

  function summary(state: State<X>): string {
    const { job } = state;
    const reason = stopReason(job);
    const listed = stages.map((s) =>
      `${s} ${isAdmitted(job, s) ? 'admitted' : job.admitted[s] && job.admitted[s]!.plan !== stagePlanHash(job, s) ? 'pending (plan amended)' : 'pending'} ${job.prs[s]?.url ?? ''}`.trim(),
    );
    return `${reason ? `stopped: ${reason}. ` : ''}${listed.join('; ')}. ${job.used}/${budget(job)} assessments.`;
  }

  /** The new findings as a numbered list, after a one-line headline. */
  function newFindingsMessage(state: State<X>, headline: string): string {
    const fresh = takeNewFindings(state);
    const total = outstanding(state).length;
    debug(`delivering [${fresh.map((f) => f.id)}], ${total} outstanding`);
    const findings = `Findings: ${fresh.length} new, ${total} outstanding (${tool('findings')} lists all).`;
    return [
      `${headline} ${findings}`,
      fresh.length ? guidance('resolving-findings') : '',
      formatFindings(fresh, tool('close')),
    ]
      .filter(Boolean)
      .join('\n\n');
  }

  return {
    operations,
    debug,
    startTurn,
    endTurn,

    async summary(): Promise<string | undefined> {
      const state = await load();
      return state && summary(state);
    },

    /** The findings waiting for a human's ruling, with what the worker and reviewer said. */
    async disputes(): Promise<{ id: string; title: string; details: string }[]> {
      const state = await loadQuietly();
      return (state ? outstanding(state).filter(awaitsRuling) : []).map((f) => ({
        ...{ id: f.id, title: `${f.id} · ${f.stage} · ${f.title}` },
        details: [
          f.body,
          `The worker's no-change: ${f.dispute!.reason}`,
          f.dispute!.performance &&
            `Measured ${f.dispute!.performance.benchmark} (lower is faster): with the code ${f.dispute!.performance.kept.join(', ')}; without ${f.dispute!.performance.removed.join(', ')}; ${f.dispute!.performance.verdict}.`,
          `Why a human rules: ${f.dispute!.escalated}`,
        ]
          .filter(Boolean)
          .join('\n\n'),
      }));
    },

    /**
     * A human's ruling on a disputed finding, which the worker hears: `dismiss` closes it as
     * no-change, `uphold` leaves it open for the worker to fix.
     */
    settle: (id: string, ruling: 'dismiss' | 'uphold', by: string) =>
      enqueue(`settle ${id} ${ruling}`, async () => {
        const state = await load();
        if (!state) throw new Error(`No ${profile.name} job`);
        settleDispute(state, id, ruling, by);
        await save(state);
        const message =
          ruling === 'dismiss'
            ? `${by} dismissed ${id}: it is closed as no-change.`
            : `${by} ruled that ${id} stands: fix it.`;
        await host
          .sendMessage(state.job.owner, `${prefix} ${message}`)
          .catch((e) => debug(`telling the worker of the ruling on ${id} failed: ${e}`));
      }),

    /**
     * An operator's acceptance of the head someone pushed to `stage`'s open PR as the one the job
     * published, so publication may replace it. The stage is not admitted at that head.
     */
    adopt: (stage: Stage, by: string) =>
      enqueue(`adopt ${stage}`, async () => {
        const state = await load();
        if (!state) throw new Error(`No ${profile.name} job`);
        const pr = state.job.prs[stage];
        if (!pr) throw new Error(`${stage} has no PR`);
        const pull = await o.forge(state.job.plan.repository).pull(pr.number);
        if (pull.merged) throw new Error(`PR #${pr.number} merged; there is nothing to adopt`);
        if (pull.head === pr.head)
          throw new Error(`PR #${pr.number} is still at the published ${pr.head}`);
        const at = new Date().toISOString();
        const adopted = { stage, head: pull.head, replaced: pr.head, at, by };
        state.job.adopted = [...(state.job.adopted ?? []), adopted];
        pr.head = pull.head;
        // The PR now carries unassessed code, so the stage, and those built on it, need a claim.
        delete state.job.admitted[stage];
        await save(state);
        await host
          .sendMessage(
            state.job.owner,
            `${prefix} ${by} adopted ${pull.head}, pushed to PR #${pr.number} outside the plugin, as the ${stage} PR's head. It is not admitted: claim ${stage} again.`,
          )
          .catch((e) => debug(`telling the worker of the adopted ${stage} head failed: ${e}`));
        return pull.head;
      }),

    /** Grants an operator's further assessments; false when there is no job. */
    grant: (amount: number, by: string) =>
      enqueue(`grant ${amount}`, async () => {
        const state = await load();
        if (!state) return false;
        state.job.grants.push({ amount, at: new Date().toISOString(), by });
        await save(state);
        return true;
      }),

    /**
     * The size measurements an operator weighs before a size grant, which the worker never sees;
     * undefined when there is no job.
     */
    async sizeSummary(): Promise<string | undefined> {
      const state = await loadQuietly();
      if (!state) return;
      const { job } = state;
      const granted = sizeGranted(job);
      const limits = sizeLimits(job.sourceTokens, granted);
      const latest = job.pressure;
      const grants = job.sizeGrants.length;
      return [
        latest
          ? `The last claim (${latest.stage}) grew the port by ${latest.tokens} tokens: ${sizeBand(latest.tokens, job.sourceTokens, granted)}.`
          : 'No claim was measured yet.',
        `The C has ${job.sourceTokens} tokens; ${granted} were granted in ${grants} grant${grants === 1 ? '' : 's'}.`,
        `Limits: quiet up to ${limits.quiet}, large up to ${limits.large}, over up to ${limits.over}, far beyond.`,
      ].join('\n');
    },

    /** What an operator may waive now, for one revision of a stage each; empty without a job. */
    blockers: async () => {
      const state = await loadQuietly();
      return state ? blockers(state) : [];
    },

    /**
     * Records an operator's waiver of `chosen`, each still a blocker, with one reason, and tells
     * the worker to claim the revisions again. How each waiver applies depends on its kind.
     */
    waive: (chosen: Blocker[], reason: string, by: string) =>
      enqueue(`waive ${chosen.map((b) => b.title).join('; ')}`, async () => {
        chosen = [...new Map(chosen.map((b) => [blockerKey(b), b])).values()];
        const state = await load();
        if (!state) throw new Error(`No ${profile.name} job`);
        reason = reason.trim();
        if (!reason) throw new Error('A waiver needs the reason it is accepted');
        const current = new Set(blockers(state).map(blockerKey));
        const stale = chosen.filter((b) => !current.has(blockerKey(b)));
        if (!chosen.length || stale.length)
          throw new Error(
            `Only a current blocker can be waived${stale.length ? `, not: ${stale.map((b) => b.title).join('; ')}` : ''}`,
          );
        const { job } = state;
        const at = new Date().toISOString();
        for (const b of chosen) {
          const { stage, candidate } = b;
          const same = (r?: { stage: Stage; candidate: string }) =>
            r?.stage === stage && r.candidate === candidate;
          if (b.kind === 'floor') {
            job.floorWaivers.push({ stage, candidate, reason, at, by });
            // Another refusal recorded while the operator decided stays to be waived on its own.
            if (same(job.floorRefusal)) delete job.floorRefusal;
          } else if (b.kind === 'bench') {
            const { command, problem } = b;
            job.benchWaivers.push({ stage, candidate, command, problem, reason, at, by });
          } else {
            job.gateWaivers.push({ stage, candidate, problem: b.problem, reason, at, by });
            const refusal = job.gateRefusal!;
            refusal.problems = refusal.problems.filter((p) => p !== b.problem);
            if (!refusal.problems.length) delete job.gateRefusal;
          }
        }
        await save(state);
        await host
          .sendMessage(
            job.owner,
            `${prefix} ${by} waived (${reason}):\n- ${chosen.map(toldWorker).join('\n- ')}\n\nClaim each revision again. Every other gate, check and review still runs; each waiver covers only its revision.`,
          )
          .catch((e) => debug(`telling the worker of the waiver failed: ${e}`));
      }),

    /** Grants an operator's further size allowance, in tokens; false when there is no job. */
    grantSize: (tokens: number, by: string) =>
      enqueue(`grant ${tokens} size tokens`, async () => {
        const state = await load();
        if (!state) return false;
        state.job.sizeGrants.push({ tokens, at: new Date().toISOString(), by });
        await save(state);
        return true;
      }),
  };
}

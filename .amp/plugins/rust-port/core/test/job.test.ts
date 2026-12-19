/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import {
  awaitsRuling,
  BUDGET,
  closeFinding,
  proposeDismissal,
  settleDispute,
  done,
  repliesDue,
  hash,
  blocksAdmission,
  isAdmitted,
  stagePlanHash,
  newState,
  outstanding,
  passed,
  progressMark,
  addFindings,
  amendmentsComment,
  runReport,
  replaceFindings,
  stopReason,
  takeNewFindings,
  validateRetro,
  type Finding,
  type NewFinding,
  type State,
} from '../job.ts';
import { plan } from './fakes.ts';

const fresh = () => newState('T-1', plan);
const cited = [{ path: 'src/lib.rs', line: 3 }];
const ids = (findings: Finding[]) => findings.map((f) => f.id);
const prs = (f: Finding) => f.replies?.map((r) => r.pr);

function admitted(): State {
  const state = fresh();
  state.job.admitted.a = { candidate: 'rust-1', base: 'main', plan: stagePlanHash(state.job, 'a') };
  state.job.admitted.b = {
    candidate: 'swap-1',
    base: 'rust-1',
    plan: stagePlanHash(state.job, 'b'),
  };
  return state;
}

const finding = (overrides: Partial<NewFinding> = {}): NewFinding => ({
  ...{ key: 'k', source: 'review', stage: 'b', revision: 'r1', blocking: true, title: 't' },
  ...{ body: 'b', links: ['l1'], ...overrides },
});

describe('admission', () => {
  test('a changed stage invalidates the stage built on it', () => {
    const { job } = admitted();
    job.admitted.a = { ...job.admitted.a!, candidate: 'rust-2' };
    assert.deepEqual([isAdmitted(job, 'a'), isAdmitted(job, 'b')], [true, false]);
  });

  test('readmitting an unchanged stage keeps the one built on it admitted', () => {
    const { job } = admitted();
    job.admitted.a = { ...job.admitted.a! };
    assert.deepEqual([isAdmitted(job, 'a'), isAdmitted(job, 'b')], [true, true]);
  });

  test('amending the plan invalidates every stage', () => {
    const { job } = admitted();
    job.plan = { ...job.plan, structure: 'amended' };
    assert.deepEqual([isAdmitted(job, 'a'), isAdmitted(job, 'b')], [false, false]);
  });

  test('evidence passes only when no check has a problem', () => {
    const check = { kind: 'test', command: 'c', exitCode: 0, started: 0, ms: 1, log: 'l' };
    const rest = {
      ...{ stage: 'a' as const, candidate: 'c', base: 'b', plan: 'p', patch: 'x' },
      ...{ reviewers: ['T-R'], tokens: 1 },
    };
    assert.equal(passed({ checks: [check], ...rest }), true);
    assert.equal(passed({ checks: [{ ...check, problem: 'is too slow' }], ...rest }), false);
  });

  test('suggestions and CI findings do not hold admission', () => {
    const state = fresh();
    addFindings(state, [
      finding({ key: 'a', blocking: false }),
      finding({ key: 'b', source: 'ci' }),
      finding({ key: 'c', stage: 'a' }),
    ]);
    const blocks = (stage: string) => outstanding(state).some((f) => blocksAdmission(f, stage));
    assert.deepEqual([blocks('b'), blocks('a')], [false, true]);
  });

  test('the job is done only when every stage is admitted and nothing is outstanding', () => {
    const state = admitted();
    addFindings(state, [finding({ blocking: false })]);
    assert.equal(done(state), false);
    closeFinding(state, 'F1', 'no-change', 'declined', cited);
    assert.equal(done(state), true);
  });
});

describe('findings', () => {
  test('exact duplicates merge their links; closed keys are never reopened', () => {
    const state = fresh();
    addFindings(state, [finding(), finding({ links: ['l2'] })]);
    assert.deepEqual(Object.keys(state.findings), ['F1']);
    assert.deepEqual(state.findings.F1.links, ['l1', 'l2']);
    closeFinding(state, 'F1', 'fixed', undefined, cited);
    addFindings(state, [finding()]);
    assert.deepEqual(outstanding(state), []);
  });

  test('close refuses what the worker may not close, or closes without its reason', () => {
    const thread = { source: 'comment' as const, replies: [{ pr: 1, comment: 7, thread: 't' }] };
    const cases = [
      ['a failed check', { source: 'check' }, 'no-change', 'flaky', cited, /closes itself/],
      ['CI', { source: 'ci' }, 'fixed', undefined, cited, /closes itself/],
      ['no evidence', {}, 'fixed', undefined, [], /Cite evidence/],
      ['no-change without a reason', {}, 'no-change', ' ', cited, /reason/],
      ['a thread without a reason', thread, 'fixed', undefined, cited, /one-line reason/],
      ['a thread with two lines', thread, 'fixed', 'a\nb', cited, /one-line reason/],
      ['a thread with a long reason', thread, 'fixed', 'x'.repeat(281), cited, /one-line reason/],
    ] as const;
    for (const [name, overrides, resolution, reason, refs, error] of cases) {
      const state = fresh();
      addFindings(state, [finding(overrides)]);
      assert.throws(() => closeFinding(state, 'F1', resolution, reason, [...refs]), error, name);
      assert.equal(state.findings.F1.closed, undefined, name);
    }
    const state = fresh();
    addFindings(state, [finding(thread)]);
    closeFinding(state, 'F1', 'fixed', 'Now rejects NaN radii.', cited);
    assert.equal(state.findings.F1.closed?.reason, 'Now rejects NaN radii.');
  });

  test('a confirmed reviewer finding closes as no-change only with approval', () => {
    const state = fresh();
    addFindings(state, [finding({ key: 'confirmed' }), finding({ key: 's', blocking: false })]);
    assert.throws(() => closeFinding(state, 'F1', 'no-change', 'Fast.', cited), /needs approval/);
    // Suggestions and fixes need nobody's approval.
    closeFinding(state, 'F2', 'no-change', 'Declined.', cited);
    proposeDismissal(state, 'F1', 'Fast.', cited);
    assert.equal(state.findings.F1.closed, undefined);
    state.findings.F1.dispute!.escalated = 'its reviewer rejected it';
    assert.deepEqual(ids(outstanding(state).filter(awaitsRuling)), ['F1']);
    assert.throws(() => proposeDismissal(state, 'F1', 'Faster.', cited), /awaits a human ruling/);
    settleDispute(state, 'F1', 'uphold', 'op@x');
    assert.equal(awaitsRuling(state.findings.F1), false);
    assert.throws(
      () => proposeDismissal(state, 'F1', 'Fast.', cited),
      /op@x ruled it must be fixed/,
    );
    closeFinding(state, 'F1', 'fixed', undefined, cited);
    assert.deepEqual(outstanding(state), []);
  });

  test('a no-change reply is due at once; a fix once its PR moved past the finding', () => {
    const state = fresh();
    const thread = (key: string) =>
      finding({ key, source: 'comment', revision: 'r1', replies: [{ pr: 1, comment: 7 }] });
    addFindings(state, [thread('a'), thread('b')]);
    closeFinding(state, 'F1', 'no-change', 'Literals only.', cited);
    closeFinding(state, 'F2', 'fixed', 'Rejects NaN.', cited);
    const replies = () => repliesDue(state).map((d) => [d.finding.id, d.reply]);
    assert.deepEqual(replies(), [['F1', 'Literals only.']]);
    state.job.prs.b = { number: 1, url: 'u', head: 'r1' };
    assert.deepEqual(replies(), [['F1', 'Literals only.']]);
    state.job.prs.b.head = 'r2'.padEnd(40, '0');
    assert.deepEqual(replies(), [
      ['F1', 'Literals only.'],
      ['F2', 'Fixed in r200000000: Rejects NaN.'],
    ]);
  });

  test('a comment raised again on a PR it was answered on is new feedback', () => {
    const state = fresh();
    const comment = (pr: number, thread: string) =>
      finding({ source: 'comment', replies: [{ pr, comment: 7, thread }] });
    addFindings(state, [comment(1, 't1')]);
    closeFinding(state, 'F1', 'fixed', 'Rejects NaN.', cited);
    state.findings.F1.replies = [];
    state.findings.F1.answered = [1];
    addFindings(state, [comment(2, 't2'), comment(1, 't9')]);
    assert.deepEqual(
      outstanding(state).map((f) => f.replies?.[0].thread),
      ['t9'],
    );
    assert.deepEqual(prs(state.findings.F1), [2]);
  });

  test('a comment repeated on another stacked PR is one finding answered on both', () => {
    const state = fresh();
    const comment = (pr: number) =>
      finding({ source: 'comment', replies: [{ pr, comment: pr * 10, thread: `t${pr}` }] });
    addFindings(state, [comment(1), comment(2), comment(2)]);
    assert.deepEqual(Object.keys(state.findings), ['F1']);
    assert.deepEqual(prs(state.findings.F1), [1, 2]);
    closeFinding(state, 'F1', 'no-change', 'Literals only.', cited);
    addFindings(state, [comment(3)]);
    assert.deepEqual(prs(state.findings.F1), [1, 2, 3]);
  });

  test('a failure reported again on a new revision supersedes the open finding', () => {
    const state = fresh();
    const failure = (revision: string) => finding({ source: 'ci', key: 'gate', revision });
    replaceFindings(state, 'b', 'ci', [failure('r1')]);
    replaceFindings(state, 'b', 'ci', [failure('r1')]);
    replaceFindings(state, 'b', 'ci', [failure('r2')]);
    assert.equal(state.findings.F1.closed?.resolution, 'superseded');
    assert.deepEqual(takeNewFindings(state), [state.findings.F2]);
    assert.equal(state.findings.F2.revision, 'r2');
    // A rerun on the same head that fails differently replaces the stale details.
    replaceFindings(state, 'b', 'ci', [{ ...failure('r2'), body: 'lint failed' }]);
    assert.equal(state.findings.F2.closed?.resolution, 'superseded');
    assert.equal(state.findings.F3.body, 'lint failed');
    replaceFindings(state, 'b', 'ci', []);
    assert.equal(state.findings.F3.closed?.resolution, 'passed');
  });

  test('each finding is delivered once', () => {
    const state = fresh();
    addFindings(state, [finding({ key: 'a' }), finding({ key: 'b' })]);
    assert.deepEqual(ids(takeNewFindings(state)), ['F1', 'F2']);
    addFindings(state, [finding({ key: 'c' })]);
    assert.deepEqual(ids(takeNewFindings(state)), ['F3']);
    assert.deepEqual(takeNewFindings(state), []);
  });
});

describe('stopping', () => {
  test('grants extend the budget without resetting what was used', () => {
    const { job } = fresh();
    job.used = BUDGET;
    assert.equal(stopReason(job), `the assessment budget (${BUDGET}) is used up`);
    job.grants.push({ amount: 2, at: '', by: '' });
    assert.equal(stopReason(job), undefined);
    assert.equal(job.used, BUDGET);
  });

  test('a blocker the worker reported stops the job', () => {
    const { job } = fresh();
    job.blocked = 'no push access';
    assert.equal(stopReason(job), 'blocked: no push access');
  });

  test('progress changes with assessments, findings and admissions, not with delivery', () => {
    const state = fresh();
    const before = progressMark(state);
    state.job.delivered = 5;
    assert.equal(progressMark(state), before);
    addFindings(state, [finding()]);
    const raised = progressMark(state);
    assert.notEqual(raised, before);
    closeFinding(state, 'F1', 'fixed', undefined, cited);
    assert.notEqual(progressMark(state), raised);
  });
});

test('a postmortem needs a mistake, a cut and an improvement, each with evidence', () => {
  const evidence = [{ finding: 'F1' }];
  const mistake = { what: 'w', cost: 'c', prevention: 'p', evidence };
  const cut = { what: 'w', lines: '40', evidence };
  const improvement = { problem: 'p', proposal: 'q', target: 'checks' as const, evidence };
  assert.deepEqual(
    validateRetro({ mistakes: [mistake], cuts: [cut], improvements: [improvement] }),
    [],
  );
  assert.deepEqual(
    validateRetro({
      mistakes: [],
      cuts: [{ ...cut, evidence: [] }],
      improvements: [{ ...improvement, target: 'elsewhere' as 'checks' }],
    }),
    [
      'mistakes needs at least one item',
      'cuts[0] needs evidence',
      'improvements[0].target must be one of plugin, policy, skills, checks, reviewers',
    ],
  );
});

test('a hash does not depend on the order of keys', () => {
  assert.equal(hash({ a: 1, b: { c: 2, d: [3, 4] } }), hash({ b: { d: [3, 4], c: 2 }, a: 1 }));
  assert.notEqual(hash({ d: [3, 4] }), hash({ d: [4, 3] }));
});

test('the run record counts assessments and findings, and ends in the retrospective', () => {
  const state = admitted();
  state.job.used = 4;
  addFindings(state, [
    finding({ source: 'check' }),
    finding({ key: 'r' }),
    finding({ key: 's', blocking: false }),
  ]);
  closeFinding(state, 'F2', 'fixed', undefined, cited);
  const run = () => runReport(state);
  assert.match(run(), new RegExp(`4 of ${BUDGET} assessments used`));
  assert.match(run(), /`b` assessed 0 times, admitted at swap-1/);
  assert.match(run(), /3 findings: 2 review, 0 plan, 0 comment, 1 check, 0 ci\. 1 of 2 reviewer/);
  assert.match(run(), /Closed: 1 fixed, 0 no-change/);
  assert.doesNotMatch(run(), /Retrospective/);
  // An amendment invalidates the admissions it leaves in place.
  state.job.plan = { ...state.job.plan, structure: 'amended' };
  assert.match(run(), /`b` assessed 0 times\./);
  const evidence = [{ finding: 'F1' }];
  state.job.retro = {
    mistakes: [
      { what: 'Ported the parser twice.', cost: '3 claims.', prevention: 'Plan it.', evidence },
    ],
    cuts: [],
    improvements: [{ problem: 'p', proposal: 'q', target: 'checks', evidence }],
  };
  assert.match(run(), /- Mistake: Ported the parser twice\. Cost: 3 claims\. Prevention/);
  assert.match(run(), /- Improve checks: p Proposal: q/);
});

test('the amendments comment leaves out only the diffs that do not fit, and names them', () => {
  const amendment = (reason: string, size: number) => ({
    ...{ reason, parts: ['b'], fields: { b: ['body'] } },
    diff: `+${'d'.repeat(size)}`,
  });
  const comment = amendmentsComment(
    [amendment('Small, oldest', 100), amendment('Huge', 5000), amendment('Small, newest', 100)],
    2000,
  );
  assert.ok(comment.length <= 2000);
  assert.match(comment, /- Small, newest \(b: body\)[\s\S]*- Small, oldest \(b: body\)/);
  assert.match(comment, /_Left out to fit the comment limit:_\n\n- Huge\n$/);
  assert.doesNotMatch(comment, /d{5000}/);
  // Reasons too long to name all of are cut too.
  const long = Array.from({ length: 5 }, (_, i) => amendment(`${i} ${'r'.repeat(900)}`, 5000));
  const cut = amendmentsComment(long, 2000);
  assert.equal(cut.length, 2000);
  assert.match(cut, /_Cut to fit the comment limit\._\n$/);
});

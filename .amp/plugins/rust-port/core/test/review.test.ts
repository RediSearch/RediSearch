/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { performanceVerdict, toFinding } from '../confirm.ts';
import { followUpBrief, validateProposals, runReviewer, validateVerdict } from '../review.ts';
import { fakeHost } from './fakes.ts';

const signal = new AbortController().signal;
const o = {
  reviewer: { name: 'Plan adherence', instructions: 'Review only the plan.' },
  role: 'the role',
  stage: 'swap',
  owner: 'T-0',
  brief: 'the brief',
  signal,
  timeoutMs: 1000,
};
const raised = { location: 'lib.rs:1', scenario: 's', correction: 'c', refs: [{ path: 'lib.rs' }] };

test('a reviewer thread starts under the worker, labelled, briefed, and submits proposals', async () => {
  const reply = JSON.stringify({ findings: [raised] });
  const { host, started, sent } = fakeHost(() => reply);
  const result = await runReviewer(host, o);

  assert.deepEqual(started, [
    { id: 'T-1', parent: 'T-0', labels: ['swap', 'plan-adherence'], role: 'the role' },
  ]);
  assert.deepEqual(sent, [{ thread: 'T-1', message: 'the brief' }]);
  assert.equal(result.error, undefined);
  assert.deepEqual(result.proposals, [raised]);
  const confirmed = { stage: 'swap', candidate: 'c', blocking: true, verdict: 'reproduced' };
  const finding = toFinding(result, result.proposals[0], { ...confirmed, link: 'l' });
  assert.equal(finding.title, 'swap / Plan adherence · lib.rs:1');
  assert.match(finding.body, /Evidence: reproduced/);
});

test('a missing submission is a reviewer failure, not an empty review or a fresh retry', async () => {
  const { host, started } = fakeHost(() => 'Looks fine to me.');
  const result = await runReviewer(host, o);
  assert.ok(result.error);
  assert.deepEqual(result.proposals, []);
  assert.equal(started.length, 1);
});

test('a resumed reviewer that fails is not replaced by fresh reviewers', async () => {
  const { host, started, sent } = fakeHost((thread) =>
    thread === 'T-old' ? 'garbled' : '{"findings": []}',
  );
  const result = await runReviewer(host, {
    ...o,
    resume: { thread: 'T-old', message: 'the delta' },
  });
  assert.ok(result.error);
  assert.equal(result.thread, 'T-old');
  assert.deepEqual(
    sent.map((s) => `${s.thread}: ${s.message}`),
    ['T-old: the delta'],
  );
  assert.equal(started.length, 0);
});

test('a re-review asks about the change since, or the whole diff after a rebase', () => {
  const o = { previous: 'a'.repeat(40), candidate: 'b'.repeat(40), diff: 'run/diff.patch' };
  const after = followUpBrief({ ...o, delta: 'run/delta.patch' });
  assert.match(after, /changed since: `run\/delta\.patch`/);
  assert.match(after, /review of a{10} and claims b{10}/);
  assert.match(followUpBrief(o), /rebased, so compare its whole diff, `run\/diff\.patch`/);
  // What the profile flags reaches a resumed reviewer too, not only a fresh one.
  assert.match(followUpBrief({ ...o, notes: '## Miri exclusions this stage adds' }), /## Miri/);
  assert.doesNotMatch(followUpBrief(o), /## /);
});

test('invalid findings and dispute verdicts throw before accepting any submission', () => {
  for (const finding of [
    null,
    {},
    { ...raised, refs: {} },
    { ...raised, refs: [{ path: 'a', line: 0 }] },
    { ...raised, repro: { path: 1 } },
    { ...raised, deletion: { patch: 2 } },
  ])
    assert.throws(() => validateProposals({ findings: [raised, finding] }));
  assert.throws(() => validateProposals({ findings: [raised] }, ['swap']), /stage/);
  assert.deepEqual(validateProposals({ findings: [{ ...raised, stage: 'swap' }] }, ['swap']), [
    { ...raised, stage: 'swap' },
  ]);
  assert.throws(() => validateVerdict({ accept: true }), /reason/);
  assert.throws(
    () => validateVerdict({ accept: true, reason: 'ok', exercised: 'yes' }),
    /exercised/,
  );
  assert.deepEqual(validateVerdict({ accept: false, reason: 'Still applies.' }), {
    accept: false,
    reason: 'Still applies.',
    exercised: undefined,
  });
});

test('keeping code is faster only when every run with it beats every run without it', () => {
  assert.equal(performanceVerdict([1.0, 1.01, 0.99], [1.1, 1.12, 1.09]), 'faster');
  assert.equal(performanceVerdict([1.2, 1.21], [1.0, 1.1]), 'slower');
  // A lower mean with overlapping runs is not a speedup.
  assert.equal(performanceVerdict([0.9, 0.95, 1.06], [1.0, 1.02, 1.04]), 'inconclusive');
});

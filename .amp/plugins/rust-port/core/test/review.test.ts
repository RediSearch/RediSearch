/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
import assert from 'node:assert/strict';
import { mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { confirmProposals, performanceVerdict, toFinding } from '../confirm.ts';
import { followUpBrief, reviewStage, validateProposals, validateVerdict } from '../review.ts';
import type { Finding } from '../job.ts';
import { gitVcs } from '../git.ts';
import { fakeHost, plan, profile } from './fakes.ts';

const signal = new AbortController().signal;
const o = {
  plan,
  profile,
  stage: 'b',
  owner: 'T-0',
  findings: [],
  candidate: 'c',
  base: 'b',
  diff: 'diff.patch',
  stat: '',
  lines: 1,
  debug: () => {},
  signal,
  timeoutMs: 1000,
};
const raised = { location: 'lib.rs:1', scenario: 's', correction: 'c', refs: [{ path: 'lib.rs' }] };

test('a reviewer thread starts under the worker, labelled, briefed, and submits proposals', async () => {
  const reply = JSON.stringify({ findings: [raised] });
  const { host, started, sent } = fakeHost(() => reply);
  const [result] = await reviewStage(host, { ...o, threads: {} });

  assert.equal(started[0].parent, 'T-0');
  assert.deepEqual(started[0].labels, ['b', 'reviewer']);
  assert.match(started[0].role, /Review it/);
  assert.equal(sent[0].thread, 'T-1');
  assert.match(sent[0].message, /Revision `c` is checked out/);
  assert.deepEqual(result.proposals, [raised]);
  const confirmed = { stage: 'swap', candidate: 'c', blocking: true, verdict: 'reproduced' };
  const finding = toFinding(result, result.proposals[0], { ...confirmed, link: 'l' });
  assert.equal(finding.title, 'b / Reviewer · lib.rs:1');
  assert.match(finding.body, /Evidence: reproduced/);
});

test('a missing submission fails the assessment without retrying in a fresh thread', async () => {
  const { host, started } = fakeHost(() => 'Looks fine to me.');
  const threads = {};
  await assert.rejects(reviewStage(host, { ...o, threads }), /reviewer failed/);
  assert.equal(started.length, 1);
  assert.deepEqual(threads, { Reviewer: 'T-1' });
});

test('a resumed reviewer that fails keeps its thread for the next claim', async () => {
  const { host, started, sent } = fakeHost((thread) =>
    thread === 'T-old' ? 'garbled' : '{"findings": []}',
  );
  const threads = { Reviewer: 'T-old' };
  await assert.rejects(
    reviewStage(host, { ...o, threads, prior: { candidate: 'previous' }, delta: 'delta.patch' }),
    /reviewer failed/,
  );
  assert.equal(sent.length, 1);
  assert.equal(sent[0].thread, 'T-old');
  assert.match(sent[0].message, /changed since: `delta.patch`/);
  assert.deepEqual(threads, { Reviewer: 'T-old' });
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

test('roles rotate at the context boundary with only their own open and closed findings', async () => {
  const { host, started, sent } = fakeHost();
  const threads = { Reviewer: 'T-old', Other: 'T-other' };
  let tokens = 199_999;
  host.reviewerTokens = async (thread) => (thread === 'T-old' ? tokens : 1);
  const finding: Finding = {
    id: 'F1',
    key: 'f',
    source: 'review',
    stage: 'a',
    revision: 'r',
    blocking: true,
    title: 'Open problem',
    body: 'Its evidence',
    links: [],
    reviewer: { role: 'Reviewer', thread: 'T-old' },
  };
  const options = {
    ...o,
    stage: 'a',
    profile: {
      ...profile,
      reviewers: [...profile.reviewers, { name: 'Other', instructions: 'Other role.' }],
    },
    threads,
    findings: [
      finding,
      {
        ...finding,
        id: 'F2',
        title: 'Settled problem',
        closed: { resolution: 'no-change' as const },
      },
      {
        ...finding,
        id: 'F3',
        title: 'Another role only',
        reviewer: { role: 'Other', thread: 'T-other' },
      },
    ],
  };
  await reviewStage(host, options);
  assert.equal(started.length, 0);
  tokens++;
  await reviewStage(host, options);
  assert.equal(started.length, 1);
  assert.equal(threads.Reviewer, 'T-1');
  assert.equal(threads.Other, 'T-other');
  const handoff = sent.find((s) => s.thread === 'T-1')!.message;
  assert.match(handoff, /Open problem[\s\S]*Settled problem[\s\S]*no-change/);
  assert.doesNotMatch(handoff, /Another role only/);
  assert.match(handoff, /# a \/ Reviewer review/);
});

test('a configured final stage adds a fresh read without replacing its job-long role', async () => {
  const { host, started } = fakeHost();
  const threads = { Reviewer: 'T-old' };
  const options = {
    ...o,
    profile: { ...profile, reviewers: [{ ...profile.reviewers[0], fresh: ['b'] }] },
    threads,
  };
  assert.equal((await reviewStage(host, { ...options, stage: 'a' })).length, 1);
  for (let i = 0; i < 2; i++) {
    const reviews = await reviewStage(host, { ...options, stage: 'b' });
    assert.deepEqual(
      reviews.map((r) => r.thread),
      ['T-old', `T-${i + 1}`],
    );
    assert.deepEqual(
      reviews.map((r) => r.fresh),
      [false, true],
    );
    assert.equal(reviews[1].role, 'Fresh Reviewer');
    assert.equal(reviews[1].stage, 'b');
  }
  assert.equal(started.length, 2);
  assert.deepEqual(threads, { Reviewer: 'T-old' });
});

test('fresh reads block on reproduced bugs, never rules or passing deletion trials', async () => {
  const root = await mkdtemp(join(tmpdir(), 'fresh-review-'));
  await writeFile(join(root, 'RULES.md'), 'Use a small API.\n');
  await writeFile(join(root, 'source'), 'keep\nredundant\n');
  await writeFile(join(root, 'test'), 'true\n');
  const patch = (path: string, removed: string, added: string) =>
    `--- a/${path}\n+++ b/${path}\n@@ -1 +1 @@\n-${removed}\n+${added}\n`;
  const deletion = { patch: '--- a/source\n+++ b/source\n@@ -1,2 +1 @@\n keep\n-redundant\n' };
  const proposals = [
    { ...raised, location: 'RULES.md:1', refs: [{ path: 'RULES.md' }] },
    { ...raised, location: 'source:2', refs: [{ path: 'source' }], deletion },
    {
      ...raised,
      location: 'test:1',
      refs: [{ path: 'test' }],
      repro: {
        path: 'test',
        test: 'broken_case',
        command: 'sh test',
        patch: patch('test', 'true', 'echo broken_case; exit 1'),
      },
    },
  ];
  const run = {
    root,
    dir: root,
    vcs: gitVcs(root),
    plan,
    vars: {},
    judges: {},
    signal,
    debug: () => {},
  };
  const rules = {
    ...profile,
    classify: (p: string) =>
      p === 'RULES.md' ? ('rule' as const) : p === 'test' ? ('test' as const) : ('source' as const),
    isTestCommand: (c: string) => c === 'sh test',
  };
  const options = {
    stage: 'b',
    candidate: 'c',
    tests: [{ kind: 'test', command: 'true' }],
    link: (t: string) => t,
  };
  for (const fresh of [true, false]) {
    const [rule, deletion, reproduced] = await confirmProposals(
      run,
      rules,
      [
        {
          role: 'Reviewer',
          fresh,
          stage: 'b',
          thread: 'T-reviewer',
          proposals,
        },
      ],
      options,
    );
    assert.deepEqual(
      [rule.blocking, deletion.blocking, reproduced.blocking],
      [!fresh, !fresh, true],
    );
    assert.equal(await readFile(join(root, 'source'), 'utf8'), 'keep\nredundant\n');
    assert.equal(await readFile(join(root, 'test'), 'utf8'), 'true\n');
  }
});

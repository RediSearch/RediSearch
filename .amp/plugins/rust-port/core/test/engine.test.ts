/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { git, gitVcs } from '../git.ts';
import { engine } from '../engine.ts';
import type { State } from '../job.ts';
import type { Host, Profile } from '../ports.ts';
import { fakeForge, fakeHost, plan, profile } from './fakes.ts';

const WORKER = 'T-worker';

/** A checkout on `main` whose commits write files, and a job on it, kept outside it. */
async function setup(
  host: Host = fakeHost().host,
  judges: Profile['judges'] = {},
  planned: typeof plan = plan,
) {
  const root = await mkdtemp(join(tmpdir(), 'engine-'));
  const dir = await mkdtemp(join(tmpdir(), 'engine-state-'));
  const sh = (args: string[]) => git(root, args);
  await sh(['init', '-q', '-b', 'main']);
  const commit = async (files: Record<string, string>) => {
    for (const [path, text] of Object.entries(files)) {
      await mkdir(dirname(join(root, path)), { recursive: true });
      await writeFile(join(root, path), text);
    }
    await sh(['add', '.']);
    await sh(['-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-qm', 'c']);
    return sh(['rev-parse', 'HEAD']);
  };
  await commit({ README: 'r\n' });
  // The work goes on a branch of its own, so `main` stays the base the first stage diffs against.
  await sh(['checkout', '-q', '-b', 'work']);
  const { forge, published, linked, feedback } = fakeForge();
  const port = engine({
    ...{ root, dir, profile: { ...profile, judges }, host, vcs: gitVcs(root), forge: () => forge },
    ...{ policy: ['core.md', 'host.md'], log: () => {}, disposed: new AbortController().signal },
  });
  const run = (name: string, input: Record<string, unknown>, thread = WORKER) =>
    port.operations.find((o) => o.name === name)!.run(input, thread, new AbortController().signal);
  const state = async (): Promise<State> =>
    JSON.parse(await readFile(join(dir, 'state.json'), 'utf8'));
  await run('plan', { plan: planned });
  return { port, run, commit, state, published, linked, forge, feedback, dir, root };
}

test('a stage that changes nothing is skipped for free, and the next opens into the base branch', async () => {
  const { host, started } = fakeHost();
  const later = structuredClone(plan);
  later.contract[0].tests[0] = { path: 'b/t.txt', name: 'pins', stage: 'b' };
  const { port, run, commit, state, published, root } = await setup(host, {}, later);
  const base = (await state()).job.plan.baseBranch;
  const a = await git(root, ['rev-parse', 'HEAD']);
  assert.match(
    await run('claim', { stage: 'a', revision: a }),
    /changes nothing, so it was skipped/,
  );
  assert.equal(published.length, 0);
  // Nothing ran: no assessment was charged and no reviewer started.
  assert.equal((await state()).job.used, 0);
  assert.equal(started.length, 0);
  assert.equal(await port.endTurn(WORKER), undefined);
  const { owner } = (await state()).job;
  assert.equal(owner, started.find((s) => !s.role)!.id);

  const b = await commit({ 'b/t.txt': 'pins\n' });
  assert.match(await run('claim', { stage: 'b', revision: b }, owner), /Stage b admitted/);
  assert.deepEqual(
    published.map((p) => [p.branch, p.base]),
    [['p-b', base]],
  );
});

test('admitting the first stage publishes it and hands the job to a fresh worker', async () => {
  const { host, started, sent } = fakeHost();
  const measured = 'First-stage benchmark measurements';
  let report: string | undefined = measured;
  const { port, run, commit, state, published } = await setup(host, {
    test: () => ({ report }),
  });
  const a = await commit({ 'a/t.txt': 'pins\n' });

  const result = await run('claim', { stage: 'a', revision: a });
  assert.match(result, /Stage a admitted at/);
  assert.equal((await state()).job.owner, WORKER);
  assert.deepEqual(
    started.map((s) => s.id),
    ['T-1'],
  );
  assert.equal(await port.endTurn(WORKER), undefined);
  assert.equal(await port.endTurn(WORKER), undefined);
  assert.deepEqual(
    published.map((p) => [p.branch, p.base, p.candidate]),
    [['p-a', 'main', a]],
  );
  // The reviewer ran under the worker, then the next worker was started under it and briefed.
  assert.deepEqual(
    started.map((s) => [s.id, s.parent, s.labels]),
    [
      ['T-1', WORKER, ['a', 'reviewer']],
      ['T-2', WORKER, ['b']],
    ],
  );
  const briefing = sent.find((s) => s.thread === 'T-2')!.message;
  assert.match(briefing, /You take over a port job at stage `b`/);
  assert.match(briefing, /Follow `core\.md` and `host\.md`/);
  assert.match(briefing, /try subscribing to the CI and comments of https:\/\/forge\/pull\/1\./);
  assert.match(briefing, /If subscriptions are unavailable, follow the host policy's fallback\./);
  const { job } = await state();
  assert.deepEqual([job.owner, job.former, job.used], ['T-2', [WORKER], 1]);

  // The former worker owns nothing, and is told so when it wakes.
  await assert.rejects(run('findings', {}), /does not own a port job/);
  assert.match((await port.startTurn(WORKER))!, /handed the job to https:\/\/host\/T-2/);

  report = undefined;
  const b = await commit({ 'b/x.txt': 'x\n' });
  assert.match(await run('claim', { stage: 'b', revision: b }, 'T-2'), /Stage b admitted/);
  assert.deepEqual(
    published.map((p) => [p.branch, p.base]),
    [
      ['p-a', 'main'],
      ['p-b', 'p-a'],
    ],
  );
  assert.equal((await state()).job.owner, 'T-2');
  const finalTurn = await port.endTurn('T-2');
  assert.ok(finalTurn && 'continue' in finalTurn);
  assert.equal(started.filter((s) => !s.role).length, 1);
  const evidence = [{ path: 'a/t.txt', line: 1 }];
  await run(
    'retro',
    {
      mistakes: [{ what: 'w', cost: 'c', prevention: 'p', evidence }],
      cuts: [{ what: 'w', lines: '1', evidence }],
      improvements: [{ problem: 'p', proposal: 'q', target: 'plugin', evidence }],
    },
    'T-2',
  );
  assert.deepEqual(
    published.map((pr) => pr.body.includes(measured)),
    [true, false, true, false],
  );
});

test('every publication links all stage PRs, and a failed link holds nothing back', async () => {
  const { port, run, commit, state, linked, forge } = await setup();
  const url = (n: number) => `https://forge/pull/${n}`;
  const a = await commit({ 'a/t.txt': 'pins\n' });
  await run('claim', { stage: 'a', revision: a });
  await port.endTurn(WORKER);
  forge.linkStack = async () => {
    throw new Error('stacks are unavailable');
  };
  const b = await commit({ 'b/x.txt': 'x\n' });
  assert.match(await run('claim', { stage: 'b', revision: b }, 'T-2'), /Stage b admitted/);
  assert.equal((await state()).job.prs.b?.url, url(2));
  assert.deepEqual(
    linked.map((l) => [l.base, l.prs.map((p) => p.url)]),
    [['main', [url(1)]]],
  );
});

test('a state recorded with its stages out of order is read in the profile order', async () => {
  const { run, commit, dir } = await setup();
  const file = join(dir, 'state.json');
  const saved = JSON.parse(await readFile(file, 'utf8'));
  const { a, b } = saved.job.plan.stages;
  saved.job.plan.stages = { b, a };
  await writeFile(file, JSON.stringify(saved));
  const revision = await commit({ 'a/t.txt': 'pins\n' });
  assert.match(await run('claim', { stage: 'a', revision }), /Stage a admitted/);
});

test('a claim the gates reject costs no assessment', async () => {
  const { run, commit, state } = await setup();
  const stray = await commit({ 'a/t.txt': 'pins\n', 'c/x.txt': 'x\n' });
  await assert.rejects(
    run('claim', { stage: 'a', revision: stray }),
    /outside a\/; revert or amend/,
  );
  assert.equal((await state()).job.used, 0);
});

test('an unpublished admission does not hand off at turn end', async () => {
  const { host, started } = fakeHost();
  const { port, run, commit, state, forge } = await setup(host);
  forge.publish = async () => {
    throw new Error('publication unavailable');
  };
  const a = await commit({ 'a/t.txt': 'pins\n' });
  await assert.rejects(run('claim', { stage: 'a', revision: a }), /publication unavailable/);
  assert.deepEqual(await port.endTurn(WORKER), { continue: 'Continue the port job.' });
  assert.equal((await state()).job.owner, WORKER);
  assert.equal(started.filter((s) => !s.role).length, 0);
});

test('a failed handoff keeps the worker, and passing evidence is reused for free', async () => {
  const { host } = fakeHost();
  let fail = true;
  const failing: Host = {
    ...host,
    startThread: (o) =>
      o.role || !fail ? host.startThread(o) : Promise.reject(new Error('no agent')),
  };
  const report = '### Microbenchmark results\n\n| Scan | 40 ns | 30 ns | -25.00% |';
  const { port, run, commit, state, published } = await setup(failing, {
    test: () => ({ report }),
  });
  const a = await commit({ 'a/t.txt': 'pins\n' });
  await run('claim', { stage: 'a', revision: a });
  assert.deepEqual(await port.endTurn(WORKER), { continue: 'Continue the port job.' });
  assert.match(await run('claim', { stage: 'a', revision: a }), /Stage a admitted/);
  const { job, evidence } = await state();
  assert.deepEqual([job.owner, job.former, job.used], [WORKER, undefined, 1]);
  assert.equal(Object.values(evidence)[0].checks[0].report, report);
  assert.equal(published.length, 2);
  for (const pr of published) {
    assert.ok(pr.body.includes(report));
    assert.ok(pr.body.indexOf(report) < pr.body.indexOf('<details>'));
  }
  fail = false;
  assert.equal(await port.endTurn(WORKER), undefined);
  assert.equal((await state()).job.owner, 'T-2');
  assert.equal((await state()).job.used, 1);
});

test('the worker continues while it moves the job, and stops when blocked or stuck', async () => {
  const { port, run } = await setup();
  assert.equal(await port.endTurn('T-other'), undefined);
  assert.deepEqual(await port.endTurn(WORKER), { continue: 'Continue the port job.' });
  assert.deepEqual(await port.endTurn(WORKER), {
    stop: 'the last continued turn made no progress',
  });
  await run('blocked', { reason: 'no push access' });
  assert.deepEqual(await port.endTurn(WORKER), { stop: 'blocked: no push access' });
});

for (const outcome of ['success', 'failure', 'comment'] as const) {
  test(`replacement CI waits without stopping, then handles ${outcome}`, async () => {
    const { port, run, commit, state, feedback } = await setup();
    const a = await commit({ 'a/t.txt': 'pins\n' });
    await run('claim', { stage: 'a', revision: a });
    await port.endTurn(WORKER);
    const b = await commit({ 'b/x.txt': 'old\n' });
    await run('claim', { stage: 'b', revision: b }, 'T-2');
    const failure = {
      source: 'ci' as const,
      key: 'ci:b',
      stage: 'b',
      revision: b,
      blocking: true,
      title: 'CI failed',
      body: 'link failed',
      links: [],
    };
    feedback.set(2, { findings: [failure], pending: false });
    await port.startTurn('T-2');
    assert.deepEqual(await port.endTurn('T-2'), { continue: 'Continue the port job.' });

    const fixed = await commit({ 'b/x.txt': 'fixed\n' });
    feedback.set(2, { findings: [], pending: true });
    await run('claim', { stage: 'b', revision: fixed }, 'T-2');
    assert.equal(await port.endTurn('T-2'), undefined);
    assert.equal(await port.endTurn('T-2'), undefined);
    assert.equal(Object.values((await state()).findings).filter((f) => !f.closed).length, 1);

    feedback.set(2, {
      findings:
        outcome === 'success'
          ? []
          : [
              {
                ...failure,
                revision: fixed,
                source: outcome === 'comment' ? 'comment' : 'ci',
                key: outcome === 'comment' ? 'comment:2' : 'ci:b',
              },
            ],
      pending: outcome !== 'success',
    });
    const next = await port.endTurn('T-2');
    assert.ok(next && 'continue' in next);
    assert.match(next.continue, outcome === 'success' ? /retrospective/ : /Continue the port job/);
    const open = Object.values((await state()).findings).filter((f) => !f.closed);
    assert.equal(open.length, outcome === 'success' ? 0 : outcome === 'failure' ? 1 : 2);
  });
}

test('a moved PR head is acted on while another stage waits for CI', async () => {
  const { port, run, commit, feedback } = await setup();
  const a = await commit({ 'a/t.txt': 'pins\n' });
  await run('claim', { stage: 'a', revision: a });
  await port.endTurn(WORKER);
  const b = await commit({ 'b/x.txt': 'old\n' });
  await run('claim', { stage: 'b', revision: b }, 'T-2');
  feedback.set(1, { findings: [], pending: true });
  feedback.set(2, {
    findings: [
      {
        ...{ source: 'ci', key: 'ci:b', stage: 'b', revision: b, blocking: true, links: [] },
        ...{ title: 'PR #2 head is x, not the published b', body: 'claim the stage again' },
      },
    ],
    pending: false,
  });
  await port.startTurn('T-2');
  assert.deepEqual(await port.endTurn('T-2'), { continue: 'Continue the port job.' });
});

test('a reply that failed to post keeps the worker going while CI is pending', async () => {
  const { port, run, commit, state, forge, feedback } = await setup();
  const a = await commit({ 'a/t.txt': 'pins\n' });
  await run('claim', { stage: 'a', revision: a });
  await port.endTurn(WORKER);
  const b = await commit({ 'b/x.txt': 'old\n' });
  await run('claim', { stage: 'b', revision: b }, 'T-2');
  feedback.set(2, {
    findings: [
      {
        ...{ source: 'comment', key: 'comment:x', stage: 'b', revision: b, blocking: true },
        ...{ title: 'review comment', body: 'm: rename this', links: [] },
        replies: [{ pr: 2, comment: 7 }],
      },
    ],
    pending: true,
  });
  await port.startTurn('T-2');
  const [id] = Object.keys((await state()).findings);
  forge.replyToComment = async () => {
    throw new Error('no permission');
  };
  await run(
    'close',
    {
      id,
      resolution: 'no-change',
      reason: 'The name is fixed by the C API.',
      evidence: [{ path: 'b/x.txt' }],
    },
    'T-2',
  );
  assert.deepEqual(await port.endTurn('T-2'), { continue: 'Continue the port job.' });
});

/** Stage `b` failed CI, and the fix for it is published with its CI still running. */
async function awaitingReplacementCI() {
  const ctx = await setup();
  const { port, run, commit, feedback } = ctx;
  const a = await commit({ 'a/t.txt': 'pins\n' });
  await run('claim', { stage: 'a', revision: a });
  await port.endTurn(WORKER);
  const b = await commit({ 'b/x.txt': 'old\n' });
  await run('claim', { stage: 'b', revision: b }, 'T-2');
  feedback.set(2, {
    findings: [
      {
        ...{ source: 'ci', key: 'ci:b', stage: 'b', revision: b, blocking: true, links: [] },
        ...{ title: 'CI failed', body: 'link failed' },
      },
    ],
    pending: false,
  });
  await port.startTurn('T-2');
  await port.endTurn('T-2');
  const fixed = await commit({ 'b/x.txt': 'fixed\n' });
  feedback.set(2, { findings: [], pending: true });
  await run('claim', { stage: 'b', revision: fixed }, 'T-2');
  return ctx;
}

test('a blocked worker stops rather than wait for replacement CI', async () => {
  const { port, run } = await awaitingReplacementCI();
  await run('blocked', { reason: 'no push access' }, 'T-2');
  assert.deepEqual(await port.endTurn('T-2'), { stop: 'blocked: no push access' });
});

test('an unreachable forge leaves an unfinished job to the no-progress guard', async () => {
  const { port, forge } = await awaitingReplacementCI();
  forge.fetchFeedback = async () => {
    throw new Error('Bad credentials');
  };
  assert.deepEqual(await port.endTurn('T-2'), { continue: 'Continue the port job.' });
  assert.deepEqual(await port.endTurn('T-2'), {
    stop: 'the last continued turn made no progress',
  });
});

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { git } from '../git.ts';
import { github, readFeedback } from '../github.ts';

const CI = { gate: 'pr-validation', advisory: /sonar|codecov/i };

const nodes = (...nodes: object[]) => ({ nodes });
const data = (pr: object) => ({
  repository: {
    pullRequest: {
      ...{ state: 'OPEN', headRefOid: 'h', reviews: nodes(), comments: nodes(), commits: nodes() },
      reviewThreads: { nodes: [], pageInfo: { hasNextPage: false } },
      ...pr,
    },
  },
});

/** The feedback with its comments and CI failures apart, as the assertions read them. */
function read(pr: object, stage = 'rust', number = 1, posted?: number[], head?: string) {
  const { findings, pending } = readFeedback(CI, data(pr), stage, number, posted, head);
  return {
    pending,
    comments: findings.filter((f) => f.source === 'comment'),
    failures: findings.filter((f) => f.source === 'ci'),
  };
}

const comment = (id: number, login: string, body: string, __typename?: string) => ({
  databaseId: id,
  author: { login, __typename },
  body,
  url: `u${id}`,
});
const thread = (id: number, comments: object[], more?: object) => ({
  ...{ id: `t${id}`, isResolved: false, path: 'a.rs', line: 1, root: nodes({ databaseId: id }) },
  ...{ comments: nodes(...comments), ...more },
});

const checks = (...contexts: object[]) =>
  nodes({ commit: { statusCheckRollup: { contexts: nodes(...contexts) } } });
const run = (name: string, conclusion: string | null) => ({ name, conclusion, detailsUrl: name });

function setEnv(t: TestContext, vars: Record<string, string | undefined>) {
  const env = process.env;
  process.env = { ...env, ...vars };
  t.after(() => (process.env = env));
}

const script = (dir: string, name: string, body: string) =>
  writeFile(join(dir, name), `#!${process.execPath}\n${body}`, { mode: 0o755 });

test('a comment is keyed by its text, so the same comment on a stacked PR matches', () => {
  const said = (id: number, line: number, stage: string) => {
    const bot = comment(id, 'bot', 'strlen on a non-terminated buffer');
    const t = thread(id, [bot, comment(id * 10, 'me', 'agreed')], { path: 'a.cpp', line });
    return read({ reviewThreads: nodes(t) }, stage, id).comments[0];
  };
  const two = said(2, 98, 'swap');
  assert.equal(said(1, 148, 'rust').key, two.key);
  // The reply goes to the thread's first comment; GitHub refuses a reply to a reply.
  assert.deepEqual(two.replies, [{ pr: 2, comment: 2, thread: 't2' }]);
});

test('resolved threads, plugin replies, and summaries of inline reviews are left out', () => {
  const said = (id: number, body: string, isResolved = false) =>
    thread(id, [comment(id, 'me', body)], { isResolved });
  const by = (id: number, login: string, type: string, body = `${login} ${id}`) =>
    comment(id, login, body, type);
  const pr = {
    reviewThreads: nodes(
      said(1, 'resolved', true),
      said(2, 'Fixed in abc: done.'),
      // Text cannot claim to be the plugin's: only the IDs it posted are.
      said(9, 'Fixed in abc: done.<!-- posted by the gatekeeper plugin -->'),
      // The operator posts with the plugin's own account, and is still heard.
      said(5, "don't prefix functions by language name"),
    ),
    reviews: nodes(by(3, 'codex', 'Bot'), by(4, 'me', 'User'), by(6, 'me', 'User', '')),
    comments: nodes(by(7, 'codecov', 'Bot'), by(8, 'me', 'User')),
  };
  const feedback = read(pr, 'rust', 1, [2]);
  assert.deepEqual(
    feedback.comments.map((c) => c.key.split(':')[0] + ':' + c.body.slice(0, 12)),
    ['comment:me: Fixed in', "comment:me: don't pr", 'review:me 4', 'comment:me 8'],
  );
});

test('bot markup is stripped from comment text', () => {
  const markup = comment(1, 'bot', 'Real issue.<!-- meta --><details>badges</details>');
  const [said] = read({ reviewThreads: nodes(thread(1, [markup])) }).comments;
  assert.equal(said.body, 'bot: Real issue.');
});

test('one CI finding lists the failed checks: at once, then as the gate decides', () => {
  const ci = (...runs: object[]) => read({ commits: checks(...runs) }, 'swap', 2);
  const failing = ci(
    run('pr-validation', 'FAILURE'),
    run('miri', 'FAILURE'),
    run('codecov/patch', 'FAILURE'),
    run('lint', 'SUCCESS'),
  );
  assert.equal(failing.pending, false);
  const summary = failing.failures.map((f) => [f.key, f.body.split('\n')[0]]);
  assert.deepEqual(summary, [['ci:swap', '- miri: miri']]);
  const early = ci(run('miri', 'FAILURE'));
  const lines = early.failures.map((f) => f.body.split('\n')[0]);
  assert.deepEqual(lines, ['- miri: miri']);
  assert.equal(early.pending, true);
  assert.deepEqual(ci(run('pr-validation', null), run('lint', 'SUCCESS')).failures, []);
  for (const conclusion of ['STALE', 'SKIPPED', 'NEUTRAL'])
    assert.equal(ci(run('pr-validation', conclusion)).failures.length, 1);
  assert.deepEqual(ci(run('pr-validation', 'SUCCESS'), run('coverage', 'FAILURE')).failures, []);
  assert.equal(ci(run('miri', 'SUCCESS')).pending, true);
});

test('a merged PR still reports a gate that did not pass', () => {
  const merged = (conclusion: string | null) =>
    read({ state: 'MERGED', commits: checks(run('pr-validation', conclusion)) });
  assert.deepEqual(merged('SUCCESS').failures, []);
  assert.equal(merged('FAILURE').failures.length, 1);
  assert.equal(merged(null).pending, true);
});

test('a PR that no longer carries the published head is a CI finding; its comments still count', () => {
  const said = nodes(comment(9, 'm', 'Please split this.'));
  const closed = read({ state: 'CLOSED', comments: said }, 'rust', 1, [], 'h');
  assert.match(closed.failures[0].title, /closed without merging/);
  assert.equal(closed.comments.length, 1);
  const moved = read({}, 'rust', 1, [], 'other');
  assert.match(moved.failures[0].title, /head is h, not the published other/);
  assert.equal(moved.failures[0].revision, 'other');
  assert.equal(closed.failures[0].revision, 'h');
  assert.deepEqual(read({}, 'rust', 1, [], 'h').failures, []);
});

test('two threads with the same text stay two findings; an edited comment is a new one', () => {
  const said = (id: number) => thread(id, [comment(id, 'me', 'use expect here')], { line: id });
  const both = read({ reviewThreads: nodes(said(1), said(2)) });
  assert.equal(new Set(both.comments.map((c) => c.key)).size, 2);
  const key = (body: string) =>
    read({ comments: nodes(comment(7, 'me', body, 'User')) }).comments[0].key;
  assert.notEqual(key('rename this'), key('rename that'));
});

test('GitHub feedback uses local gh when primary credentials are missing or denied', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'github-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const [name, scenario] of Object.entries({
    'environment token works without gh': { env: true, primary: 200 },
    'git helper works without gh': { git: true, primary: 200 },
    'no git credentials': { primary: 401, gh: true },
    'bad environment token': { env: true, primary: 401, gh: true },
    'App lacks access': { git: true, primary: 403, gh: true },
    'repository hidden from App': { env: true, primary: 404, gh: true },
    'network error is not an auth failure': { env: true, primary: 0, gh: true, error: 'offline' },
    'a denied write is not retried': { env: true, primary: 200, gh: true, write: true, error: 403 },
    'server error is not an auth failure': { env: true, primary: 500, gh: true, error: 500 },
    'no gh login preserves access error': { env: true, primary: 403, gh: false, error: 403 },
    'no gh executable preserves access error': { env: true, primary: 404, error: 404 },
    'no credentials anywhere': { primary: 401, error: 'No GitHub credentials' },
  })) {
    await t.test(name, async (t) => {
      const [GH_TOKEN, GITHUB_TOKEN] = scenario.env ? ['app-token', 'secondary-token'] : [];
      setEnv(t, { PATH: root, GH_TOKEN, GITHUB_TOKEN });
      await script(
        root,
        'git',
        `if (!${!!scenario.git}) process.exit(1);
process.stdout.write('password=app-token\\n');`,
      );
      await rm(join(root, 'gh'), { force: true });
      if (scenario.gh !== undefined)
        await script(
          root,
          'gh',
          `if (process.env.GH_TOKEN || process.env.GITHUB_TOKEN || !${scenario.gh}) process.exit(1);
process.stdout.write('cli-token\\n');`,
        );
      t.mock.method(globalThis, 'fetch', async (_url: string, options: RequestInit) => {
        if (!scenario.primary) throw new Error('offline');
        const post = options.method === 'POST';
        const cli = new Headers(options.headers).get('authorization') === 'token cli-token';
        const status = cli ? 200 : scenario.write && post ? 403 : scenario.primary;
        if (status !== 200)
          return Response.json({ message: `GitHub status ${status}` }, { status });
        return Response.json(
          post ? { data: data({ commits: checks(run('pr-validation', 'SUCCESS')) }) } : { id: 1 },
        );
      });
      const forge = github({ root, repository: 'o/r', ci: CI });
      const feedback = () =>
        scenario.write
          ? forge.replyToComment(1, 2, 'Fixed.')
          : forge.fetchFeedback({ stage: 'rust', number: 1, posted: [], head: 'h' });
      if (typeof scenario.error === 'number')
        await assert.rejects(feedback, { status: scenario.error });
      else if (scenario.error) await assert.rejects(feedback, new RegExp(scenario.error));
      else assert.deepEqual(await feedback(), { findings: [], pending: false });
    });
  }
});

test('publication can replace an approved external head but still rejects a moved lease', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'github-lease-'));
  const env = { ...process.env };
  t.after(async () => {
    process.env = env;
    await rm(root, { recursive: true, force: true });
  });
  process.env.GH_TOKEN = 'test-token';
  const sh = (args: string[]) => git(root, args);
  const remote = join(root, 'remote.git');
  await sh(['init', '--bare', remote]);
  await sh(['init', '-q', '-b', 'work']);
  const commit = async (message: string) => {
    await sh([
      '-c',
      'user.name=t',
      '-c',
      'user.email=t@t',
      'commit',
      '--allow-empty',
      '-qm',
      message,
    ]);
    return sh(['rev-parse', 'HEAD']);
  };
  const recorded = await commit('recorded');
  const external = await commit('external');
  const candidate = await commit('candidate');
  const raced = await commit('raced');
  const ref = 'refs/heads/port-rust';
  const head = () => sh(['--git-dir', remote, 'rev-parse', ref]);
  await sh(['push', remote, `${external}:${ref}`]);
  t.mock.method(
    globalThis,
    'fetch',
    async () =>
      new Response(
        JSON.stringify({
          number: 1,
          html_url: 'https://github.com/o/r/pull/1',
          state: 'open',
          head: { sha: await head() },
        }),
        { headers: { 'content-type': 'application/json' } },
      ),
  );
  const forge = github({ root, repository: 'o/r', ci: CI });
  const options = {
    remote,
    branch: 'port-rust',
    base: 'main',
    candidate,
    title: 'port',
    body: 'port',
    existing: { number: 1, url: 'https://github.com/o/r/pull/1', head: recorded },
  };
  await assert.rejects(forge.publish(options), /stale info/);
  assert.equal(await head(), external);
  assert.equal((await forge.publish({ ...options, expectedHead: external })).head, candidate);
  assert.equal(await head(), candidate);
  // A completed push can be retried without overwriting a different revision.
  assert.equal((await forge.publish(options)).head, candidate);
  await sh(['push', remote, `${raced}:${ref}`]);
  await assert.rejects(forge.publish({ ...options, expectedHead: external }), /stale info/);
  assert.equal(await head(), raced);
});

test('the stage PRs are registered as one GitHub stack when gh can link them', async (t) => {
  for (const scenario of [
    { name: 'links every PR bottom to top into the job base', link: true },
    { name: 'uses the verified gh fallback token', link: true, fallback: true },
    { name: 'leaves the PRs unstacked without gh', missing: true },
    { name: 'leaves the PRs unstacked when gh has no stack support', unsupported: true },
    { name: 'a lone PR needs no stack', single: true },
    { name: 'a merged stage leaves the stack as registered', merged: true },
    { name: 'a failed link is reported', fail: true },
  ]) {
    await t.test(scenario.name, async (t) => {
      const root = await mkdtemp(join(tmpdir(), 'github-stack-'));
      t.after(() => rm(root, { recursive: true, force: true }));
      const GH_TOKEN = scenario.fallback ? 'denied-token' : 'verified-token';
      setEnv(t, { PATH: root, GH_TOKEN, GITHUB_TOKEN: 'unverified-token', GH_REPO: 'other/repo' });
      const linked = join(root, 'stack.json');
      if (!scenario.missing)
        await script(
          root,
          'gh',
          `const args = process.argv.slice(2);
if (args[0] === 'auth') {
  if (process.env.GH_TOKEN || process.env.GITHUB_TOKEN) process.exit(2);
  console.log('verified-token');
} else {
  if (args[0] !== 'stack' || args[1] !== 'link') process.exit(3);
  if (args[2] === '--help') process.exit(${scenario.unsupported ? 1 : 0});
  require('node:fs').writeFileSync(${JSON.stringify(linked)}, JSON.stringify({
    token: process.env.GH_TOKEN === process.env.GITHUB_TOKEN && process.env.GH_TOKEN,
    repo: process.env.GH_REPO,
    args: args.slice(2),
  }));
  if (${!!scenario.fail}) {
    console.error('stack registration failed');
    process.exit(1);
  }
}`,
        );
      t.mock.method(globalThis, 'fetch', async (url: string, options: RequestInit) => {
        const { pathname } = new URL(url);
        if (new Headers(options.headers).get('authorization') !== 'token verified-token')
          return Response.json({ message: 'access denied' }, { status: 403 });
        if (pathname === '/repos/o/r') return Response.json({ id: 1 });
        const number = Number(pathname.split('/').pop());
        const merged = scenario.merged && number === 11;
        return Response.json({ number, state: merged ? 'closed' : 'open', merged });
      });
      const prs = (scenario.single ? [11] : [11, 12, 13]).map((number) => ({
        number,
        url: `https://github.com/o/r/pull/${number}`,
        head: 'h',
      }));
      const link = github({ root, repository: 'o/r', ci: CI }).linkStack({ base: 'release', prs });
      if (scenario.fail) await assert.rejects(link, /stack registration failed/);
      else await link;
      if (!scenario.link && !scenario.fail)
        return assert.rejects(readFile(linked), { code: 'ENOENT' });
      assert.deepEqual(JSON.parse(await readFile(linked, 'utf8')), {
        token: 'verified-token',
        repo: 'o/r',
        args: ['--base', 'release', ...prs.map((p) => p.url)],
      });
    });
  }
});

test('a fresh job refuses stage branches that already exist on the remote', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'github-remote-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const root = join(dir, 'work');
  await git(dir, ['init', '-q', '--bare', 'o/r']);
  await git(dir, ['init', '-q', '-b', 'main', root]);
  const ssh = join(dir, 'ssh');
  const serve = `#!/bin/sh\nfor command; do :; done\ncd '${dir}' && eval "$command"\n`;
  await writeFile(ssh, serve, { mode: 0o755 });
  setEnv(t, { GIT_SSH_COMMAND: ssh });
  for (const args of [
    ['remote', 'add', 'origin', 'git@github.com:o/r'],
    ['-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '--allow-empty', '-m', 'c'],
    ['push', '-q', 'origin', 'HEAD:refs/heads/p-b'],
  ])
    await git(root, args);
  const forge = github({ root, repository: 'o/r', ci: CI });
  const check = (fresh: boolean) =>
    forge.checkRemote({ remote: 'origin', branches: ['p-a', 'p-b'], fresh });
  assert.deepEqual(await check(true), [
    'p-b already exists on origin: choose another branchPrefix or delete it',
  ]);
  assert.deepEqual(await check(false), []);
});

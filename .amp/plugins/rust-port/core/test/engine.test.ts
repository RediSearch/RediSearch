/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, writeFile, rename } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { git, gitVcs } from '../git.ts';
import { engine, type Blocker } from '../engine.ts';
import { evidenceFor, hash, isAdmitted, type State } from '../job.ts';
import { measureSize } from '../size.ts';
import type { Host, Profile } from '../ports.ts';
import type { Plan } from '../plan.ts';
import { fakeForge, fakeHost, plan, profile } from './fakes.ts';

const WORKER = 'T-worker';

/** A checkout on `main` whose commits write files, and a job on it, kept outside it. */
async function setup(
  host: Host = fakeHost().host,
  judges: Profile['judges'] = {},
  planned: typeof plan = plan,
  reviewers: Profile['reviewers'] = profile.reviewers,
  stages = profile.stages,
  checkPlan?: Profile['checkPlan'],
  extra: Partial<Profile> = {},
) {
  const root = await mkdtemp(join(tmpdir(), 'engine-'));
  const dir = await mkdtemp(join(tmpdir(), 'engine-state-'));
  const sh = (args: string[]) => git(root, args);
  await sh(['init', '-q', '-b', 'main']);
  await sh(['config', 'user.name', 't']);
  await sh(['config', 'user.email', 't@t']);
  const commit = async (files: Record<string, string>) => {
    for (const [path, text] of Object.entries(files)) {
      await mkdir(dirname(join(root, path)), { recursive: true });
      await writeFile(join(root, path), text);
    }
    await sh(['add', '.']);
    await sh(['commit', '-qm', 'c']);
    return sh(['rev-parse', 'HEAD']);
  };
  await commit({ README: 'r\n', 'module.c': 'int x;', 'module.h': 'extern int x;' });
  // The work goes on a branch of its own, so `main` stays the base the first stage diffs against.
  await sh(['checkout', '-q', '-b', 'work']);
  const { forge, published, linked, feedback, remotes, pulls, comments } = fakeForge();
  const port = engine({
    ...{
      root,
      dir,
      profile: { ...profile, stages, judges, reviewers, checkPlan, ...extra },
      host,
      vcs: gitVcs(root),
    },
    forge: () => forge,
    log: () => {},
    disposed: new AbortController().signal,
  });
  const run = (name: string, input: Record<string, unknown>, thread = WORKER) =>
    port.operations.find((o) => o.name === name)!.run(input, thread, new AbortController().signal);
  const file = join(dir, 'state.json');
  const state = async (): Promise<State> => JSON.parse(await readFile(file, 'utf8'));
  const edit = async (change: (saved: State) => void) => {
    const saved = await state();
    change(saved);
    await writeFile(file, JSON.stringify(saved));
  };
  await run('plan', { plan: planned });
  return {
    ...{ port, run, commit, state, edit, published, linked, forge, feedback, remotes, pulls },
    ...{ root, comments },
  };
}

type Port = Awaited<ReturnType<typeof setup>>['port'];

/** The blockers of `kind` an operator may waive now. */
const waivable = async (port: Port, kind: Blocker['kind']) =>
  (await port.blockers()).filter((b) => b.kind === kind);

/** Waives the blockers of `kind` an operator may waive now, matching `title` if given. */
async function waive(port: Port, kind: Blocker['kind'], title = /./, reason = 'Accepted.') {
  const chosen = (await waivable(port, kind)).filter((b) => title.test(b.title));
  assert.ok(chosen.length, `no ${kind} blocker matches ${title}`);
  await port.waive(chosen, reason, 'op@example.com');
}

test('size spans stages, cannot be reset by amendments, and never prevents admission', async () => {
  const { host } = fakeHost();
  const notices: string[] = [];
  host.notify = async (message) => void notices.push(message);
  const { run, commit, state, published } = await setup(host);
  const original = (await state()).job.sourceTokens;
  assert.equal(original, 7);
  // Just below the first boundary alone; the next stage must not get a fresh allowance.
  const a = await commit({ 'a/t.txt': `pins ${'x '.repeat(999)}` });
  assert.doesNotMatch(await run('claim', { stage: 'a', revision: a }), /getting pretty big/);
  const b = await commit({ 'b/test.py': 'x = 1\n'.repeat(15) });
  const first = await run('claim', { stage: 'b', revision: b });
  assert.match(first, /Stage b admitted.*this is way too much/s);
  assert.match(first, /a\/t.txt.*b\/test.py/s);
  assert.doesNotMatch(first, /tokens?|\b(?:band|budget|1000|1045)\b/i);
  assert.doesNotMatch(published.at(-1)!.body, /Over budget/);
  const second = await run('claim', { stage: 'b', revision: b });
  assert.match(second, /this is still too much/);
  assert.equal((await state()).job.used, 2);
  const { stages: _, ...header } = plan;
  await run('amend', {
    reason: 'Amend the structure',
    header: { ...header, structure: 'amended' },
  });
  assert.equal((await state()).job.sourceTokens, original);
  // A fresh port can be admitted even far beyond its allowance.
  const separate = await setup(host);
  const far = await separate.commit({ 'a/t.txt': `pins\n${'x\n'.repeat(2000)}` });
  assert.match(await separate.run('claim', { stage: 'a', revision: far }), /Stage a admitted/);
  assert.match(separate.published[0].body, /Over budget — human size review required/);
  assert.equal(notices.length, 1);
  assert.equal((await separate.state()).job.used, 1);
});

test('an operator size grant quiets pressure and lifts the over-budget mark', async () => {
  const { port, run, commit, state, published } = await setup();
  const far = await commit({ 'a/t.txt': `pins\n${'x\n'.repeat(2000)}` });
  assert.match(await run('claim', { stage: 'a', revision: far }), /a human needs/);
  assert.match(published.at(-1)!.body, /Over budget/);
  assert.match((await port.sizeSummary())!, /grew the port by \d+ tokens: far/);
  assert.equal(await port.grantSize(2000, 'op@example.com'), true);
  assert.deepEqual(
    (await state()).job.sizeGrants.map(({ tokens, by }) => ({ tokens, by })),
    [{ tokens: 2000, by: 'op@example.com' }],
  );
  assert.match((await port.sizeSummary())!, /: quiet\..*2000 were granted in 1 grant\./s);
  const result = await run('claim', { stage: 'a', revision: far });
  assert.doesNotMatch(result, /getting pretty big|too much|a human needs/);
  assert.doesNotMatch(published.at(-1)!.body, /Over budget/);
});

test('rebasing a reviewed port excludes upstream growth without resetting its allowance', async () => {
  const { run, commit, state, root } = await setup();
  const original = (await state()).job.sourceTokens;
  const a = await commit({ 'a/t.txt': 'pins', 'a/lib.rs': 'fn a() { 1 }' });
  await run('claim', { stage: 'a', revision: a });
  const b = await commit({ 'b/lib.rs': 'fn b() {}' });
  await run('claim', { stage: 'b', revision: b });
  const sizes = Object.values((await state()).evidence).map((e) => e.tokens);

  await git(root, ['checkout', '-q', 'main']);
  await commit({ 'upstream.rs': 'fn upstream() {}', 'module.c': 'int x; int y;' });
  await git(root, ['checkout', '-q', 'work']);
  await git(root, ['rebase', 'main']);
  const rebasedA = await git(root, ['rev-parse', 'HEAD^']);
  await git(root, ['checkout', '-q', '--detach', rebasedA]);
  assert.match(await run('claim', { stage: 'a', revision: rebasedA }), /Stage a admitted/);
  await git(root, ['checkout', '-q', 'work']);
  const rebasedB = await git(root, ['rev-parse', 'HEAD']);
  assert.match(await run('claim', { stage: 'b', revision: rebasedB }), /Stage b admitted/);
  const saved = await state();
  assert.deepEqual(
    Object.values(saved.evidence)
      .slice(-2)
      .map((e) => e.tokens),
    sizes,
  );
  assert.equal(saved.job.sourceTokens, original);
});

test('size clips each file, follows renames, and excludes generated files and Markdown', async () => {
  const { commit, root } = await setup();
  const base = await commit({
    'old.rs': 'fn f() { 1 }',
    'shrinks.c': 'int x; int y;',
    'a.rs': 'fn a() {}',
  });
  await rename(join(root, 'old.rs'), join(root, 'renamed.rs'));
  const candidate = await commit({
    'shrinks.c': '',
    'a.rs': 'fn a() { 1 }',
    'tests/test.py': 'x = 1',
    'benches/b.rs': 'fn b() {}',
    'extra.txt': 'one two',
    'Cargo.lock': 'ignored = 1',
    'README.md': 'ignored',
    'generated.h': 'int ignored;',
  });
  const size = await measureSize(
    gitVcs(root),
    {
      classify: (p) => (p === 'generated.h' || p === 'Cargo.lock' ? 'generated' : 'source'),
    },
    base,
    candidate,
  );
  assert.deepEqual(size, {
    tokens: 12,
    largest: ['benches/b.rs', 'tests/test.py', 'extra.txt'],
  });
});

test('reviewed stages cannot grow tokens, even in tests or on the same physical line', async () => {
  const { run, commit, state } = await setup();
  const a = await commit({ 'a/t.txt': 'pins', 'a/lib.rs': 'fn a() { 1 }' });
  await run('claim', { stage: 'a', revision: a });
  const grows = await commit({ 'a/lib.rs': 'fn a() { 1 + 2 }' });
  await assert.rejects(
    run('claim', { stage: 'a', revision: grows }),
    /this fix adds code.*pay for it/s,
  );
  const tests = await commit({ 'a/lib.rs': 'fn a() { 1 }', 'a/test.py': 'x = 1' });
  await assert.rejects(run('claim', { stage: 'a', revision: tests }), /this fix adds code/);
  const compact = await commit({ 'a/lib.rs': '// longer explanation\nfn a(){1}', 'a/test.py': '' });
  assert.match(await run('claim', { stage: 'a', revision: compact }), /Stage a admitted/);
  assert.equal((await state()).job.used, 2);
});

test('an operator waiver lets one refused revision past the floor, then bounds later fixes', async () => {
  const { host, sent } = fakeHost();
  const { port, run, commit, published } = await setup(host);
  const a = await commit({ 'a/t.txt': 'pins', 'a/lib.rs': 'fn a() { 1 }' });
  await run('claim', { stage: 'a', revision: a });
  assert.deepEqual(await waivable(port, 'floor'), []);
  const grows = await commit({ 'a/lib.rs': 'fn a() { 1 + 2 }' });
  await assert.rejects(run('claim', { stage: 'a', revision: grows }), /this fix adds code/);
  const [refusal] = await waivable(port, 'floor');
  assert.deepEqual([refusal.stage, refusal.candidate], ['a', grows]);
  assert.match(refusal.title, /grows the reviewed stage to \d+ tokens, past its floor of \d+/);

  // Like every waiver, it needs a reason.
  await assert.rejects(port.waive([refusal], ' ', 'op@example.com'), /needs the reason/);
  await port.waive([refusal], 'The owner accepts it.', 'op@example.com');
  assert.deepEqual(await waivable(port, 'floor'), []);
  assert.deepEqual(sent.at(-1), {
    thread: WORKER,
    message: `[port] op@example.com waived (The owner accepts it.):\n- a at ${grows.slice(0, 10)}: the growth floor\n\nClaim each revision again. Every other gate, check and review still runs; each waiver covers only its revision.`,
  });
  assert.match(await run('claim', { stage: 'a', revision: grows }), /Stage a admitted/);
  assert.match(published.at(-1)!.body, /Growth floor waived.*The owner accepts it/);
  // The waived revision's size is the new floor, for every later revision.
  const larger = await commit({ 'a/lib.rs': 'fn a() { 1 + 2 + 3 }' });
  await assert.rejects(run('claim', { stage: 'a', revision: larger }), /this fix adds code/);
  const same = await commit({ 'a/lib.rs': 'fn a() { 2 + 1 }' });
  assert.match(await run('claim', { stage: 'a', revision: same }), /Stage a admitted/);
});

/**
 * A port whose house rule refuses an added allocator and whose own gate refuses a Miri exclusion
 * with no explanation beside it, as RediSearch's do.
 */
async function gated() {
  const fake = fakeHost();
  const extra: Partial<Profile> = {
    rules: [
      {
        applies: (path) => path.endsWith('.rs'),
        count: (text) => text.split('#[global_allocator]').length - 1,
        message: 'adds an allocator',
      },
    ],
    checkClaim: async ({ files }) =>
      files
        .filter((f) => f.added.some((l) => l.includes('cfg(miri)')))
        .map((f) => `${f.path} excludes code under Miri with no explanation`),
  };
  const all = await setup(fake.host, {}, plan, profile.reviewers, profile.stages, undefined, extra);
  return { ...fake, ...all };
}

test('an operator waives the gate problems a claim was refused for, at that revision only', async () => {
  const { port, run, commit, state, published, started, sent } = await gated();
  const refused = await commit({
    'a/t.txt': 'pins\n',
    'a/mock.rs': '#[global_allocator]\n',
    'a/alloc.rs': '#[cfg(miri)]\n',
  });
  const error = await run('claim', { stage: 'a', revision: refused }).then(
    () => assert.fail('the gates let it through'),
    (e: Error) => e.message,
  );
  assert.match(error, /a\/mock.rs adds an allocator/);
  assert.match(error, /report which, and who approved it, with port_blocked/);
  assert.match(error, /Only an operator can waive a gate.*port: Waive a blocker/);
  assert.equal((await state()).job.used, 0);
  const refusal = await waivable(port, 'gate');
  assert.deepEqual(
    refusal.map((b) => b.kind === 'gate' && [b.candidate, b.problem]),
    [
      [refused, 'a/mock.rs adds an allocator'],
      [refused, 'a/alloc.rs excludes code under Miri with no explanation'],
    ],
  );

  // Nothing outside the refusal, and nothing without a reason, can be waived.
  const invented = { ...refusal[0], problem: 'a/t.txt adds an allocator', title: 'a/t.txt' };
  await assert.rejects(
    port.waive([invented], 'ok', 'op@example.com'),
    /Only a current blocker can be waived, not: a\/t.txt/,
  );
  await assert.rejects(port.waive([refusal[0]], ' ', 'op@example.com'), /needs the reason/);
  assert.deepEqual((await state()).job.gateWaivers, []);

  // Waiving one problem leaves the other blocking.
  const reason = 'The owner approved the test allocator.';
  await port.waive([refusal[0]], reason, 'op@example.com');
  assert.match(
    sent.at(-1)!.message,
    /op@example.com waived \(The owner.*\n- a at .*adds an alloc/s,
  );
  await assert.rejects(
    run('claim', { stage: 'a', revision: refused }),
    (e: Error) => !/mock\.rs/.test(e.message) && /a\/alloc.rs excludes code/.test(e.message),
  );
  assert.deepEqual(await waivable(port, 'gate'), [refusal[1]]);
  await port.waive([refusal[1]], reason, 'op@example.com');
  assert.deepEqual(await port.blockers(), []);

  // The checks and the reviewers still run, and the reviewers and the PR are told of the waiver.
  assert.match(await run('claim', { stage: 'a', revision: refused }), /Stage a admitted/);
  assert.equal((await state()).job.used, 1);
  const brief = sent.find((m) => m.thread === started[0].id)!.message;
  assert.match(brief, /These checks passed: `echo pins`/);
  assert.match(brief, /An operator waived these gates.*\n- a\/mock.rs adds an allocator \(op@/s);
  assert.match(published.at(-1)!.body, /\*\*Gate waived\.\*\* a\/alloc.rs excludes code/);
  assert.match(published.at(-1)!.body, /gate waived by op@example.com .* The owner approved/);

  // A new revision with the same problems needs new waivers.
  const next = await commit({ 'a/t.txt': 'pins again\n' });
  await assert.rejects(run('claim', { stage: 'a', revision: next }), /adds an allocator/);
  assert.equal((await waivable(port, 'gate'))[0].candidate, next);
});

test('an ordinary claim records no gate refusal, even from a state saved before gate waivers', async () => {
  const { port, run, commit, edit } = await gated();
  await edit((saved) => delete (saved.job as Partial<State['job']>).gateWaivers);
  const clean = await commit({ 'a/t.txt': 'pins\n' });
  assert.match(await run('claim', { stage: 'a', revision: clean }), /Stage a admitted/);
  assert.deepEqual(await port.blockers(), []);
});

test('a gate waiver covers any gate, such as the scope or a cited test', async () => {
  for (const [files, refusal] of [
    [{ 'a/t.txt': 'pins\n', 'b/x.txt': 'x\n' }, /outside a\/; revert/],
    [{ 'a/t.txt': 'gone\n' }, /a\/t.txt.*pins/],
  ] as const) {
    const { port, run, commit, published } = await gated();
    const revision = await commit(files);
    await assert.rejects(run('claim', { stage: 'a', revision }), refusal);
    assert.equal((await waivable(port, 'gate')).length, 1);
    await waive(port, 'gate', /./, 'Agreed with the owner.');
    assert.match(await run('claim', { stage: 'a', revision }), /Stage a admitted/);
    assert.match(published.at(-1)!.body, /Gate waived.*Agreed with the owner/);
  }
});

test('waiving the scope leaves every other gate refusing what it was not waived for', async () => {
  const { port, run, commit } = await gated();
  const revision = await commit({ 'a/t.txt': 'pins\n', 'b/mock.rs': '#[global_allocator]\n' });
  await assert.rejects(run('claim', { stage: 'a', revision }), /outside a\/; revert/);
  await waive(port, 'gate', /outside a\//);
  await assert.rejects(
    run('claim', { stage: 'a', revision }),
    (e: Error) => !/outside a\//.test(e.message) && /b\/mock.rs adds an allocator/.test(e.message),
  );
  const left = await waivable(port, 'gate');
  assert.deepEqual(
    left.map((b) => b.kind === 'gate' && b.problem),
    ['b/mock.rs adds an allocator'],
  );
});

test('one waiver clears a claim refused by both the floor and a gate', async () => {
  const { port, run, commit, sent, published } = await gated();
  await run('claim', { stage: 'a', revision: await commit({ 'a/t.txt': 'pins\n' }) });
  const both = await commit({ 'a/mock.rs': '#[global_allocator]\n' });
  await assert.rejects(
    run('claim', { stage: 'a', revision: both }),
    /adds an allocator.*this fix adds code/s,
  );
  const blockers = await port.blockers();
  assert.deepEqual(
    blockers.map((b) => [b.kind, b.candidate]),
    [
      ['gate', both],
      ['floor', both],
    ],
  );
  await port.waive(blockers, 'The owner approved both.', 'op@example.com');
  assert.equal(sent.filter((m) => m.thread === WORKER && /waived/.test(m.message)).length, 1);
  assert.match(await run('claim', { stage: 'a', revision: both }), /Stage a admitted/);
  assert.match(
    published.at(-1)!.body,
    /Growth floor waived.*\n\n\*\*Gate waived\.\*\* a\/mock.rs/s,
  );
});

test('a gate problem reported twice is offered once and waived once', async () => {
  const twice = 'a/t.txt does not exist';
  const extra: Partial<Profile> = { checkClaim: async () => [twice, twice] };
  const { host } = fakeHost();
  const { reviewers, stages } = profile;
  const { port, run, commit, state } = await setup(
    host,
    {},
    plan,
    reviewers,
    stages,
    undefined,
    extra,
  );
  const revision = await commit({ 'a/t.txt': 'pins\n' });
  await assert.rejects(run('claim', { stage: 'a', revision }), /does not exist/);
  const [offered, ...rest] = await port.blockers();
  assert.deepEqual(rest, []);
  // Both copies, as an older listing offered them, still make one waiver.
  await port.waive([offered, offered], 'Renamed upstream.', 'op@example.com');
  assert.equal((await state()).job.gateWaivers.length, 1);
  assert.match(await run('claim', { stage: 'a', revision }), /Stage a admitted/);
});

/** Stage `a` with bench checks that read `files`: a log saying `slow` measures Rust 1.12x C. */
async function benching(files = ['a/speed.txt']) {
  const benched = structuredClone(plan);
  for (const file of files)
    benched.stages.a.checks.push([{ kind: 'bench', command: `cat ${file}` }]);
  const judges: Profile['judges'] = {
    bench: ({ log }) =>
      log.includes('slow')
        ? {
            measurements: { chinese: 1.12 },
            problem: 'is too slow compared with C: chinese 1.12x.',
          }
        : { measurements: { chinese: 0.9 } },
  };
  const fake = fakeHost();
  return { ...fake, ...(await setup(fake.host, judges, benched)) };
}

test('a benchmark slowdown holds admission until an operator waives that revision, then the claim goes on', async () => {
  const { port, run, commit, state, published, started, sent } = await benching();
  const slow = await commit({ 'a/t.txt': 'pins\n', 'a/speed.txt': 'slow\n' });
  assert.match(await run('claim', { stage: 'a', revision: slow }), /was not admitted/);
  let saved = await state();
  const [finding] = Object.values(saved.findings).filter((f) => f.source === 'check');
  assert.match(finding.body, /Waive a blocker/);
  await assert.rejects(
    run('close', { id: finding.id, resolution: 'no-change', reason: 'macro', evidence: [] }),
    /closes itself once it passes/,
  );
  assert.equal(started.length, 0);
  assert.equal(published.length, 0);
  // Claiming the same revision again without a waiver fails the same way.
  assert.match(await run('claim', { stage: 'a', revision: slow }), /was not admitted/);
  assert.equal(isAdmitted((await state()).job, 'a'), false);

  const refusal = await port.blockers();
  assert.deepEqual(refusal, [
    {
      ...{ kind: 'bench', stage: 'a', candidate: slow, command: 'cat a/speed.txt' },
      problem: 'is too slow compared with C: chinese 1.12x.',
      title: `a at ${slow.slice(0, 10)}: \`cat a/speed.txt\` is too slow compared with C: chinese 1.12x.`,
    },
  ]);
  await port.waive(refusal, 'Macro benchmarks will judge it.', 'op@example.com');
  assert.deepEqual(await port.blockers(), []);
  assert.match(sent.at(-1)!.message, /op@example.com waived \(Macro.*\n- a at .*cat a\/speed.txt/s);

  assert.match(await run('claim', { stage: 'a', revision: slow }), /Stage a admitted/);
  saved = await state();
  const bench = saved.evidence.at(-1)!.checks.find((c) => c.kind === 'bench')!;
  assert.equal(bench.problem, 'is too slow compared with C: chinese 1.12x.');
  assert.deepEqual(
    { ...bench.waived, at: undefined },
    { by: 'op@example.com', reason: 'Macro benchmarks will judge it.', at: undefined },
  );
  const closed = Object.values(saved.findings)
    .filter((f) => f.source === 'check')
    .map((f) => f.closed);
  assert.deepEqual(closed.at(-1), {
    ...{ resolution: 'waived', reason: 'Macro benchmarks will judge it.' },
    approvedBy: 'op@example.com',
  });
  assert.ok(!closed.some((c) => c?.resolution === 'passed'));
  // The reviewers ran, told the bench failed and was waived rather than that it passed.
  assert.equal(started.length, 1);
  const brief = sent.find((m) => m.thread === started[0].id)!.message;
  assert.match(brief, /These checks passed: `echo pins`\./);
  assert.match(brief, /`cat a\/speed.txt` failed: is too slow .* op@example.com waived it/);
  assert.match(published.at(-1)!.body, /Benchmark regression waived.*Macro benchmarks/);
  assert.match(published.at(-1)!.body, /benchmark regression waived by op@example.com/);
});

test('a benchmark waiver covers one revision and one bench command, never a broken bench', async () => {
  const { port, run, commit } = await benching(['a/speed.txt', 'a/other.txt']);
  const broken = await commit({ 'a/t.txt': 'pins\n' });
  assert.match(await run('claim', { stage: 'a', revision: broken }), /was not admitted/);
  assert.deepEqual(await port.blockers(), []);

  const slow = await commit({ 'a/speed.txt': 'slow\n', 'a/other.txt': 'slow\n' });
  await run('claim', { stage: 'a', revision: slow });
  await waive(port, 'bench');
  // The second bench command now runs, and its slowdown is not waived.
  assert.match(await run('claim', { stage: 'a', revision: slow }), /was not admitted/);
  const [second] = await waivable(port, 'bench');
  assert.deepEqual(
    [second.candidate, second.kind === 'bench' && second.command],
    [slow, 'cat a/other.txt'],
  );

  const fix = await commit({ 'a/t.txt': 'pins fixed\n' });
  assert.match(await run('claim', { stage: 'a', revision: fix }), /was not admitted/);
  const [next] = await waivable(port, 'bench');
  assert.deepEqual(
    [next.candidate, next.kind === 'bench' && next.command],
    [fix, 'cat a/speed.txt'],
  );
});

test('a refusal is no longer offered for waiving once a later revision passes the floor', async () => {
  const { port, run, commit } = await setup();
  const a = await commit({ 'a/t.txt': 'pins', 'a/lib.rs': 'fn a() { 1 }' });
  await run('claim', { stage: 'a', revision: a });
  const grows = await commit({ 'a/lib.rs': 'fn a() { 1 + 2 }' });
  await assert.rejects(run('claim', { stage: 'a', revision: grows }), /this fix adds code/);
  assert.equal((await waivable(port, 'floor'))[0].candidate, grows);
  const trimmed = await commit({ 'a/lib.rs': 'fn a() { 2 }' });
  assert.match(await run('claim', { stage: 'a', revision: trimmed }), /Stage a admitted/);
  assert.deepEqual(await port.blockers(), []);
});

test('a refusal replaced while the operator decided is no longer waived, and the newer one stays', async () => {
  const { port, run, commit, root } = await setup();
  const a = await commit({ 'a/t.txt': 'pins', 'a/lib.rs': 'fn a() { 1 }' });
  await run('claim', { stage: 'a', revision: a });
  const first = await commit({ 'a/lib.rs': 'fn a() { 1 + 2 }' });
  await assert.rejects(run('claim', { stage: 'a', revision: first }), /this fix adds code/);
  const [offered] = await waivable(port, 'floor');
  await git(root, ['checkout', '-q', a]);
  const second = await commit({ 'a/lib.rs': 'fn a() { 1 + 3 }' });
  await assert.rejects(run('claim', { stage: 'a', revision: second }), /this fix adds code/);
  await assert.rejects(
    port.waive([offered], 'Accepted.', 'op@example.com'),
    /Only a current blocker can be waived/,
  );
  assert.equal((await waivable(port, 'floor'))[0].candidate, second);
});

test('a waived return to an earlier revision resets the floor, even reusing its evidence, once', async () => {
  const { port, run, commit, state, root } = await setup();
  const big = await commit({ 'a/t.txt': 'pins', 'a/lib.rs': 'fn a() { 1 + 2 + 3 }' });
  await run('claim', { stage: 'a', revision: big });
  await run('claim', { stage: 'a', revision: await commit({ 'a/lib.rs': 'fn a() { 1 }' }) });
  await git(root, ['checkout', '-q', big]);
  await assert.rejects(run('claim', { stage: 'a', revision: big }), /this fix adds code/);
  await waive(port, 'floor');
  assert.match(await run('claim', { stage: 'a', revision: big }), /Stage a admitted/);
  assert.equal((await state()).job.used, 2);
  // The operator accepted big's size: a fix between it and the trimmed revision passes.
  assert.match(
    await run('claim', { stage: 'a', revision: await commit({ 'a/lib.rs': 'fn a() { 1 + 2 }' }) }),
    /Stage a admitted/,
  );
  // The waiver is spent: returning to big is refused again.
  await git(root, ['checkout', '-q', big]);
  await assert.rejects(run('claim', { stage: 'a', revision: big }), /this fix adds code/);
});

test('a reviewed stage is not refused for growth in the stage before it', async () => {
  const { port, run, commit, root } = await setup();
  const a = await commit({ 'a/t.txt': 'pins', 'a/lib.rs': 'fn a() { 1 }' });
  await run('claim', { stage: 'a', revision: a });
  await run('claim', { stage: 'b', revision: await commit({ 'b/x.rs': 'fn b() { 1 }' }) });
  await git(root, ['checkout', '-q', a]);
  const grown = await commit({ 'a/lib.rs': 'fn a() { 1 + 2 }' });
  await assert.rejects(run('claim', { stage: 'a', revision: grown }), /this fix adds code/);
  await waive(port, 'floor');
  await run('claim', { stage: 'a', revision: grown });
  const b = await commit({ 'b/x.rs': 'fn b() { 1 }' });
  assert.match(await run('claim', { stage: 'b', revision: b }), /Stage b admitted/);
});

test('a state from before stage sizes measures each stage alone, or counts it whole until it can', async () => {
  const { run, commit, edit, state } = await setup();
  const a = await commit({ 'a/t.txt': 'pins', 'a/lib.rs': 'fn a() { 1 + 2 + 3 }' });
  await run('claim', { stage: 'a', revision: a });
  const b = await commit({ 'b/x.rs': 'fn b() { 1 }' });
  await run('claim', { stage: 'b', revision: b });
  const legacy = (gone: boolean) => (saved: any) => {
    for (const key of ['sizeGrants', 'floorWaivers']) delete saved.job[key];
    for (const e of saved.evidence) {
      delete e.stageTokens;
      if (gone && e.stage === 'b') e.base = '0'.repeat(40);
    }
  };
  const reviewedB = async () => (await state()).evidence.filter((e) => e.stage === 'b')[0];
  await edit(legacy(false));
  // b alone is far smaller than the port up to it, so a 2-token fix crosses only b's own floor.
  const grown = await commit({ 'b/x.rs': 'fn b() { 1 + 2 }' });
  await assert.rejects(run('claim', { stage: 'b', revision: grown }), /this fix adds code/);
  const measured = await reviewedB();
  assert.equal(measured.stageTokens, 7);
  assert.ok(measured.tokens > 9);
  // Evidence whose base is gone counts with the port's size, and stays unmeasured for later.
  await edit(legacy(true));
  assert.match(await run('claim', { stage: 'b', revision: grown }), /Stage b admitted/);
  assert.equal((await reviewedB()).stageTokens, undefined);
});

test('a reviewed stage keeps its own floor when the stage before it shrinks', async () => {
  const { run, commit, root } = await setup();
  const a = await commit({ 'a/t.txt': 'pins', 'a/lib.rs': 'fn a() { 1 + 2 + 3 }' });
  await run('claim', { stage: 'a', revision: a });
  await run('claim', { stage: 'b', revision: await commit({ 'b/x.rs': 'fn b() { 1 }' }) });
  // a shrinks; b rebased onto it may not spend what a gave up.
  await git(root, ['checkout', '-q', a]);
  const smaller = await commit({ 'a/lib.rs': 'fn a() { 1 }' });
  await run('claim', { stage: 'a', revision: smaller });
  const grown = await commit({ 'b/x.rs': 'fn b() { 1 + 2 }' });
  await assert.rejects(run('claim', { stage: 'b', revision: grown }), /this fix adds code/);
});

test('a stage rebased onto the squash merge of the admitted one before it keeps its size and reviews', async () => {
  const { host, sent } = fakeHost();
  const { port, run, commit, state, published, pulls, root } = await setup(host);
  const sh = (args: string[]) => git(root, args);
  const a = await commit({ 'a/t.txt': 'pins', 'a/lib.rs': 'fn a() { 1 }' });
  await run('claim', { stage: 'a', revision: a });
  const b = await commit({ 'b/lib.rs': 'fn b() {}' });
  await run('claim', { stage: 'b', revision: b });
  const reviewed = (await state()).evidence.at(-1)!;

  // a's PR is squashed into main, which moves on; b is rebased onto it.
  await sh(['checkout', '-q', 'main']);
  await sh(['checkout', a, '--', 'a']);
  await sh(['commit', '-qm', 'squash a']);
  const squash = await sh(['rev-parse', 'HEAD']);
  const upstream = await commit({ 'upstream.rs': 'fn upstream() {}' });
  await sh(['checkout', '-q', '-b', 'rebased']);
  await sh(['cherry-pick', b]);
  const rebased = await sh(['rev-parse', 'HEAD']);

  const unmerged = /does not descend from the admitted a revision.*nor from a merge of its PR/;
  await assert.rejects(run('claim', { stage: 'b', revision: rebased }), unmerged);
  // A PR that merged more than was admitted brought in unreviewed code.
  pulls.set(1, { head: b, merged: squash });
  await assert.rejects(run('claim', { stage: 'b', revision: rebased }), unmerged);
  pulls.set(1, { head: a, merged: squash });
  // Someone pushed the rebase to b's PR directly; an operator adopts it so the claim may replace it.
  await assert.rejects(port.adopt('b', 'op@example.com'), /still at the published/);
  pulls.set(2, { head: rebased });
  assert.equal(await port.adopt('b', 'op@example.com'), rebased);
  await assert.rejects(port.adopt('a', 'op@example.com'), /PR #1 merged/);
  assert.equal((await state()).job.prs.b!.head, rebased);
  assert.equal((await state()).job.admitted.b, undefined, 'the adopted head must be claimed');
  assert.match(sent.at(-1)!.message, /adopted .* It is not admitted: claim b again/);
  const asked = sent.length;
  assert.match(await run('claim', { stage: 'b', revision: rebased }), /Stage b admitted/);

  const saved = await state();
  assert.deepEqual(saved.job.merged, { a: { number: 1, commit: squash, tokens: 8 } });
  assert.equal(saved.job.admitted.b!.base, upstream);
  assert.ok(isAdmitted(saved.job, 'b'));
  const rebasedEvidence = saved.evidence.at(-1)!;
  assert.equal(rebasedEvidence.tokens, reviewed.tokens);
  assert.equal(rebasedEvidence.stageTokens, reviewed.stageTokens);
  assert.deepEqual(rebasedEvidence.reviewers, reviewed.reviewers);
  assert.equal(sent.length, asked, 'the unchanged patch is not reviewed again');
  assert.equal(published.at(-1)!.base, 'main');
  assert.match(published.at(-1)!.body, /`a` merged as #1/);
  assert.match(published.at(-1)!.body, /`b` head .* pushed outside the plugin .* adopted by op@/);

  // b's own floor holds on its new base.
  await commit({ 'b/lib.rs': 'fn b() { 1 }' });
  const grows = await sh(['rev-parse', 'HEAD']);
  await assert.rejects(run('claim', { stage: 'b', revision: grows }), /this fix adds code/);
  await assert.rejects(run('claim', { stage: 'a', revision: grows }), /a merged as PR #1/);

  // An amendment invalidates b but cannot strand it behind the merged a.
  const { stages: _, ...header } = plan;
  await run('amend', { reason: 'Amend the structure', header: { ...header, structure: 'new' } });
  await sh(['checkout', '-q', rebased]);
  assert.match(await run('claim', { stage: 'b', revision: rebased }), /Stage b admitted/);
});

async function bothClaimed() {
  const ctx = await setup();
  const a = await ctx.commit({ 'a/t.txt': 'pins\n' });
  await ctx.run('claim', { stage: 'a', revision: a });
  await ctx.port.endTurn(WORKER);
  const b = await ctx.commit({ 'b/x.txt': 'old\n' });
  await ctx.run('claim', { stage: 'b', revision: b });
  return { ...ctx, b };
}

/** Stage `b` failed CI, and the fix for it is published with its CI still running. */
async function awaitingReplacementCI() {
  const ctx = await bothClaimed();
  const { port, run, commit, feedback, b } = ctx;
  const failure = {
    ...{ source: 'ci' as const, key: 'ci:b', stage: 'b', revision: b, blocking: true, links: [] },
    ...{ title: 'CI failed', body: 'link failed' },
  };
  feedback.set(2, { findings: [failure], pending: false });
  await port.startTurn(WORKER);
  assert.deepEqual(await port.endTurn(WORKER), { continue: 'Continue the port job.' });
  const fixed = await commit({ 'b/x.txt': 'fixed\n' });
  feedback.set(2, { findings: [], pending: true });
  await run('claim', { stage: 'b', revision: fixed });
  return { ...ctx, failure, fixed };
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
  assert.deepEqual(await port.endTurn(WORKER), { continue: 'Continue the port job.' });

  const b = await commit({ 'b/t.txt': 'pins\n' });
  assert.match(await run('claim', { stage: 'b', revision: b }), /Stage b admitted/);
  assert.deepEqual(
    published.map((p) => [p.branch, p.base]),
    [['p-b', base]],
  );

  // Once the base branch moves, the rebased stage stands on it; the skipped stage needs no claim.
  await git(root, ['checkout', '-q', 'main']);
  const moved = await commit({ 'upstream.txt': 'upstream\n' });
  await git(root, ['checkout', '-q', 'work']);
  await git(root, ['rebase', '-q', 'main']);
  const rebased = await git(root, ['rev-parse', 'HEAD']);
  assert.match(await run('claim', { stage: 'b', revision: rebased }), /Stage b admitted/);
  const { job } = await state();
  assert.equal(job.admitted.b!.base, moved);
  assert.ok(isAdmitted(job, 'a') && isAdmitted(job, 'b'));
});

test('a stage after a skipped one stands on the last stage that changed something', async () => {
  const planned = structuredClone(plan);
  planned.stages.c = { ...planned.stages.b, paths: ['c/'], title: 't c', body: 'b c' };
  const stages = [...profile.stages, { name: 'c', checks: { test: [] } }];
  const { run, commit, state, published, root } = await setup(
    undefined,
    {},
    planned,
    undefined,
    stages,
  );
  const a = await commit({ 'a/t.txt': 'pins x\n' });
  assert.match(await run('claim', { stage: 'a', revision: a }), /Stage a admitted/);
  assert.match(await run('claim', { stage: 'b', revision: a }), /changes nothing/);
  const c = await commit({ 'c/x.txt': 'c\n' });
  assert.match(await run('claim', { stage: 'c', revision: c }), /Stage c admitted/);
  assert.equal((await state()).job.admitted.c!.base, a);
  assert.deepEqual(published.at(-1)!.base, 'p-a');

  // Changing the first stage and skipping the second on it again leaves the third on the old one.
  await git(root, ['checkout', '-q', '--detach', a]);
  const changed = await commit({ 'a/t.txt': 'pins y\n' });
  assert.match(await run('claim', { stage: 'a', revision: changed }), /Stage a admitted/);
  assert.match(await run('claim', { stage: 'b', revision: changed }), /changes nothing/);
  const { job } = await state();
  assert.ok(isAdmitted(job, 'b'));
  assert.ok(!isAdmitted(job, 'c'));
});

test('the worker that plans the job claims every stage, each PR stacked on the one before', async () => {
  const { host, started } = fakeHost();
  const measured = 'First-stage benchmark measurements';
  let report: string | undefined = measured;
  const { port, run, commit, state, published } = await setup(host, {
    test: () => ({ report }),
  });
  const a = await commit({ 'a/t.txt': 'pins\n' });

  assert.match(await run('claim', { stage: 'a', revision: a }), /Stage a admitted at/);
  assert.deepEqual(await port.endTurn(WORKER), { continue: 'Continue the port job.' });
  assert.deepEqual(
    published.map((p) => [p.branch, p.base, p.candidate]),
    [['p-a', 'main', a]],
  );
  // No other thread acts on the job, and none is told of it.
  await assert.rejects(run('findings', {}, 'T-other'), /does not own a port job/);
  assert.equal(await port.startTurn('T-other'), undefined);

  report = undefined;
  const b = await commit({ 'b/x.txt': 'x\n' });
  assert.match(await run('claim', { stage: 'b', revision: b }), /Stage b admitted/);
  assert.deepEqual(
    published.map((p) => [p.branch, p.base]),
    [
      ['p-a', 'main'],
      ['p-b', 'p-a'],
    ],
  );
  // The same reviewer follows the worker through every stage.
  assert.deepEqual(
    started.map((s) => [s.id, s.parent, s.labels]),
    [['T-1', WORKER, ['a', 'reviewer']]],
  );
  assert.match(
    ((await port.endTurn(WORKER)) as { continue: string }).continue,
    /Write the retrospective/,
  );
  const evidence = [{ path: 'a/t.txt', line: 1 }];
  await run('retro', {
    mistakes: [{ what: 'w', cost: 'c', prevention: 'p', evidence }],
    cuts: [{ what: 'w', lines: '1', evidence }],
    improvements: [{ problem: 'p', proposal: 'q', target: 'plugin', evidence }],
  });
  assert.equal((await state()).job.owner, WORKER);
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
  assert.match(await run('claim', { stage: 'b', revision: b }), /Stage b admitted/);
  assert.equal((await state()).job.prs.b?.url, url(2));
  assert.deepEqual(
    linked.map((l) => [l.base, l.prs.map((p) => p.url)]),
    [['main', [url(1)]]],
  );
});

test('a state recorded with its stages out of order is read in the profile order', async () => {
  const { run, commit, edit } = await setup();
  await edit((saved) => {
    const { a, b } = saved.job.plan.stages;
    saved.job.plan.stages = { b, a };
  });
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

test('only the plan that starts a job finds existing stage branches foreign', async () => {
  const { run, remotes } = await setup();
  const { stages: _, ...header } = plan;
  await assert.rejects(run('plan', { plan }), /A plan is recorded; amend it/);
  await run('amend', { reason: 'Own the resource', header: { ...header, structure: 'amended' } });
  assert.deepEqual(
    remotes.map((r) => [r.branches, r.fresh]),
    [
      [['p-a', 'p-b'], true],
      [['p-a', 'p-b'], false],
    ],
  );
  await assert.rejects(run('plan', { plan }, 'T-other'), /Another thread owns the job/);
  assert.equal(remotes.length, 2);
});

for (const [part, survives] of [
  ['header', [false, false, false]],
  ['coverage', [false, false, false]],
  ['rust', [true, false, false]],
  ['swap', [true, true, false]],
] as const) {
  test(`amending ${part} preserves only earlier admissions and their evidence`, async () => {
    const names = ['coverage', 'rust', 'swap'];
    const planned = structuredClone(plan);
    planned.stages = Object.fromEntries(
      names.map((s) => [s, { ...plan.stages.a, paths: [`${s}/`] }]),
    );
    planned.contract[0].tests[0] = { path: 'coverage/t.txt', name: 'pins', stage: 'coverage' };
    const { host, started, sent, reviewers } = designReview(() => '{"findings": []}');
    const { run, commit, state, port, published } = await setup(
      host,
      {},
      planned,
      reviewers,
      names.map((name) => ({ name, checks: { test: [] } })),
    );
    for (const stage of names) {
      const revision = await commit({ [`${stage}/t.txt`]: 'pins\n' });
      assert.match(await run('claim', { stage, revision }), /admitted/);
    }
    const before = await state();
    const { stages: _, ...header } = planned;
    const input =
      part === 'header'
        ? { header: { ...header, structure: 'The owner is explicit.' } }
        : {
            stages: {
              [part]: { ...planned.stages[part], deliverable: `Amended ${part} deliverable` },
            },
          };
    await run('amend', { reason: `Clarify ${part}`, ...input });
    const after = await state();
    assert.deepEqual(
      names.map((s) => isAdmitted(after.job, s)),
      survives,
    );
    assert.deepEqual(after.evidence, before.evidence);
    assert.deepEqual(after.job.admitted, before.job.admitted);
    assert.equal(after.job.used, before.job.used);
    assert.equal(started.length, 1);
    assert.match(sent.at(-1)!.message, new RegExp(`Reason: Clarify ${part}`));
    assert.doesNotMatch(sent.at(-1)!.message, /## The plan|## Stages and their PRs/);
    assert.ok(published.slice(-3).every((pr) => pr.body.includes(`Clarify ${part}`)));
    assert.match((await port.startTurn(WORKER))!, /pending \(plan amended\)/);
    if (part === 'swap') {
      const revision = after.job.admitted.swap!.candidate;
      await run('claim', { stage: 'swap', revision });
      assert.equal(started.length, 1);
      assert.match(sent.at(-1)!.message, /Reason: Clarify swap/);
      assert.match(sent.at(-1)!.message, /changed since/);
      assert.match(
        sent.at(-1)!.message,
        /unchanged implementation affected by the amended plan requirements/,
      );
      assert.equal((await state()).job.used, before.job.used + 1);
    }
  });
}

test('the profile checks a new plan alone and an amendment against the plan it replaces', async () => {
  const seen: (Plan | undefined)[] = [];
  const { run } = await setup(
    undefined,
    undefined,
    undefined,
    undefined,
    undefined,
    async (_, o) => {
      seen.push(o.recorded);
      return [];
    },
  );
  const { stages: _, ...header } = plan;
  await run('amend', { reason: 'Clarify', header: { ...header, structure: 'amended' } });
  assert.deepEqual(seen, [undefined, plan]);
});

test('amend replaces whole parts, rejects malformed changes, and fixes publication identity', async () => {
  const { run, commit, state } = await setup();
  const before = await state();
  for (const input of [
    { reason: 'Partial header', header: { structure: 'new' } },
    { reason: 'Partial stage', stages: { b: { paths: ['b/', 'c/'] } } },
    { reason: 'Unknown stage', stages: { c: plan.stages.b } },
    { reason: 'Two\nlines', stages: { b: plan.stages.b } },
    { reason: 'Unchanged', stages: { b: plan.stages.b } },
  ])
    await assert.rejects(run('amend', input));
  assert.deepEqual(await state(), before);
  const revision = await commit({ 'a/t.txt': 'pins\n' });
  await run('claim', { stage: 'a', revision });
  const { stages: _, ...header } = plan;
  await assert.rejects(
    run('amend', { reason: 'Move the PRs', header: { ...header, branchPrefix: 'other' } }),
    /PRs are open/,
  );
});

test('an existing whole-plan admission keeps its earlier evidence after an amendment', async () => {
  const { run, edit, state } = await bothClaimed();
  await edit(({ job, evidence }) => {
    for (const admission of Object.values(job.admitted)) admission!.plan = job.planHash;
    for (const e of evidence) e.plan = job.planHash;
  });
  await run('amend', {
    reason: 'Clarify last part',
    stages: { b: { ...plan.stages.b, deliverable: 'Clearer' } },
  });
  const saved = await state();
  assert.deepEqual(
    ['a', 'b'].map((s) => isAdmitted(saved.job, s)),
    [true, false],
  );
  assert.ok(evidenceFor(saved, 'a', saved.job.admitted.a!));
  assert.equal(saved.job.used, 2);
});

test('a PR lists amendments on one line each and keeps their diffs in one comment', async () => {
  const { run, published, comments, state } = await bothClaimed();
  const { stages, ...header } = plan;
  const body = (pr: number) => published.findLast((p) => p.number === pr)!.body;
  await run('amend', {
    reason: 'Rewrite b',
    stages: { b: { ...stages.b, deliverable: 'Clearer', body: 'Long. '.repeat(500) } },
  });
  assert.deepEqual(
    [...comments.values()].map((c) => c.pr),
    [2],
  );
  await run('amend', { reason: 'Rename the structure', header: { ...header, structure: 't' } });
  assert.match(
    body(2),
    /- Rename the structure \(header: structure\)\n- Rewrite b \(b: deliverable, body\)/,
  );
  assert.doesNotMatch(body(2), /```diff/);
  assert.match(body(2), /is in \[a comment\]\(https:\/\/forge\/pull\/2#issuecomment-1000\)/);
  // b's comment, written again in place, holds both diffs newest first; a's only the header's.
  const [b, a] = [comments.get(1000)!, comments.get(1001)!];
  assert.equal(comments.size, 2);
  assert.deepEqual([b.pr, a.pr], [2, 1]);
  assert.match(b.body, /Rename the structure[\s\S]*"structure": "t"[\s\S]*Rewrite b[\s\S]*Long\. /);
  assert.match(a.body, /Rename the structure/);
  assert.doesNotMatch(a.body, /Rewrite b/);
  // Feedback collection leaves the plugin's own comments out.
  assert.deepEqual(
    (await state()).job.posted.filter((id) => id >= 1000),
    [1000, 1001],
  );
});

test('a PR that replaces a stage PR gets its own amendment diffs comment', async () => {
  const { run, published, comments, forge } = await bothClaimed();
  const { stages } = plan;
  const body = (pr: number) => published.findLast((p) => p.number === pr)!.body;
  await run('amend', { reason: 'Rewrite b', stages: { b: { ...stages.b, deliverable: 'One' } } });
  assert.deepEqual([...comments.entries()], [[1000, { pr: 2, body: comments.get(1000)!.body }]]);
  // b's PR was closed, so its next publication opens PR 9 in its place.
  const publish = forge.publish;
  forge.publish = async (o) => {
    const pr = await publish({ ...o, existing: undefined });
    published.at(-1)!.number = 9;
    return { ...pr, number: 9, url: 'https://forge/pull/9' };
  };
  const before = comments.get(1000)!.body;
  await run('amend', {
    reason: 'Rewrite b again',
    stages: { b: { ...stages.b, deliverable: 'Two' } },
  });
  forge.publish = publish;
  // The old PR's comment is left alone; PR 9 gets one holding both diffs.
  assert.equal(comments.get(1000)!.body, before);
  assert.equal(comments.get(1001)!.pr, 9);
  assert.match(comments.get(1001)!.body, /Rewrite b again[\s\S]*Rewrite b \(/);
  // The body, written before the forge replaced the PR, links PR 9's comment from the next one.
  await run('amend', {
    reason: 'Rewrite b once more',
    stages: { b: { ...stages.b, deliverable: 'Three' } },
  });
  assert.match(body(9), /is in \[a comment\]\(https:\/\/forge\/pull\/9#issuecomment-1001\)/);
});

test('a plan finding on a kept stage invalidates it and its descendants', async () => {
  let reply = '{"findings": []}';
  const { host, reviewers } = designReview(() => reply);
  const { run, commit, state } = await setup(host, {}, plan, reviewers);
  for (const stage of ['a', 'b']) {
    const revision = await commit({ [`${stage}/t.txt`]: 'pins\n' });
    await run('claim', { stage, revision });
  }
  reply = designFinding.replace('"stage":"b"', '"stage":"a"');
  await run('amend', {
    reason: 'Clarify later stage',
    stages: { b: { ...plan.stages.b, deliverable: 'Clearer' } },
  });
  const { job } = await state();
  assert.deepEqual(
    ['a', 'b'].map((s) => isAdmitted(job, s)),
    [false, false],
  );
});

test('saved flat plans must be amended before assessment or cached evidence reuse', async () => {
  for (const cached of [false, true]) {
    const { run, commit, edit, state, published } = await setup();
    const a = await commit({ 'a/t.txt': 'pins\n' });
    if (cached) await run('claim', { stage: 'a', revision: a });
    await edit((saved) => {
      for (const stage of Object.values(saved.job.plan.stages))
        stage.checks = stage.checks.flat() as unknown as typeof stage.checks;
      saved.job.planHash = hash(saved.job.plan);
      for (const e of saved.evidence) e.plan = saved.job.planHash;
    });
    await assert.rejects(run('claim', { stage: 'a', revision: a }), /amend.*port_amend.*groups/s);
    assert.equal((await state()).job.used, cached ? 1 : 0);
    assert.equal(published.length, cached ? 1 : 0);
    await run('amend', { reason: 'Group stage checks', stages: plan.stages });
    assert.match(await run('claim', { stage: 'a', revision: a }), /Stage a admitted/);
  }
});

test('a claim reports every failure in its group with log paths and raw tails, not commands', async () => {
  const failing = structuredClone(plan);
  failing.stages.a.checks = [
    [
      { kind: 'test', command: 'printf "raw first failure\\n" && exit 3' },
      { kind: 'test', command: 'printf "raw second failure\\n" && exit 4' },
    ],
    [{ kind: 'bench', command: 'echo should-not-run' }],
  ];
  const { run, commit, state, published } = await setup(fakeHost().host, {}, failing);
  const a = await commit({ 'a/t.txt': 'pins\n' });
  const reply = await run('claim', { stage: 'a', revision: a });
  const saved = await state();
  const findings = Object.values(saved.findings).filter((f) => f.source === 'check');
  assert.equal(findings.length, 2);
  for (const [i, word] of ['first', 'second'].entries()) {
    assert.match(findings[i].title, new RegExp(`test check exited ${i + 3}`));
    assert.match(findings[i].body, new RegExp(`Log: .+check-${i}-test.log`));
    assert.ok(reply.includes(`raw ${word} failure`));
    assert.ok(!reply.includes(failing.stages.a.checks[0][i].command));
  }
  assert.equal(saved.evidence[0].checks.length, 2);
  assert.equal(published.length, 0);
});

test('retries keep their history, then reuse passing evidence and its report for free', async () => {
  const report = '### Microbenchmark results\n\n| Scan | 40 ns | 30 ns | -25.00% |';
  let attempts = 0;
  const { run, commit, state, edit, published } = await setup(fakeHost().host, {
    test: () => ({ report, problem: ++attempts < 3 ? `failure ${attempts}` : undefined }),
  });
  const a = await commit({ 'a/t.txt': 'pins\n' });
  for (let i = 0; i < 2; i++)
    assert.match(await run('claim', { stage: 'a', revision: a }), /was not admitted/);
  // The old cache overwrote the first entry and appended backups, not in assessment order.
  await edit((saved) => {
    (saved.job as any).planReviewed = saved.job.planHash;
    (saved as any).evidence = Object.fromEntries(
      [...saved.evidence].reverse().map((e, i) => [`old-${i}`, e]),
    );
  });
  assert.match(await run('claim', { stage: 'a', revision: a }), /Stage a admitted/);
  assert.match(await run('claim', { stage: 'a', revision: a }), /Stage a admitted/);
  const { job, evidence } = await state();
  assert.equal(job.used, 3);
  assert.deepEqual(
    evidence.map((e) => e.checks[0].problem),
    ['failure 1', 'failure 2', undefined],
  );
  assert.equal(evidence.at(-1)!.checks[0].report, report);
  assert.equal(published.length, 2);
  for (const pr of published) {
    assert.match(pr.body, /`a` assessed 3 times/);
    assert.ok(pr.body.includes(report));
    assert.ok(pr.body.indexOf(report) < pr.body.indexOf('<details>'));
  }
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
    const { port, state, feedback, failure, fixed } = await awaitingReplacementCI();
    assert.equal(await port.endTurn(WORKER), undefined);
    assert.equal(await port.endTurn(WORKER), undefined);
    assert.equal(Object.values((await state()).findings).filter((f) => !f.closed).length, 1);

    const again = outcome === 'comment' ? { source: 'comment' as const, key: 'comment:2' } : {};
    feedback.set(2, {
      findings: outcome === 'success' ? [] : [{ ...failure, revision: fixed, ...again }],
      pending: outcome !== 'success',
    });
    const next = await port.endTurn(WORKER);
    assert.ok(next && 'continue' in next);
    assert.match(next.continue, outcome === 'success' ? /retrospective/ : /Continue the port job/);
    const open = Object.values((await state()).findings).filter((f) => !f.closed);
    assert.equal(open.length, outcome === 'success' ? 0 : outcome === 'failure' ? 1 : 2);
  });
}

test('a moved PR head is acted on while another stage waits for CI', async () => {
  const { port, feedback, b } = await bothClaimed();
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
  await port.startTurn(WORKER);
  assert.deepEqual(await port.endTurn(WORKER), { continue: 'Continue the port job.' });
});

test('a conflict with the base keeps the worker going, holds no admission, and closes once gone', async () => {
  const { port, run, commit, feedback, state, b } = await bothClaimed();
  const conflict = {
    ...{ source: 'ci' as const, key: 'conflict:b', stage: 'b', revision: b, blocking: true },
    ...{ links: [], title: 'PR #2 conflicts with main', body: 'Rebase the stack.' },
  };
  const open = async () =>
    Object.values((await state()).findings).filter((f) => f.key === 'conflict:b' && !f.closed);
  feedback.set(2, { findings: [conflict], pending: false });
  await port.startTurn(WORKER);
  assert.equal((await open()).length, 1);
  assert.deepEqual(await port.endTurn(WORKER), { continue: 'Continue the port job.' });
  // Publishing the rebased stage is what resolves the conflict, so the conflict cannot hold it.
  const rebased = await commit({ 'b/x.txt': 'new\n' });
  assert.match(await run('claim', { stage: 'b', revision: rebased }), /Stage b admitted/);
  // The new head's CI is still running, but the forge no longer reports the conflict.
  feedback.set(2, { findings: [], pending: true });
  await port.startTurn(WORKER);
  assert.deepEqual(await open(), []);
});

test('a reply that failed to post keeps the worker going while CI is pending', async () => {
  const { port, run, state, forge, feedback, b } = await bothClaimed();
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
  await port.startTurn(WORKER);
  const [id] = Object.keys((await state()).findings);
  forge.replyToComment = async () => {
    throw new Error('no permission');
  };
  await run('close', {
    ...{ id, resolution: 'no-change', reason: 'The name is fixed by the C API.' },
    evidence: [{ path: 'b/x.txt' }],
  });
  assert.deepEqual(await port.endTurn(WORKER), { continue: 'Continue the port job.' });
});

test('a blocked worker stops rather than wait for replacement CI', async () => {
  const { port, run } = await awaitingReplacementCI();
  await run('blocked', { reason: 'no push access' });
  assert.deepEqual(await port.endTurn(WORKER), { stop: 'blocked: no push access' });
});

test('an unreachable forge leaves an unfinished job to the no-progress guard', async () => {
  const { port, forge } = await awaitingReplacementCI();
  forge.fetchFeedback = async () => {
    throw new Error('Bad credentials');
  };
  assert.deepEqual(await port.endTurn(WORKER), { continue: 'Continue the port job.' });
  assert.deepEqual(await port.endTurn(WORKER), {
    stop: 'the last continued turn made no progress',
  });
});

/** A job with a finding the stage `a` reviewer raised and the plugin confirmed, as a review leaves it. */
async function withConfirmedFinding(
  host: Host,
  reviewer?: { role: string; thread?: string },
  o: { judges?: Profile['judges']; plan?: typeof plan; deletion?: string } = {},
) {
  const ctx = await setup(host, o.judges, o.plan);
  await ctx.edit((saved) => {
    saved.findings.F1 = {
      ...{ id: 'F1', key: 'review:x', source: 'review', stage: 'a', revision: 'r', blocking: true },
      ...{ title: 'a / Reviewer · a/t.txt:1', links: [], reviewer, deletion: o.deletion },
      body: 'Problem: the case check is redundant\nFix: delete it\nEvidence: every test check passes without it',
    };
    saved.job.created = saved.job.delivered = 1;
  });
  return ctx;
}

const proposal = {
  id: 'F1',
  resolution: 'no-change',
  reason: 'Callers never pass mixed case.',
  evidence: [{ path: 'README', line: 1 }],
};
const reviewer = { role: 'Reviewer', thread: 'T-rev' };

/** A host whose reviewer `T-rev` answers a dispute with `verdict`, and reviews with no findings. */
const disputing = (verdict: string) =>
  fakeHost((_, message) => (message.startsWith('# Dispute') ? verdict : '{"findings": []}'));

test('a confirmed finding closes as no-change only once its reviewer accepts', async () => {
  for (const mode of ['original', 'rotated', 'legacy', 'fresh']) {
    const { host, sent } = disputing('{"accept": true, "reason": "The benchmark shows it."}');
    const role = mode === 'fresh' ? 'Fresh Reviewer' : 'Reviewer';
    const { run, state, edit } = await withConfirmedFinding(host, { ...reviewer, role });
    await edit((saved) => {
      if (mode !== 'original') saved.job.reviewers = { Reviewer: 'T-rotated' };
      if (mode === 'legacy')
        (saved.findings.F1 as any).reviewer = { label: 'a / Reviewer', thread: 'T-rev' };
    });
    assert.match(await run('close', proposal), /Closed F1: its reviewer accepted/);
    const thread = mode === 'rotated' || mode === 'legacy' ? 'T-rotated' : 'T-rev';
    const [asked] = sent.filter((s) => s.thread === thread);
    assert.match(asked.message, /# Dispute: F1[\s\S]*the case check is redundant/);
    assert.match(asked.message, /Callers never pass mixed case\.[\s\S]*`README:1`/);
    const { closed } = (await state()).findings.F1;
    assert.deepEqual(
      [closed?.resolution, closed?.approvedBy],
      ['no-change', `https://host/${thread}`],
    );
  }
});

test('a rejected no-change keeps blocking, gets no second round, and waits for a human ruling', async () => {
  const { host, sent } = disputing('{"accept": false, "reason": "Nothing was measured."}');
  const { port, run, commit, state } = await withConfirmedFinding(host, reviewer);
  assert.match(await run('close', proposal), /F1 stays open and blocking: .*Nothing was measured/);
  await assert.rejects(run('close', proposal), /F1 awaits a human ruling/);
  assert.equal(sent.filter((s) => s.thread === 'T-rev').length, 1);

  const a = await commit({ 'a/t.txt': 'pins\n' });
  assert.match(await run('claim', { stage: 'a', revision: a }), /was not admitted/);
  assert.deepEqual(await port.endTurn(WORKER), {
    stop: 'F1 await a human ruling on a disputed no-change',
  });
  assert.deepEqual(
    (await port.disputes()).map((d) => d.id),
    ['F1'],
  );

  await port.settle('F1', 'uphold', 'op@example.com');
  assert.match(sent.at(-1)!.message, /op@example\.com ruled that F1 stands: fix it/);
  assert.equal(sent.at(-1)!.thread, WORKER);
  await assert.rejects(run('close', proposal), /F1 stands/);
  assert.equal((await state()).findings.F1.closed, undefined);
});

test('a human may dismiss a disputed finding, which then closes', async () => {
  const { host } = disputing('{"accept": false, "reason": "No."}');
  const { port, run, state } = await withConfirmedFinding(host, reviewer);
  await run('close', proposal);
  await port.settle('F1', 'dismiss', 'op@example.com');
  const { closed } = (await state()).findings.F1;
  assert.deepEqual([closed?.resolution, closed?.approvedBy], ['no-change', 'op@example.com']);
  await assert.rejects(port.settle('F1', 'dismiss', 'op@example.com'), /awaits no ruling/);
});

test('a reviewer that cannot be asked sends the dispute to a human, never closing it', async () => {
  const { host } = fakeHost();
  const unreachable: Host = {
    ...host,
    ask: (thread, message, o) =>
      thread === 'T-rev' ? Promise.reject(new Error('thread gone')) : host.ask(thread, message, o),
  };
  for (const [who, why] of [
    [reviewer, /could not be asked \(Error: thread gone\)/],
    // A finding raised before the plugin recorded its reviewer.
    [undefined, /no reviewer thread is on record/],
  ] as const) {
    const { run, state } = await withConfirmedFinding(unreachable, who);
    assert.match(await run('close', proposal), why);
    const f = (await state()).findings.F1;
    assert.equal(f.closed, undefined);
    assert.match(f.dispute!.escalated!, why);
  }
});

test('suggestions and review comments still close at once, without asking anyone', async () => {
  const { host, sent } = disputing('{"accept": false, "reason": "No."}');
  const { run, edit } = await withConfirmedFinding(host, reviewer);
  await edit((saved) => {
    saved.findings.F1 = { ...saved.findings.F1, blocking: false };
  });
  assert.match(await run('close', proposal), /Closed F1\. 0 outstanding/);
  assert.equal(sent.length, 0);
});

/**
 * Stage `a` with a bench check whose measurement is the time `cost` gives the code it runs, and
 * with `another`, a second bench check after it that measures a different benchmark.
 */
async function measuring(
  verdict: string,
  cost: (code: string, run: number) => number,
  another = false,
) {
  const benched = structuredClone(plan);
  benched.stages.a.checks.push([{ kind: 'bench', command: 'cat a/code.txt' }]);
  if (another) benched.stages.a.checks.push([{ kind: 'bench', command: 'cat a/t.txt' }]);
  let runs = 0;
  const judges: Profile['judges'] = {
    bench: ({ log }) => ({
      measurements: Object.fromEntries([
        log.includes('pins') ? ['stem/short', 1] : ['stem/long', cost(log, runs++)],
      ]),
    }),
  };
  const { host, sent } = disputing(verdict);
  const deletion = '--- a/a/code.txt\n+++ b/a/code.txt\n@@ -1,2 +1 @@\n keep\n-redundant\n';
  const ctx = await withConfirmedFinding(host, reviewer, { judges, plan: benched, deletion });
  await ctx.commit({ 'a/code.txt': 'keep\nredundant\n', 'a/t.txt': 'pins\n' });
  return { ...ctx, sent, runs: () => runs };
}

const measured = {
  ...proposal,
  reason: 'Keeping the case check is faster: the comparison vectorizes.',
  performance: { benchmark: 'stem/long', input: { path: 'a/t.txt', line: 1 } },
};
const kept = (code: string) => code.includes('redundant');
const accepting = '{"accept": true, "exercised": true, "reason": "The input stays unchanged."}';

test('a performance reason without a measurement is refused before anything runs', async () => {
  const { run, state, sent, runs } = await measuring(accepting, () => 1);
  await assert.rejects(
    run('close', { ...measured, performance: undefined }),
    /rests on performance: pass `performance`/,
  );
  assert.equal(runs(), 0);
  assert.equal(sent.length, 0);
  assert.equal((await state()).findings.F1.dispute, undefined);
});

test('a measured speedup goes to the reviewer, who must find the input exercises the code', async () => {
  for (const [verdict, closes] of [
    [accepting, true],
    ['{"accept": true, "exercised": false, "reason": "It stems shorter first."}', false],
  ] as const) {
    const { run, state, sent, runs } = await measuring(verdict, (code) => (kept(code) ? 1.0 : 1.2));
    const reply = await run('close', measured);
    // Alternating runs, with and without the deletion applied, and the checkout put back.
    assert.equal(runs(), 6);
    const { findings, job } = await state();
    const p = findings.F1.dispute?.performance;
    assert.deepEqual([p?.kept, p?.removed, p?.verdict], [[1, 1, 1], [1.2, 1.2, 1.2], 'faster']);
    assert.equal(job.used, 1);
    const asked = sent.find((s) => s.thread === 'T-rev')!.message;
    assert.match(asked, /`stem\/long` 3 times[\s\S]*`a\/t\.txt:1` exercises the code/);
    assert.match(asked, /"exercised": true or false/);
    if (closes) assert.match(reply, /Closed F1/);
    else {
      assert.match(reply, /did not find that the benchmark input exercises the code/);
      assert.equal(findings.F1.closed, undefined);
    }
  }
});

test('an inconclusive or adverse measurement goes to a human, never to the reviewer as a speedup', async () => {
  // The same code passing and failing the gate run to run, as on the stemmer port.
  for (const [cost, verdict] of [
    [(code: string, n: number) => (kept(code) ? [1.0, 1.06, 0.98][n >> 1] : 1.02), 'inconclusive'],
    [(code: string) => (kept(code) ? 1.1 : 1.0), 'slower'],
  ] as const) {
    const { port, run, state, sent } = await measuring(accepting, cost);
    assert.match(await run('close', measured), new RegExp(`is ${verdict}, not a speedup`));
    assert.equal(sent.filter((s) => s.thread === 'T-rev').length, 0);
    const f = (await state()).findings.F1;
    assert.equal(f.closed, undefined);
    assert.equal(f.dispute?.performance?.verdict, verdict);
    assert.match((await port.disputes())[0].details, new RegExp(`; ${verdict}\\.`));
  }
});

test('the benchmark may come from any bench check of the stage, not only the last', async () => {
  const { run, state, runs } = await measuring(accepting, (code) => (kept(code) ? 1.0 : 1.2), true);
  assert.match(await run('close', measured), /Closed F1/);
  assert.equal(runs(), 6);
  const p = (await state()).findings.F1.dispute?.performance;
  assert.deepEqual(
    [p?.kept, p?.removed],
    [
      [1, 1, 1],
      [1.2, 1.2, 1.2],
    ],
  );
  assert.ok(p?.logs.every((l) => l.endsWith('check-0-bench.log')));
});

test('a benchmark the bench check does not measure fails the claim and records nothing', async () => {
  const { run, state } = await measuring(accepting, () => 1);
  await assert.rejects(
    run('close', { ...measured, performance: { ...measured.performance, benchmark: 'other' } }),
    /measured no other; name a benchmark they measure/,
  );
  const { findings, job } = await state();
  assert.deepEqual([findings.F1.dispute, job.used], [undefined, 0]);
});

/** One reviewer of every stage that also challenges the plan, replying to plans with `onPlan`. */
function designReview(onPlan: (message: string) => string) {
  const fake = fakeHost((_, message) =>
    /^# (Plan review|Plan amended)/.test(message)
      ? onPlan(message)
      : message.startsWith('# Dispute')
        ? '{"accept": true, "reason": "The plan owns it after all."}'
        : '{"findings": []}',
  );
  const reviewers = [
    { name: 'Reviewer', instructions: 'Review it.', plan: 'Challenge ownership.' },
  ];
  return { ...fake, reviewers };
}

const designFinding = JSON.stringify({
  findings: [
    {
      stage: 'b',
      location: 'structure',
      scenario: 'Only the benchmarks create and free the stemmer, by hand.',
      correction: 'Own the stemmer in one type both use.',
      refs: [],
    },
  ],
});

test('the plan is reviewed before any claim, and its findings block the stage they name', async () => {
  let reply = designFinding;
  const { host, started, sent, reviewers } = designReview(() => reply);
  const { port, run, commit, state } = await setup(host, {}, plan, reviewers);
  const planner = started[0];
  assert.deepEqual([planner.id, planner.labels], ['T-1', ['plan', 'reviewer']]);
  assert.match(
    planner.role!,
    /Code reviews[\s\S]*Review it\.[\s\S]*Plan reviews[\s\S]*Challenge ownership\./,
  );
  assert.match(sent[0].message, /# Plan review[\s\S]*`b`: t b[\s\S]*PR body:\n\n> b b/);
  const f = (await state()).findings.F1;
  assert.deepEqual([f.source, f.stage, f.blocking], ['plan', 'b', true]);

  // A finding on `b` holds `b`, not the stage before it.
  const a = await commit({ 'a/t.txt': 'pins\n' });
  assert.match(await run('claim', { stage: 'a', revision: a }), /Stage a admitted/);
  await port.endTurn(WORKER);
  const { owner } = (await state()).job;
  const b = await commit({ 'b/x.txt': 'x\n' });
  assert.match(await run('claim', { stage: 'b', revision: b }, owner), /was not admitted/);

  // An amendment goes to the same thread, and a finding it no longer raises closes.
  reply = '{"findings": []}';
  const { stages: _, ...header } = plan;
  await run(
    'amend',
    {
      reason: 'Own the handle',
      header: { ...header, structure: 'One Stemmer type owns the handle; benches use it.' },
    },
    owner,
  );
  const asked = sent
    .filter((s) => s.thread === 'T-1' && s.message.startsWith('# Plan'))
    .map((s) => s.message.split('\n')[0]);
  assert.deepEqual(asked, ['# Plan review, before any stage is built', '# Plan amended']);
  assert.equal(started.length, 1);
  assert.deepEqual((await state()).job.reviewers, { Reviewer: 'T-1' });
  assert.doesNotMatch(
    sent.filter((s) => s.thread === 'T-1').at(-1)!.message,
    /## Stages and their PRs|### `a`/,
  );
  assert.equal((await state()).findings.F1.closed?.resolution, 'passed');
});

test('a no-change of a plan finding goes to the reviewer that raised it on the plan', async () => {
  const { host, sent, reviewers } = designReview(() => designFinding);
  const { run, state } = await setup(host, {}, plan, reviewers);
  const reply = await run('close', { ...proposal, reason: 'The handle is owned in stage b.' });
  assert.match(reply, /Closed F1: its reviewer accepted/);
  assert.equal(sent.at(-1)!.thread, 'T-1');
  assert.equal((await state()).findings.F1.closed?.approvedBy, 'https://host/T-1');
});

test('no stage is claimed under a plan its reviewers have not reviewed', async () => {
  let fail = false;
  const { host, reviewers } = designReview(() => (fail ? 'garbled' : '{"findings": []}'));
  const { run, commit, state, edit } = await setup(host, {}, plan, reviewers);
  // A plan that failed review is not recorded.
  fail = true;
  const { stages: _, ...header } = plan;
  await assert.rejects(
    run('amend', { reason: 'Different ownership', header: { ...header, structure: 'other' } }),
    /reviewer failed .*The plan change was not recorded/,
  );
  assert.equal((await state()).job.plan.structure, plan.structure);
  // A job recorded before plans were reviewed must have its plan reviewed first.
  await edit((saved) => {
    (saved as any).evidence = {};
  });
  const a = await commit({ 'a/t.txt': 'pins\n' });
  await assert.rejects(run('claim', { stage: 'a', revision: a }), /plan has not been reviewed/);
  fail = false;
  await run('amend', {
    reason: 'Review ownership',
    header: { ...header, structure: 'Ownership is explicit.' },
  });
  assert.match(await run('claim', { stage: 'a', revision: a }), /Stage a admitted/);
});

test('a failed assessment retains its reviewer threads without recording evidence', async () => {
  let fail = true;
  const { host, sent } = fakeHost(() => {
    if (fail) throw new Error('No submission');
    return '{"findings": []}';
  });
  const { run, commit, state } = await setup(host);
  const a = await commit({ 'a/t.txt': 'pins\n' });
  await assert.rejects(run('claim', { stage: 'a', revision: a }), /No submission/);
  const failed = await state();
  const thread = failed.job.reviewers!.Reviewer;
  assert.ok(thread);
  assert.deepEqual(failed.evidence, []);
  fail = false;
  assert.match(await run('claim', { stage: 'a', revision: a }), /Stage a admitted/);
  assert.equal(sent.at(-1)!.thread, thread);
});

test('discarding an assessment after review retains its threads, not its evidence', async () => {
  const { host, sent } = fakeHost();
  const { run, commit, state, root } = await setup(host);
  const a = await commit({ 'a/t.txt': 'pins\n' });
  const ask = host.ask;
  host.ask = async (...args) => {
    const review = await ask(...args);
    await writeFile(join(root, 'README'), 'changed during assessment\n');
    return review;
  };
  await assert.rejects(run('claim', { stage: 'a', revision: a }), /checks changed files/);
  const failed = await state();
  const thread = failed.job.reviewers!.Reviewer;
  assert.ok(thread);
  assert.deepEqual(failed.evidence, []);
  assert.equal(failed.job.used, 0);
  host.ask = ask;
  assert.match(await run('claim', { stage: 'a', revision: a }), /Stage a admitted/);
  assert.equal(sent.at(-1)!.thread, thread);
});

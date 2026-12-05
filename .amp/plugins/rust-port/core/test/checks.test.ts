/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
import assert from 'node:assert/strict';
import { mkdtemp, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { testRan, runChecks, type CheckEnv } from '../checks.ts';
import type { Plan } from '../plan.ts';
import type { Vcs } from '../ports.ts';

async function run(judges: CheckEnv['judges'] = {}): Promise<CheckEnv> {
  const dir = await mkdtemp(join(tmpdir(), 'checks-'));
  return {
    ...{ root: dir, dir, vcs: {} as Vcs, plan: {} as Plan, vars: {}, judges, debug: () => {} },
    signal: new AbortController().signal,
  };
}

test('checks run serially through the failing group and skip later groups', async () => {
  const checks = [
    ['echo first >> order'],
    [
      'cat order; echo second >> order; exit 3',
      'cat order; echo third >> order; exit 4',
      'cat order',
    ],
    ['echo never >> order'],
  ].map((group) => group.map((command) => ({ kind: 'test', command })));
  const env = await run();
  const results = await runChecks(env, checks);
  assert.deepEqual(
    results.map((r) => r.exitCode),
    [0, 3, 4, 0],
  );
  assert.equal(await readFile(join(env.root, 'order'), 'utf8'), 'first\nsecond\nthird\n');
  assert.equal(await readFile(results[2].log, 'utf8'), 'first\nsecond\n');
  assert.equal(new Set(results.map((r) => r.log)).size, 4);
});

test('a judge failure still runs the rest of its group, but not the next', async () => {
  const judges = {
    miri: ({ log }: { log: string }) => ({
      problem: log.includes('0 tests') ? 'ran nothing' : undefined,
      report: 'No tests were measured.',
    }),
  };
  const checks = [
    [
      { kind: 'test', command: 'echo 0 tests' },
      { kind: 'miri', command: 'echo 0 tests' },
      { kind: 'lint', command: 'true' },
    ],
    [{ kind: 'bench', command: 'true' }],
  ];
  const results = await runChecks(await run(judges), checks);
  const problems = results.map((r) => r.problem);
  assert.deepEqual(problems, [undefined, 'ran nothing', undefined]);
  assert.equal(results[1].report, 'No tests were measured.');
});

test('a test ran if some check ran it, not if every check ignored or skipped it', () => {
  const ignored = 'test geo::radius_nan ... ignored';
  const skipped = '    SKIP [   0.000s] geo::integration radius_nan';
  assert.equal(testRan(`${ignored}\n${skipped}`, 'radius_nan'), false);
  assert.equal(testRan('test_geo.py::testUnits SKIPPED (cluster only)', 'testUnits'), false);
  assert.equal(testRan(`${skipped}\ntest geo::radius_nan ... ok`, 'radius_nan'), true);
  assert.equal(testRan('test other::radius_nan ... ok', 'target::radius_nan'), false);
  assert.equal(testRan('test geo::target::radius_nan ... ok', 'target::radius_nan'), true);
});

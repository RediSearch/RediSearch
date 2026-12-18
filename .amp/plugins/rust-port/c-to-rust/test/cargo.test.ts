/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
import assert from 'node:assert/strict';
import { mkdir, mkdtemp, utimes, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import type { Plan } from '../../core/plan.ts';
import {
  benchFilter,
  cargoJudges,
  judgeBenchmarks,
  judgeMiri,
  judgeMutants,
  isTestCommand,
} from '../cargo.ts';

const RUNNERS = ['cargo test', 'cargo nextest run', './build.sh RUN_*'];

test('a Miri run fails on a test nextest marked slow, naming each once, or on no tests', () => {
  const summary = '     Summary [  23.052s] 9 tests run: 9 passed (4 slow), 0 skipped';
  const log = `    PASS [   2.101s] (1/9) quantile::integration exact_uncompressed_ranks
  TRY 1 SLOW [> 10.000s] (───) quantile::integration streaming_quantiles::case_1_single
  TRY 1 SLOW [> 20.000s] (───) quantile::integration streaming_quantiles::case_1_single
    PASS [  31.502s] (2/9) quantile::integration streaming_quantiles::case_1_single
${summary}`;
  assert.match(judgeMiri(log)!, /: quantile::integration streaming_quantiles::case_1_single\. /);
  assert.equal(judgeMiri(`${log.split('\n')[0]}\n${summary}`), undefined);
  // A command that never reached nextest, such as `true # miri`.
  assert.match(judgeMiri('')!, /ran no tests/);
});

test('an empty Miri suite needs explicit nextest opt-in and a real summary', async () => {
  const summary = '     Summary [   0.000s] 0 tests run: 0 passed, 0 skipped';
  const judge = (command: string, log = summary) =>
    cargoJudges('', 5).miri({
      check: { kind: 'miri', command, exitCode: 0, started: 0, ms: 0, log: '' },
      log,
      root: '',
      plan: {} as Plan,
    });
  const command = 'cargo +nightly miri nextest run -p foreign_backend';
  for (const option of ['--no-tests=pass', '--no-tests pass']) {
    assert.equal((await judge(`${command} ${option}`)).problem, undefined, option);
    assert.match((await judge(`${command} ${option}`, '')).problem!, /ran no tests/);
    assert.match(
      (await judge(`${command} ${option}`, ` SLOW [> 10.000s] (1/1) suite::test\n${summary}`))
        .problem!,
      /marked slow/,
    );
  }
  for (const option of ['', '--no-tests=warn', '--no-tests=fail', '--no-tests=passing'])
    assert.match((await judge(`${command} ${option}`)).problem!, /without opting into/, option);
  // Filtered-out or ignored tests count as skipped: the command selected nothing.
  const filtered = '     Summary [   0.000s] 0 tests run: 0 passed, 3 skipped';
  assert.match((await judge(`${command} typo --no-tests=pass`, filtered)).problem!, /skipped 3/);
  // Target selection and filtersets can leave tests out without counting them as skipped.
  for (const option of [
    "-E 'binary(typo)'",
    '--filterset=package(other)',
    '--lib',
    '--test integration',
    '--bins',
    '--all-targets',
  ])
    assert.match(
      (await judge(`${command} ${option} --no-tests=pass`)).problem!,
      /can leave tests out/,
      option,
    );
  // The opt-in and options are read from the whole command, so they cannot vouch for one of
  // several runs.
  const full = '     Summary [   1.000s] 2 tests run: 2 passed, 0 skipped';
  for (const log of [`${full}\n${summary}`, `${summary}\n${full}`])
    assert.match(
      (await judge(`${command} && ${command}_b --no-tests=pass`, log)).problem!,
      /one of 2 nextest runs/,
    );
  // Without a skipped count, nothing was skipped.
  assert.equal(
    (await judge(`${command} --no-tests=pass`, '     Summary [   0.000s] 0 tests run: 0 passed'))
      .problem,
    undefined,
  );
  // A non-empty run may skip tests and narrow its targets.
  assert.equal(
    (await judge(`${command} --lib`, '     Summary [   1.000s] 2 tests run: 2 passed, 3 skipped'))
      .problem,
    undefined,
  );
});

test('a mutation run that finds no mutants covers nothing, so it fails', () => {
  assert.match(judgeMutants(' INFO No mutants to filter')!, /found no mutants/);
  assert.match(judgeMutants('')!, /found no mutants/);
  assert.equal(
    judgeMutants('Found 67 mutants to test\n67 mutants tested in 82s: 67 caught'),
    undefined,
  );
});

async function criterion(results: Record<string, string>) {
  const dir = await mkdtemp(join(tmpdir(), 'criterion-'));
  for (const [path, estimates] of Object.entries(results)) {
    await mkdir(join(dir, path, 'new'), { recursive: true });
    await writeFile(join(dir, path, 'new', 'estimates.json'), estimates);
  }
  return dir;
}
const median = (ns: number) => JSON.stringify({ median: { point_estimate: ns } });

test('each group is judged by the ratio of its Rust and C medians', async () => {
  const dir = await criterion({
    'parse/c': median(100),
    'parse/rust': median(104),
    'geo/radius/c': median(10),
    'geo/radius/rust': median(12),
    'fast|scan/c': median(40),
    'fast|scan/rust': median(30),
    'equal/c': median(2000),
    'equal/rust': median(2000),
  });
  assert.equal(
    (await judgeBenchmarks([dir], 0, 5)).problem,
    'is too slow compared with C: geo/radius 1.20x. Profile the slow groups, optimize the Rust and claim again.',
  );
  const { problem, report, measurements } = await judgeBenchmarks([dir], 0, 25);
  assert.equal(problem, undefined);
  // What a performance claim is measured by: the ratio the gate judges.
  assert.deepEqual(measurements, { equal: 1, 'fast|scan': 0.75, 'geo/radius': 1.2, parse: 1.04 });
  assert.ok(report);
  for (const row of [
    '| equal | 2000.00 | 2000.00 | 0.00% |',
    '| fast\\|scan | 40.0000 | 30.0000 | -25.00% |',
    '| geo/radius | 10.0000 | 12.0000 | +20.00% |',
    '| parse | 100.000 | 104.000 | +4.00% |',
  ])
    assert.ok(report.includes(row), row);
  assert.match(report, /C median \(ns\).*Rust median \(ns\).*Δ time vs C/);
  assert.match(report, /negative means Rust took less time/);
});

test('results from before the check, missing pairs and unreadable estimates fail', async () => {
  const stale = await criterion({ 'parse/c': median(1), 'parse/rust': median(1) });
  for (const impl of ['c', 'rust'])
    await utimes(join(stale, `parse/${impl}/new/estimates.json`), 0, 0);
  const missing = /^measured no Criterion group with `c` and `rust` functions in /;
  const staleResult = await judgeBenchmarks([stale], Date.now() - 60_000, 5);
  assert.match(staleResult.problem!, missing);
  assert.equal(staleResult.report, undefined);
  // One complete pair does not excuse a group measured on one side only.
  const half = await criterion({
    'parse/c': median(1),
    'parse/rust': median(1),
    'scan/rust': median(1),
    'sort/c': median(1),
    'sort/rs': median(1),
  });
  assert.equal(
    (await judgeBenchmarks([half], 0, 5)).problem,
    'measured only one of `c` and `rust` for: scan, sort',
  );
  assert.match((await judgeBenchmarks([join(stale, 'nowhere')], 0, 5)).problem!, missing);
  for (const rust of [
    '{"mean"',
    ...['"1"', '0', '-1', '1e999'].map((e) => `{"median":{"point_estimate":${e}}}`),
  ]) {
    const invalid = await criterion({ 'parse/c': median(1), 'parse/rust': rust });
    const result = await judgeBenchmarks([invalid], 0, 5);
    assert.equal(result.problem, 'left unreadable Criterion estimates for: parse');
    assert.equal(result.report, undefined);
  }
});

test('a reproduction runs one test runner, with no shell syntax or Cargo configuration', () => {
  for (const command of [
    'cargo test --manifest-path src/redisearch_rs/Cargo.toml -p geo --test integration radius_nan -- --exact',
    'cargo nextest run -p quantile insert_after_query',
    './build.sh RUN_PYTEST TEST=test_geo:testUnits',
  ])
    assert.equal(isTestCommand(RUNNERS, command), true, command);
  for (const command of [
    `cargo test --config 'build.rustc-wrapper="tests/evil.sh"'`,
    'cargo test -Z unstable-options',
    'cargo run --manifest-path tests/evil/Cargo.toml',
    'cargo test -p geo; rm -rf /',
    './build.sh RUN_PYTEST TEST=$(evil)',
  ])
    assert.equal(isTestCommand(RUNNERS, command), false, command);
});

test('a bench check runs every benchmark: no bench target and no Criterion filter', () => {
  assert.deepEqual(
    [
      'cd src/redisearch_rs && cargo bench -p quantile_bencher',
      'cargo bench --manifest-path src/redisearch_rs/Cargo.toml -p geo_bencher',
      'cargo bench -p quantile_bencher small',
      'cargo bench -p quantile_bencher -- small',
      'cargo bench -p quantile_bencher --bench stream',
    ].map(benchFilter),
    [undefined, undefined, 'small', '--', '--bench'],
  );
});

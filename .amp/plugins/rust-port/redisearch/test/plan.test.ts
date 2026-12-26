/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
import assert from 'node:assert/strict';
import { mkdir, mkdtemp, writeFile } from 'node:fs/promises';
import { availableParallelism, tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import type { PortPlan } from '../../c-to-rust/port.ts';
import { validatePlan, pullRequest, type Plan } from '../../core/plan.ts';
import { reviewBrief, reviewersOf } from '../../core/review.ts';
import type { Vcs } from '../../core/ports.ts';
import { profile } from '../profile.ts';

/** What the profile's plan hook says before it would inspect the repository. */
const inspect = (plan: Plan<PortPlan>) =>
  profile.checkPlan!(plan, { root: '.', vcs: {} as Vcs, base: 'b' });

const LINT =
  'make lint && make fmt CHECK=1 && cargo hakari generate --diff && cargo hakari manage-deps --dry-run';
const NOTES = '- [ ] This PR requires release notes\n- [x] This PR does not require release notes';
const unitsTest = { path: 'tests/pytests/test_geo.py', name: 'testUnits', stage: 'rust' };
const checks = {
  coverage: { test: './build.sh RUN_PYTEST COV=1' },
  rust: {
    lint: LINT,
    test: 'test',
    mutants: 'cargo mutants -p geo',
    miri: 'cd src/redisearch_rs && cargo +$(cat ../../.rust-nightly) miri nextest run -p geo',
    bench: 'cargo bench -p geo_bencher',
  },
  swap: {
    lint: LINT,
    test: 'test',
    miri: 'cd src/redisearch_rs && cargo +$(cat ../../.rust-nightly) miri nextest run -p geo_ffi',
  },
};

const plan: Plan<PortPlan> = {
  repository: 'o/r',
  remote: 'origin',
  baseBranch: 'master',
  branchPrefix: 'p',
  module: ['src/geo_index.c', 'src/geo_index.h'],
  contract: [
    {
      behavior: 'An unknown unit fails with "Unknown distance unit".',
      tests: [
        unitsTest,
        { path: 'src/redisearch_rs/geo/tests/units.rs', name: 'unknown_unit', stage: 'rust' },
      ],
    },
  ],
  divergences: [
    {
      behavior: 'Parse failure output',
      c: 'leaves lon and lat written.',
      rust: 'leaves the filter untouched.',
      why: 'no caller reads it.',
      test: { path: 'src/redisearch_rs/geo/tests/filter.rs', name: 'failed_parse', stage: 'rust' },
    },
  ],
  symbols: [{ c: 'GeoFilter_Validate', rust: 'geo::RadiusFilter::new' }],
  replacedTests: [],
  structure: 'A geo crate shared by all stages.',
  interfaces: 'GeoFilter_Validate(const GeoFilter *, QueryError *) -> int',
  stages: Object.fromEntries(
    Object.entries(checks).map(([s, commands]) => [
      s,
      {
        deliverable: `${s} deliverable`,
        // The swap exports the pure crate from its FFI crate, which it alone changes.
        paths: [
          s === 'swap' ? 'src/redisearch_rs/c_entrypoint/geo_ffi/' : 'src/redisearch_rs/geo/',
        ],
        title: 't',
        body: `b\n\n${NOTES}`,
        checks: [['lint'], ['test', 'mutants'], ['miri'], ['bench']].flatMap((group) => {
          const checks = Object.entries(commands)
            .filter(([kind]) => group.includes(kind))
            .map(([kind, command]) => ({ kind, command }));
          return checks.length ? [checks] : [];
        }),
      },
    ]),
  ),
};

test('a plan needs where it publishes, tested contract items and divergences, and the stage checks', async () => {
  assert.deepEqual(validatePlan(plan, profile), []);
  const broken = structuredClone(plan);
  broken.repository = 'nope';
  broken.remote = ' ';
  broken.contract = [{ behavior: 'b', tests: [] }];
  broken.divergences[0].test = { ...unitsTest, stage: 'later' };
  broken.stages.coverage.checks[0][0].command = './build.sh RUN_PYTEST';
  broken.stages.rust.checks.pop();
  broken.stages.swap.checks[0][0].command = 'make lint';
  broken.stages.swap.checks[2][0].command += ' || true';
  assert.deepEqual(validatePlan(broken, profile), [
    'remote is required',
    'repository must be owner/name',
    'contract[0] needs the tests that pin it',
    'divergences[0] needs a test: { path, name, stage }, stage one of coverage, rust, swap',
    'coverage needs a test check running `RUN_PYTEST` and running `COV=1`',
    'rust needs a bench check running `cargo bench`',
    'swap miri check chains commands with something other than `&&`',
    'swap needs a lint check running `make lint` and running `make fmt CHECK=1` and running ' +
      '`cargo hakari generate --diff` and ' +
      'running `cargo hakari manage-deps --dry-run`',
  ]);
});

test('a port plan needs its module, symbols, PR template and behavior-named tests', async () => {
  const broken = structuredClone(plan);
  broken.module = ['src/geo_index.h'];
  broken.symbols[0].rust = ' ';
  broken.stages.swap.body = NOTES.replace('[ ]', '[x]');
  broken.contract[0].tests[0].name = 'testGeoContract';
  broken.stages.rust.checks[3][0].command += ' -- small';
  broken.stages.coverage.checks[0][0].command += ' test=test_geo';
  broken.divergences[0].test.stage = 'coverage';
  assert.deepEqual(await inspect(broken), [
    'swap body needs both release-notes boxes of the PR template, exactly one of them ticked',
    'coverage test check selects flow tests with TEST= or QUICK=1; run them all',
    'divergences[0] test must be cited at rust or later',
    'module needs the C files being ported: its sources and any headers of its own',
    'symbols[0] needs c and exactly one of rust or a retired reason',
    'tests/pytests/test_geo.py::testGeoContract is named for its artifact; name it for the behavior it asserts',
    'rust bench check filters the benchmarks (--); run them all',
  ]);
});

test('each stage runs only the tests it needs, on the pinned toolchain', async () => {
  const broken = structuredClone(plan);
  broken.stages.rust.checks[1][0].command = './build.sh RUN_PYTEST COV=1';
  broken.stages.rust.checks[2][0].command = 'cargo +nightly miri nextest run -p geo';
  broken.stages.swap.checks[1][0].command = './build.sh RUN_PYTEST';
  broken.stages.swap.checks[2][0].command =
    'cd src/redisearch_rs && cargo +$(cat ../../.rust-nightly) miri nextest run -p geo_ffi';
  broken.module = ['src/geo_index.h'];
  assert.deepEqual(await inspect(broken), [
    'rust test check measures coverage with COV=1, which only coverage needs',
    'rust test check runs every flow test; select the ones the plan cites with TEST=',
    'rust miri check must select packages only: cd src/redisearch_rs && cargo +$(cat ../../.rust-nightly) miri nextest run -p <crate>; the plugin sets parallelism',
    'rust miri check runs +nightly; run the toolchain .rust-nightly pins',
    'module needs the C files being ported: its sources and any headers of its own',
  ]);
});

test('checks reject flat lists, empty groups, reversed costs and shared benchmark groups', () => {
  const rust = plan.stages.rust.checks;
  for (const groups of [
    rust.flat(),
    [],
    [[], ...rust],
    [rust[1], rust[0], ...rust.slice(2)],
    [[...rust[0], ...rust[1]], ...rust.slice(2)],
    [...rust.slice(0, 2), [...rust[2], ...rust[3]]],
    [...rust.slice(0, 3), [...rust[3], ...rust[3]]],
    [rust[0], rust[3], rust[1], rust[2]],
  ]) {
    const broken = structuredClone(plan);
    broken.stages.rust.checks = groups as typeof rust;
    assert.ok(validatePlan(broken, profile).length, JSON.stringify(groups));
  }
  // Required commands can be split into separate checks in their cost group.
  const split = structuredClone(plan);
  split.stages.rust.checks[0] = LINT.split(' && ').map((command) => ({ kind: 'lint', command }));
  assert.deepEqual(validatePlan(split, profile), []);
});

test('Miri plans select packages but cannot override the plugin runner or parallelism', async () => {
  const selected = structuredClone(plan);
  // Stop repository inspection after command validation.
  selected.module = ['src/geo_index.h'];
  const command = selected.stages.rust.checks[2][0].command;
  selected.stages.rust.checks[2][0].command = `${command} -p rqe_iterators`;
  assert.deepEqual(await inspect(selected), [
    'module needs the C files being ported: its sources and any headers of its own',
  ]);
  assert.equal(Number(profile.checkEnv!.NEXTEST_TEST_THREADS), availableParallelism());
  for (const override of [
    `${command} --test-threads 2`,
    `${command} -j2`,
    `${command} --config-file custom.toml`,
    `${command} --profile slow`,
    `NEXTEST_TEST_THREADS=2 ${command}`,
    command.replace('cargo +', 'NEXTEST_TEST_THREADS=2 cargo +'),
    command.replace('cargo +', 'cargo --config x +'),
    `${command} && echo done`,
  ]) {
    selected.stages.rust.checks[2][0].command = override;
    assert.match(
      (await inspect(selected)).join('\n'),
      /miri check must select packages only/,
      override,
    );
  }
});

test('coverage is judged only while the module sources are in the checkout', async () => {
  const root = await mkdtemp(join(tmpdir(), 'profile-'));
  const check = { kind: 'test', command: './build.sh RUN_PYTEST COV=1', exitCode: 0 };
  const judge = (command: string) =>
    profile.judges.test({
      check: { ...check, command, started: 0, ms: 0, log: '' },
      ...{ log: '', root, plan },
    });
  // Deleted by the swap: nothing to measure.
  assert.deepEqual(await judge(check.command), {});
  await mkdir(join(root, 'src'));
  await writeFile(join(root, 'src/geo_index.c'), '');
  assert.match((await judge(check.command)).problem!, /no fresh coverage/);
  assert.deepEqual(await judge('./build.sh RUN_PYTEST'), {});
});

test('the flow tests reviewer reviews the coverage stage, the port reviewers the Rust', () => {
  const names = (stage: string) => reviewersOf(profile, stage).map((r) => r.name);
  const port = ['Correctness', 'Idiomatic Rust'];
  assert.deepEqual([names('coverage'), names('rust'), names('swap')], [['Flow tests'], port, port]);
  // The port reviewers challenge the plan too; no reviewer is added for it.
  const planners = profile.reviewers.flatMap((r) => (r.plan ? [r.name] : []));
  assert.deepEqual(planners, port);
  assert.deepEqual(
    profile.reviewers.flatMap((r) => r.fresh?.map((stage) => [r.name, stage]) ?? []),
    [['Correctness', 'swap']],
  );
});

test('every PR lists the divergences, then folds away the plan and the run record', () => {
  const body = pullRequest(plan, profile, 'swap', '### Run').body;
  assert.match(body, /#### Behavior changes from C/);
  assert.match(body, /\*\*Parse failure output\.\*\* C: leaves lon and lat written\./);
  const none = pullRequest({ ...plan, divergences: [] }, profile, 'rust', '').body;
  assert.match(none, /None: the Rust behaves like the C everywhere\./);
  const folded = body.slice(body.indexOf('<details>'));
  assert.match(folded, /Tests: `tests\/pytests\/test_geo\.py::testUnits`/);
  assert.doesNotMatch(folded, /Boundary only/);
  const exempt = structuredClone(plan);
  exempt.contract[0].boundary = 'C frees the filter.';
  assert.match(
    pullRequest(exempt, profile, 'swap', '').body,
    /testUnits`, `src\/redisearch_rs\/geo\/tests\/units\.rs::unknown_unit` Boundary only: C frees the filter\./,
  );
  assert.match(
    folded,
    /`swap` may change `src\/redisearch_rs\/c_entrypoint\/geo_ffi\/` and must pass \[`make lint/,
  );
  assert.match(folded, /- `GeoFilter_Validate`: `geo::RadiusFilter::new`/);
  assert.match(folded, /### Run\n<\/details>/);
  assert.doesNotMatch(folded, /Divergences from C/);
});

test('a PR body over the limit drops the run record’s last lines, then cuts the rest', () => {
  const items = Array.from({ length: 10 }, (_, i) => `- item ${i} ${'y'.repeat(20)}`);
  const record = ['### Run', ...items].join('\n');
  const full = pullRequest(plan, profile, 'swap', record).body;
  const limit = full.length - 40;
  const cut = pullRequest(plan, profile, 'swap', record, '', limit).body;
  assert.ok(cut.length <= limit);
  // Three whole items make room for the note; the record's other lines stay, whole.
  assert.match(cut, /- item 6 y{20}\n\n_Cut to fit the PR body limit\._\n\n<\/details>\n$/);
  assert.doesNotMatch(cut, /item 7/);
  // A line break exactly where the room ends still leaves whole lines and closes the details.
  const note = '\n_Cut to fit the PR body limit._\n';
  const brk = record.indexOf('\n', record.length / 2);
  const exact = full.length - record.length + note.length + brk;
  const atBreak = pullRequest(plan, profile, 'swap', record, '', exact).body;
  assert.ok(atBreak.length <= exact);
  assert.match(atBreak, /y{20}\n\n_Cut to fit the PR body limit\._\n\n<\/details>\n$/);
  const tiny = pullRequest(plan, profile, 'swap', record, '', 200).body;
  assert.equal(tiny.length, 200);
  assert.match(tiny, /_Cut to fit the PR body limit\._\n$/);
});

test('the brief renders the stage, its limits and the plan as prose, not JSON', () => {
  const briefed = structuredClone(plan);
  briefed.contract[0].boundary = 'C frees the filter.';
  const text = reviewBrief(reviewersOf(profile, 'rust')[0], {
    ...{ plan: briefed, profile, stage: 'rust', candidate: 'c1', base: 'b1' },
    diff: '/runs/1/diff.patch',
    ...{ stat: 'src/lib.rs | +3 -0', notes: '## Miri exclusions this stage adds' },
  });
  for (const expected of [
    '# rust / Correctness review, stage 2 of 3',
    'rust deliverable',
    'It may change only `src/redisearch_rs/geo/`.',
    'Later stages: `swap`: swap deliverable',
    'src/lib.rs | +3 -0',
    '`cd src/redisearch_rs && cargo +$(cat ../../.rust-nightly) miri nextest run -p geo`',
    'Tests: `tests/pytests/test_geo.py::testUnits`',
    'Boundary only: C frees the filter.',
    '**Parse failure output.**',
    'The C being ported, `src/geo_index.c`, `src/geo_index.h`, is in the working tree until `swap` deletes it.',
    '- `GeoFilter_Validate`: `geo::RadiusFilter::new`',
    plan.interfaces,
    '## Miri exclusions this stage adds\n\nRepository rules are in',
    'a defect it prescribes or defers\nis still a defect',
  ])
    assert.ok(text.includes(expected), expected);
  assert.ok(!text.includes('"stages"'));
});

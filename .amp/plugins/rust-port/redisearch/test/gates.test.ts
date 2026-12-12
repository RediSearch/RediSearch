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
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { git, gitVcs } from '../../core/git.ts';
import {
  checkSwap,
  describePortPlan,
  orphanedExports,
  fileReader,
  type PortPlan,
} from '../../c-to-rust/port.ts';
import { parseDiff, type FileChange } from '../../core/diff.ts';
import { checkClaim } from '../../core/gates.ts';
import { newState } from '../../core/job.ts';
import type { Plan } from '../../core/plan.ts';
import { CRATE_LINTS, layout, profile } from '../profile.ts';

const portPlan = (plan: object) => plan as Plan<PortPlan>;

/** A repository whose commits write `files`; returns each commit's revision. */
async function repository() {
  const root = await mkdtemp(join(tmpdir(), 'gates-'));
  const sh = (args: string[]) => git(root, args);
  const vcs = gitVcs(root);
  await sh(['init', '-q']);
  const commit = async (files: Record<string, string>) => {
    for (const [path, text] of Object.entries(files)) {
      await mkdir(dirname(join(root, path)), { recursive: true });
      await writeFile(join(root, path), text);
    }
    await sh(['add', '.']);
    await sh(['-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-qm', 'c']);
    return sh(['rev-parse', 'HEAD']);
  };
  const diff = async (base: string, candidate: string) =>
    parseDiff(await sh(['diff', base, candidate]));
  const swap = (plan: Plan<PortPlan>, candidate: string, files: FileChange[] = []) =>
    checkSwap(layout, { root, vcs, plan, stage: 'swap', rust: 'rust', candidate, files });
  return { root, sh, vcs, commit, diff, swap };
}

test('the gates report every problem of an in-scope claim, and only the scope otherwise', async () => {
  const crate = 'src/redisearch_rs/geo/';
  const { root, vcs, commit } = await repository();
  const lints = `#![warn(\n${CRATE_LINTS.map((l) => `    ${l},\n`).join('')})]\n`;
  const base = await commit({
    [`${crate}src/filter.rs`]: 'pub fn f() {}\n',
    [`${crate}src/lib.rs`]: lints,
  });
  const plan = portPlan({
    contract: [
      { behavior: 'b', tests: [{ path: `${crate}tests/a.rs`, name: 'radius', stage: 'rust' }] },
    ],
    divergences: [],
    stages: { rust: { paths: [crate] } },
  });
  const state = newState('T-1', plan);
  const claim = (base: string, candidate: string) =>
    checkClaim({ root, vcs, profile, state, stage: 'rust', base, candidate });
  const stray = await commit({ 'src/geo.c': 'int f;\n' });
  assert.deepEqual(await claim(base, stray), [
    `it changes src/geo.c, outside ${crate}; revert or amend`,
  ]);

  // Dropping a lint is caught though nothing replaces it.
  const candidate = await commit({
    [`${crate}src/filter.rs`]:
      'pub fn f() { x.unwrap(); }\npub fn g() {}\npub fn h() {}\n#[cfg(test)]\nmod tests {\n    fn t() {}\n}\n',
    [`${crate}src/lib.rs`]: lints.replace('    clippy::todo,\n', ''),
  });
  const heads = (await claim(stray, candidate)).map((p) => p.split(/[:;]/)[0]);
  assert.deepEqual(heads, [
    `${crate}src/filter.rs adds \`unwrap()\` outside tests`,
    `${crate}src/lib.rs lacks lints of the crate lint block`,
    `${crate}tests/a.rs does not exist`,
  ]);
});

test('an export only a test module beside it calls is an orphan', async () => {
  const { root, sh, vcs, commit, diff } = await repository();
  const ffi = 'src/redisearch_rs/c_entrypoint/geo_ffi/src/lib.rs';
  const exported = '#[unsafe(no_mangle)]\npub extern "C" fn Geo_Free() {}\n';
  const base = await commit({ 'src/geo.c': 'void f(void) { Geo_Free(); }\n', [ffi]: exported });
  await sh(['rm', '-q', 'src/geo.c']);
  const candidate = await commit({
    [ffi]: `${exported}#[cfg(test)]\nmod tests {\n    fn frees() { super::Geo_Free(); }\n}\n`,
  });
  const files = await diff(base, candidate);
  const tracked = await vcs.listFiles(candidate);
  assert.deepEqual(await orphanedExports(layout, files, tracked, fileReader(root)), ['Geo_Free']);
});

test('the swap must remove retired exports, and keep replacements however it exports them', async () => {
  const { commit, swap } = await repository();
  const header = `${layout.headers}geo.h`;
  const shim = 'static inline int Geo_Len(void) { return 0; }\n';
  const candidate = await commit({
    [header]: `void Geo_Free(void);\n${shim}`,
    'src/redisearch_rs/geo/Cargo.toml': 'name = "geo"\n',
    'src/redisearch_rs/geo/src/lib.rs': 'pub fn len() -> i32 { 0 }\n',
  });
  const plan = portPlan({
    module: ['src/geo.c', 'src/geo.h'],
    symbols: [
      { c: 'Geo_Free', retired: 'No production callers remain.' },
      { c: 'Geo_Len', rust: 'geo::len' },
    ],
    replacedTests: [],
    stages: { swap: { checks: [] } },
  });
  assert.deepEqual(await swap(plan, candidate), [
    'retired function Geo_Free is still exported in a generated header',
  ]);
  // A doc comment naming the retired function does not export it.
  const mentioned = await commit({ [header]: `/** Replaces Geo_Free. */\n${shim}` });
  assert.deepEqual(await swap(plan, mentioned), []);
});

test('a replacement named by its C symbol is defined by a Rust export of that name', async () => {
  const { commit, swap } = await repository();
  const ffi = 'src/redisearch_rs/c_entrypoint/offsets_ffi/src/lib.rs';
  const export_ = (name: string) =>
    `#[unsafe(no_mangle)]\npub unsafe extern "C" fn ${name}(r: *const R) -> I {\n    todo!()\n}\n`;
  const plan = portPlan({
    module: ['src/offsets.c'],
    symbols: [{ c: 'Offsets_Iterate', rust: 'Offsets_Iterate' }],
    replacedTests: [],
    stages: { swap: { checks: [] } },
  });
  const exported = await commit({
    [`${layout.headers}offsets_ffi.h`]: 'struct I Offsets_Iterate(const R *r);\n',
    'src/redisearch_rs/c_entrypoint/offsets_ffi/Cargo.toml': 'name = "offsets_ffi"\n',
    [ffi]: export_('Offsets_Iterate'),
  });
  assert.deepEqual(await swap(plan, exported), []);
  // A function of that name the crate does not export, or exports only to its tests, is not one.
  const missing = 'Offsets_Iterate, which replaces Offsets_Iterate, is not defined';
  const unexported = await commit({
    [ffi]: 'pub fn Offsets_Iterate() {}\n',
    'src/redisearch_rs/c_entrypoint/offsets_ffi/tests/exports.rs': export_('Offsets_Iterate'),
  });
  assert.deepEqual(await swap(plan, unexported), [missing]);
  const testOnly = await commit({
    [ffi]: `#[cfg(test)]\nmod tests {\n${export_('Offsets_Iterate')}}\n`,
  });
  assert.deepEqual(await swap(plan, testOnly), [missing]);
  const other = await commit({ [ffi]: export_('Offsets_IterateAll') });
  assert.deepEqual(await swap(plan, other), [missing]);
});

test('the swap deletes exactly the C tests the plan replaces, wherever else their names appear', async () => {
  const { commit, diff, swap } = await repository();
  const cpp = 'tests/cpptests/test_cpp_geo.cpp';
  const ctest = 'tests/ctests/test_geo.c';
  const base = await commit({
    [cpp]: 'TEST_F(GeoTest, units) {}\nTEST_F(GeoTest, radius) {}\nTEST_F(GeoTest, area) {}\n',
    [ctest]: 'TEST_MAIN({\n  TESTFUNC(testParse);\n});\n',
  });
  const plan = portPlan({
    module: [],
    symbols: [],
    replacedTests: [
      {
        path: cpp,
        name: 'GeoTest.units',
        by: { path: 'tests/pytests/test_geo.py', name: 'testUnits' },
      },
    ],
    stages: { swap: { checks: [] } },
  });
  const check = async (candidate: string) => swap(plan, candidate, await diff(base, candidate));
  assert.deepEqual(await check(base), [
    `${cpp}::GeoTest.units is still defined; the swap deletes it for tests/pytests/test_geo.py::testUnits`,
  ]);
  // A comment naming the deleted test, and a rewritten test, keep nothing defined or deleted.
  const replacing = await commit({
    [cpp]: 'TEST_F(GeoTest, radius) { /* unlike units */ }\nTEST_F(GeoTest, area) {}\n',
  });
  assert.deepEqual(await check(replacing), []);
  const unlisted = await commit({
    [cpp]: 'TEST_F(GeoTest, area) {}\n',
    [ctest]: 'TEST_MAIN({});\n',
  });
  assert.deepEqual(await check(unlisted), [
    `${cpp}::GeoTest.radius is deleted, but replacedTests does not name the test replacing it`,
    `${ctest}::testParse is deleted, but replacedTests does not name the test replacing it`,
  ]);
});

test('the swap may change the tests of the pure crate the Rust writes, and other crates, only', async () => {
  const { commit, diff, swap } = await repository();
  const geo = 'src/redisearch_rs/geo/';
  const bencher = 'src/redisearch_rs/geo_bencher/';
  const base = await commit({
    [`${geo}src/lib.rs`]: 'pub fn f() {}\n',
    [`${bencher}src/lib.rs`]: '',
  });
  const candidate = await commit({
    [`${geo}src/lib.rs`]: 'pub fn f() {}\npub fn g() {}\n',
    [`${geo}tests/units.rs`]: 'fn unknown_unit() {}\n',
    [`${bencher}src/lib.rs`]: 'pub fn bench() {}\n',
  });
  const plan = (checks: object[]) =>
    portPlan({
      module: [],
      symbols: [],
      replacedTests: [],
      contract: [
        {
          behavior: 'b',
          tests: [{ path: `${geo}tests/units.rs`, name: 'unknown_unit', stage: 'rust' }],
        },
      ],
      // Paths may divide the crate; its root is still the whole crate.
      stages: {
        rust: { paths: [`${geo}src/`, `${geo}tests/`, bencher] },
        swap: { checks: [checks] },
      },
    });
  const files = await diff(base, candidate);
  assert.deepEqual(
    await swap(plan([{ kind: 'mutants', command: 'cargo mutants' }]), candidate, files),
    [
      `swap changes the pure crate rust writes (${geo}src/lib.rs): move these changes into the rust commit, claim rust again, then rebase swap onto it`,
    ],
  );
  // The bencher is other Rust: it needs mutation testing, not a move.
  assert.deepEqual((await swap(plan([]), candidate, files)).slice(1), [
    `swap changes Rust outside its FFI crate (${bencher}src/lib.rs): add a mutants check`,
  ]);
});

test('a swap needs a mutants check only for Rust code it adds outside its FFI crate', async () => {
  const { commit, diff, swap } = await repository();
  const bencher = 'src/redisearch_rs/geo_bencher/';
  const base = await commit({
    [`${bencher}build.rs`]: 'fn main() {\n    build_utils::bind_foreign_c_symbols();\n}\n',
    [`${bencher}src/lib.rs`]: 'pub fn bench() {}\n',
  });
  const plan = portPlan({
    module: [],
    symbols: [],
    replacedTests: [],
    stages: { swap: { checks: [] } },
  });
  const check = async (candidate: string) => swap(plan, candidate, await diff(base, candidate));
  // Deleting a build script and linking a crate in give cargo mutants nothing to mutate.
  const linkage = await commit({
    [`${bencher}build.rs`]: '',
    [`${bencher}src/lib.rs`]:
      '// Links the exports.\nextern crate geo_ffi as _;\n#[expect(unused)]\nuse geo::Geo;\npub fn bench() {}\n',
  });
  assert.deepEqual(await check(linkage), []);
  const behavior = await commit({
    [`${bencher}src/lib.rs`]: 'extern crate geo_ffi as _;\npub fn bench() -> u32 {\n    1\n}\n',
  });
  assert.deepEqual(await check(behavior), [
    `swap changes Rust outside its FFI crate (${bencher}src/lib.rs): add a mutants check`,
  ]);
});

test('a plan made before replacedTests existed replaces no test', async () => {
  const { commit, swap } = await repository();
  const plan = portPlan({ module: [], symbols: [], stages: { swap: { checks: [] } } });
  assert.deepEqual(await swap(plan, await commit({ 'README.md': '' })), []);
  assert.match(describePortPlan(plan, 'swap'), /replaces\n\nNone\.$/);
});

test('only the swap deletes C tests', async () => {
  const { root, vcs, commit, diff } = await repository();
  const cpp = 'tests/cpptests/test_cpp_geo.cpp';
  const base = await commit({ [cpp]: 'TEST_F(GeoTest, units) {}\n' });
  const candidate = await commit({ [cpp]: '' });
  const plan = portPlan({ stages: { rust: { paths: ['tests/'] } } });
  const files = await diff(base, candidate);
  assert.deepEqual(
    await profile.checkClaim!({ root, vcs, plan, stage: 'rust', base, candidate, files }),
    [`${cpp}::GeoTest.units is deleted; only swap deletes C tests, as replacedTests`],
  );
});

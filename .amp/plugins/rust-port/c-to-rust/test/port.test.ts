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
import {
  checkPortPlan,
  cTests,
  FFI_DUTIES,
  describePortPlan,
  headerFunctions,
  type PortPlan,
} from '../port.ts';
import type { Plan } from '../../core/plan.ts';
import type { Vcs } from '../../core/ports.ts';
import { plan, profile } from '../../core/test/fakes.ts';

test('the declarations of a header are its functions, not its macros, types or comments', () => {
  const header = `/* NewGeoFilter(...) frees nothing */
/*
Fragments score(occurrence) by how often a term appears,
as in DB(lookup) of a whole document
*/
#define X(c, unused) GEO_##c,
typedef int (*Cb)(void);
  X(KM, "km")
GeoFilter *NewGeoFilter(double lon, double lat,
                        double radius);
// isWithinRadius(gf) in a comment
int isWithinRadius(const GeoFilter *gf, double d, double *distance);
static inline int helper(void) { return 0; }
extern const char *GEO_UNITS;
extern void GeoFilter_Free(GeoFilter *gf);
extern arrayof(int*) asm_sanitizer_allocs;
extern khash_t(cursors) *cursorsTable;
arrayof(char**) GetList_SuffixTrieMap(TrieMap *trie, rune *str);
arrayof(char **)
    TagIndex_GetSuffixMatches(const TagIndex *idx, const char *str);
RS_ENUM_BITWISE_HELPER(FieldSpecOptions)
KHASH_MAP_INIT_INT64(cursors, Cursor *);
static_assert(sizeof(GeoFilter) == 48, "layout");`;
  assert.deepEqual(headerFunctions(header), [
    'NewGeoFilter',
    'isWithinRadius',
    'GeoFilter_Free',
    'GetList_SuffixTrieMap',
    'TagIndex_GetSuffixMatches',
  ]);
});

const replaced = { path: 'b/test_geo.cpp', name: 'GeoTest.units', by: plan.contract[0].tests[0] };
const retired = { c: 'Geo_Free', retired: 'Only tests use it after the swap.' };
const p: Plan<PortPlan> = {
  ...plan,
  module: ['geo.c', 'geo.h'],
  symbols: [retired],
  replacedTests: [replaced],
};
const vcs = {
  readFileAt: async (_: string, path: string) =>
    path === 'geo.h'
      ? 'void Geo_Free(void);'
      : path === 'offsets.c'
        ? `int Offsets_Next(void);
int Acl_Check(int user);
static int step(void) { return 1; }
int Offsets_Next(void) {
  if (Acl_Check(step())) {
    return 1;
  }
  return 0;
}`
        : 'TEST_F(GeoTest, units) { radius(); }',
  listFiles: async () => [],
} as unknown as Vcs;
/** The fake plan's stages are `a`, writing the Rust in `a/`, then `b`, the swap in `b/`. */
const layout = {
  isPure: (path: string) => !path.startsWith('b/'),
  isTest: (path: string) => /(^|\/)tests\//.test(path),
};
const check = (plan: Plan<PortPlan>, recorded?: Plan<PortPlan>) =>
  checkPortPlan(plan, profile.stages, {
    root: '.',
    vcs,
    base: 'base',
    workspace: 'missing',
    layout,
    recorded,
  });
const errors = async (field: 'symbols' | 'replacedTests' | 'contract', value: unknown) =>
  (await check({ ...p, [field]: value } as Plan<PortPlan>)).filter((e) => e.startsWith(field));

test('every declared function needs a replacement or an explicit retirement reason', async () => {
  assert.deepEqual(await errors('symbols', [retired]), []);
  assert.match(describePortPlan(p, 'b'), /`Geo_Free`: retired — Only tests use it/);
  for (const symbol of [
    { c: 'Geo_Free' },
    { ...retired, retired: ' ' },
    { ...retired, rust: 'geo::free' },
  ])
    assert.deepEqual(await errors('symbols', [symbol]), [
      'symbols[0] needs c and exactly one of rust or a retired reason',
    ]);
  assert.deepEqual(await errors('symbols', [{ ...retired, c: 'Unknown' }]), [
    'symbols leaves out Geo_Free',
    'symbols names undeclared Unknown',
  ]);
});

test('a module declared by a shared header lists its sources, whose external functions it maps', async () => {
  const next = { c: 'Offsets_Next', rust: 'offsets::next' };
  const module = (module: unknown, symbols: PortPlan['symbols'] = [next]) =>
    check({ ...p, module, symbols } as Plan<PortPlan>).then((e) =>
      e.filter((e) => /^(module|symbols)/.test(e)),
    );
  assert.deepEqual(await module(['offsets.c']), []);
  // Static helpers and functions only declared, which another module defines, are not its own.
  for (const c of ['step', 'Acl_Check'])
    assert.deepEqual(await module(['offsets.c'], [next, { c, rust: 'offsets::other' }]), [
      `symbols names undeclared ${c}`,
    ]);
  // Its own header, when it has one, declares the module's functions.
  assert.deepEqual(await module(['offsets.c', 'geo.h'], [retired]), []);
  for (const invalid of [
    [],
    ['geo.h'],
    ['offsets.c', ''],
    ['offsets.c', 3],
    { sources: ['offsets.c'], headers: [] },
    undefined,
  ])
    assert.deepEqual(
      await module(invalid),
      ['module needs the C files being ported: its sources and any headers of its own'],
      JSON.stringify(invalid),
    );
});

test('contract behavior is tested in the pure crate the Rust stage writes, unless only the ABI shows it', async () => {
  const pure = { path: 'a/t.txt', name: 'pins', stage: 'a' };
  const missing = [
    'contract[0] needs a test cited at a in the pure crate it writes: the pure crate implements ' +
      `every behavior and the FFI crate may only ${FFI_DUTIES}; set boundary, with the reason, ` +
      'only when the C ABI alone can observe it',
  ];
  for (const tests of [[pure], [{ ...pure, path: 'b/ffi.rs', stage: 'b' }, pure]])
    assert.deepEqual(
      await errors('contract', [{ behavior: 'b', tests }]),
      [],
      JSON.stringify(tests),
    );
  for (const tests of [
    [{ ...pure, stage: 'b' }],
    [{ ...pure, path: 'b/ffi.rs' }],
    // Pure, but another crate than the one the Rust stage writes.
    [{ ...pure, path: 'c/other.rs' }],
  ])
    assert.deepEqual(
      await errors('contract', [{ behavior: 'b', tests }]),
      missing,
      JSON.stringify(tests),
    );
  const ffi = [{ path: 'b/ffi.rs', name: 'frees', stage: 'b' }];
  assert.deepEqual(
    await errors('contract', [{ behavior: 'b', tests: ffi, boundary: 'C frees the token.' }]),
    [],
  );
  for (const boundary of [' ', null, true])
    assert.deepEqual(await errors('contract', [{ behavior: 'b', tests: ffi, boundary }]), [
      'contract[0] boundary needs the reason only the C ABI can observe it',
    ]);
});

test('an amendment is held to the pure-crate rule only for the contract items it changes', async () => {
  const kept = { behavior: 'kept', tests: [{ path: 'b/ffi.rs', name: 'frees', stage: 'b' }] };
  const recorded = { ...p, contract: [kept] };
  const contract = (plan: Plan<PortPlan>, before?: Plan<PortPlan>) =>
    check(plan, before).then((e) => e.filter((x) => x.startsWith('contract')));
  assert.deepEqual(await contract(recorded, recorded), []);
  assert.equal((await contract(recorded)).length, 1);
  // Moving the crate the Rust stage writes re-checks kept items: their tests may be outside it.
  const pure = { behavior: 'pure', tests: [{ path: 'a/t.txt', name: 'pins', stage: 'a' }] };
  const before = { ...p, contract: [pure] };
  const moved = { ...before, stages: { ...p.stages, a: { ...p.stages.a, paths: ['a/new/'] } } };
  assert.deepEqual(await contract(moved, before), [
    'contract[0] needs a test cited at a in the pure crate it writes: the pure crate implements ' +
      `every behavior and the FFI crate may only ${FFI_DUTIES}; set boundary, with the reason, ` +
      'only when the C ABI alone can observe it',
  ]);
  const changed = { ...kept, behavior: 'changed' };
  assert.deepEqual(
    (await contract({ ...p, contract: [kept, changed] }, recorded)).map((e) => e.split(':')[0]),
    ['contract[1] needs a test cited at a in the pure crate it writes'],
  );
});

test('the swap may list only the tests of the pure crate the Rust stage writes', async () => {
  const swapPaths = (paths: string[]) => ({
    ...p,
    replacedTests: [],
    stages: { ...p.stages, b: { ...p.stages.b, paths } },
  });
  const misplaced = (plan: Plan<PortPlan>, recorded?: Plan<PortPlan>) =>
    check(plan, recorded).then((e) => e.filter((x) => x.startsWith('b paths')));
  assert.deepEqual(await misplaced(swapPaths(['b/', 'a/tests/'])), []);
  assert.deepEqual(await misplaced(swapPaths(['b/', 'a/src/', 'a/'])), [
    'b paths include a/src/, in the pure crate a/ that a writes: the b may change only its tests and benches; change the rest in a',
    'b paths include a/, in the pure crate a/ that a writes: the b may change only its tests and benches; change the rest in a',
  ]);
  // A plan recorded before the rule keeps its swap paths until an amendment changes them.
  const recorded = swapPaths(['b/', 'a/']);
  assert.deepEqual(await misplaced(recorded, recorded), []);
  assert.equal((await misplaced(swapPaths(['b/', 'a/', 'c/']), recorded)).length, 1);
  // A Rust stage listing parts of a Cargo crate still writes the whole crate.
  const split = {
    ...p,
    replacedTests: [],
    contract: [{ behavior: 'b', tests: [{ path: 'a/tests/t.rs', name: 'pins', stage: 'a' }] }],
    stages: {
      a: { ...p.stages.a, paths: ['a/src/', 'a/tests/'] },
      b: { ...p.stages.b, paths: ['b/', 'a/tests/', 'a/src/'] },
    },
  };
  assert.deepEqual(await misplaced(split), [
    'b paths include a/src/, in the pure crate a/ that a writes: the b may change only its tests and benches; change the rest in a',
  ]);
});

test('a replaced C test is on the base branch, in the swap paths, and covered by a cited test', async () => {
  assert.deepEqual(await errors('replacedTests', [replaced]), []);
  assert.match(
    describePortPlan(p, 'b'),
    /`b\/test_geo\.cpp::GeoTest\.units`: by `a\/t\.txt::pins`/,
  );
  assert.match(describePortPlan({ ...p, replacedTests: [] }, 'b'), /replaces\n\nNone\.$/);
  assert.deepEqual(await errors('replacedTests', undefined), [
    'replacedTests is required, even if empty',
  ]);
  for (const r of [
    { ...replaced, name: ' ' },
    { ...replaced, by: { path: 'a/t.txt', name: 'uncited' } },
    { path: replaced.path, name: replaced.name },
  ])
    assert.deepEqual(await errors('replacedTests', [r]), [
      'replacedTests[0] needs path, name and by, a test the contract or divergences cite',
    ]);
  assert.deepEqual(await errors('replacedTests', [{ ...replaced, path: 'tests/test_geo.cpp' }]), [
    'replacedTests[0]: b may not change tests/test_geo.cpp; add it to its paths',
  ]);
  for (const name of ['GeoTest.radius', 'OtherTest.units'])
    assert.deepEqual(await errors('replacedTests', [{ ...replaced, name }]), [
      `replacedTests names b/test_geo.cpp::${name}, which main lacks`,
    ]);
});

test('a C test is its gtest declaration or TESTFUNC registration, not a mention', () => {
  const text = `// GeoTest.units and testOld are gone
TEST_F(GeoTest, units) {}
TYPED_TEST(Typed, sizes) {}
TEST_P( Param , each ) {}
TYPED_TEST_P(TypedP, grows) {}
TEST(Plain, works) {}
int testParse() { return 0; }
TEST_MAIN({
  TESTFUNC(testParse);
});
MU_RUN_TEST(test_chan);`;
  assert.deepEqual(cTests(text), [
    'GeoTest.units',
    'Typed.sizes',
    'Param.each',
    'TypedP.grows',
    'Plain.works',
    'testParse',
    'test_chan',
  ]);
});

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

/** What a port of a C module to Rust adds: plan fields, the swap's completeness, its reviewers. */
import { readFile } from 'node:fs/promises';
import { isDeepStrictEqual } from 'node:util';
import { join } from 'node:path';
import { filesOutside, type FileChange } from '../core/diff.ts';
import { citedTests, type Plan, type Test } from '../core/plan.ts';
import type { Profile, Stage, Vcs } from '../core/ports.ts';
import type { Reviewer } from '../core/review.ts';
import { benchFilter, multiCratePaths, missingCargoTools } from './cargo.ts';
import {
  blockBodies,
  namedForArtifact,
  withoutLiterals,
  withoutTests,
  type Layout,
} from './rust.ts';

const SOURCES = /\.(c|h|cpp|cc|hpp|rs)$/;
const C_TESTS = /\.(c|cpp|cc)$/;

/** What a port's FFI crate may do; anything else is behavior, which belongs in the pure crate. */
export const FFI_DUTIES =
  'convert between C and Rust types, errors and status codes included, check pointers, read ' +
  'globals and configuration to pass them as arguments, own and free resources, hold a ' +
  'pure-crate value between callbacks, and write outputs';

export interface PortPlan {
  /** The C files being ported; the swap deletes them, headers included. */
  module: string[];
  /** Each header function is replaced by Rust or retired with a reason shown on the PR. */
  symbols: ({ c: string } & (
    | { rust: string; retired?: never }
    | { retired: string; rust?: never }
  ))[];
  /** C and C++ tests the swap deletes, each with the test the plan cites that covers it instead. */
  replacedTests: { path: string; name: string; by: Pick<Test, 'path' | 'name'> }[];
}

/** A crate's root, before the first `src`, `tests` or `benches` directory Cargo looks for. */
const CRATE_ROOT = /^(.*?\/)(?:src|tests|benches)\//;

/**
 * The root directories of the pure crate the `rust` stage writes: the crates of the pure contract
 * tests cited at it within its paths, however finely those paths divide the crate. Benchers and
 * other crates it changes are not that crate.
 */
export function pureCrateDirs(
  plan: Plan<PortPlan>,
  rust: Stage,
  layout: Pick<Layout, 'isPure'>,
): string[] {
  const paths = plan.stages[rust]?.paths ?? [];
  const roots = (plan.contract ?? [])
    .flatMap((c) => c?.tests ?? [])
    .filter(
      (t) =>
        t?.stage === rust && layout.isPure(t.path ?? '') && !filesOutside([t.path], paths).length,
    )
    // A test outside Cargo's layout stands for the directory holding it.
    .map((t) => CRATE_ROOT.exec(t.path)?.[1] ?? t.path.replace(/[^/]*$/, ''));
  return [...new Set(roots)];
}

/**
 * The prototypes in C code: a name with a return type before it, either type words or a macro
 * call on the same line such as `arrayof(char**)`, and the code from its opening parenthesis.
 * Column-zero macro calls such as `KHASH_MAP_INIT_INT64(...)` have none, and comments, typedefs
 * and static functions are skipped.
 */
function prototypes(text: string) {
  // Comments become blank space, keeping lines, so prose in them never reads as a prototype.
  // `extern` is dropped, so a variable typed by a macro call, `extern arrayof(int*) x;`, does
  // not read as a function named for its macro.
  const code = text
    .replace(/\/\*[\s\S]*?\*\//g, (c) => c.replace(/[^\n]/g, ' '))
    .replace(/\/\/[^\n]*/g, '')
    .replace(/^extern\s+/gm, '');
  const pattern =
    /^(?!typedef\b|static\b|#|\/\/|\/?\*|\s)(?:\w+\([^()]*\)(?:[ \t]*|[ \t]*\n[ \t]+)|(?:[\w*]+[\s*]+)+)(\w+)\s*\(/gm;
  return [...code.matchAll(pattern)].map((m) => ({
    name: m[1],
    rest: code.slice(m.index + m[0].length - 1),
  }));
}

/** Functions a C header declares. */
export const headerFunctions = (header: string): string[] => prototypes(header).map((p) => p.name);

/**
 * Functions a C source defines with external linkage: prototypes whose parameter list a body
 * follows. A forward declaration of a function defined elsewhere is not one of them.
 */
export function sourceFunctions(source: string): string[] {
  const defined = ({ rest }: { rest: string }) => {
    let depth = 0;
    for (const [i, c] of [...rest].entries()) {
      depth += c === '(' ? 1 : c === ')' ? -1 : 0;
      if (!depth) return /^\s*\{/.test(rest.slice(i + 1));
    }
    return false;
  };
  return [
    ...new Set(
      prototypes(source)
        .filter(defined)
        .map((p) => p.name),
    ),
  ];
}

/**
 * Tests a C or C++ file defines: gtest's `TEST`, `TEST_F`, `TEST_P`, `TYPED_TEST` and
 * `TYPED_TEST_P` as `Suite.name`, and a C test by the function its `TESTFUNC` or minunit's
 * `MU_RUN_TEST` registers. Mentions of a name in comments or other tests are not definitions.
 */
export function cTests(text: string): string[] {
  const gtest = /^\s*(?:TYPED_TEST(?:_P)?|TEST(?:_[FP])?)\(\s*(\w+)\s*,\s*(\w+)\s*\)/gm;
  const ctest = /^\s*(?:TESTFUNC|MU_RUN_TEST)\(\s*(\w+)\s*\)/gm;
  return [
    ...[...text.matchAll(gtest)].map((m) => `${m[1]}.${m[2]}`),
    ...[...text.matchAll(ctest)].map((m) => m[1]),
  ];
}

/**
 * What a port's plan gets wrong: a module without sources, symbols missing or invented against
 * its headers on the base branch, or its sources when it has no headers of its own, replaced
 * tests the base branch lacks, outside the swap's paths or covered by no cited test, contract
 * behavior the pure crate does not implement by the Rust stage, tests named for their artifact,
 * filtered benchmarks, missing Cargo tools, and paths spanning several crates.
 */
export async function checkPortPlan(
  plan: Plan<PortPlan>,
  stages: Profile<PortPlan>['stages'],
  o: {
    root: string;
    vcs: Vcs;
    base: string;
    workspace: string;
    layout: Pick<Layout, 'isPure' | 'isTest'>;
    recorded?: Plan<PortPlan>;
  },
): Promise<string[]> {
  const errors: string[] = [];
  const nonblank = (v: unknown) => typeof v === 'string' && v.trim();
  // A module whose functions a shared header declares lists only its sources: the swap deletes
  // the module, and the shared header stays.
  if (
    !Array.isArray(plan.module) ||
    !plan.module.every(nonblank) ||
    !plan.module.some((p) => p.endsWith('.c'))
  )
    errors.push('module needs the C files being ported: its sources and any headers of its own');
  if (!plan.symbols?.length) errors.push('symbols needs every function the module declares');
  for (const [i, s] of (plan.symbols ?? []).entries())
    if (
      !nonblank(s?.c) ||
      !nonblank(s?.rust ?? s?.retired) ||
      (s?.rust !== undefined && s?.retired !== undefined)
    )
      errors.push(`symbols[${i}] needs c and exactly one of rust or a retired reason`);
  const swap = stages.at(-1)!.name;
  const cited = citedTests(plan, swap);
  if (!Array.isArray(plan.replacedTests)) errors.push('replacedTests is required, even if empty');
  for (const [i, r] of (plan.replacedTests ?? []).entries()) {
    if (
      !nonblank(r?.path) ||
      !nonblank(r?.name) ||
      !cited.some((t) => t.path === r?.by?.path && t.name === r?.by?.name)
    )
      errors.push(
        `replacedTests[${i}] needs path, name and by, a test the contract or divergences cite`,
      );
    else if (filesOutside([r.path], plan.stages[swap]?.paths ?? []).length)
      errors.push(`replacedTests[${i}]: ${swap} may not change ${r.path}; add it to its paths`);
  }
  // The stage before the swap writes the Rust; the swap only exports it. A behavior is therefore
  // implemented, and tested, in the pure crate that stage writes, unless only the C ABI can
  // observe it. Items an amendment leaves unchanged were admitted under the rules of their time,
  // unless it moves the crate the Rust stage writes, which their tests may no longer be in.
  const rust = stages.at(-2)?.name;
  const rustPaths = (rust && plan.stages[rust]?.paths) || [];
  const sameCrate =
    rust !== undefined && isDeepStrictEqual(o.recorded?.stages?.[rust]?.paths, rustPaths);
  for (const [i, c] of (plan.contract ?? []).entries()) {
    if (!rust || (sameCrate && o.recorded?.contract?.some((r) => isDeepStrictEqual(r, c))))
      continue;
    if (c?.boundary !== undefined) {
      if (!nonblank(c.boundary))
        errors.push(`contract[${i}] boundary needs the reason only the C ABI can observe it`);
      continue;
    }
    const inPureCrate = (t: Test) =>
      t?.stage === rust &&
      o.layout.isPure(t.path ?? '') &&
      !filesOutside([t.path], rustPaths).length;
    if (!c?.tests?.some(inPureCrate))
      errors.push(
        `contract[${i}] needs a test cited at ${rust} in the pure crate it writes: the pure ` +
          `crate implements every behavior and the FFI crate may only ${FFI_DUTIES}; set ` +
          'boundary, with the reason, only when the C ABI alone can observe it',
      );
  }
  // The swap only exports the pure crate, so it may change that crate's tests and benches and
  // nothing else of it. A plan already recorded so keeps its swap paths until it amends them.
  const swapPaths = plan.stages[swap]?.paths ?? [];
  const keptSwap = sameCrate && isDeepStrictEqual(o.recorded?.stages?.[swap]?.paths, swapPaths);
  if (rust && !keptSwap) {
    const crates = pureCrateDirs(plan, rust, o.layout);
    for (const path of swapPaths) {
      const dir = path.replace(/\/*$/, '/');
      const crate = crates.find(
        (c) => c.startsWith(dir) || (dir.startsWith(c) && !o.layout.isTest(dir)),
      );
      if (crate)
        errors.push(
          `${swap} paths include ${path}, in the pure crate ${crate} that ${rust} writes: ` +
            `the ${swap} may change only its tests and benches; change the rest in ${rust}`,
        );
    }
  }
  for (const t of cited.filter((t) => namedForArtifact(t.name)))
    errors.push(
      `${t.path}::${t.name} is named for its artifact; name it for the behavior it asserts`,
    );
  for (const { name } of stages) {
    const filter = benchFilter(
      plan.stages[name].checks.flat().find((c) => c.kind === 'bench')?.command ?? '',
    );
    if (filter) errors.push(`${name} bench check filters the benchmarks (${filter}); run them all`);
  }
  if (errors.length) return errors;

  errors.push(...(await missingCargoTools(o.root, o.workspace)));
  // Without headers of its own, the module's functions are those its sources define externally.
  const declared = new Set<string>();
  const headers = plan.module.filter((p) => p.endsWith('.h'));
  for (const path of headers.length ? headers : plan.module.filter((p) => p.endsWith('.c'))) {
    const text = await o.vcs.readFileAt(o.base, path);
    if (text === undefined) errors.push(`${path} is not on ${plan.baseBranch}`);
    else
      for (const name of (headers.length ? headerFunctions : sourceFunctions)(text))
        declared.add(name);
  }
  const mapped = new Set(plan.symbols.map((s) => s.c));
  const unmapped = [...declared].filter((name) => !mapped.has(name));
  const unknown = [...mapped].filter((name) => !declared.has(name));
  if (unmapped.length) errors.push(`symbols leaves out ${unmapped.join(', ')}`);
  if (unknown.length) errors.push(`symbols names undeclared ${unknown.join(', ')}`);
  for (const r of plan.replacedTests) {
    const text = await o.vcs.readFileAt(o.base, r.path);
    if (text === undefined || !cTests(text).includes(r.name))
      errors.push(`replacedTests names ${r.path}::${r.name}, which ${plan.baseBranch} lacks`);
  }
  const files = await o.vcs.listFiles(o.base);
  for (const { name } of stages) errors.push(...multiCratePaths(plan.stages[name].paths, files));
  return errors;
}

/** The plan's symbols as reviewers and PRs read them. */
export const describePortPlan = (
  plan: Plan<PortPlan>,
  swap: Stage,
) => `### What replaces each C function

The C being ported, ${plan.module.map((p) => `\`${p}\``).join(', ')}, is in the working tree until \`${swap}\` deletes it.

${plan.symbols.map((s) => `- \`${s.c}\`: ${s.retired !== undefined ? `retired — ${s.retired}` : `\`${s.rust}\``}`).join('\n')}

### C tests the swap replaces

${(plan.replacedTests ?? []).map((r) => `- \`${r.path}::${r.name}\`: by \`${r.by.path}::${r.by.name}\``).join('\n') || 'None.'}`;

/**
 * What the swap leaves undone: a Rust replacement or generated export missing, a module file or
 * replaced test left, a C test deleted that the plan does not replace, an export no production
 * code calls, production code of the pure crate the stage before it writes, or other Rust outside
 * the FFI crate without a mutants check.
 * A C definition left elsewhere fails to link against the Rust export of its name. The candidate
 * is the clean checkout at `root`, and `base` the revision the swap starts from.
 */
export async function checkSwap(
  layout: Layout,
  o: {
    root: string;
    vcs: Vcs;
    plan: Plan<PortPlan>;
    stage: Stage;
    /** The stage before the swap, which writes the pure crate. */
    rust: Stage;
    base: string;
    candidate: string;
    files: FileChange[];
  },
): Promise<string[]> {
  const problems: string[] = [];
  const tracked = await o.vcs.listFiles(o.candidate);
  const read = fileReader(o.root);
  // The stage before the swap writes the pure crate, which reviewers of that PR expect to read in
  // full; the swap only exports it, so it may change the crate's tests and benches alone.
  const crates = pureCrateDirs(o.plan, o.rust, layout);
  const changed = o.files.map((f) => f.path).filter((f) => !layout.isTest(f));
  const misplaced = changed.filter((f) => crates.some((c) => f.startsWith(c)));
  if (misplaced.length)
    problems.push(
      `${o.stage} changes the pure crate ${o.rust} writes (${misplaced.join(', ')}): move these ` +
        `changes into the ${o.rust} commit, claim ${o.rust} again, then rebase ${o.stage} onto it`,
    );
  // Exports are not mutation candidates, but other Rust the swap adds is. Deleted lines, imports
  // and linkage, such as a removed build script or an `extern crate`, give it nothing to mutate.
  const pure = o.files
    .filter((f) => changed.includes(f.path) && layout.isPure(f.path) && addsCode(f.added))
    .map((f) => f.path)
    .filter((f) => !misplaced.includes(f));
  if (pure.length && !o.plan.stages[o.stage].checks.flat().some((c) => c.kind === 'mutants'))
    problems.push(
      `${o.stage} changes Rust outside its FFI crate (${pure.join(', ')}): add a mutants check`,
    );
  const headers = tracked.filter((f) => f.startsWith(layout.headers));
  // A retired function counts as exported only where declared, not where a comment names it.
  const declared = new Set<string>();
  for (const f of headers) for (const name of headerFunctions(await read(f))) declared.add(name);
  for (const s of o.plan.symbols) {
    if (s.retired !== undefined) {
      if (declared.has(s.c))
        problems.push(`retired function ${s.c} is still exported in a generated header`);
      continue;
    }
    if (!(await definesRust(layout, tracked, read, s.rust)))
      problems.push(`${s.rust}, which replaces ${s.c}, is not defined`);
    // A replacement may be kept as a static inline shim or a macro, which declare no function.
    if (!(await filesMatching(headers, read, wholeWord(s.c))).length)
      problems.push(`no generated header exports ${s.c}`);
  }
  for (const path of o.plan.module)
    if (tracked.includes(path))
      problems.push(`${path} still exists; the swap deletes the module, headers included`);
  // A plan made before replacedTests existed replaces none.
  const replaced = o.plan.replacedTests ?? [];
  for (const r of replaced)
    if (tracked.includes(r.path) && cTests(await read(r.path)).includes(r.name))
      problems.push(
        `${r.path}::${r.name} is still defined; the swap deletes it for ${r.by.path}::${r.by.name}`,
      );
  for (const t of deletedCTests(layout, o.files))
    if (!replaced.some((r) => r.path === t.path && r.name === t.name))
      problems.push(
        `${t.path}::${t.name} is deleted, but replacedTests does not name the test replacing it`,
      );
  for (const name of await orphanedExports(
    layout,
    o.files,
    tracked,
    read,
    async (path) => (await o.vcs.readFileAt(o.base, path)) ?? '',
  ))
    problems.push(
      `${name} is exported, but no production code calls it: delete it, and point any test ` +
        'that calls it at the Rust API',
    );
  return problems;
}

/**
 * Whether added Rust lines hold anything but comments, attributes, `use`, `extern crate` and
 * `mod` declarations: code cargo mutants could mutate. A macro call counts, since it may expand
 * to code.
 */
function addsCode(added: string[]): boolean {
  const rest = added
    .join('\n')
    .replace(/\/\*[\s\S]*?\*\/|\/\/[^\n]*/g, '')
    .replace(/#!?\[[^\]]*\]/g, '')
    .replace(/\b(pub(\([^)]*\))?\s+)?(use|extern\s+crate)\b[^;]*;|\bmod\s+\w+\s*;/g, '');
  return /\S/.test(rest);
}

/**
 * The C and C++ tests a diff deletes: definitions it removes and does not add back, as a
 * rewritten one would be. Only the swap may delete them, each listed in `replacedTests`.
 */
export function deletedCTests(layout: Layout, files: FileChange[]) {
  return files
    .filter((f) => layout.isTest(f.path) && C_TESTS.test(f.path))
    .flatMap((f) => {
      const added = new Set(cTests(f.added.join('\n')));
      return cTests(f.removed.join('\n'))
        .filter((name) => !added.has(name))
        .map((name) => ({ path: f.path, name }));
    });
}

type Read = (path: string) => Promise<string>;

/** Reads files of the checkout at `root` once each. */
export function fileReader(root: string): Read {
  const texts = new Map<string, Promise<string>>();
  const load = (path: string) => readFile(join(root, path), 'utf8').catch(() => '');
  return (path) => {
    if (!texts.has(path)) texts.set(path, load(path));
    return texts.get(path)!;
  };
}

const wholeWord = (pattern: string) => new RegExp(`(?<!\\w)(?:${pattern})(?!\\w)`);

async function filesMatching(paths: string[], read: Read, pattern: RegExp) {
  const hits = [];
  for (const path of paths) if (pattern.test(await read(path))) hits.push(path);
  return hits;
}

/**
 * Whether the crate a Rust path starts with defines each item after it, so `geo::RadiusFilter::new`
 * needs `fn new` in a file of the `geo` crate that implements `RadiusFilter`, not any `fn new`.
 * A bare name is the C symbol it replaces, which production Rust of the workspace exports.
 */
async function definesRust(layout: Layout, tracked: string[], read: Read, path: string) {
  const [crate, ...items] = path.split('::');
  if (!items.length) {
    const exported = new RegExp(`#\\[(unsafe\\()?no_mangle\\)?\\][^{;]*?\\bfn\\s+${crate}\\b`);
    for (const f of tracked)
      if (f.startsWith(layout.workspace) && f.endsWith('.rs') && !layout.isTest(f))
        if (exported.test(withoutTests(await read(f)))) return true;
    return false;
  }
  const manifests = tracked.filter(
    (f) => f.startsWith(layout.workspace) && f.endsWith('Cargo.toml'),
  );
  const [manifest] = await filesMatching(manifests, read, new RegExp(`^name = "${crate}"`, 'm'));
  if (!manifest) return false;
  const dir = manifest.replace(/Cargo\.toml$/, '');
  const inCrate = tracked.filter((f) => f.startsWith(dir));
  const files = (pattern: string) => filesMatching(inCrate, read, wholeWord(pattern));
  for (const item of items.slice(0, -1))
    if (!(await files(`(struct|enum|trait|type|mod) ${item}`)).length) return false;
  const [owner, item] = [items.at(-2), items.at(-1)!];
  const defs = await files(`(fn|struct|enum|trait|type|const|static|mod) ${item}`);
  if (!owner) return defs.length > 0;
  // A method lives in an impl block of its type; a function in its module's file or block.
  const header = new RegExp(
    `^\\s*(impl\\b[^{;]*\\b${owner}\\b[^{;]*|(pub(\\([^)]*\\))?\\s+)?mod\\s+${owner}\\s*)\\{`,
    'gm',
  );
  const defined = new RegExp(`\\b(fn|const|type|struct|enum)\\s+${item}\\b`);
  for (const hit of defs) {
    if (hit.endsWith(`/${owner}.rs`) || hit.endsWith(`/${owner}/mod.rs`)) return true;
    if (blockBodies(await read(hit), header).some((b) => defined.test(b))) return true;
  }
  return false;
}

/**
 * C ABI exports without a production caller: those the stage adds, and those whose caller it
 * deleted, that no C or Rust code outside tests, generated headers and comments mentions. An
 * export only tests call keeps C ABI alive for nothing; its tests belong on the Rust API.
 * `readBase` reads a file as the stage found it, `read` as the stage leaves it.
 */
export async function orphanedExports(
  layout: Layout,
  files: FileChange[],
  tracked: string[],
  read: Read,
  readBase: Read,
): Promise<string[]> {
  // A name in a comment or string is no caller, nor is one in a string an export: test fixtures
  // quote Rust that exports nothing. Whole files are read, not the diff's lines: removed lines
  // apart from their context can open a comment or string that swallows a deleted call.
  const EXPORT = /#\[unsafe\(no_mangle\)\][^{;]*?\bfn\s+(\w+)/g;
  // Production code, as callers are counted: a call moved into a test is a caller lost.
  const production = (path: string, text: string) =>
    layout.isTest(path) ? '' : withoutLiterals(path.endsWith('.rs') ? withoutTests(text) : text);
  const counts = (text: string) => {
    const n = new Map<string, number>();
    for (const name of text.match(/\w+/g) ?? []) n.set(name, (n.get(name) ?? 0) + 1);
    return n;
  };
  const exports = (text: string) => new Set([...text.matchAll(EXPORT)].map((m) => m[1]));
  const touched = new Set<string>();
  for (const f of files) {
    const before = production(f.oldPath ?? f.path, await readBase(f.oldPath ?? f.path));
    const after = production(f.path, await read(f.path));
    // A name the stage leaves fewer production mentions of lost a caller here.
    const left = counts(after);
    for (const [name, n] of counts(before)) if (n > (left.get(name) ?? 0)) touched.add(name);
    const had = exports(before);
    for (const name of exports(after)) if (!had.has(name)) touched.add(name);
  }
  const exported = new Set<string>();
  for (const path of tracked.filter((f) => f.endsWith('.rs') && !layout.isTest(f)))
    for (const [, fn] of withoutLiterals(withoutTests(await read(path))).matchAll(EXPORT))
      if (touched.has(fn)) exported.add(fn);
  const callers = tracked.filter(
    (f) => SOURCES.test(f) && !f.startsWith(layout.headers) && !layout.isTest(f),
  );
  const result = [];
  for (const name of exported) {
    const named = wholeWord(name);
    const call = (line: string) =>
      named.test(line) && !/^(\/\/|\/?\*)/.test(line.trim()) && !/\bfn\s/.test(line);
    let used = false;
    for (const path of await filesMatching(callers, read, named)) {
      const text = await read(path);
      // A Rust file's own `#[cfg(test)]` items are tests too.
      used ||= (path.endsWith('.rs') ? withoutTests(text) : text).split('\n').some(call);
    }
    if (!used) result.push(name);
  }
  return result;
}

/**
 * The reviewers of the `stages` that write Rust: correctness against the plan, and idiomatic Rust
 * checked against `guides` rule by rule, citing `ruleFiles`. Before any stage is built, each
 * challenges the plan's ownership boundaries, which a stage review against the plan would
 * otherwise take as given.
 */
export const portReviewers = (guides: string, ruleFiles: string, stages: Stage[]): Reviewer[] => [
  {
    name: 'Correctness',
    stages,
    fresh: [stages.at(-1)!],
    instructions: `Review correctness against the plan: its contract, its divergences from C, what
replaces each C function, the stage's deliverable and the recorded interfaces. C behavior the
contract does not list may change, provided the plan lists the divergence.
Look for inputs or states that break a contract item, behave differently from C without a
listed divergence, crash on user input or are undefined behavior; for a deliverable that is
incomplete or departs from the recorded interfaces; and for build scripts, lint exclusions and
CI paths the change breaks. Prove each behavior defect with a failing test as its repro.
Check that each contract item has tests named for the behavior they assert, and that an item
holding over a range of inputs, such as a conversion, a bound or an ordering, has a property
test over generated inputs rather than a few hand-picked values; cite the repository rule.
Audit every panic the safe API can reach: \`assert!\`, \`expect\`, \`unwrap\`, indexing, and calls
into helpers that panic. For each, find a value a constructor or parser accepts that reaches it;
a panic on an accepted value is a crash, and its repro is a test calling the method with it.
At the FFI boundary, check every pointer for three things separately, because one does not imply
another: initialization (writable memory may be uninitialized, so write through the raw pointer
instead of making a reference to it), aliasing (no reference may overlap another live one or
outlive what it points to), and ownership (who frees it, with which allocator, exactly once).`,
    plan: `Challenge who owns what across the C boundary:
- Every foreign resource the Rust holds, such as a C allocation or a handle a C library creates
  and deletes: which Rust type owns it, so that its Drop releases it exactly once on every path,
  a panic unwinding through the caller included. Creating and deleting it by hand at call sites,
  or leaving its owner to a later stage while earlier code already holds it, is a finding.
- Every API that takes or returns C strings or buffers: it exposes the logical length, terminator
  excluded, so no caller subtracts one. A slice or length that includes the NUL is a finding.`,
  },
  {
    name: 'Idiomatic Rust',
    stages,
    instructions: `Review only the Rust: idiomatic, small, readable code, documentation and tests.
Make two passes. First bugs and bloat, which matter most: look hardest for code the stage does
not need, and give each such finding a deletion patch. Then design and house style: go through
${guides}, checking the diff against each rule rather than waiting for one to stand out. Cite the
line of the rule a finding breaks, in ${ruleFiles}. Matters of taste cite no rule.
A property test must state an invariant the implementation does not spell out, such as a round
trip, an ordering, or agreement with a simpler model. One that restates the implementation's
expression proves nothing: give it a deletion patch.
The FFI crate may only ${FFI_DUTIES}. Any other branch, loop or computed value there is behavior
in the wrong crate: name the pure-crate function it belongs in. FFI tests that assert such
behavior through the C callbacks move with it.`,
    plan: `Challenge where the code will live:
- Benchmarks, tests and production use one reusable, safe implementation. A benchmark or test
  that sets up the C or a foreign resource by hand, with its own unsafe calls, duplicates what
  production needs and leaves the production path untested: a finding.
- Behavior lives in the pure crate. For each contract item, name the pure-crate function that
  implements it. The FFI crate may only ${FFI_DUTIES}. A plan that gives the FFI crate a decision
  on options, thresholds or data, other state such as counters or cursors, or calls into another
  crate's logic, is a finding, even when \`structure\` or \`interfaces\` assigns it there. So is a
  \`boundary\` contract item whose behavior a pure-crate test could observe.
- Creating, calling and releasing C lives in one safe wrapper at the C boundary. Moving ownership
  into the pure crate, or a trait with a single implementation standing in for a backend, is a
  finding: use the concrete type.
- Every deferral, something a stage leaves to a later one, says why it cannot be done earlier,
  and the PR body of the stage that defers it names what is deferred and to which stage. An
  unjustified deferral, or one a PR body hides, is a finding.`,
  },
];

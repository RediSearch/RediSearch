/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

/** Everything specific to RediSearch: its layout, checks, CI and house rules. */
import { existsSync } from 'node:fs';
import { availableParallelism } from 'node:os';
import { join } from 'node:path';
import type { CI } from '../core/github.ts';
import type { Rule } from '../core/gates.ts';
import type { Profile } from '../core/ports.ts';
import type { Reviewer } from '../core/review.ts';
import { multiCratePaths, cargoJudges, isTestCommand } from '../c-to-rust/cargo.ts';
import { judgeCoverage } from '../c-to-rust/coverage.ts';
import {
  describePortPlan,
  checkPortPlan,
  portReviewers,
  checkSwap,
  deletedCTests,
  type PortPlan,
} from '../c-to-rust/port.ts';
import {
  artifactNamedTests,
  rustHouseRules,
  countMatches,
  miriExclusionNote,
  withoutLiterals,
  withoutTests,
  type Layout,
} from '../c-to-rust/rust.ts';

/** The Cargo workspace the Rust lives in. */
const WORKSPACE = 'src/redisearch_rs/';
const RULE_FILES = '`.skills/`, CLAUDE.md or AGENTS.md';
/** What the Idiomatic Rust reviewer goes through rule by rule. */
const GUIDES =
  'the generated-code smells and the house rules in .skills/rust-review row by row, and ' +
  '.skills/rust-tests-guidelines and .skills/rust-docs-guidelines';
/** How much slower than C, in percent, Rust may be in any benchmark. */
const SLOWDOWN_PERCENT = 5;
/** Where `./build.sh RUN_PYTEST COV=1` writes the flow tests' lcov tracefile. */
const FLOW_COVERAGE = 'bin/flow_standalone.info';
/** What makes a flow test run measure coverage. */
const COVERAGE_RUN = /(^|\s)COV=1(\s|$)/i;
/** What makes a flow test run cover part of the suite; build.sh reads arguments in any case. */
const SUBSET_RUN = /(^|\s)(TEST=|QUICK=1(\s|$))/i;
const FLOW_RUN = /\bRUN_PYTEST\b/i;
const SELECTED_RUN = /(^|\s)TEST=/i;
/** Whichever nightly rustup has, which may lack Miri, instead of the one `.rust-nightly` pins. */
const UNPINNED_NIGHTLY = /\+nightly(?![-\w])/;
/** Only package selection belongs to the plan; runner parallelism belongs to the plugin. */
const MIRI_COMMAND =
  /^cd src\/redisearch_rs\s*&&\s*cargo \+\$\(cat \.\.\/\.\.\/\.rust-nightly\) miri nextest run(?: -p [\w-]+)+$/;
const RELEASE_NOTES = /^- \[([ x])\] This PR (requires|does not require) release notes/gim;

// Miri runs in every stage that writes Rust, because nothing tells reliably whether a change reaches `unsafe` code.
// cargo mutants skips `unsafe extern` functions, so only a swap that adds other Rust needs it.
// CI's lint job also checks formatting, which `make lint` does not.
const LINT = [
  'make lint',
  'make fmt CHECK=1',
  'cargo hakari generate --diff',
  'cargo hakari manage-deps --dry-run',
];

/** Lints a new crate enables for itself until the workspace does (.skills/port-c-module). */
export const CRATE_LINTS = [
  'clippy::unwrap_used',
  'clippy::dbg_macro',
  'clippy::todo',
  'clippy::unimplemented',
  'clippy::print_stdout',
  'clippy::panic',
  'clippy::unnecessary_safety_comment',
  'clippy::ptr_as_ptr',
  'clippy::borrow_as_ptr',
  'clippy::ref_as_ptr',
  'clippy::indexing_slicing',
];

const isTest = (path: string) => /(^|\/)(tests|benches)\//.test(path);
const rust = (path: string) => path.startsWith(WORKSPACE) && path.endsWith('.rs');
export const layout: Layout = {
  ...{ workspace: WORKSPACE, headers: `${WORKSPACE}headers/`, ffi: `${WORKSPACE}c_entrypoint/` },
  isTest,
  isPure: (path) =>
    rust(path) && !/^src\/redisearch_rs\/(c_entrypoint|ffi|c_wrappers|redis_mock)\//.test(path),
};

/** The check that aggregates the others, and the checks that never block. */
export const ci: CI = { gate: 'pr-validation', advisory: /sonar|codecov/i };

/** What the PR template's release-notes check, which `pr-validation` does not include, rejects. */
export function releaseNoteErrors(body: string): string[] {
  const boxes = [...body.matchAll(RELEASE_NOTES)];
  const kinds = new Set(boxes.map((b) => b[2].toLowerCase()));
  const ticked = boxes.filter((b) => b[1].toLowerCase() === 'x').length;
  return kinds.size === 2 && ticked === 1
    ? []
    : ['needs both release-notes boxes of the PR template, exactly one of them ticked'];
}

const REDIS_ALLOC = /RedisModule_(Try)?(Alloc|Calloc|Realloc)\b|RedisModule_Strdup\b/g;
const REDIS_ALLOC_MESSAGE =
  'calls the Redis allocator directly; allocate with `Box`, the global allocator';
/** The Rust wrapper of the C Friso library, whose strings C frees. */
const FRISO_WRAPPER = `${WORKSPACE}c_wrappers/friso/src/lib.rs`;
/** The references to the Redis allocator in a file's production code, comments and strings aside. */
const redisAllocs = (text: string): string[] =>
  withoutLiterals(withoutTests(text)).match(REDIS_ALLOC) ?? [];

/** The house rules maintainers raise on every port (.skills/rust-review § 3k). */
export const RULES: Rule[] = [
  ...rustHouseRules(layout),
  // Tests may call the Redis allocator explicitly: under the mock allocator, `Box` and the Redis
  // allocator differ, so memory C frees with `rm_free` must come from the Redis allocator.
  {
    applies: (path) => rust(path) && !isTest(path) && path !== FRISO_WRAPPER,
    count: (text) => redisAllocs(text).length,
    message: REDIS_ALLOC_MESSAGE,
  },
  {
    // Friso frees the dictionary strings it takes with `rm_free`, and its native tests run under
    // the mock allocator, so the wrapper may name `RedisModule_Strdup` once, to bind the copy it
    // makes of each string. Any further reference, or any other Redis allocator, still counts.
    applies: (path) => path === FRISO_WRAPPER,
    count: (text) => {
      const allocs = redisAllocs(text);
      return allocs.length - (allocs.includes('RedisModule_Strdup') ? 1 : 0);
    },
    message: REDIS_ALLOC_MESSAGE,
  },
  {
    applies: (path) => rust(path) && path !== `${layout.ffi}redisearch_rs/src/lib.rs`,
    count: (text) => countMatches(text, /#\[global_allocator\]/g),
    message: 'adds an allocator; Miri already catches leaks and double frees',
  },
  {
    applies: (path) => rust(path) || /^tests\/(pytests|cpptests|ctests)\//.test(path),
    count: artifactNamedTests,
    message: 'adds a test named for its artifact (contract, ABI, boundary); name the behavior',
  },
  {
    // An existing crate rolls the lints out on its own, but none may drop one.
    applies: (path) => /^src\/redisearch_rs\/(.+\/)?[^/]+\/src\/lib\.rs$/.test(path),
    count: (text) => CRATE_LINTS.filter((lint) => !text.includes(lint)).length,
    message: `lacks lints of the crate lint block: ${CRATE_LINTS.join(', ')}`,
  },
];

const RUNNERS = ['cargo test', 'cargo nextest run', './build.sh RUN_*'];

/** Reviews the stage that pins the C's behavior before any Rust is written. */
const FLOW_TESTS_REVIEWER: Reviewer = {
  name: 'Flow tests',
  stages: ['coverage'],
  instructions: `Review a stage that changes no reachable behavior: it adds Python flow tests
reaching C the tests left uncovered, and replaces unreachable defensive C with assertions, so the
port that follows keeps every behavior a test pins. Go through .skills/write-flow-tests and the
assertion rules of .skills/improve-flow-coverage rule by rule, checking the diff against each.
A test must assert what the command returns: a reply, an error, the results. A test that only
executes lines, or repeats an existing test, breaks .skills/write-flow-tests: cite the rule's
line, since a deletion patch of a test is never confirmed. An assertion must guard a state no
command can reach. One that an FT.* command, a cluster or coordinator run, a disk-only path or
the C module API can reach turns an error into a crash, and into undefined behavior in release
builds, where assertions compile out: its repro is a flow test that reaches it, which crashes the
debug build. The coverage measures standalone runs only, so code it shows uncovered may still run
in a cluster. A guard that frees resources, such as after a failed allocation, keeps its cleanup
under an LCOV exclusion. Any other change to the C is a defect of this stage.`,
};

/**
 * A port lands as three stacked PRs: the flow tests that pin the C, the Rust, then the swap that
 * deletes the C.
 */
export const profile: Profile<PortPlan> = {
  name: 'rust-port',
  checkGroups: [['fmt', 'lint', 'clippy'], ['test', 'mutants'], ['miri'], ['bench']],
  checkEnv: { NEXTEST_TEST_THREADS: String(availableParallelism()) },
  stages: [
    // A coverage run is a debug build, so the assertions the stage adds hold under every flow test.
    { name: 'coverage', checks: { test: ['RUN_PYTEST', 'COV=1'] } },
    {
      name: 'rust',
      checks: {
        test: [],
        miri: ['miri'],
        mutants: ['cargo mutants'],
        lint: LINT,
        bench: ['cargo bench'],
      },
    },
    { name: 'swap', checks: { test: [], miri: ['miri'], lint: LINT } },
  ],
  languages: { from: 'C', to: 'Rust' },
  sizeSources: (plan) => plan.module.filter((p) => /\.(c|h)$/.test(p)),
  classify: (path) =>
    /(^|\/)(Cargo\.toml|build\.rs)$/.test(path)
      ? 'build'
      : /^(\.claude\/)?\.?skills\//.test(path) || /(^|\/)(CLAUDE|AGENTS)\.md$/.test(path)
        ? 'rule'
        : path.startsWith(layout.headers) || path.endsWith('Cargo.lock')
          ? 'generated'
          : isTest(path)
            ? 'test'
            : 'source',
  stripTests: (path, text) => (path.endsWith('.rs') ? withoutTests(text) : undefined),
  disabledTestPattern: /#\[(ignore|cfg)\b/,
  rules: RULES,
  ruleFiles: RULE_FILES,
  testRunners: RUNNERS,
  isTestCommand: (command) => isTestCommand(RUNNERS, command),
  judges: {
    ...cargoJudges(WORKSPACE, SLOWDOWN_PERCENT),
    // Only the sources still in the checkout: the swap deletes them.
    test: ({ check, root, plan }) => {
      const sources = plan.module.filter((p) => p.endsWith('.c') && existsSync(join(root, p)));
      return COVERAGE_RUN.test(check.command) && sources.length
        ? judgeCoverage(join(root, FLOW_COVERAGE), sources, check.started, root)
        : {};
    },
  },
  reviewers: [FLOW_TESTS_REVIEWER, ...portReviewers(GUIDES, RULE_FILES, ['rust', 'swap'])],
  checkPlan: async (plan, o) => [
    ...Object.entries(plan.stages).flatMap(([s, { body }]) =>
      releaseNoteErrors(body).map((e) => `${s} body ${e}`),
    ),
    // Coverage of a subset of the flow tests reads as gaps the full suite does not have.
    ...plan.stages.coverage.checks
      .flat()
      .filter((c) => c.kind === 'test' && SUBSET_RUN.test(c.command))
      .map(() => 'coverage test check selects flow tests with TEST= or QUICK=1; run them all'),
    ...Object.entries(plan.stages).flatMap(([s, { checks }]) =>
      checks
        .flat()
        .flatMap((c) => [
          ...(c.kind === 'miri' && !MIRI_COMMAND.test(c.command)
            ? [
                `${s} miri check must select packages only: cd src/redisearch_rs && cargo +$(cat ../../.rust-nightly) miri nextest run -p <crate>; the plugin sets parallelism`,
              ]
            : []),
          ...(UNPINNED_NIGHTLY.test(c.command)
            ? [`${s} ${c.kind} check runs +nightly; run the toolchain .rust-nightly pins`]
            : []),
          ...(s !== 'coverage' && COVERAGE_RUN.test(c.command)
            ? [`${s} ${c.kind} check measures coverage with COV=1, which only coverage needs`]
            : []),
          ...(s === 'rust' && FLOW_RUN.test(c.command) && !SELECTED_RUN.test(c.command)
            ? [
                `rust ${c.kind} check runs every flow test; select the ones the plan cites with TEST=`,
              ]
            : []),
        ]),
    ),
    // At `coverage` a test runs against the C, so it cannot show the Rust's divergent behavior.
    ...plan.divergences.flatMap((d, i) =>
      d.test.stage === 'coverage' ? [`divergences[${i}] test must be cited at rust or later`] : [],
    ),
    ...(await checkPortPlan(plan, profile.stages, { ...o, workspace: WORKSPACE, layout })),
  ],
  checkClaim: async (o) => [
    ...multiCratePaths(o.plan.stages[o.stage].paths, await o.vcs.listFiles(o.candidate)),
    ...(o.stage === 'swap'
      ? await checkSwap(layout, { ...o, rust: profile.stages.at(-2)!.name })
      : deletedCTests(layout, o.files).map(
          (t) => `${t.path}::${t.name} is deleted; only swap deletes C tests, as replacedTests`,
        )),
  ],
  describePlan: (plan) => describePortPlan(plan, 'swap'),
  describeChange: (files) => miriExclusionNote(layout, files),
};

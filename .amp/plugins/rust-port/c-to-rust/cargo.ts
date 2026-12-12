/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

/**
 * What checks in a Cargo workspace need: judges of Miri, cargo-mutants and Criterion, and the
 * checks of commands and paths a plan names.
 */
import { execa } from 'execa';
import { readdir, readFile, stat } from 'node:fs/promises';
import { join } from 'node:path';
import type { CheckResult } from '../core/checks.ts';
import type { Judge } from '../core/ports.ts';

const ESTIMATES = /^(.+)[\\/](?:c|rust)[\\/]new[\\/]estimates\.json$/;

/** Cargo target selection and filtersets, which can leave tests out without nextest skipping any. */
const NARROWING =
  /(?:^|\s)(?:-E|--filterset|--filter-expr|--lib|--bins?|--tests?|--examples?|--bench(?:es)?|--all-targets)(?=[=\s'"]|$)/;

/**
 * Requires a nextest summary. An empty suite must be the command's only nextest run, and needs
 * its explicit opt-in, no
 * [`NARROWING`] option, and no skipped tests: nextest counts tests that a name filter or `ignore`
 * left out as skipped. Together these leave a zero meaning the package compiles no tests under
 * Miri. Slow tests still fail: CI's runners are slower and time them out.
 */
export function judgeMiri(log: string, command = ''): string | undefined {
  const summaries = [...log.matchAll(/Summary \[[^\]]*\] (\d+) tests? run:([^\n]*)/g)];
  if (!summaries.length) return 'ran no tests under Miri: nextest reported no summary of tests run';
  const summary = summaries.find((s) => Number(s[1]) === 0);
  if (summary) {
    // The opt-in and options below are read from the whole command, so they only describe the
    // empty run when it is the only one.
    if (summaries.length > 1)
      return (
        `ran 0 tests under Miri in one of ${summaries.length} nextest runs. Give an empty suite ` +
        'its own check, with no other nextest run in its command.'
      );
    if (!/(?:^|\s)--no-tests(?:=|\s+)pass(?:\s|$)/.test(command))
      return 'ran 0 tests under Miri without opting into an empty suite with `--no-tests=pass`';
    const narrowing = command.match(NARROWING)?.[0].trim();
    if (narrowing)
      return (
        `ran 0 tests under Miri with \`${narrowing}\`, which can leave tests out unseen. An empty ` +
        'suite must run every target of its packages, with only `-p` selecting them.'
      );
    const skipped = Number(summary[2].match(/(\d+) skipped/)?.[1] ?? 0);
    if (skipped)
      return (
        `ran 0 tests under Miri and skipped ${skipped}, so the command selected nothing rather ` +
        'than the crate having no tests Miri can run. Drop the test filter, or exclude tests ' +
        'that need foreign C with `cfg(not(miri))` instead of `ignore`.'
      );
  }
  const slow = new Set(
    [...log.matchAll(/ SLOW \[[^\]]*\] \([^)]*\) (.+)$/gm)].map((m) => m[1].trim()),
  );
  if (slow.size)
    return (
      `has tests nextest marked slow, which CI's slower runners time out: ${[...slow].join(', ')}. ` +
      'Shrink their inputs; never raise the timeout.'
    );
}

/** Fails a mutation run that found nothing to mutate, because it then covers nothing. */
export function judgeMutants(log: string): string | undefined {
  if (!/Found [1-9]\d* mutants? to test/.test(log))
    return (
      'found no mutants in the stage diff, so it shows no test coverage. Point `-p` and ' +
      '`--in-diff` at the Rust the stage adds; a swap that changes only `unsafe extern` exports, ' +
      'which cargo mutants skips, needs no mutants check.'
    );
}

/**
 * Where Criterion may write: `criterion` in the Cargo target directory of the workspace at
 * `workspace` under `root`. Cargo run from the repository root and from the workspace disagree on
 * it, so both are asked, one after the other because Cargo commands contend for the workspace lock.
 */
export async function criterionDirs(root: string, workspace: string): Promise<string[]> {
  const manifest = join(root, workspace, 'Cargo.toml');
  const args = ['metadata', '--format-version', '1', '--no-deps', '--manifest-path', manifest];
  const targets = [];
  for (const cwd of [root, join(root, workspace)]) {
    const { stdout } = await execa('cargo', args, { cwd });
    targets.push(join(JSON.parse(stdout).target_directory, 'criterion'));
  }
  return [...new Set(targets)];
}

/** The median Criterion estimated in `file`, unless it was written before `since`. */
async function median(file: string, since: number): Promise<number | undefined> {
  const written = await stat(file).catch(() => undefined);
  if (!written || written.mtimeMs < since) return;
  const estimate = await readFile(file, 'utf8')
    .then((text) => JSON.parse(text).median.point_estimate)
    .catch(() => NaN);
  return Number.isFinite(estimate) && estimate > 0 ? estimate : NaN;
}

/**
 * Judges each Criterion group measured since `since` by the ratio of its `rust` and `c` medians,
 * which may exceed 1 by at most `slowdownPercent`. A group with neither side fresh is an earlier
 * run's, left in the shared target directory. Saves the medians and percentage time differences
 * before another run can overwrite them, and reports each group's ratio as its measurement.
 */
export async function judgeBenchmarks(
  dirs: string[],
  since: number,
  slowdownPercent: number,
): Promise<Pick<CheckResult, 'problem' | 'report' | 'measurements'>> {
  const measurements: { name: string; c: number; rust: number; ratio: number }[] = [];
  const halves: string[] = [];
  for (const dir of dirs) {
    const files = await readdir(dir, { recursive: true }).catch(() => [] as string[]);
    const names = new Set(files.flatMap((f) => f.match(ESTIMATES)?.[1] ?? []));
    for (const name of names) {
      const [c, rust] = await Promise.all(
        ['c', 'rust'].map((impl) => median(join(dir, name, impl, 'new', 'estimates.json'), since)),
      );
      if (c !== undefined && rust !== undefined)
        measurements.push({ name, c, rust, ratio: rust / c });
      else if (c !== undefined || rust !== undefined) halves.push(name);
    }
  }
  if (halves.length)
    return { problem: `measured only one of \`c\` and \`rust\` for: ${halves.sort().join(', ')}` };
  if (!measurements.length)
    return {
      problem: `measured no Criterion group with \`c\` and \`rust\` functions in ${dirs.join(' or ')}`,
    };
  const unreadable = measurements.filter((r) => !Number.isFinite(r.ratio)).map((r) => r.name);
  if (unreadable.length)
    return { problem: `left unreadable Criterion estimates for: ${unreadable.join(', ')}` };
  const limit = 1 + slowdownPercent / 100;
  const slow = measurements
    .filter((r) => r.ratio > limit)
    .map((r) => `${r.name} ${r.ratio.toFixed(2)}x`);
  const rows = measurements
    .sort((a, b) => a.name.localeCompare(b.name))
    .map(({ name, c, rust, ratio }) => {
      const delta = Number(((ratio - 1) * 100).toFixed(2));
      const label = name.replace(/[\\|`*_<>\[\]]/g, '\\$&').replace(/[\r\n]/g, ' ');
      return `| ${label} | ${c.toPrecision(6)} | ${rust.toPrecision(6)} | ${delta > 0 ? '+' : ''}${delta.toFixed(2)}% |`;
    });
  return {
    measurements: Object.fromEntries(measurements.map((r) => [r.name, r.ratio])),
    problem: slow.length
      ? `is too slow compared with C: ${slow.join(', ')}. Profile the slow groups, optimize the Rust and claim again.`
      : undefined,
    report: `### Microbenchmark results

Criterion median point estimates from this candidate's benchmark check. These are microbenchmarks, not end-to-end speedups.

| Benchmark | C median (ns) | Rust median (ns) | Δ time vs C |
| --- | ---: | ---: | ---: |
${rows.join('\n')}

Δ time = 100 × (Rust / C − 1); negative means Rust took less time.`,
  };
}

/**
 * The judges of Miri, mutation and benchmark checks in the workspace at `workspace`, where Rust may
 * be at most `slowdownPercent` slower than C.
 */
export const cargoJudges = (workspace: string, slowdownPercent: number): Record<string, Judge> => ({
  miri: ({ log, check }) => ({ problem: judgeMiri(log, check.command) }),
  mutants: ({ log }) => ({ problem: judgeMutants(log) }),
  bench: async ({ check, root }) =>
    judgeBenchmarks(await criterionDirs(root, workspace), check.started, slowdownPercent),
});

/** What is missing to run and judge the checks: Cargo subcommands, and Cargo's metadata. */
export async function missingCargoTools(root: string, workspace: string): Promise<string[]> {
  const problems: string[] = [];
  for (const tool of ['mutants', 'nextest'])
    await execa('cargo', [tool, '--version'], { cwd: root }).catch(() =>
      problems.push(`cargo ${tool} is missing: cargo install --locked cargo-${tool}`),
    );
  await criterionDirs(root, workspace).catch((error) =>
    problems.push(`cargo metadata fails, so benchmarks cannot be read: ${error.shortMessage}`),
  );
  return problems;
}

/**
 * What in a `cargo bench` command selects only some benchmarks: a bench target, or a filter
 * passed to Criterion. Benchmarks a run skips leave stale results the judge ignores.
 */
export function benchFilter(command: string): string | undefined {
  const args = (command.match(/cargo bench\b([^;&|]*)/)?.[1] ?? '').trim().split(/\s+/);
  const valued = ['-p', '--package', '--manifest-path', '--features', '-F', '--profile'];
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--' || args[i] === '--bench' || args[i].startsWith('--bench=')) return args[i];
    if (valued.includes(args[i]) || args[i] === '--target-dir') i++;
    else if (args[i] && !args[i].startsWith('-')) return args[i];
  }
}

/** Paths holding several crates: a stage names each crate it changes, so spreading shows. */
export function multiCratePaths(paths: string[], files: string[]): string[] {
  return paths.flatMap((path) => {
    const dir = path.replace(/\/*$/, '/');
    const count = files.filter((f) => f.startsWith(dir) && f.endsWith('/Cargo.toml')).length;
    return count > 1 ? [`${path} holds ${count} crates; list each one the stage changes`] : [];
  });
}

/**
 * Whether a reproduction command only runs tests: one of `runners`, a `*` standing for a word,
 * whose arguments select packages and tests, with no shell syntax and no option such as
 * `--config` or `-Z` that makes Cargo run something else. Reviewer output is model text that read
 * untrusted code.
 */
export function isTestCommand(runners: string[], command: string): boolean {
  const pattern = (r: string) =>
    new RegExp(`^${r.replace(/[.]/g, '\\.').replace('*', '\\w+')}(?=\\s|$)`);
  const runner = runners.map((r) => command.match(pattern(r))?.[0]).find(Boolean);
  if (!runner) return false;
  const args = command.slice(runner.length).trim().split(/\s+/).filter(Boolean);
  const name = /^[\w:./-]+$/;
  // A script takes its options as variables.
  if (!runner.startsWith('cargo ')) return args.every((a) => /^[A-Z_]+=[\w:./-]+$/.test(a));
  const valued = ['-p', '--package', '--test', '--features', '-F', '--manifest-path'];
  const flags = ['--lib', '--tests', '--exact', '--nocapture', '--no-fail-fast', '--release', '--'];
  for (let i = 0; i < args.length; i++)
    if (
      valued.includes(args[i])
        ? !name.test(args[++i] ?? '')
        : !flags.includes(args[i]) && (args[i].startsWith('-') || !name.test(args[i]))
    )
      return false;
  return true;
}

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

/**
 * The job's directory: `state.json`, which every change reaches through one queue, and
 * `debug.log`, which records each step.
 */
import { appendFile, mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { State } from './job.ts';

export function stateFile<X>(o: {
  dir: string;
  log: (message: string) => void;
  /** Brings a loaded state up to what the engine expects of it. */
  prepare: (state: State<X>) => void;
  saved?: (state: State<X>) => void;
}) {
  const file = join(o.dir, 'state.json');

  /** Goes to the host's log and to `debug.log`, which is easier to follow. */
  function debug(message: string) {
    o.log(message);
    mkdir(o.dir, { recursive: true })
      .then(() => appendFile(join(o.dir, 'debug.log'), `${new Date().toISOString()} ${message}\n`))
      .catch(() => {});
  }

  async function load(): Promise<State<X> | undefined> {
    const text = await readFile(file, 'utf8').catch((error) => {
      if (error.code !== 'ENOENT') throw error;
    });
    if (text === undefined) return;
    const state = JSON.parse(text);
    if (
      typeof state?.job?.planHash !== 'string' ||
      typeof state.job?.sourceTokens !== 'number' ||
      Object.values(state.evidence ?? {}).some((e: any) => typeof e.tokens !== 'number')
    )
      throw new Error(`${file} was not written by this version; move it aside to start a job`);
    if (!Array.isArray(state.evidence)) {
      state.evidence = Object.values(state.evidence).sort(
        (a: any, b: any) => (a.checks[0]?.started ?? 0) - (b.checks[0]?.started ?? 0),
      );
      for (const e of state.evidence) e.reviewers = e.reviewers.flatMap((r: any) => r.thread ?? []);
      state.job.planHash = state.job.planReviewed ?? '';
      delete state.job.planReviewed;
    }
    state.job.sizeGrants ??= [];
    state.job.floorWaivers ??= [];
    state.job.benchWaivers ??= [];
    state.job.gateWaivers ??= [];
    for (const finding of Object.values(state.findings) as any[]) {
      const reviewer = finding.reviewer;
      if (reviewer?.label) {
        const role = reviewer.label.slice(reviewer.label.indexOf(' / ') + 3);
        finding.reviewer = { role, thread: reviewer.thread };
      }
    }
    o.prepare(state);
    return state;
  }

  async function save(state: State<X>) {
    // Written aside and renamed, so a crash never leaves a half-written state.
    await mkdir(o.dir, { recursive: true });
    await writeFile(`${file}.tmp`, JSON.stringify(state, null, 2));
    await rename(`${file}.tmp`, file);
    o.saved?.(state);
  }

  // Every state transition goes through this queue. Hooks check ownership before queueing, so
  // other threads never wait behind an assessment.
  let tail: Promise<unknown> = Promise.resolve();
  function enqueue<T>(name: string, fn: () => Promise<T>): Promise<T> {
    const run = tail.then(async () => {
      const start = Date.now();
      try {
        const result = await fn();
        debug(`${name}: done in ${Date.now() - start}ms`);
        return result;
      } catch (error) {
        debug(`${name}: failed in ${Date.now() - start}ms: ${error}`);
        throw error;
      }
    });
    tail = run.catch(() => {});
    return run;
  }

  return {
    debug,
    load,
    save,
    enqueue,

    /** Hooks must not fail the turn, so an unreadable state means no job. */
    loadQuietly: () => load().catch((error) => void debug(`ignoring the state: ${error}`)),
  };
}

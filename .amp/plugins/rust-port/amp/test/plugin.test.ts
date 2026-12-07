/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
import type { CreateAgentConfig, ThreadMessage } from '@ampcode/plugin';
import assert from 'node:assert/strict';
import { mkdtemp, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { validateProposals, validateVerdict } from '../../core/review.ts';
import plugin, { ampHost, pluginDrift } from '../plugin.ts';

/** An Amp whose reviewer submissions and turn endings are driven by the test. */
function amp(messages: ThreadMessage[] = []) {
  const seen: {
    labels?: string[];
    messages: string[];
    instructions?: string;
    parent?: string;
    cancelled: number;
    tools?: CreateAgentConfig['tools'];
  } = { messages: [], cancelled: 0 };
  const thread = {
    id: 'T-r',
    messages: async () => messages,
    addLabels: async (labels: string[]) => (seen.labels = labels),
    appendUserMessage: async (m: { content: string }) => void seen.messages.push(m.content),
    cancel: async () => void seen.cancelled++,
  };
  const agent = {
    createThread: async (o: { parentThreadID: string }) => (
      (seen.parent = o.parentThreadID),
      thread
    ),
  };
  let submit: any;
  const api = {
    system: { ampURL: new URL('https://ampcode.com') },
    createAgent: (config: CreateAgentConfig) => {
      assert.equal(config.extends, undefined);
      assert.match(config.model, /^[^/]+\/[^/]+$/);
      seen.instructions = config.instructions;
      seen.tools = config.tools;
      return agent;
    },
    threads: { get: () => thread },
    registerTool: (tool: any) => {
      submit = tool.execute;
    },
  } as any;
  const threads = ampHost(api, 'rust-port');
  return {
    threads,
    seen,
    submit: (input: unknown, id = 'T-r') => submit(input, { thread: { id } }),
    end: (status = 'done') => threads.endReview('T-r', status),
  };
}

const asked = {
  signal: new AbortController().signal,
  timeoutMs: 1000,
  validate: validateProposals,
};

test('a reviewer is a labelled read-only thread under the worker that answers what it is asked', async () => {
  const { threads, seen, submit, end } = amp();
  const id = await threads.startReviewer({
    parent: 'T-1',
    labels: ['swap', 'correctness'],
    role: 'Review.',
  });
  const response = threads.ask(id, 'the brief', asked);
  await assert.rejects(submit({ findings: [] }, 'T-worker'), /no pending review/);
  await assert.rejects(submit({ findings: [{}] }), /location/);
  await submit({ findings: [] });
  await assert.rejects(threads.ask(id, 'too soon', asked), /already pending/);
  await assert.rejects(submit({ findings: [] }), /already been submitted/);
  assert.equal(end(), undefined);
  const reply = await response;
  assert.deepEqual(
    [id, seen.parent, seen.labels, seen.instructions],
    ['T-r', 'T-1', ['rust-port', 'swap', 'correctness'], 'Review.'],
  );
  assert.deepEqual([seen.messages, reply, seen.cancelled], [['the brief'], [], 0]);
  assert.deepEqual(seen.tools, {
    include: ['Read', 'Grep', 'glob', 'submit_review'],
    exclude: ['tool_search', 'code_exec'],
  });
  assert.equal(threads.threadUrl(id), 'https://ampcode.com/threads/T-r');
  assert.equal(threads.toolName('claim'), 'port_claim');
  await assert.rejects(threads.sendMessage('nope', 'hi'), /not an Amp thread/);
});

test('a reviewer that ends without submission is nudged once, then fails immediately', async () => {
  const { threads, seen, end, submit } = amp();
  const response = threads.ask('T-r', 'the brief', asked);
  assert.equal(end()?.action, 'continue');
  assert.equal(end(), undefined);
  await assert.rejects(response, /without submit_review/);
  assert.equal(seen.cancelled, 1);
  await assert.rejects(submit({ findings: [] }), /no pending review/);
});

test('a nudge can be answered with a validated dispute verdict', async () => {
  const { threads, end, submit } = amp();
  const response = threads.ask('T-r', 'dispute', { ...asked, validate: validateVerdict });
  end();
  await assert.rejects(submit({ accept: 'yes' }), /verdict/);
  await submit({ accept: true, reason: 'The cited path cannot reach it.' });
  assert.equal(end(), undefined);
  assert.equal((await response).accept, true);
});

test('a nudged or submitted review must finish within two minutes', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  for (const submitted of [false, true]) {
    const { threads, end, submit, seen } = amp();
    const response = threads.ask('T-r', 'brief', { ...asked, timeoutMs: 90 * 60_000 });
    if (submitted) await submit({ findings: [] });
    else end();
    t.mock.timers.tick(120_000);
    await assert.rejects(response, submitted ? /turn did not end/ : /after its nudge/);
    assert.equal(seen.cancelled, 1);
  }
});

test('aborting or timing out cancels the reviewer and clears its pending submission', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { threads, seen, submit } = amp();
  const controller = new AbortController();
  const response = threads.ask('T-r', 'brief', { ...asked, signal: controller.signal });
  controller.abort(new Error('stopped'));
  await assert.rejects(response, /stopped/);
  const again = threads.ask('T-r', 'brief', asked);
  t.mock.timers.tick(1000);
  await assert.rejects(again, /timed out/);
  await assert.rejects(submit({ findings: [] }), /no pending review/);
  assert.equal(seen.cancelled, 2);
});

test('reviewer context uses the latest inference, including cached input, not cumulative usage', async () => {
  const usage = {
    inputTokens: 3,
    outputTokens: 4,
    cacheCreationInputTokens: 5,
    cacheReadInputTokens: 200_000,
  };
  const { threads } = amp([
    { id: '1', role: 'assistant', content: [], usage: { ...usage, inputTokens: 1_000_000 } },
    { id: '2', role: 'assistant', content: [], usage },
    { id: '3', role: 'user', content: [] },
  ]);
  assert.equal(await threads.reviewerTokens('T-r'), 200_012);
  assert.equal(await amp().threads.reviewerTokens('T-r'), 0);
});

test('operations wait while the checkout holds another build of the plugin than the one running', async () => {
  const bundle = join(await mkdtemp(join(tmpdir(), 'plugin-')), 'plugin.js');
  await writeFile(bundle, 'loaded');
  const logged: string[] = [];
  const drift = pluginDrift(bundle, (m) => logged.push(m));
  assert.equal(await drift(), undefined);
  assert.match(logged[0], /^plugin loaded: [0-9a-f]{10}$/);
  await writeFile(bundle, 'checked out');
  assert.match((await drift())!, /is not the one running .*reloaded from the checkout/);
  await writeFile(bundle, 'loaded');
  assert.equal(await drift(), undefined);
});

test('the plugin registers one handler per turn event, which is all Amp keeps', async () => {
  const root = await mkdtemp(join(tmpdir(), 'plugin-'));
  const events: string[] = [];
  plugin({
    system: { workspaceRoot: `file://${root}`, ampURL: new URL('https://ampcode.com') },
    helpers: { filePathFromURI: (uri: string) => new URL(uri).pathname },
    onDispose: () => {},
    logger: { log: () => {} },
    registerTool: () => {},
    registerCommand: () => {},
    on: (event: string) => void events.push(event),
  } as any);
  assert.deepEqual(events.sort(), ['agent.end', 'agent.start']);
});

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
import { ampHost, pluginDrift } from '../plugin.ts';

/** An Amp whose threads record what they were sent, and reply with `text` or fail with it. */
function amp(text: string | Error, messages: ThreadMessage[] = []) {
  const seen: {
    labels?: string[];
    messages: string[];
    instructions?: string;
    parent?: string;
    cancelled: number;
  } = { messages: [], cancelled: 0 };
  const thread = {
    id: 'T-r',
    messages: async () => messages,
    addLabels: async (labels: string[]) => (seen.labels = labels),
    appendUserMessage: async (m: { content: string }) => void seen.messages.push(m.content),
    waitForResponse: async () => {
      if (text instanceof Error) throw text;
      return { content: [{ type: 'text', text }] };
    },
    cancel: async () => void seen.cancelled++,
  };
  const agent = {
    createThread: async (o: { parentThreadID: string }) => (
      (seen.parent = o.parentThreadID),
      thread
    ),
  };
  const api = {
    system: { ampURL: new URL('https://ampcode.com') },
    createAgent: (config: CreateAgentConfig) => {
      assert.equal(config.extends, undefined);
      assert.match(config.model, /^[^/]+\/[^/]+$/);
      seen.instructions = config.instructions;
      return agent;
    },
    threads: { get: () => thread },
  } as any;
  return { threads: ampHost(api, 'rust-port'), seen };
}

const asked = { signal: new AbortController().signal, timeoutMs: 1000 };

test('a reviewer is a labelled read-only thread under the worker that answers what it is asked', async () => {
  const { threads, seen } = amp('{"findings": []}');
  const id = await threads.startReviewer({
    parent: 'T-1',
    labels: ['swap', 'correctness'],
    role: 'Review.',
  });
  const reply = await threads.ask(id, 'the brief', asked);
  assert.deepEqual(
    [id, seen.parent, seen.labels, seen.instructions],
    ['T-r', 'T-1', ['rust-port', 'swap', 'correctness'], 'Review.'],
  );
  assert.deepEqual([seen.messages, reply, seen.cancelled], [['the brief'], '{"findings": []}', 0]);
  assert.equal(threads.threadUrl(id), 'https://ampcode.com/threads/T-r');
  assert.equal(threads.toolName('claim'), 'port_claim');
  await assert.rejects(threads.sendMessage('nope', 'hi'), /not an Amp thread/);
});

test('a failed question cancels the turn it started, so a retry does not run beside it', async () => {
  const { threads, seen } = amp(new Error('no response'));
  await assert.rejects(threads.ask('T-r', 'the brief', asked), /no response/);
  assert.equal(seen.cancelled, 1);
});

test('reviewer context uses the latest inference, including cached input, not cumulative usage', async () => {
  const usage = {
    inputTokens: 3,
    outputTokens: 4,
    cacheCreationInputTokens: 5,
    cacheReadInputTokens: 200_000,
  };
  const { threads } = amp('', [
    { id: '1', role: 'assistant', content: [], usage: { ...usage, inputTokens: 1_000_000 } },
    { id: '2', role: 'assistant', content: [], usage },
    { id: '3', role: 'user', content: [] },
  ]);
  assert.equal(await threads.reviewerTokens('T-r'), 200_012);
  assert.equal(await amp('').threads.reviewerTokens('T-r'), 0);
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

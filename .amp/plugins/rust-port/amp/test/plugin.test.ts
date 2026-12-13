/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
import type { CreateAgentConfig, ThreadMessage, ToolCallEvent } from '@ampcode/plugin';
import assert from 'node:assert/strict';
import { mkdtemp, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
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

test('the plugin registers one handler per event, which is all Amp keeps', async () => {
  const events: string[] = [];
  await plugin({
    system: { workspaceRoot: new URL('../../../../../', import.meta.url) },
    helpers: { filePathFromURI: fileURLToPath },
    onDispose() {},
    logger: { log() {} },
    registerSkill: async () => {},
    createAgent: (config: CreateAgentConfig) => ({
      definition: { kind: 'agent-definition', ...config },
    }),
    registerAgentMode() {},
    registerTool() {},
    registerCommand() {},
    on: (event: string) => void events.push(event),
  } as any);
  assert.deepEqual(events.sort(), ['agent.end', 'agent.start', 'tool.call']);
});

test('the worker mode exposes only port work, loads phase skills, and guards its tools without guarding operators', async () => {
  const root = fileURLToPath(new URL('../../../../../', import.meta.url));
  const handlers: Record<string, (event: any) => any> = {};
  const skills: { path: string; listed: boolean }[] = [];
  const tools: string[] = [];
  let mode: any;
  await plugin({
    system: { workspaceRoot: new URL(`file://${root}`) },
    helpers: { filePathFromURI: fileURLToPath },
    onDispose() {},
    logger: { log() {} },
    registerSkill: async (skill: any) => void skills.push(skill),
    createAgent: (config: CreateAgentConfig) => ({
      definition: { kind: 'agent-definition', ...config },
    }),
    registerAgentMode: (registered: any) => (mode = registered),
    registerTool: (tool: any) => tools.push(tool.name),
    registerCommand() {},
    on: (event: string, handler: any) => (handlers[event] = handler),
    threads: {
      get: (id: string) => ({
        agent: async () => ({
          definition: id === 'T-worker' ? mode.agent : { kind: 'builtin-agent' },
        }),
      }),
    },
  } as any);
  assert.equal(mode.key, 'rust-port-worker');
  assert.match(mode.agent.instructions, /Load `rust-port:planning`/);
  assert.doesNotMatch(mode.agent.instructions, /\b(?:250|500|1000|XL)\b|\d+%/);
  assert.deepEqual(mode.agent.tools.include, [
    'shell_command',
    'shell_command_status',
    'shell_command_kill',
    'Read',
    'Grep',
    'glob',
    'edit_file',
    'create_file',
    'apply_patch',
    'Task',
    'skill',
    ...tools.filter((name) => name.startsWith('port_')),
  ]);
  assert.deepEqual(mode.agent.tools.exclude, ['tool_search', 'code_exec']);
  assert.ok(!mode.agent.tools.include.includes('submit_review'));
  assert.deepEqual(skills, [
    { path: 'skills/planning', listed: false },
    { path: 'skills/claiming', listed: false },
    { path: 'skills/resolving-findings', listed: false },
    { path: 'skills/retrospecting', listed: false },
    { path: 'skills/profiling', listed: false },
  ]);
  await handlers['agent.start']({ thread: { id: 'T-worker' } });
  await handlers['agent.start']({ thread: { id: 'T-operator' } });
  for (const [tool, input] of [
    ['Read', { path: '.amp/plugins/rust-port/core/engine.ts' }],
    ['Grep', { pattern: 'limit', path: join(root, '.amp/plugins/rust-port') }],
    ['Grep', { pattern: 'limit', path: '.amp/plugins' }],
    ['glob', { filePattern: '.amp/plugins/rust-port/**/*.ts' }],
    [
      'shell_command',
      { command: 'git show HEAD:.amp/plugins/rust-port/core/gates.ts', workdir: root },
    ],
    [
      'shell_command',
      { command: 'cat engine.ts', workdir: join(root, '.amp/plugins/rust-port/core') },
    ],
    [
      'shell_command',
      { command: 'cat ../.amp/plugins/./rust-port/core/gates.ts', workdir: join(root, 'src') },
    ],
    ['Read', { path: '.amp/settings.json' }],
    ['edit_file', { path: '/home/user/.config/amp/settings.json' }],
    ['Read', { path: '.amp/rust-port/state.json' }],
    ['Read', { path: '.amp/rust-port/debug.log' }],
    ['Read', { path: '.amp/rust-port/runs/../state.json' }],
    ['Read', { path: '.amp/rust-port/runs-old/state.json' }],
    ['Grep', { pattern: 'size', path: '.amp/rust-port/state.json' }],
    ['Grep', { pattern: 'size', path: '.amp/rust-port' }],
    ['glob', { filePattern: '.amp/rust-port/**/*.log' }],
    ['shell_command', { command: 'tail .amp/rust-port/debug.log', workdir: root }],
    ['shell_command', { command: 'rg size .amp/rust-port', workdir: root }],
    ['shell_command', { command: 'cat state.json', workdir: join(root, '.amp/rust-port') }],
  ] as const) {
    const call: ToolCallEvent = { tool, input, toolUseID: 'call', thread: { id: 'T-worker' } };
    const rejected = await handlers['tool.call'](call);
    assert.equal(rejected.action, 'reject-and-continue', JSON.stringify(input));
    assert.match(rejected.message, /port_blocked/);
    assert.equal(
      (await handlers['tool.call']({ ...call, thread: { id: 'T-operator' } })).action,
      'allow',
    );
  }
  for (const [tool, input] of [
    ['Read', { path: 'src/geo_index.c' }],
    ['Grep', { pattern: 'GeoFilter', path: 'src' }],
    ['shell_command', { command: 'cargo test -p geo', workdir: root }],
    ['Read', { path: '.amp/rust-port/runs/1/miri.log' }],
    ['Grep', { pattern: 'failure', path: '.amp/rust-port/runs' }],
    ['glob', { filePattern: '.amp/rust-port/runs/**/*.log' }],
    ['shell_command', { command: 'rg failure .amp/rust-port/runs', workdir: root }],
    ['shell_command', { command: 'cat miri.log', workdir: join(root, '.amp/rust-port/runs/1') }],
    ['port_findings', {}],
    ['port_blocked', { reason: 'Plugin error mentions .amp/plugins/rust-port/core/engine.ts' }],
  ] as const)
    assert.equal(
      (await handlers['tool.call']({ tool, input, thread: { id: 'T-worker' } })).action,
      'allow',
    );
});

/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

/**
 * The Amp plugin: the {@link Host} on Amp threads, and the engine's operations and turn hooks
 * registered with Amp.
 */
import type { PluginAPI, ThreadID, ToolCallEvent, ToolCallResult } from '@ampcode/plugin';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { gitVcs } from '../core/git.ts';
import { github } from '../core/github.ts';
import { engine } from '../core/engine.ts';
import type { Host } from '../core/ports.ts';
import { ci, profile } from '../redisearch/profile.ts';

const PLUGIN = '.amp/plugins/rust-port/';
const WORKER = 'rust-port-worker';
const SKILLS = {
  plan: 'planning',
  claim: 'claiming',
  findings: 'resolving-findings',
  retro: 'retrospecting',
};

type Handler = Parameters<PluginAPI['registerCommand']>[2];
const isThread = (id: string): id is ThreadID => id.startsWith('T-');

function threadID(id: string): ThreadID {
  if (!isThread(id)) throw new Error(`${id} is not an Amp thread`);
  return id;
}

/** Workers and reviewers as Amp threads, labelled `name`, with tools named `port_<operation>`. */
export function ampHost(
  amp: Pick<PluginAPI, 'system' | 'threads' | 'createAgent'>,
  name: string,
): Host {
  return {
    threadUrl: (thread) => new URL(`/threads/${thread}`, amp.system.ampURL).toString(),
    toolName: (operation) => `port_${operation}`,

    async startReviewer({ parent, labels, role }) {
      const agent = amp.createAgent({
        model: 'anthropic/claude-opus-5-5',
        instructions: role,
        tools: { include: ['Read', 'Grep', 'glob'], exclude: ['tool_search', 'code_exec'] },
      });
      const child = await agent.createThread({ parentThreadID: threadID(parent) });
      // Amp generates thread titles itself; labels are what a plugin can set to name the reviewer.
      await child.addLabels([name, ...labels]).catch(() => {});
      return child.id;
    },

    async sendMessage(thread, message) {
      await amp.threads
        .get(threadID(thread))
        .appendUserMessage({ type: 'user-message', content: message });
    },

    async ask(thread, message, { signal, timeoutMs }) {
      const child = amp.threads.get(threadID(thread));
      const cancel = () => void child.cancel().catch(() => {});
      signal.addEventListener('abort', cancel, { once: true });
      // An abort while the thread was being created or looked up fired before the listener.
      if (signal.aborted) cancel();
      try {
        const response = child.waitForResponse({ timeoutMs });
        response.catch(() => {}); // Observed below; this keeps an early failure from going unhandled.
        await child.appendUserMessage({ type: 'user-message', content: message });
        const reply = await response;
        return reply.content.map((b) => (b.type === 'text' ? b.text : '')).join('\n');
      } catch (error) {
        cancel();
        throw error;
      } finally {
        signal.removeEventListener('abort', cancel);
      }
    },
  };
}

const digest = async (file: string) =>
  createHash('sha1')
    .update(await readFile(file))
    .digest('hex')
    .slice(0, 10);

/**
 * Why the operations must wait, once the checkout's build of the plugin is no longer the one
 * running, as after the worker checks out a revision with another plugin: its phase skills would
 * then describe gates the running code does not have.
 */
export function pluginDrift(bundle: string, debug: (message: string) => void) {
  const loaded = digest(bundle).then(
    (hash) => (debug(`plugin loaded: ${hash}`), hash),
    () => undefined,
  );
  return async (): Promise<string | undefined> => {
    const running = await loaded;
    const current = await digest(bundle).catch(() => 'none');
    if (running && current !== running)
      return `The plugin build in the checkout (${current}) is not the one running (${running}). Have the plugin reloaded from the checkout, then call again.`;
  };
}

/** A deterrent for direct inspection, not a sandbox against arbitrary shell programs. */
function workerAccess(root: string, event: ToolCallEvent): ToolCallResult {
  if (
    ![
      'Read',
      'Grep',
      'glob',
      'edit_file',
      'create_file',
      'apply_patch',
      'shell_command',
      'Bash',
    ].includes(event.tool)
  )
    return { action: 'allow' };
  const text = JSON.stringify(event.input);
  const cwd = resolve(
    root,
    String(event.input.workdir ?? event.input.cwd ?? event.input.dir ?? '.'),
  );
  const paths = [cwd, ...text.split(/[\s"'`<>|;&()[\]{},=]+/)].map((p) => resolve(cwd, p));
  const protectedPath =
    /(?:\.amp\/(?:plugins(?:\/|$)|settings\.json|rust-port(?:\/(?!runs(?:\/|$))|$))|\.config\/amp\/(?:plugins(?:\/|$)|settings\.json))/;
  if (paths.some((p) => protectedPath.test(p)))
    return {
      action: 'reject-and-continue',
      message:
        'Port workers cannot inspect or change plugin implementation, configuration or internal records. Check run logs under .amp/rust-port/runs/ remain available for evidence. Use the port operations and the phase skill named in their messages. If an operation gives no actionable next step, report its error with port_blocked for the operator.',
    };
  return { action: 'allow' };
}

export default async function (amp: PluginAPI) {
  if (!amp.system.workspaceRoot) return;
  const root = amp.helpers.filePathFromURI(amp.system.workspaceRoot);
  const disposed = new AbortController();
  amp.onDispose(() => disposed.abort());
  // Experimental in Amp, so optional: the job's state at a glance, next to the prompt.
  const statusItem = amp.experimental?.createStatusItem();
  const threads = ampHost(amp, profile.name);
  const port = engine({
    ...{ root, dir: join(root, '.amp', profile.name), profile, host: threads, vcs: gitVcs(root) },
    forge: (repository) => github({ root, repository, ci }),
    skills: Object.fromEntries(
      Object.entries(SKILLS).map(([phase, name]) => [phase, `${profile.name}:${name}`]),
    ) as Record<keyof typeof SKILLS, string>,
    log: (message) => amp.logger.log(message),
    saved: (summary) => statusItem?.update({ text: `${profile.name}: ${summary}` }),
    disposed: disposed.signal,
  });

  const drift = pluginDrift(join(root, PLUGIN, 'dist', 'plugin.js'), port.debug);
  for (const name of Object.values(SKILLS))
    await amp.registerSkill({ path: `skills/${name}`, listed: false });
  const worker = amp.createAgent({
    name: WORKER,
    model: 'openai/gpt-6.2-sol',
    instructions: await readFile(join(root, PLUGIN, 'core/policy.md'), 'utf8'),
    tools: {
      include: [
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
        ...port.operations.map((operation) => threads.toolName(operation.name)),
      ],
      exclude: ['tool_search', 'code_exec'],
    },
  });
  amp.registerAgentMode({
    key: WORKER,
    label: 'Port worker',
    description: 'Ports a RediSearch C module through the plugin-gated stages. Use for port jobs.',
    agent: worker.definition,
  });
  const workers = new Set<string>();
  for (const operation of port.operations)
    amp.registerTool({
      name: threads.toolName(operation.name),
      description: operation.description,
      inputSchema: operation.schema,
      execute: async (input, ctx) => {
        if (operation.name === 'plan') workers.add(ctx.thread.id);
        const problem = await drift();
        if (problem) throw new Error(problem);
        return operation.run(input, ctx.thread.id, ctx.signal);
      },
    });

  amp.on('tool.call', (event) =>
    workers.has(event.thread.id) ? workerAccess(root, event) : { action: 'allow' },
  );

  const command = (id: string, title: string, description: string, run: Handler) =>
    amp.registerCommand(id, { title, category: profile.name, description }, run);
  command('grant', 'Grant assessments', 'Operator-only budget grant', async (ctx) => {
    const summary = await port.summary();
    if (!summary) return ctx.ui.notify(`No ${profile.name} job in this checkout`);
    const amount = Number(
      await ctx.ui.input({
        title: 'Grant how many more assessments?',
        helpText: summary,
        requireHuman: true,
      }),
    );
    if (amount > 0) await port.grant(amount, amp.system.user?.email ?? 'unknown');
  });

  command(
    'settle',
    'Settle a disputed finding',
    'Operator-only ruling on a no-change a reviewer rejected or could not judge',
    async (ctx) => {
      const disputes = await port.disputes();
      if (!disputes.length) return ctx.ui.notify('No finding awaits a ruling');
      const title = await ctx.ui.select({
        title: 'Which disputed finding?',
        options: disputes.map((d) => d.title),
        requireHuman: true,
      });
      const chosen = disputes.find((d) => d.title === title);
      if (!chosen) return;
      const DISMISS = 'Dismiss: close it as no-change';
      const ruling = await ctx.ui.select({
        title: `Rule on ${chosen.id}`,
        message: chosen.details,
        options: [DISMISS, 'Uphold: the worker must fix it'],
        requireHuman: true,
      });
      if (!ruling) return;
      const by = amp.system.user?.email ?? 'an operator';
      await port.settle(chosen.id, ruling === DISMISS ? 'dismiss' : 'uphold', by);
    },
  );

  amp.on('agent.start', async (event) => {
    const { definition } = await amp.threads.get(event.thread.id).agent();
    if (
      (definition.kind === 'agent-definition' && definition.name === WORKER) ||
      (await port.ownsThread(event.thread.id))
    )
      workers.add(event.thread.id);
    const content = await port.startTurn(event.thread.id);
    return content ? { message: { content, display: true } } : {};
  });

  amp.on('agent.end', async (event) => {
    if (event.status !== 'done') return;
    const next = await port.endTurn(event.thread.id);
    if (next && 'stop' in next) {
      const settle = (await port.disputes()).length
        ? ` Rule with ${profile.name}: Settle a disputed finding.`
        : '';
      return void amp.ui.notify(`${profile.name} stopped: ${next.stop}.${settle}`).catch(() => {});
    }
    // The progress check is the bound; Amp's default cap of 5 would stop a healthy job.
    if (next) return { action: 'continue', userMessage: next.continue, maxContinuations: 1000 };
  });
}

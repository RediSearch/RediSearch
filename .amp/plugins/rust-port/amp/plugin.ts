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
import type {
  AgentEndResult,
  PluginAPI,
  ThreadID,
  ToolCallEvent,
  ToolCallResult,
} from '@ampcode/plugin';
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

type Handler = Parameters<PluginAPI['registerCommand']>[2];
const isThread = (id: string): id is ThreadID => id.startsWith('T-');

function threadID(id: string): ThreadID {
  if (!isThread(id)) throw new Error(`${id} is not an Amp thread`);
  return id;
}

/**
 * Workers and reviewers as Amp threads, labelled `name`, with tools named `port_<operation>`.
 * Amp keeps one `agent.end` handler per plugin, the last registered, so the plugin's handler
 * passes each turn ending to {@link endReview} rather than this registering its own.
 */
export function ampHost(
  amp: Pick<PluginAPI, 'system' | 'threads' | 'createAgent' | 'registerTool' | 'ui'>,
  name: string,
): Host & { endReview(thread: string, status: string): AgentEndResult } {
  const pending = new Map<string, { submit(input: unknown): void; end(status: string): boolean }>();
  amp.registerTool({
    name: 'submit_review',
    description:
      'Submit findings for your pending review, or a verdict for a pending dispute. Invalid input throws so you can correct it and submit again.',
    inputSchema: {
      type: 'object',
      properties: {
        findings: {
          type: 'array',
          items: {
            type: 'object',
            properties: {
              stage: { type: 'string' },
              location: { type: 'string' },
              scenario: { type: 'string' },
              correction: { type: 'string' },
              refs: {
                type: 'array',
                items: {
                  type: 'object',
                  properties: {
                    path: { type: 'string' },
                    line: { type: 'integer', minimum: 1 },
                    test: { type: 'string' },
                  },
                  required: ['path'],
                },
              },
              repro: {
                type: 'object',
                properties: Object.fromEntries(
                  ['path', 'test', 'command', 'patch'].map((key) => [key, { type: 'string' }]),
                ),
                required: ['path', 'test', 'command', 'patch'],
              },
              deletion: {
                type: 'object',
                properties: { patch: { type: 'string' } },
                required: ['patch'],
              },
            },
            required: ['location', 'scenario', 'correction', 'refs'],
          },
        },
        accept: { type: 'boolean' },
        exercised: { type: 'boolean' },
        reason: { type: 'string' },
      },
    },
    execute: async (input, ctx) => {
      const review = pending.get(ctx.thread.id);
      if (!review) throw new Error('This thread has no pending review');
      review.submit(input);
      return 'Review submitted.';
    },
  });
  return {
    /** Settles the pending review of `thread` when its turn ends, or nudges it to submit. */
    endReview(thread, status) {
      if (pending.get(thread)?.end(status))
        return {
          action: 'continue',
          userMessage:
            'Your review has not been submitted. Call submit_review with your findings, or the verdict requested for this dispute.',
          maxContinuations: 1,
        };
    },
    threadUrl: (thread) => new URL(`/threads/${thread}`, amp.system.ampURL).toString(),
    notify: (message) => amp.ui.notify(message),
    toolName: (operation) => `port_${operation}`,

    async startReviewer({ parent, labels, role }) {
      const agent = amp.createAgent({
        model: 'anthropic/claude-opus-5-5',
        instructions: role,
        tools: {
          include: ['Read', 'Grep', 'glob', 'submit_review'],
          exclude: ['tool_search', 'code_exec'],
        },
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

    async reviewerTokens(thread) {
      const messages = await amp.threads
        .get(threadID(thread))
        .messages({ from: 'end', limit: 20, roles: ['assistant'] });
      const latest = messages.findLast((m) => m.role === 'assistant' && m.usage);
      if (latest?.role !== 'assistant' || !latest.usage) return 0;
      const u = latest.usage;
      return (
        u.inputTokens +
        (u.cacheCreationInputTokens ?? 0) +
        (u.cacheReadInputTokens ?? 0) +
        u.outputTokens
      );
    },

    async ask<T>(
      thread: string,
      message: string,
      {
        signal,
        timeoutMs,
        validate,
      }: {
        signal: AbortSignal;
        timeoutMs: number;
        validate: (input: unknown) => T;
      },
    ) {
      signal.throwIfAborted();
      if (pending.has(thread)) throw new Error(`A review is already pending for ${thread}`);
      const child = amp.threads.get(threadID(thread));
      let reject!: (error: unknown) => void;
      let timer: ReturnType<typeof setTimeout>;
      const response = new Promise<T>((resolve, fail) => {
        reject = fail;
        function deadline(ms: number, reason: string) {
          clearTimeout(timer);
          timer = setTimeout(() => fail(new Error(reason)), ms);
        }
        let nudged = false;
        let submitted: { value: T } | undefined;
        pending.set(thread, {
          submit(input) {
            if (submitted) throw new Error('This review has already been submitted');
            submitted = { value: validate(input) };
            deadline(120_000, 'Reviewer submitted but its turn did not end');
          },
          end(status) {
            if (submitted && status === 'done') {
              resolve(submitted.value);
              return false;
            }
            if (status !== 'done' || nudged) {
              fail(new Error(`Reviewer ended ${status} without submit_review`));
              return false;
            }
            nudged = true;
            deadline(120_000, 'Reviewer did not submit after its nudge');
            return true;
          },
        });
        deadline(timeoutMs, 'Reviewer submission timed out');
      });
      const cancel = () => reject(signal.reason);
      signal.addEventListener('abort', cancel, { once: true });
      try {
        void child.appendUserMessage({ type: 'user-message', content: message }).catch(reject);
        return await response;
      } catch (error) {
        await child.cancel().catch(() => {});
        throw error;
      } finally {
        clearTimeout(timer!);
        pending.delete(thread);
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
    log: (message) => amp.logger.log(message),
    saved: (summary) => statusItem?.update({ text: `${profile.name}: ${summary}` }),
    disposed: disposed.signal,
  });

  const drift = pluginDrift(join(root, PLUGIN, 'dist', 'plugin.js'), port.debug);
  for (const name of ['planning', 'claiming', 'resolving-findings', 'retrospecting', 'profiling'])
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
    'grant-size',
    'Grant size budget',
    'Operator-only allowance of more tokens before size pressure',
    async (ctx) => {
      const summary = await port.sizeSummary();
      if (!summary) return ctx.ui.notify(`No ${profile.name} job in this checkout`);
      const tokens = Number(
        await ctx.ui.input({
          title: 'Raise every size limit by how many tokens?',
          helpText: summary,
          requireHuman: true,
        }),
      );
      if (Number.isInteger(tokens) && tokens > 0)
        await port.grantSize(tokens, amp.system.user?.email ?? 'unknown');
    },
  );

  command(
    'waive-floor',
    'Waive the growth floor',
    'Operator-only: let one refused revision of a reviewed stage grow',
    async (ctx) => {
      const refusal = await port.floorRefusal();
      if (!refusal) return ctx.ui.notify('No claim was refused by the growth floor');
      const WAIVE = `Waive it for ${refusal.stage} at ${refusal.candidate.slice(0, 10)}`;
      const choice = await ctx.ui.select({
        title: 'Waive the growth floor?',
        message: refusal.details,
        options: [WAIVE, 'Keep the floor'],
        requireHuman: true,
      });
      if (choice === WAIVE)
        await port.waiveFloor(
          refusal.stage,
          refusal.candidate,
          amp.system.user?.email ?? 'unknown',
        );
    },
  );

  command(
    'waive-bench',
    'Waive a benchmark regression',
    "Operator-only: accept one revision's benchmark slowdown, with the reason, so its claim goes on",
    async (ctx) => {
      const refusal = await port.benchRefusal();
      if (!refusal) return ctx.ui.notify('No claim is held back only by a benchmark slowdown');
      const { stage, candidate, command, problem } = refusal;
      const WAIVE = `Waive it for ${stage} at ${candidate.slice(0, 10)}`;
      const choice = await ctx.ui.select({
        title: 'Waive the benchmark regression?',
        message: `${stage} at ${candidate}: \`${command}\` failed: ${problem}\n\nA waiver lets this exact revision's slowdown in this check through, recorded as a failure with your reason on its PR. Claiming it again runs every check, the cited tests, reproductions and reviewers; any other failure still holds it back. A new revision needs a new waiver.`,
        options: [WAIVE, 'Keep the benchmark gate'],
        requireHuman: true,
      });
      if (choice !== WAIVE) return;
      const reason = await ctx.ui.input({
        title: 'Why is this regression accepted?',
        helpText: 'Recorded with the waiver and shown on the stage PR.',
        requireHuman: true,
      });
      if (!reason?.trim()) return ctx.ui.notify('No reason given, so nothing was waived');
      await port.waiveBench(refusal, reason, amp.system.user?.email ?? 'unknown');
    },
  );

  command(
    'waive-gates',
    'Waive claim gates',
    'Operator-only: let one refused revision past gate problems an owner or maintainer accepted, with the reason',
    async (ctx) => {
      const refusal = await port.gateRefusal();
      if (!refusal) return ctx.ui.notify('No claim was refused by a gate');
      const { stage, candidate, problems, details } = refusal;
      const ALL = `All ${problems.length} problems`;
      const KEEP = 'Keep the gates';
      const choice = await ctx.ui.select({
        title: `Waive which gate of ${stage} at ${candidate.slice(0, 10)}?`,
        message: details,
        options: [...(problems.length > 1 ? [ALL] : []), ...problems, KEEP],
        requireHuman: true,
      });
      if (!choice || choice === KEEP) return;
      const reason = await ctx.ui.input({
        title: 'Why is this accepted, and who approved it?',
        helpText: 'Recorded with the waiver, shown to reviewers and on the stage PR.',
        requireHuman: true,
      });
      if (!reason?.trim()) return ctx.ui.notify('No reason given, so nothing was waived');
      const chosen = choice === ALL ? problems : [choice];
      await port.waiveGates(stage, candidate, chosen, reason, amp.system.user?.email ?? 'unknown');
    },
  );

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

  command(
    'adopt',
    'Adopt a PR head pushed outside the plugin',
    'Operator-only acceptance of a stage PR head someone else pushed, so publication may replace it',
    async (ctx) => {
      const summary = await port.summary();
      if (!summary) return ctx.ui.notify(`No ${profile.name} job in this checkout`);
      const stage = await ctx.ui.select({
        title: "Which stage's pushed PR head becomes its published one? It still needs a claim.",
        message: summary,
        options: profile.stages.map((s) => s.name),
        requireHuman: true,
      });
      if (!stage) return;
      const head = await port.adopt(stage, amp.system.user?.email ?? 'an operator');
      await ctx.ui.notify(`Recorded: the ${stage} PR's head ${head} is adopted.`);
    },
  );

  amp.on('agent.start', async (event) => {
    const { definition } = await amp.threads.get(event.thread.id).agent();
    const content = await port.startTurn(event.thread.id);
    if (content || (definition.kind === 'agent-definition' && definition.name === WORKER))
      workers.add(event.thread.id);
    return content ? { message: { content, display: true } } : {};
  });

  amp.on('agent.end', async (event) => {
    const nudge = threads.endReview(event.thread.id, event.status);
    if (nudge) return nudge;
    if (event.status !== 'done') return;
    const next = await port.endTurn(event.thread.id);
    if (next && 'stop' in next) {
      // What an operator may decide, so a stop names the command that unblocks it.
      const decisions = [
        (await port.disputes()).length && 'Settle a disputed finding',
        (await port.gateRefusal()) && 'Waive claim gates',
        (await port.floorRefusal()) && 'Waive the growth floor',
        (await port.benchRefusal()) && 'Waive a benchmark regression',
      ].filter(Boolean);
      const hint = decisions.length
        ? ` Operator commands: ${decisions.map((d) => `${profile.name}: ${d}`).join(', ')}.`
        : '';
      return void amp.ui.notify(`${profile.name} stopped: ${next.stop}.${hint}`).catch(() => {});
    }
    // The progress check is the bound; Amp's default cap of 5 would stop a healthy job.
    if (next) return { action: 'continue', userMessage: next.continue, maxContinuations: 1000 };
  });
}

import Schema from '@deepseek-ai/schemastery';
import { z } from 'zod';
import { RequestBudget, validateRotateAfter } from './src/budget.js';
import { createRelay } from './src/relay.js';
import { assistantCount, createHistoryGuard, historyProjection, validateHistoryPolicy } from './src/history.js';

export const name = 'session-relay';
export const inject = ['llm', 'storageDomain', 'commands', 'sessionProjections'];

export const Config = Schema.object({
  enabled: Schema.boolean().default(true).description('启用服务端会话接力'),
  providers: Schema.array(Schema.string()).default(['xingchiap'])
    .description('需要接力的 OpenAI Responses 接入名称；当前验证过 xingchiap'),
  rotateAfter: Schema.number().min(1).max(99).step(1).default(90)
    .description('每个服务端会话最多使用的模型请求数，必须小于 100'),
  compactHistory: Schema.boolean().default(true).description('按模型回复条数自动压缩以防星驰百轮限制；会产生额外摘要模型用量'),
  compactAfter: Schema.number().min(2).max(99).step(1).default(90)
    .description('历史中达到此数量的模型回复时，在下一次请求前分段压缩'),
  retainAssistants: Schema.number().min(0).max(98).step(1).default(20)
    .description('压缩时尽量原样保留的近期模型回复数，必须小于历史压缩阈值'),
  logRotations: Schema.boolean().default(true).description('在 DSH 日志中记录轮换和历史压缩'),
});

const recordSchema = z.object({
  version: z.literal(1),
  upstreamSessionId: z.string().uuid(),
  requests: z.number().int().min(0).max(Number.MAX_SAFE_INTEGER),
  generation: z.number().int().min(1).max(Number.MAX_SAFE_INTEGER),
  totalRequests: z.number().int().min(0).max(Number.MAX_SAFE_INTEGER),
  updatedAt: z.string().datetime(),
}).strict();

// DomainSpec is a public structural contract. The storage facility validates
// records and acknowledges durability; no profile files or Session events are
// edited by this plugin.
const domainSpec = {
  name: 'session_relay',
  version: 1,
  layout: 'per-record',
  tables: { sessions: { valueSchema: recordSchema } },
};

function diagnosticCode(error) {
  const value = error?.code ?? error?.name;
  return typeof value === 'string' && /^[a-zA-Z0-9_-]{1,64}$/.test(value) ? value : 'UNKNOWN';
}

export async function apply(ctx, config) {
  if (!config.enabled) return;
  validateRotateAfter(config.rotateAfter);
  validateHistoryPolicy(config.compactAfter, config.retainAssistants);
  if (!Array.isArray(config.providers) || config.providers.length === 0
    || config.providers.some(provider => typeof provider !== 'string' || provider.trim().length === 0)) {
    throw new TypeError('Session relay requires at least one OpenAI Responses provider');
  }

  let domain;
  let budget;
  let relay;
  let history;
  let finishSetup;
  const setupSettled = new Promise(resolve => { finishSetup = resolve; });
  const shutdown = new AbortController();
  const activeCommands = new Set();

  // Own the pending open before the first await. A dispose during open must
  // still close the eventual domain and must not install late registrations.
  // Shutdown blocks late calls while scoped registrations are withdrawn.
  ctx.effect(() => async () => {
    shutdown.abort(new Error('Session relay disabled'));
    try {
      await setupSettled;
      await history?.drain();
      await relay?.drain();
      await Promise.allSettled([...activeCommands]);
    } finally {
      try { await budget?.close(); }
      finally { await domain?.close(); }
    }
  });

  try {
    domain = await ctx.storageDomain.open(domainSpec);
    if (shutdown.signal.aborted || ctx.fiber?.uid === null) return;
    const historyHandle = await ctx.sessionProjections.register(historyProjection);
    if (shutdown.signal.aborted || ctx.fiber?.uid === null) return;
    const historyOf = session => historyHandle.stateOf(session);
    budget = new RequestBudget(domain.table('sessions'), { rotateAfter: config.rotateAfter });
    relay = createRelay({
      llm: ctx.llm,
      budget,
      providers: config.providers,
      signal: shutdown.signal,
      onReserveError: error => ctx.logger.error(`session relay: request reservation failed (${diagnosticCode(error)})`),
      onRotate: ({ generation }) => {
        if (config.logRotations) ctx.logger.info(`session relay: reserved upstream identity generation ${generation}`);
      },
    });

    ctx.on('llm/stream', relay.middleware);
    ctx.on('llm-pi-ai/request-headers', relay.headers);

    const allowed = new Set(config.providers);
    const compactionOf = agent => agent.ctx?.get?.('compaction') ?? ctx.get?.('compaction');
    if (config.compactHistory) {
      history = createHistoryGuard({
        compaction: compactionOf,
        historyOf,
        measureOf: agent => (agent.ctx?.get?.('tokenMeter') ?? ctx.get?.('tokenMeter'))?.measure(agent.session),
        compactAfter: config.compactAfter,
        retainAssistants: config.retainAssistants,
        signal: shutdown.signal,
        onCompact: ({ assistantsBefore, assistantsAfter }) => {
          if (config.logRotations) ctx.logger.info(`session relay: compacted assistant history ${assistantsBefore} -> ${assistantsAfter}`);
        },
      });
      // Reduce oversized history before native token-pressure hooks can send an
      // auxiliary summary. Recheck afterwards and preserve the admission batch.
      ctx.on('agent/pre-step', async ({ agent, modelSelection, signal }, next) => {
        const managed = allowed.has(modelSelection.provider);
        if (managed) await history.ensure(agent, signal);
        const decision = await next();
        if (decision.kind === 'enter' && managed) await history.ensure(agent, signal);
        return decision;
      }, { prepend: true });
    }
    function runCommand(invocation) {
      const job = command(invocation);
      activeCommands.add(job);
      const forget = () => { activeCommands.delete(job); };
      void job.then(forget, forget);
      return job;
    }

    async function command(invocation) {
      const input = invocation.rawInput.trim();
      if (!['', 'status', 'rotate', 'help'].includes(input)) {
        return { kind: 'error', text: '用法：/relay status 查看状态；/relay rotate 提前轮换；/relay help 查看说明。' };
      }
      if (input === 'help') {
        return {
          kind: 'success',
          text: `会话接力：每个服务端标识最多使用 ${config.rotateAfter} 次模型请求，随后自动更换。标题、压缩、工具后续请求和重试均计数。明确的百轮限制错误会在输出开始前自动换标识并重试一次；已开始输出内容时不重放。\n星驰按请求历史中的模型回复条数限制会话；仅换标识无法解除此限制。${config.compactHistory ? `当前在历史达到 ${config.compactAfter} 条模型回复时分段压缩，尽量保留近期 ${config.retainAssistants} 条原文；原始记录仍保留在 DSH 日志中。` : '历史压缩已关闭。'}\n/relay status 查看请求计数和历史条数；/relay rotate 只更换下次请求标识，不减少历史。`,
        };
      }
      const selection = invocation.agent.model.current();
      const provider = selection?.provider;
      if (!allowed.has(provider)) {
        return { kind: 'success', text: '当前模型接入未启用会话接力。可在插件设置中添加经过验证的 OpenAI Responses 接入。' };
      }
      const localId = invocation.agent.session.id;
      if (input === 'rotate') {
        try {
          const signal = AbortSignal.any([invocation.signal, shutdown.signal]);
          const record = await budget.rotate(provider, localId, signal);
          return { kind: 'success', text: `已为下次请求准备第 ${record.generation} 个服务端标识。本地对话保留；正在执行的请求不受影响。` };
        } catch (error) {
          if (!invocation.signal.aborted && !shutdown.signal.aborted) {
            ctx.logger.error(`session relay: manual rotation failed (${diagnosticCode(error)})`);
          }
          return { kind: 'error', text: '未能保存轮换状态。请查看 DSH 插件日志中的错误码及存储状态后重试。' };
        }
      }
      const record = budget.status(provider, localId);
      const count = assistantCount(historyOf(invocation.agent.session));
      const historyText = config.compactHistory
        ? ` 历史压缩已启用：当前 ${count ?? '未知'} 条模型回复，达到 ${config.compactAfter} 条时在下个模型步骤前分段压缩，原文保留在日志中。${typeof compactionOf(invocation.agent)?.compactRegion === 'function' ? '' : ' 压缩后端未就绪：请启用 DSH 压缩后端，并检查其他压缩插件是否将它禁用；当前无法自动降低历史条数。'}`
        : ' 历史压缩已关闭；轮换标识不会降低请求历史的回复条数。';
      return {
        kind: 'success',
        text: (record === undefined
          ? `会话接力已启用，标识轮换阈值 ${config.rotateAfter}/100。启用后的首个模型请求会使用新服务端标识。`
          : `会话接力已启用。当前为第 ${record.generation} 个服务端标识，已预占 ${record.requests}/${config.rotateAfter} 次模型请求，累计 ${record.totalRequests} 次。预占数包含失败和取消的请求。`) + historyText,
      };
    }

    ctx.commands.register({
      definitionId: '@local/dsh-session-relay',
      name: 'relay',
      description: '查看会话接力状态，或用 /relay rotate 提前轮换',
      input: { hint: 'status | rotate | help（留空查看状态）' },
      handler: runCommand,
    });
    ctx.logger.info(`session relay active: ${config.providers.length} provider(s), rotate after ${config.rotateAfter} requests; history ${config.compactHistory ? `compact at ${config.compactAfter}, retain ${config.retainAssistants}` : 'compaction disabled'}`);
  } finally {
    finishSetup();
  }
}

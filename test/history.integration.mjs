import assert from 'node:assert/strict';
import test from 'node:test';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { randomUUID } from 'node:crypto';
import { assistantCount, createHistoryGuard, historyProjection, selectHistoryRanges } from '../src/history.js';
import * as plugin from '../index.js';

assert.ok(process.env.DSH_INSTALL_DIR, 'Use the installed Electron runtime and DSH_INSTALL_DIR');
const installed = createRequire(pathToFileURL(resolve(process.env.DSH_INSTALL_DIR, 'package.json')));
const load = name => import(pathToFileURL(installed.resolve(name)).href);
const { Context } = await load('@deepseek-ai/cordis');
const { LlmRuntime, LlmAdapter } = await load('@deepseek-ai/dsh-llm');
const { SessionStore, Session } = await load('@deepseek-ai/dsh-session');
const { SessionProjectionRegistry } = await load('@deepseek-ai/dsh-session-projection');
const { TokenMeter } = await load('@deepseek-ai/dsh-token-meter');
const { BasicCompactionEngine } = await load('@deepseek-ai/dsh-compaction-basic');
const { CommandRuntime } = await load('@deepseek-ai/dsh-commands');
const PROVIDER = 'history-integration-fake';
const MODEL = 'fake-model';

function textChunks(text) {
  return [
    { type: 'block-start', index: 0, blockType: 'text' },
    { type: 'text-delta', index: 0, text },
    { type: 'block-end', index: 0, block: { type: 'text', text } },
    { type: 'finish', reason: { kind: 'stop' } },
  ];
}

async function fixture(count, { summaryFailure = false, live = false, tools = false, instructions = {}, auto = false, terse = false,
  summaryText = 'Checkpoint: preserve sentinel-alpha, finish the existing task, and keep the recent messages.' } = {}) {
  const ctx = new Context();
  const calls = [];
  await ctx.plugin(SessionStore);
  await ctx.plugin(SessionProjectionRegistry);
  await ctx.plugin(LlmRuntime);
  if (live) {
    const { LocalCredentialProvider } = await load('@deepseek-ai/dsh-credentials-local');
    await ctx.plugin(LocalCredentialProvider, { watch: false });
    await ctx.plugin(await load('@deepseek-ai/dsh-llm-pi-ai'), { providers: { xingchiap: {
      api: 'openai-responses', baseURL: 'https://api.xingchiapi.com/v1', apiKeyEnv: 'XINGCHIAP_API_KEY',
      retryPolicy: { mode: 'normal', maxRetries: 0 },
      models: [{ id: 'gpt-6.1-sol', name: 'GPT-6.1 Sol', contextWindow: 1000000, maxTokens: 2048 }],
    } } });
  } else {
    class FakeGateway extends LlmAdapter {
      async resolveModel(provider, id) { return { provider, id, name: id, inputModalities: ['text'], context: { contextWindow: 1000000 } }; }
      async *stream(options) {
        const assistants = options.messages.filter(message => message.role === 'assistant').length;
        calls.push({ purpose: options.purpose, assistants });
        if (assistants >= 100 || (summaryFailure && options.purpose === 'compaction')) {
          yield { type: 'finish', reason: { kind: 'error', failure: { code: 'INVALID_REQUEST', message: '400 ' + JSON.stringify({ code: 'session_turn_limit_exceeded' }) } } };
          return;
        }
        yield* textChunks(options.purpose === 'compaction'
          ? (typeof summaryText === 'function' ? summaryText(options, calls) : summaryText) : 'Continued successfully.');
      }
    }
    ctx.llm.registerAdapter([PROVIDER], new FakeGateway());
  }
  await ctx.plugin(TokenMeter);
  await ctx.plugin(BasicCompactionEngine, { auto, maxTokens: 2048, ...(auto ? { thresholdRatio: 0.01, headroomTokens: 0, retainTokens: 2000 } : {}) });
  const projection = await ctx.sessionProjections.register(historyProjection);
  const provider = live ? 'xingchiap' : PROVIDER;
  const model = live ? 'gpt-6.1-sol' : MODEL;
  const session = ctx.sessions.create(randomUUID());
  session.append('request/header', { reason: 'initial', header: { config: { provider, model, maxTokens: 64 } } });
  session.append('turn/start', { turn: 0 });
  session.append('step/start', { turn: 0, step: 0 });
  session.append('system/message', { turn: 0, step: 0, message: { id: randomUUID(), role: 'system', source: { kind: 'system-prompt' }, content: [{ type: 'text', text: 'You are a coding assistant. Preserve task facts during compaction.' }] } }, { surfaceOp: 'append' });
  for (let i = 0; i < count; i++) {
    for (const role of instructions[i] ?? []) {
      session.append(`${role}/message`, { turn: 0, step: 0, message: { id: randomUUID(), role,
        source: { kind: role === 'system' ? 'system-prompt' : 'agent-context' },
        content: [{ type: 'text', text: `Keep ${role} instruction ${i} verbatim at its original priority.` }] } }, { surfaceOp: 'append' });
    }
    const detail = `Task progress ${i}: sentinel-alpha is required; retain exact task state and continue after compaction. `;
    session.append('user/message', { id: randomUUID(), role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: terse ? 'OK?' : detail.repeat(2) }] }, { surfaceOp: 'append' });
    const text = terse ? 'OK.' : `Completed step ${i}. ${detail.repeat(2)}`;
    const calls = tools ? [0, 1].map(index => ({ type: 'tool-call', id: `call-${i}-${index}`, name: 'inspect', arguments: '{}' })) : [];
    const content = [{ type: 'text', text }, ...calls];
    session.append('assistant/message', { turn: 0, step: 0, message: { id: randomUUID(), role: 'assistant', source: { kind: 'model', provider, model }, content },
      stream: textChunks(text).map((chunk, time) => ({ type: 'chunk', time, chunk })) }, { surfaceOp: 'append' });
    for (const call of calls) {
      session.append('tool/result', { turn: 0, step: 0, message: { id: randomUUID(), role: 'tool',
        toolCallId: call.id, name: call.name, source: { kind: 'tool', callId: call.id },
        content: [{ type: 'text', text: `Inspection ${call.id} completed; preserve task state.` }] } }, { surfaceOp: 'append' });
    }
  }
  session.append('user/message', { id: randomUUID(), role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'Continue the task. Reply only OK.' }] }, { surfaceOp: 'append' });
  const agent = { session, options: { provider, model } };
  const guard = createHistoryGuard({ compaction: () => ctx.compaction, historyOf: value => projection.stateOf(value),
    measureOf: value => ctx.tokenMeter.measure(value.session) });
  return { ctx, session, agent, guard, projection, calls, provider, model,
    async close() { await guard.drain(); await ctx.fiber.dispose(); } };
}

for (const [count, remaining, summaries] of [[90, 20, 1], [101, 21, 1], [300, 60, 3]]) {
  test(`installed Session and compaction backend repair ${count} assistant messages with durable replay`, async () => {
    const fx = await fixture(count);
    try {
      const before = fx.session.snapshotEvents();
      await fx.guard.ensure(fx.agent);
      assert.equal(assistantCount(fx.projection.stateOf(fx.session)), remaining);
      const summaryCalls = fx.calls.filter(call => call.purpose === 'compaction');
      assert.equal(summaryCalls.length, summaries);
      assert.ok(summaryCalls.every(call => call.assistants <= 80));
      const after = fx.session.snapshotEvents();
      assert.equal(after.filter(event => event.type === 'assistant/message').length, count, 'raw original history is retained');
      assert.equal(after.filter(event => event.type === 'compaction/summary').length, summaries);
      assert.ok(fx.session.deriveMessages().some(message => JSON.stringify(message).includes('sentinel-alpha')));
      const replayed = Session.create(randomUUID(), after);
      assert.deepEqual(replayed.deriveMessages(), fx.session.deriveMessages());
      assert.equal(assistantCount(fx.projection.stateOf(replayed)), remaining);
      assert.ok(after.length > before.length);
      const chunks = [];
      for await (const chunk of fx.ctx.llm.stream({ provider: fx.provider, model: fx.model, sessionId: fx.session.id, messages: fx.session.deriveMessages() })) chunks.push(chunk);
      assert.equal(chunks.at(-1).reason.kind, 'stop');
    } finally { await fx.close(); }
  });
}

test('installed compaction preserves instruction roles, tool pairs, recent records and replay', async () => {
  const fx = await fixture(101, { tools: true, instructions: { 0: ['developer', 'system'], 35: ['developer'], 65: ['system'] } });
  try {
    const protectedMessages = fx.session.deriveMessages().filter(message => ['system', 'developer'].includes(message.role));
    const recent = fx.session.deriveMessages().slice(-81);
    await fx.guard.ensure(fx.agent);
    assert.ok(assistantCount(fx.projection.stateOf(fx.session)) < 90);
    assert.deepEqual(fx.session.deriveMessages().filter(message => ['system', 'developer'].includes(message.role)), protectedMessages);
    assert.deepEqual(fx.session.deriveMessages().slice(-81), recent);
    assert.ok(fx.calls.filter(call => call.purpose === 'compaction').every(call => call.assistants <= 80));
    const replayed = Session.create(randomUUID(), fx.session.snapshotEvents());
    assert.deepEqual(replayed.deriveMessages(), fx.session.deriveMessages());
    assert.equal(replayed.snapshotEvents().filter(event => event.type === 'tool/result').length, 202);
  } finally { await fx.close(); }
});

test('installed plugin runs its bounded guard before native automatic pressure compaction', async () => {
  const fx = await fixture(101, { auto: true });
  const records = new Map();
  fx.ctx.provide('storageDomain', { async open() { return {
    table() { return { get: key => records.get(key), async put(key, value) { records.set(key, value); } }; },
    async close() {},
  }; } });
  await fx.ctx.plugin(CommandRuntime);
  try {
    await fx.ctx.plugin(plugin, { providers: [PROVIDER] });
    const decision = { kind: 'enter', messages: [], startsRequestSeries: true };
    const actual = await fx.ctx.waterfall('agent/pre-step', {
      agent: fx.agent, modelSelection: { provider: PROVIDER, model: MODEL }, signal: new AbortController().signal,
    }, async () => decision);
    assert.equal(actual, decision);
    assert.equal(assistantCount(fx.projection.stateOf(fx.session)), 21);
    assert.equal(fx.calls.filter(call => call.purpose === 'compaction').length, 1);
    assert.equal(fx.calls[0].assistants, 80, 'native pressure did not dispatch its unbounded summary first');
    const commandAgent = { ...fx.agent, ctx: fx.ctx, model: { current: () => ({ provider: PROVIDER, model: MODEL }) } };
    assert.ok(fx.ctx.commands.list(commandAgent).find(command => command.name === 'relay')?.input?.hint,
      'Web command directory must expose an argument claim for /relay status');
    const beforeStatus = fx.session.deriveMessages();
    const status = await fx.ctx.commands.execute(commandAgent, '/relay status', [], new AbortController().signal);
    assert.equal(status.result.kind, 'success');
    assert.match(status.result.text, /21/);
    assert.match(status.result.text, /1\/90/);
    assert.deepEqual(fx.session.deriveMessages(), beforeStatus, 'status commands do not enter model history');
    const commandEvents = fx.session.snapshotEvents().filter(event => event.type.startsWith('command/'));
    assert.equal(commandEvents[0].type, 'command/run');
    assert.equal(commandEvents[0].data.name, 'relay');
    assert.equal(commandEvents[0].data.args, ' status');
    assert.equal(commandEvents[1].type, 'command/done');
    assert.equal(commandEvents[1].data.kind, 'success');
  } finally { await fx.close(); }
});

test('failed installed summary closes the compaction bracket without replacing original history', async () => {
  const fx = await fixture(101, { summaryFailure: true });
  try {
    const before = fx.session.deriveMessages();
    await assert.rejects(fx.guard.ensure(fx.agent));
    assert.deepEqual(fx.session.deriveMessages(), before);
    assert.equal(fx.session.surface.replaceGeneration, 0);
    const events = fx.session.snapshotEvents();
    assert.equal(events.filter(event => event.type === 'compaction/start').length, 1);
    assert.equal(events.filter(event => event.type === 'compaction/end').length, 1);
  } finally { await fx.close(); }
});

test('installed shrink gate rejects a tiny first fragment while the guard chooses a larger safe region', async () => {
  const fx = await fixture(90, { tools: true, instructions: { 1: ['developer'], 13: ['system'] },
    summaryText: 'Preserve sentinel-alpha and the pending task. '.repeat(80) });
  try {
    const state = fx.projection.stateOf(fx.session);
    const measurement = fx.ctx.tokenMeter.measure(fx.session);
    const ranges = selectHistoryRanges(state, {}, measurement);
    const tiny = ranges.find(range => range.assistants === 1);
    assert.ok(tiny.tokens < ranges[0].tokens);
    const original = fx.session.deriveMessages();
    const protectedMessages = original.filter(message => ['system', 'developer'].includes(message.role));
    const recent = original.slice(-81);
    await assert.rejects(fx.ctx.compaction.compactRegion(tiny.start, tiny.end, fx.agent), /summary is not smaller than the shadowed content/);
    assert.deepEqual(fx.session.deriveMessages(), original, 'the failed native transaction preserves the surface');
    await fx.guard.ensure(fx.agent);
    assert.ok(fx.projection.stateOf(fx.session).assistants < 90);
    assert.equal(fx.calls.length, 2);
    assert.equal(fx.calls[0].assistants, 1);
    assert.ok(fx.calls[1].assistants > 1 && fx.calls[1].assistants <= 80);
    assert.deepEqual(fx.session.deriveMessages().filter(message => ['system', 'developer'].includes(message.role)), protectedMessages);
    assert.deepEqual(fx.session.deriveMessages().slice(-81), recent);
    const events = fx.session.snapshotEvents();
    assert.equal(events.filter(event => event.type === 'compaction/start').length, 2);
    assert.equal(events.filter(event => event.type === 'compaction/end').length, 2);
    assert.equal(events.filter(event => event.type === 'compaction/summary').length, 1);
    assert.equal(events.filter(event => event.type === 'assistant/message').length, 90);
    assert.deepEqual(Session.create(randomUUID(), events).deriveMessages(), fx.session.deriveMessages());
    const continuation = [];
    for await (const chunk of fx.ctx.llm.stream({ provider: fx.provider, model: fx.model, sessionId: fx.session.id,
      messages: fx.session.deriveMessages() })) continuation.push(chunk);
    assert.equal(continuation.at(-1).reason.kind, 'stop');
  } finally { await fx.close(); }
});

test('installed shrink rejection recovers using another native transaction without removing failed input', async () => {
  const fx = await fixture(90, { terse: true, instructions: { 35: ['developer'] },
    summaryText: (_options, calls) => calls.length === 1 ? 'Retain every explicit task constraint. '.repeat(160) : 'Continue the existing task.' });
  try {
    const state = fx.projection.stateOf(fx.session);
    const first = selectHistoryRanges(state, {}, fx.ctx.tokenMeter.measure(fx.session))[0];
    await fx.guard.ensure(fx.agent);
    assert.equal(fx.calls.length, 2);
    assert.equal(fx.projection.stateOf(fx.session).assistants, 55);
    for (const seq of first.seqs) assert.ok(fx.session.surface.nodes.includes(seq));
    const events = fx.session.snapshotEvents();
    assert.equal(events.filter(event => event.type === 'compaction/start').length, 2);
    assert.equal(events.filter(event => event.type === 'compaction/end').length, 2);
    assert.equal(events.filter(event => event.type === 'compaction/summary').length, 1);
    assert.deepEqual(Session.create(randomUUID(), events).deriveMessages(), fx.session.deriveMessages());
  } finally { await fx.close(); }
});

test('all native size rejections stop safely and unchanged failed ranges are not requested again', async () => {
  const fx = await fixture(90, { terse: true, instructions: { 30: ['developer'], 60: ['system'] },
    summaryText: 'Retain every explicit task constraint. '.repeat(160) });
  try {
    const before = fx.session.deriveMessages();
    await assert.rejects(fx.guard.ensure(fx.agent), /Every available safe history region/);
    assert.equal(fx.calls.length, 3);
    await assert.rejects(fx.guard.ensure(fx.agent), /Every available safe history region/);
    assert.equal(fx.calls.length, 3, 'failed transaction markers do not clear the rejection cache');
    assert.deepEqual(fx.session.deriveMessages(), before);
    const events = fx.session.snapshotEvents();
    assert.equal(events.filter(event => event.type === 'compaction/start').length, 3);
    assert.equal(events.filter(event => event.type === 'compaction/end').length, 3);
    assert.equal(events.filter(event => event.type === 'compaction/summary').length, 0);
    assert.equal(fx.session.surface.replaceGeneration, 0);
    assert.deepEqual(Session.create(randomUUID(), events).deriveMessages(), before);
  } finally { await fx.close(); }
});

test('installed summary input changes invalidate a cached rejection without changing the selected old span', async () => {
  const fx = await fixture(90, { terse: true, summaryText: 'Retain every explicit task constraint. '.repeat(160) });
  try {
    const source = selectHistoryRanges(fx.projection.stateOf(fx.session), {}, fx.ctx.tokenMeter.measure(fx.session))[0];
    await assert.rejects(fx.guard.ensure(fx.agent), /Every available safe history region/);
    await assert.rejects(fx.guard.ensure(fx.agent), /Every available safe history region/);
    assert.equal(fx.calls.length, 1);
    const header = fx.session.requestHeader();
    fx.session.append('request/header', { reason: 'initial', header: { ...header,
      tools: [{ name: 'inspect', description: 'Inspect task state', parameters: { type: 'object', properties: {} } }] } });
    await assert.rejects(fx.guard.ensure(fx.agent), /Every available safe history region/);
    assert.equal(fx.calls.length, 2);
    const head = fx.session.surface.nodes[0];
    fx.session.append('system/message', { turn: 0, step: 0, message: { id: randomUUID(), role: 'system', source: { kind: 'system-prompt' },
      content: [{ type: 'text', text: 'Preserve task facts and use a terse checkpoint.' }] } },
    { surfaceOp: { op: 'replace', startSeq: head, endSeq: head }, sourceEventSeqs: [head] });
    const after = selectHistoryRanges(fx.projection.stateOf(fx.session), {}, fx.ctx.tokenMeter.measure(fx.session))[0];
    assert.deepEqual(after.seqs, source.seqs);
    assert.deepEqual(after.prices, source.prices);
    await assert.rejects(fx.guard.ensure(fx.agent), /Every available safe history region/);
    assert.equal(fx.calls.length, 3);
    assert.equal(fx.projection.stateOf(fx.session).assistants, 90);
    assert.deepEqual(Session.create(randomUUID(), fx.session.snapshotEvents()).deriveMessages(), fx.session.deriveMessages());
  } finally { await fx.close(); }
});

if (process.env.RELAY_LIVE_VALIDATE === '1') {
  test('opt-in real gateway accepts summary repair and continuation of a synthetic 101-assistant session', { timeout: 120000 }, async () => {
    const fx = await fixture(101, { live: true });
    try {
      const signal = AbortSignal.timeout(90000);
      await fx.guard.ensure(fx.agent, signal);
      const remaining = assistantCount(fx.projection.stateOf(fx.session));
      assert.equal(remaining, 21);
      const chunks = [];
      for await (const chunk of fx.ctx.llm.stream({ provider: fx.provider, model: fx.model, sessionId: fx.session.id, messages: fx.session.deriveMessages(), maxTokens: 64, signal })) chunks.push(chunk);
      assert.equal(chunks.at(-1).reason.kind, 'stop', JSON.stringify(chunks.at(-1).reason));
      console.log(JSON.stringify({ realGatewayRecovery: true, before: 101, after: remaining, summaryRecords: fx.session.snapshotEvents().filter(event => event.type === 'compaction/summary').length }));
    } finally { await fx.close(); }
  });
}

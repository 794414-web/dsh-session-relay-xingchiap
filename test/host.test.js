import assert from 'node:assert/strict';
import test from 'node:test';
import { apply, Config } from '../index.js';

async function fixture(overrides = {}, services = {}) {
  const entries = new Map();
  const listeners = new Map();
  const commands = new Map();
  const effects = [];
  const dispatched = [];
  let opened = false;
  let closed = false;
  const ctx = {
    logger: { info() {} },
    get(name) { return services[name]; },
    sessionProjections: { async register() { return { stateOf: session => session.history ?? { nodes: [], assistants: 0 } }; } },
    storageDomain: {
      async open(spec) {
        opened = true;
        assert.equal(spec.name, 'session_relay');
        return {
          table(name) {
            assert.equal(name, 'sessions');
            return {
              get: key => entries.get(key),
              async put(key, record) {
                if (closed) throw new Error('write after close');
                entries.set(key, spec.tables.sessions.valueSchema.parse(record));
              },
            };
          },
          async close() { closed = true; },
        };
      },
    },
    effect(fn) { effects.push(fn); },
    on(event, handler) { listeners.set(event, handler); },
    commands: { register(definition) { commands.set(definition.name, definition); } },
    llm: {
      stream(options) {
        return listeners.get('llm/stream')(options, async function* () {
          assert.equal(closed, false);
          dispatched.push(options);
          yield { type: 'text-delta', index: 0, text: 'ok' };
          yield { type: 'finish', reason: { kind: 'stop' } };
        });
      },
    },
  };
  const config = Config({ ...overrides });
  await apply(ctx, config);
  async function command(rawInput, provider = 'xingchiap') {
    return commands.get('relay').handler({
      rawInput,
      signal: new AbortController().signal,
      agent: { session: { id: 'local' }, model: { current: () => ({ provider, model: 'example' }) } },
    });
  }
  async function dispose() {
    for (const effect of effects.toReversed()) {
      const cleanup = effect();
      if (typeof cleanup === 'function') await cleanup();
    }
  }
  return { ctx, config, command, dispose, commands, listeners, entries, dispatched, get opened() { return opened; }, get closed() { return closed; } };
}

async function collect(stream) {
  const chunks = [];
  for await (const item of stream) chunks.push(item);
  return chunks;
}

test('disabled configuration does not register hooks or open storage', async () => {
  const host = await fixture({ enabled: false });
  assert.equal(host.opened, false);
  assert.equal(host.listeners.size, 0);
  assert.equal(host.commands.size, 0);
});

test('host command reports status and prepares a fresh next-request identity', async () => {
  const host = await fixture();
  assert.ok(host.commands.get('relay').input?.hint, 'Web clients need an input declaration to route subcommands');
  assert.match((await host.command('')).text, /90\/100/);
  const options = Object.freeze({ provider: 'xingchiap', model: 'example', sessionId: 'local', messages: [] });
  await collect(host.ctx.llm.stream(options));
  assert.match((await host.command('status')).text, /1\/90/);
  assert.equal((await host.command('rotate')).kind, 'success');
  await collect(host.ctx.llm.stream(options));
  assert.notEqual(host.dispatched[0].sessionId, host.dispatched[1].sessionId);
  assert.match((await host.command('status')).text, /累计 2 次/);
  assert.equal(options.sessionId, 'local');
  await host.dispose();
  assert.equal(host.closed, true);
});

test('commands give clear help and leave an unmanaged provider untouched', async () => {
  const host = await fixture();
  assert.equal((await host.command('nonsense')).kind, 'error');
  assert.match((await host.command('help')).text, /工具后续请求/);
  assert.match((await host.command('status')).text, /压缩后端未就绪/);
  assert.match((await host.command('status', 'other')).text, /未启用/);
  assert.equal(host.entries.size, 0);
  await host.dispose();
});

test('unload aborts and drains an open stream before closing storage', async () => {
  const host = await fixture();
  const stream = host.ctx.llm.stream({ provider: 'xingchiap', model: 'example', sessionId: 'local', messages: [] })[Symbol.asyncIterator]();
  await stream.next();
  const disposal = host.dispose();
  assert.equal(host.dispatched[0].signal.aborted, true);
  assert.equal(host.closed, false);
  await stream.return();
  await disposal;
  assert.equal(host.closed, true);
});

test('fractional thresholds are rejected before activation', async () => {
  await assert.rejects(fixture({ rotateAfter: 1.5 }), /rotateAfter/);
  await assert.rejects(fixture({ compactAfter: 100 }), /compactAfter/);
  await assert.rejects(fixture({ retainAssistants: 90 }), /retainAssistants/);
});

function oldSession(count = 101) {
  const nodes = [{ seq: 0, type: 'system/message', calls: 0 }];
  for (let i = 0; i < count; i++) {
    nodes.push({ seq: i * 2 + 1, type: 'user/message', calls: 0 });
    nodes.push({ seq: i * 2 + 2, type: 'assistant/message', calls: 0 });
  }
  return { history: { nodes, assistants: count }, surface: { replaceGeneration: 0 } };
}

test('pre-step compacts managed history before admission and preserves the complete decision', async () => {
  const session = oldSession();
  let compacted = 0;
  const host = await fixture({}, { compaction: { async compactRegion(start, end, agent) {
    compacted++;
    assert.equal(agent.session, session);
    assert.equal(start, 1);
    assert.equal(end, 160);
    session.history = { nodes: session.history.nodes.slice(161), assistants: 21 };
    session.surface.replaceGeneration++;
  } } });
  const decision = Object.freeze({ kind: 'enter', messages: Object.freeze([]), startsRequestSeries: true });
  const actual = await host.listeners.get('agent/pre-step')({ agent: { session },
    modelSelection: { provider: 'xingchiap' }, signal: new AbortController().signal }, async () => {
      assert.equal(session.history.assistants, 21, 'native pressure hooks see already-bounded history');
      return decision;
    });
  assert.equal(actual, decision);
  assert.equal(compacted, 1);
  assert.equal(host.dispatched.length, 0, 'summary is owned by the backend; the oversized main request has not been dispatched');
  await host.dispose();
});

test('unmanaged selections pass through; managed oversized history fails before downstream requests without a backend', async () => {
  const host = await fixture();
  const handler = host.listeners.get('agent/pre-step');
  const payload = { agent: { session: oldSession() }, modelSelection: { provider: 'other' }, signal: new AbortController().signal };
  const enter = { kind: 'enter', messages: [] };
  assert.equal(await handler(payload, async () => enter), enter);
  payload.modelSelection.provider = 'xingchiap';
  let downstream = false;
  await assert.rejects(handler(payload, async () => { downstream = true; return enter; }), /compaction backend/);
  assert.equal(downstream, false);
  payload.agent.session = oldSession(20);
  const reject = { kind: 'reject' };
  assert.equal(await handler(payload, async () => reject), reject);
  assert.equal(host.dispatched.length, 0);
  await host.dispose();
});

test('pre-step rechecks history after downstream hooks and keeps a rejected decision intact', async () => {
  const session = oldSession();
  let compacted = 0;
  const host = await fixture({}, { compaction: { async compactRegion(start, end, agent) {
    compacted++;
    agent.session.history = oldSession(21).history;
    agent.session.surface.replaceGeneration++;
  } } });
  const payload = { agent: { session }, modelSelection: { provider: 'xingchiap' }, signal: new AbortController().signal };
  const enter = { kind: 'enter', messages: [{ id: 'admitted-input' }], startsRequestSeries: true };
  assert.equal(await host.listeners.get('agent/pre-step')(payload, async () => {
    assert.equal(compacted, 1);
    session.history = oldSession(101).history;
    return enter;
  }), enter);
  assert.equal(compacted, 2);
  session.history = oldSession(101).history;
  const reject = { kind: 'reject' };
  assert.equal(await host.listeners.get('agent/pre-step')(payload, async () => reject), reject);
  assert.equal(compacted, 3, 'history maintenance precedes admission even when a later hook rejects the step');
  await host.dispose();
});

test('history guard resolves the agent-scoped backend when the host has none', async () => {
  const session = oldSession();
  let compacted = 0;
  const engine = { async compactRegion(start, end, agent) {
    compacted++;
    assert.equal(agent.session, session);
    session.history = oldSession(21).history;
    session.surface.replaceGeneration++;
  } };
  const host = await fixture();
  let measured = 0;
  const agent = { session, ctx: { get(name) {
    if (name === 'compaction') return engine;
    assert.equal(name, 'tokenMeter');
    return { measure(actual) { assert.equal(actual, session); measured++;
      return { nodes: session.history.nodes.map(node => ({ seq: node.seq, tokens: 10 })) }; } };
  } } };
  const enter = { kind: 'enter', messages: [] };
  assert.equal(await host.listeners.get('agent/pre-step')({ agent, modelSelection: { provider: 'xingchiap' },
    signal: new AbortController().signal }, async () => enter), enter);
  assert.equal(compacted, 1);
  assert.equal(measured, 1, 'the agent-scoped token meter prices the candidate');
  await host.dispose();
});

test('history compaction can be disabled independently of identity rotation', async () => {
  const host = await fixture({ compactHistory: false });
  assert.equal(host.listeners.has('agent/pre-step'), false);
  assert.match((await host.command('status')).text, /历史压缩已关闭/);
  await host.dispose();
});

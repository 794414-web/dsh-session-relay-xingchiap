import assert from 'node:assert/strict';
import test from 'node:test';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { RequestBudget } from '../src/budget.js';
import { createRelay } from '../src/relay.js';

// Run this integration test with the installed Desktop Electron runtime in
// ELECTRON_RUN_AS_NODE mode. Ordinary Node cannot traverse Desktop's app.asar.
const installDir = process.env.DSH_INSTALL_DIR;
assert.ok(installDir, 'DSH_INSTALL_DIR must identify the installation under test');
const requireInstalled = createRequire(pathToFileURL(resolve(installDir, 'package.json')));
const { Context } = await import(pathToFileURL(requireInstalled.resolve('@deepseek-ai/cordis')).href);
const { LlmRuntime, LlmAdapter, markAgentLoopRequest, isAgentLoopRequest } = await import(
  pathToFileURL(requireInstalled.resolve('@deepseek-ai/dsh-llm')).href
);

const PROVIDER = 'relay-integration-fake';
const UNMANAGED = 'relay-unmanaged-fake';
const MODEL = 'fake-model';
const ALIAS = '00000000-0000-4000-8000-000000000001';

function budgetFixture() {
  const data = new Map();
  let serial = 0;
  const table = {
    get: key => data.get(key),
    async put(key, value) { data.set(key, structuredClone(value)); },
  };
  const budget = new RequestBudget(table, {
    makeId: () => `00000000-0000-4000-8000-${String(++serial).padStart(12, '0')}`,
  });
  return { budget, data };
}
const FINISH = Object.freeze({ type: 'finish', reason: Object.freeze({ kind: 'stop' }) });
const USAGE = Object.freeze({
  type: 'usage',
  usage: Object.freeze({ inputTokens: 1, outputTokens: 1, totalTokens: 2 }),
});

function deepFreeze(value) {
  if (!value || typeof value !== 'object' || Object.isFrozen(value)) return value;
  for (const item of Object.values(value)) deepFreeze(item);
  return Object.freeze(value);
}

function requestFixture() {
  const replayState = deepFreeze({ response: { id: 'resp-keep', provider: PROVIDER, model: MODEL } });
  const messages = deepFreeze([
    { id: 'user-1', role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'Continue the task.' }] },
    {
      id: 'assistant-1', role: 'assistant',
      source: { kind: 'model', provider: PROVIDER, model: MODEL, replayState },
      content: [{ type: 'tool-call', id: 'call-keep', name: 'inspect', input: '{"path":"example"}' }],
    },
    {
      id: 'tool-1', role: 'tool', toolCallId: 'call-keep', name: 'inspect',
      content: [{ type: 'text', text: 'Already inspected; preserve this result.' }],
    },
  ]);
  const tools = deepFreeze([
    { name: 'inspect', description: 'A fake tool schema.', parameters: { type: 'object', properties: {} } },
  ]);
  const controller = new AbortController();
  const original = Object.freeze(markAgentLoopRequest({
    provider: PROVIDER, model: MODEL, sessionId: 'local-dsh-session',
    messages, tools, maxTokens: 128, temperature: 0.25, signal: controller.signal,
  }));
  return { original, messages, tools, replayState, controller, snapshot: JSON.stringify({ messages, tools }) };
}

async function fixture({ streamFactory, shutdownSignal } = {}) {
  const ctx = new Context();
  await ctx.plugin(LlmRuntime);
  assert.ok(ctx.llm instanceof LlmRuntime, 'use the installed LlmRuntime service');
  const received = [];
  let preparations = 0;
  class FakeAdapter extends LlmAdapter {
    async prepareCall(provider, model, signal) {
      preparations++;
      return super.prepareCall(provider, model, signal);
    }
    async resolveModel(provider, model) {
      return { provider, id: model, name: model, inputModalities: ['text'], context: { contextWindow: 4096 } };
    }
    async *stream(options) {
      received.push(options);
      if (streamFactory) { yield* streamFactory(options); return; }
      yield USAGE;
      yield FINISH;
    }
  }
  ctx.llm.registerAdapter([PROVIDER, UNMANAGED], new FakeAdapter());
  const { budget, data } = budgetFixture();
  const rotations = [];
  const relay = createRelay({ llm: ctx.llm, budget, providers: [PROVIDER], signal: shutdownSignal,
    onRotate: event => rotations.push(event) });
  const observed = [];
  ctx.on('llm/stream', (options, next) => { observed.push(options); return next(); });
  ctx.on('llm/stream', relay.middleware);
  ctx.on('llm-pi-ai/request-headers', relay.headers);
  return {
    ctx, relay, budget, data, received, observed, rotations,
    get preparations() { return preparations; },
    get rewrites() { return budget.status(PROVIDER, 'local-dsh-session')?.totalRequests ?? 0; },
    get bypasses() { return observed.filter(options => options.sessionId === ALIAS).length; },
    async close() { await relay.drain(); await budget.close(); await ctx.fiber.dispose(); },
  };
}

async function collect(stream) {
  const chunks = [];
  for await (const chunk of stream) chunks.push(chunk);
  return chunks;
}

function assertPreserved(fx, request) {
  assert.equal(fx.received.length, 1, 'one outer request produces one adapter dispatch');
  const actual = fx.received[0];
  assert.equal(actual.sessionId, ALIAS);
  assert.equal(actual.provider, request.original.provider);
  assert.equal(actual.model, request.original.model);
  assert.equal(actual.messages, request.messages, 'history array is retained by identity');
  assert.equal(actual.tools, request.tools, 'tool schemas are retained by identity');
  assert.equal(actual.messages[1].source.replayState, request.replayState, 'same-adapter replay survives');
  assert.equal(actual.messages[1].content[0].id, 'call-keep');
  assert.equal(actual.messages[2].toolCallId, 'call-keep');
  assert.equal(actual.signal, request.original.signal);
  assert.equal(actual.maxTokens, 128);
  assert.equal(actual.temperature, 0.25);
  assert.ok(Object.isFrozen(actual));
  assert.ok(Object.isFrozen(actual.messages));
  assert.ok(Object.isFrozen(actual.tools));
  assert.equal(request.original.sessionId, 'local-dsh-session', 'original identity is unchanged');
  assert.equal(JSON.stringify({ messages: request.messages, tools: request.tools }), request.snapshot);
  assert.equal(fx.observed[0], request.original);
  assert.equal(fx.observed.length, 2, 'one re-entry, with no recursive rewrite');
  assert.equal(fx.rewrites, 1);
  assert.equal(fx.bypasses, 1);
  assert.ok(isAgentLoopRequest(request.original));
  assert.equal(isAgentLoopRequest(fx.observed[1]), false, 'a copied request does not inherit the process-local loop marker');
}

test('installed Cordis stream short-circuit forwards alias and preserves frozen history, tools, and replay', async () => {
  const fx = await fixture();
  try {
    const request = requestFixture();
    const chunks = await collect(fx.ctx.llm.stream(request.original));
    assert.deepEqual(chunks, [USAGE, FINISH]);
    assertPreserved(fx, request);
    assert.equal(fx.preparations, 1);
  } finally { await fx.close(); }
});

test('prepared public path can short-circuit to a new same-route stream', async () => {
  const fx = await fixture();
  try {
    const request = requestFixture();
    const prepared = await fx.ctx.llm.prepareCall({
      provider: PROVIDER, model: MODEL, maxTokens: 128, temperature: 0.25,
    });
    assert.equal(fx.preparations, 1, 'outer prepared call captures an adapter generation');
    const chunks = await collect(prepared.stream(request.original));
    assert.deepEqual(chunks, [USAGE, FINISH]);
    assertPreserved(fx, request);
    assert.equal(fx.preparations, 2, 'nested stream prepares again; it does not reuse the outer captured dispatch');
    assert.throws(() => prepared.stream(request.original), error => error.code === 'INVALID_PREPARED_CALL');
  } finally { await fx.close(); }
});

test('concurrent outer requests each re-enter once and dispatch once', async () => {
  const fx = await fixture();
  try {
    const requests = Array.from({ length: 8 }, requestFixture);
    const results = await Promise.all(requests.map(request => collect(fx.ctx.llm.stream(request.original))));
    for (const result of results) assert.deepEqual(result, [USAGE, FINISH]);
    assert.equal(fx.received.length, 8);
    assert.equal(fx.observed.length, 16);
    assert.equal(fx.rewrites, 8);
    assert.equal(fx.bypasses, 8);
    assert.ok(fx.received.every(request => request.sessionId === ALIAS));
    for (const request of requests) assert.equal(request.original.sessionId, 'local-dsh-session');
  } finally { await fx.close(); }
});

test('requests without a local session id pass through without re-entry', async () => {
  const fx = await fixture();
  try {
    const request = requestFixture();
    const { sessionId, ...rest } = request.original;
    const auxiliary = Object.freeze(rest);
    assert.deepEqual(await collect(fx.ctx.llm.stream(auxiliary)), [USAGE, FINISH]);
    assert.equal(fx.received.length, 1);
    assert.equal(fx.received[0].sessionId, undefined);
    assert.equal(fx.rewrites, 0);
    assert.equal(fx.bypasses, 0);
  } finally { await fx.close(); }
});

async function withPiAiWire(fakeResponse, callback) {
  const wire = [];
  const previousFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    const target = String(url instanceof Request ? url.url : url);
    assert.equal(target, 'https://relay-integration.invalid/v1/responses', 'no real endpoint may be contacted');
    const body = JSON.parse(init.body);
    wire.push({ url: target, headers: new Headers(init.headers), body });
    return fakeResponse(body);
  };
  const ctx = new Context();
  const { budget, data } = budgetFixture();
  let relay;
  try {
    const piAi = await import(pathToFileURL(requireInstalled.resolve('@deepseek-ai/dsh-llm-pi-ai')).href);
    await ctx.plugin(LlmRuntime);
    const profile = {
      api: 'openai-responses', baseURL: 'https://relay-integration.invalid/v1',
      // Deliberately fake, local fixture value. No stored credentials are read.
      headers: { authorization: 'Bearer integration-test-no-secret' },
      models: [{ id: MODEL, name: 'Fake wire model', contextWindow: 8192, maxTokens: 128 }],
    };
    await ctx.plugin(piAi, { providers: {
      [PROVIDER]: { ...profile, headers: { ...profile.headers,
        session_id: 'profile-static-session', 'x-client-request-id': 'profile-static-request' } },
      [UNMANAGED]: profile,
    } });
    assert.ok(ctx.llm.listProviders().some(provider => provider.id === PROVIDER));
    relay = createRelay({ llm: ctx.llm, budget, providers: [PROVIDER] });
    let reentries = 0;
    ctx.on('llm/stream', (options, next) => {
      if (options.sessionId === ALIAS) reentries++;
      return next();
    });
    ctx.on('llm/stream', relay.middleware);
    ctx.on('llm-pi-ai/request-headers', relay.headers);
    await callback(ctx, wire, () => reentries, budget, data, relay);
  } finally {
    globalThis.fetch = previousFetch;
    await relay?.drain();
    await budget.close();
    await ctx.fiber.dispose();
  }
}

function completedResponse() {
  const message = { id: 'msg-offline', type: 'message', role: 'assistant', status: 'completed',
    content: [{ type: 'output_text', text: 'Offline fixture complete.', annotations: [] }] };
  const response = {
    id: 'resp-integration-offline', object: 'response', created_at: 1,
    model: MODEL, status: 'completed', output: [message],
    usage: { input_tokens: 7, output_tokens: 5, total_tokens: 12,
      input_tokens_details: { cached_tokens: 0 }, output_tokens_details: { reasoning_tokens: 0 } },
  };
  const payload = [
    'event: response.created\ndata: ' + JSON.stringify({ type: 'response.created', response: { ...response, status: 'in_progress' } }),
    'event: response.output_item.added\ndata: ' + JSON.stringify({ type: 'response.output_item.added', output_index: 0,
      item: { ...message, status: 'in_progress', content: [] } }),
    'event: response.output_text.delta\ndata: ' + JSON.stringify({ type: 'response.output_text.delta', output_index: 0,
      content_index: 0, delta: 'Offline fixture complete.' }),
    'event: response.output_item.done\ndata: ' + JSON.stringify({ type: 'response.output_item.done', output_index: 0, item: message }),
    'event: response.completed\ndata: ' + JSON.stringify({ type: 'response.completed', response }),
    'data: [DONE]',
  ].join('\n\n') + '\n\n';
  return new Response(payload, { status: 200, headers: { 'content-type': 'text/event-stream' } });
}

test('installed pi-ai and OpenAI SDK wire carry the alias in both headers and prompt_cache_key', async () => {
  await withPiAiWire(completedResponse, async (ctx, wire, reentries) => {
    const original = Object.freeze(markAgentLoopRequest({
      provider: PROVIDER, model: MODEL, sessionId: 'original-local-session', maxTokens: 128,
      messages: deepFreeze([
        { id: 'wire-user-1', role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'Earlier task context.' }] },
        { id: 'wire-assistant-1', role: 'assistant', source: { kind: 'model', provider: PROVIDER, model: MODEL }, content: [{ type: 'text', text: 'Earlier completed work.' }] },
        { id: 'wire-user-2', role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'Continue with retained context.' }] },
      ]),
      tools: deepFreeze([{ name: 'inspect', description: 'Fake tool', parameters: { type: 'object', properties: {} } }]),
    }));
    const prepared = await ctx.llm.prepareCall({ provider: PROVIDER, model: MODEL, maxTokens: 128 });
    const chunks = await collect(prepared.stream(original));
    assert.equal(wire.length, 1);
    assert.equal(reentries(), 1);
    const request = wire[0];
    assert.equal(request.headers.get('session_id'), ALIAS);
    assert.equal(request.headers.get('x-client-request-id'), ALIAS);
    assert.equal(request.body.prompt_cache_key, ALIAS);
    assert.equal(request.body.store, false);
    assert.equal(original.sessionId, 'original-local-session');
    assert.equal(request.body.input.length, 3);
    const body = JSON.stringify(request.body);
    for (const text of ['Earlier task context.', 'Earlier completed work.', 'Continue with retained context.']) {
      assert.ok(body.includes(text), 'serialized input must retain all earlier text');
    }
    assert.ok(request.body.tools.some(tool => tool.name === 'inspect'));
    assert.equal(chunks.at(-1).type, 'finish');
    assert.equal(chunks.at(-1).reason.kind, 'stop', JSON.stringify(chunks.at(-1)));
  });
});

test('installed pi-ai and OpenAI SDK do not retry a transient HTTP 500 within one LLM call', async () => {
  await withPiAiWire(() => new Response(JSON.stringify({ error: {
    message: 'offline integration simulated transient error', type: 'server_error', code: 'integration_test',
  } }), { status: 500, headers: { 'content-type': 'application/json', 'retry-after': '0' } }), async (ctx, wire) => {
    const original = Object.freeze({
      provider: PROVIDER, model: MODEL, sessionId: 'original-local-session',
      messages: deepFreeze([{ role: 'user', content: [{ type: 'text', text: 'Local test only.' }] }]),
    });
    const chunks = await collect(ctx.llm.stream(original));
    assert.equal(wire.length, 1, 'both SDK and pi-ai internal retry layers must be disabled');
    assert.equal(chunks.at(-1).type, 'finish');
    assert.equal(chunks.at(-1).reason.kind, 'error');
  });
});

function plainWireRequest(provider = PROVIDER, sessionId = 'wire-local-session') {
  return Object.freeze({ provider, model: MODEL, sessionId,
    messages: deepFreeze([{ role: 'user', content: [{ type: 'text', text: 'Offline continuation context.' }] }]),
  });
}

function sessionLimitResponse() {
  return new Response(JSON.stringify({
    code: 'session_turn_limit_exceeded',
    message: 'This conversation has reached 100 model turns. Run /compact to continue, or /new.',
    type: 'invalid_request_error',
  }), { status: 400, headers: { 'content-type': 'application/json' } });
}

test('installed pi-ai recovers once from the gateway session turn limit with aligned fresh wire identities', async () => {
  let attempts = 0;
  await withPiAiWire(() => ++attempts === 1 ? sessionLimitResponse() : completedResponse(), async (ctx, wire, reentries, budget, data, relay) => {
    const original = plainWireRequest();
    const chunks = await collect(ctx.llm.stream(original));
    assert.equal(chunks.at(-1).reason.kind, 'stop', JSON.stringify(chunks.at(-1)));
    assert.equal(wire.length, 2, 'one rejected request and exactly one recovery request');
    assert.notEqual(wire[0].body.prompt_cache_key, wire[1].body.prompt_cache_key);
    for (const actual of wire) {
      assert.equal(actual.headers.get('session_id'), actual.body.prompt_cache_key);
      assert.equal(actual.headers.get('x-client-request-id'), actual.body.prompt_cache_key);
      assert.deepEqual(actual.body.input, wire[0].body.input);
    }
    assert.equal(chunks.filter(chunk => chunk.type === 'finish').length, 1);
    assert.equal(chunks.filter(chunk => chunk.type === 'text-delta').map(chunk => chunk.text).join(''), 'Offline fixture complete.');
    assert.equal(budget.status(PROVIDER, original.sessionId).generation, 2);
    assert.equal(budget.status(PROVIDER, original.sessionId).requests, 1);
    assert.equal(budget.status(PROVIDER, original.sessionId).totalRequests, 2);
    assert.equal(original.sessionId, 'wire-local-session');
    for (const actual of wire) assertHeaderIdentityInactive(relay, actual.body.prompt_cache_key);
  });
});

test('installed pi-ai surfaces a repeated gateway session limit after only one recovery attempt', async () => {
  await withPiAiWire(sessionLimitResponse, async (ctx, wire, reentries, budget) => {
    const original = plainWireRequest();
    const chunks = await collect(ctx.llm.stream(original));
    assert.equal(wire.length, 2);
    assert.equal(chunks.at(-1).reason.kind, 'error');
    assert.match(chunks.at(-1).reason.failure.message, /session_turn_limit_exceeded/);
    assert.equal(chunks.filter(chunk => chunk.type === 'finish').length, 1);
    assert.equal(budget.status(PROVIDER, original.sessionId).totalRequests, 2);
  });
});

test('actual relay sends 250 installed pi-ai requests in 90/90/70 groups with all identities aligned', async () => {
  await withPiAiWire(completedResponse, async (ctx, wire, reentries, budget) => {
    const original = plainWireRequest();
    const counts = new Map();
    for (let index = 0; index < 250; index++) {
      const chunks = await collect(ctx.llm.stream(original));
      assert.equal(chunks.at(-1).reason.kind, 'stop', JSON.stringify(chunks.at(-1)));
      const actual = wire.at(-1);
      const id = actual.body.prompt_cache_key;
      assert.equal(actual.headers.get('session_id'), id);
      assert.equal(actual.headers.get('x-client-request-id'), id);
      assert.notEqual(id, original.sessionId);
      const count = (counts.get(id) ?? 0) + 1;
      assert.ok(count < 100, 'no upstream session reaches its hard request limit');
      counts.set(id, count);
    }
    assert.equal(wire.length, 250);
    assert.deepEqual([...counts.values()], [90, 90, 70]);
    assert.equal(original.sessionId, 'wire-local-session');
    assert.equal(budget.status(PROVIDER, original.sessionId).totalRequests, 250);
    assert.equal(budget.status(PROVIDER, original.sessionId).generation, 3);
    assert.equal(budget.status(PROVIDER, original.sessionId).requests, 70);
  });
});

test('unmanaged provider retains original wire identities and spends no relay budget', async () => {
  await withPiAiWire(completedResponse, async (ctx, wire, reentries, budget, data) => {
    const original = plainWireRequest(UNMANAGED, 'unmanaged-local-session');
    const chunks = await collect(ctx.llm.stream(original));
    assert.equal(chunks.at(-1).reason.kind, 'stop');
    assert.equal(wire.length, 1);
    assert.equal(wire[0].headers.get('session_id'), original.sessionId);
    assert.equal(wire[0].headers.get('x-client-request-id'), original.sessionId);
    assert.equal(wire[0].body.prompt_cache_key, original.sessionId);
    assert.equal(budget.status(UNMANAGED, original.sessionId), undefined);
    assert.equal(data.size, 0);
  });
});

test('auxiliary title and ordinary calls with one local id share the actual relay budget', async () => {
  await withPiAiWire(completedResponse, async (ctx, wire, reentries, budget) => {
    const original = plainWireRequest();
    await collect(ctx.llm.stream(original));
    await collect(ctx.llm.stream(Object.freeze({ ...original, purpose: 'session-title' })));
    await collect(ctx.llm.stream(original));
    assert.equal(wire.length, 3);
    assert.deepEqual(wire.map(request => request.body.prompt_cache_key), [ALIAS, ALIAS, ALIAS]);
    assert.equal(budget.status(PROVIDER, original.sessionId).requests, 3);
    assert.equal(budget.status(PROVIDER, original.sessionId).totalRequests, 3);
  });
});

async function settlesSoon(promise) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((resolve, reject) => {
      timer = setTimeout(() => reject(new Error('relay.drain did not settle after request cleanup')), 1000);
    })]);
  } finally { clearTimeout(timer); }
}

function assertHeaderIdentityInactive(relay, sessionId) {
  const headers = new Headers();
  relay.headers({ provider: PROVIDER, sessionId }, headers, () => headers);
  assert.equal(headers.has('session_id'), false);
  assert.equal(headers.has('x-client-request-id'), false);
}

test('pre-cancelled managed calls dispatch nothing and leave drain settled', async () => {
  const fx = await fixture();
  try {
    const request = requestFixture();
    request.controller.abort();
    const chunks = await collect(fx.ctx.llm.stream(request.original));
    assert.equal(chunks.at(-1).reason.kind, 'aborted');
    assert.equal(chunks.at(-1).reason.failure.code, 'ABORTED');
    assert.equal(fx.received.length, 0);
    assert.equal(fx.budget.status(PROVIDER, request.original.sessionId), undefined);
    await settlesSoon(fx.relay.drain());
  } finally { await fx.close(); }
});

test('consumer early return closes the adapter and clears active identities and recursion guard', async () => {
  let closed = 0;
  const fx = await fixture({ streamFactory: async function* () {
    try { yield USAGE; yield FINISH; }
    finally { closed++; }
  } });
  let iterator;
  try {
    const request = requestFixture();
    iterator = fx.ctx.llm.stream(request.original)[Symbol.asyncIterator]();
    assert.equal((await iterator.next()).value.type, 'usage');
    const nested = fx.received[0];
    const liveHeaders = new Headers();
    fx.relay.headers({ provider: PROVIDER, sessionId: nested.sessionId }, liveHeaders, () => liveHeaders);
    assert.equal(liveHeaders.get('session_id'), ALIAS);
    await iterator.return();
    assert.equal(closed, 1);
    assertHeaderIdentityInactive(fx.relay, nested.sessionId);
    await settlesSoon(fx.relay.drain());
    // Reuse that exact old nested object as a NEW external input. It must no
    // longer be in the WeakSet, so it reserves its own slot and gets a new alias.
    await collect(fx.ctx.llm.stream(nested));
    assert.equal(fx.received.length, 2);
    assert.notEqual(fx.received[1].sessionId, nested.sessionId);
    assert.equal(fx.budget.status(PROVIDER, nested.sessionId).requests, 1);
    assert.equal(fx.budget.status(PROVIDER, request.original.sessionId).requests, 1);
    assert.equal(closed, 2);
  } finally { await iterator?.return(); await fx.close(); }
});

test('shutdown aborts a live adapter and cleanup preserves the spent reservation', async () => {
  const shutdown = new AbortController();
  let closed = 0;
  const fx = await fixture({ shutdownSignal: shutdown.signal, streamFactory: async function* (options) {
    let abort;
    try {
      yield USAGE;
      await new Promise((resolve, reject) => {
        abort = () => reject(options.signal.reason);
        if (options.signal.aborted) abort();
        else options.signal.addEventListener('abort', abort, { once: true });
      });
    } finally {
      if (abort) options.signal.removeEventListener('abort', abort);
      closed++;
    }
  } });
  let iterator;
  try {
    const request = requestFixture();
    iterator = fx.ctx.llm.stream(request.original)[Symbol.asyncIterator]();
    assert.equal((await iterator.next()).value.type, 'usage');
    assert.notEqual(fx.received[0].signal, request.original.signal);
    shutdown.abort(new DOMException('offline shutdown', 'AbortError'));
    const tail = await collect({ [Symbol.asyncIterator]: () => iterator });
    assert.equal(tail.at(-1).reason.kind, 'aborted');
    assert.equal(closed, 1);
    assert.equal(fx.received[0].signal.aborted, true);
    assert.equal(request.original.signal.aborted, false);
    assert.equal(fx.budget.status(PROVIDER, request.original.sessionId).requests, 1);
    assertHeaderIdentityInactive(fx.relay, fx.received[0].sessionId);
    await settlesSoon(fx.relay.drain());
  } finally { await iterator?.return(); await fx.close(); }
});

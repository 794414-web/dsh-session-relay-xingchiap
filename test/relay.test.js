import assert from 'node:assert/strict';
import test from 'node:test';
import { RequestBudget } from '../src/budget.js';
import { createRelay } from '../src/relay.js';

function setup({ shutdown, put, streamFactory, transformOptions = options => options, deferMiddleware = false, maxCalls = Infinity } = {}) {
  const data = new Map();
  const table = { get: key => data.get(key), put: put ?? (async (key, record) => { data.set(key, record); }) };
  const budget = new RequestBudget(table);
  const dispatched = [];
  const observed = [];
  let relay;
  const llm = {
    stream(options) {
      observed.push(options);
      assert.ok(observed.length <= maxCalls, 'relay re-entry did not terminate');
      const current = transformOptions(options);
      const dispatch = async function* () {
        dispatched.push(current);
        if (streamFactory) { yield* streamFactory(current, dispatched.length); return; }
        yield { type: 'text-delta', index: 0, text: 'ok' };
        yield { type: 'finish', reason: { kind: 'stop' } };
      };
      if (!deferMiddleware) return relay.middleware(current, dispatch);
      return (async function* () {
        await Promise.resolve();
        yield* relay.middleware(current, dispatch);
      })();
    },
  };
  const rotations = [];
  relay = createRelay({ llm, budget, providers: ['managed'], signal: shutdown?.signal,
    onRotate: event => rotations.push(event) });
  return { budget, relay, llm, dispatched, observed, rotations, table };
}

async function collect(stream) {
  const chunks = [];
  for await (const chunk of stream) chunks.push(chunk);
  return chunks;
}

function request(overrides = {}) {
  return Object.freeze({
    provider: 'managed', model: 'example', sessionId: 'local-session',
    messages: Object.freeze([{ role: 'user', content: 'keep the complete task' }]),
    tools: Object.freeze([{ name: 'tool', description: 'test', parameters: {} }]),
    signal: new AbortController().signal,
    ...overrides,
  });
}

test('dispatch changes affinity only and does not duplicate the actual model request', async () => {
  const { llm, dispatched, observed } = setup();
  const original = request();
  const chunks = await collect(llm.stream(original));
  assert.equal(observed.length, 2);
  assert.equal(dispatched.length, 1);
  assert.equal(chunks.at(-1).reason.kind, 'stop');
  assert.equal(original.sessionId, 'local-session');
  assert.notEqual(dispatched[0].sessionId, original.sessionId);
  assert.strictEqual(dispatched[0].messages, original.messages);
  assert.strictEqual(dispatched[0].tools, original.tools);
  assert.equal(Object.isFrozen(dispatched[0]), true);
  assert.deepEqual(Object.getOwnPropertySymbols(original), []);
  const keys = Object.getOwnPropertySymbols(dispatched[0]);
  assert.equal(keys.length, 1);
  assert.equal(Object.getOwnPropertyDescriptor(dispatched[0], keys[0]).enumerable, true);
  assert.deepEqual(JSON.parse(JSON.stringify(dispatched[0])),
    JSON.parse(JSON.stringify({ ...original, sessionId: dispatched[0].sessionId })));
});

test('a live forwarded object or its shallow copy requires a new reservation when reused', async () => {
  for (const deferMiddleware of [false, true]) {
    for (const copy of [false, true]) {
      const fx = setup({ deferMiddleware, maxCalls: 4 });
      const original = request();
      const iterator = fx.llm.stream(original)[Symbol.asyncIterator]();
      try {
        await iterator.next();
        const forwarded = fx.dispatched[0];
        const reused = copy ? Object.freeze({ ...forwarded }) : forwarded;
        const chunks = await collect(fx.llm.stream(reused));
        assert.equal(chunks.at(-1).reason.kind, 'stop');
        assert.equal(fx.dispatched.length, 2);
        assert.notEqual(fx.dispatched[1].sessionId, forwarded.sessionId);
        assert.equal(fx.budget.status('managed', original.sessionId).totalRequests, 1);
        assert.equal(fx.budget.status('managed', forwarded.sessionId)?.totalRequests, 1);
        assert.strictEqual(fx.dispatched[1].messages, original.messages);
        assert.strictEqual(fx.dispatched[1].tools, original.tools);
      } finally {
        await iterator.return();
        await fx.relay.drain();
        await fx.budget.close();
      }
      assertInactive(fx);
    }
  }
});

test('one-shot forwarding survives shallow-copy middleware and delayed concurrent streams', async () => {
  for (const deferMiddleware of [false, true]) {
    for (const transformOptions of [options => Object.freeze({ ...options }), options => Object.freeze(Object.assign({}, options))]) {
      const fx = setup({ transformOptions, deferMiddleware, maxCalls: 16 });
      const original = request();
      try {
        const results = await Promise.all(Array.from({ length: 8 }, () => collect(fx.llm.stream(original))));
        for (const chunks of results) assert.equal(chunks.at(-1).reason.kind, 'stop');
        assert.equal(fx.observed.length, 16);
        assert.equal(fx.dispatched.length, 8);
        assert.equal(new Set(fx.dispatched.map(options => options.sessionId)).size, 1);
        assert.equal(fx.budget.status('managed', original.sessionId).totalRequests, 8);
        for (const actual of fx.dispatched) {
          assert.strictEqual(actual.messages, original.messages);
          assert.strictEqual(actual.tools, original.tools);
          assert.deepEqual(Object.keys(actual).sort(), Object.keys(original).sort());
        }
        assert.deepEqual(Object.getOwnPropertySymbols(original), []);
        assertInactive(fx);
      } finally {
        await fx.relay.drain();
        await fx.budget.close();
      }
    }
  }
});

test('concurrent reuse of an active forwarded object reserves every dispatch', async () => {
  const fx = setup({ transformOptions: options => Object.freeze({ ...options }), deferMiddleware: true, maxCalls: 18 });
  const original = request();
  const iterator = fx.llm.stream(original)[Symbol.asyncIterator]();
  try {
    await iterator.next();
    const forwarded = fx.dispatched[0];
    const results = await Promise.all(Array.from({ length: 8 }, () => collect(fx.llm.stream(forwarded))));
    for (const chunks of results) assert.equal(chunks.at(-1).reason.kind, 'stop');
    assert.equal(fx.observed.length, 18);
    assert.equal(fx.dispatched.length, 9);
    assert.equal(fx.budget.status('managed', original.sessionId).totalRequests, 1);
    assert.equal(fx.budget.status('managed', forwarded.sessionId)?.totalRequests, 8);
    assert.equal(new Set(fx.dispatched.slice(1).map(options => options.sessionId)).size, 1);
    assert.notEqual(fx.dispatched[1].sessionId, forwarded.sessionId);
  } finally {
    await iterator.return();
    await fx.relay.drain();
    await fx.budget.close();
  }
  assertInactive(fx);
});

test('unmanaged providers and calls without session ids pass through unchanged', async () => {
  const { llm, dispatched, budget } = setup();
  const unmanaged = request({ provider: 'other' });
  const stateless = request({ sessionId: undefined });
  await collect(llm.stream(unmanaged));
  await collect(llm.stream(stateless));
  assert.strictEqual(dispatched[0], unmanaged);
  assert.strictEqual(dispatched[1], stateless);
  assert.equal(budget.status('other', 'local-session'), undefined);
});

test('title and compaction calls share the main conversation request budget', async () => {
  const { llm, dispatched, budget } = setup();
  for (let index = 0; index < 91; index++) {
    await collect(llm.stream(request({ purpose: [undefined, 'session-title', 'compaction'][index % 3] })));
  }
  assert.equal(new Set(dispatched.slice(0, 90).map(item => item.sessionId)).size, 1);
  assert.notEqual(dispatched[89].sessionId, dispatched[90].sessionId);
  assert.equal(budget.status('managed', 'local-session').totalRequests, 91);
});

test('storage failure produces a terminal error without sending to the provider', async () => {
  const { llm, dispatched } = setup({ put: async () => { throw new Error('storage unavailable'); } });
  const chunks = await collect(llm.stream(request()));
  assert.equal(dispatched.length, 0);
  assert.equal(chunks.at(-1).reason.kind, 'error');
  assert.equal(chunks.at(-1).reason.failure.code, 'INVALID_CONFIG');
});

test('shutdown cancels an already-started call and drains without another request', async () => {
  const shutdown = new AbortController();
  const { llm, dispatched, relay } = setup({ shutdown });
  const stream = llm.stream(request())[Symbol.asyncIterator]();
  await stream.next();
  assert.equal(dispatched.length, 1);
  shutdown.abort();
  assert.equal(dispatched[0].signal.aborted, true);
  await stream.return();
  await relay.drain();
  const afterShutdown = await collect(llm.stream(request()));
  assert.equal(afterShutdown.at(-1).reason.kind, 'aborted');
  assert.equal(dispatched.length, 1);
});

test('an early consumer return closes the inner generator and releases affinity header tracking', async () => {
  const { llm, dispatched, relay } = setup();
  const stream = llm.stream(request())[Symbol.asyncIterator]();
  await stream.next();
  const actual = dispatched[0];
  const before = new Headers({ session_id: 'profile-override' });
  relay.headers(actual, before, () => before);
  assert.equal(before.get('session_id'), actual.sessionId);
  await stream.return();
  await relay.drain();
  const after = new Headers({ session_id: 'profile-override' });
  relay.headers(actual, after, () => after);
  assert.equal(after.get('session_id'), 'profile-override');
});

const LIMIT_FAILURE = Object.freeze({
  code: 'INVALID_REQUEST',
  message: 'xingchiap API error (400): ' + JSON.stringify({
    code: 'session_turn_limit_exceeded', message: 'This conversation has reached 100 model turns.', type: 'invalid_request_error',
  }),
});
const LIMIT = Object.freeze({ type: 'finish', reason: Object.freeze({ kind: 'error', failure: LIMIT_FAILURE }) });
const USAGE = Object.freeze({ type: 'usage', usage: Object.freeze({ inputTokens: 0, outputTokens: 0, totalTokens: 0 }) });
const TEXT = Object.freeze({ type: 'text-delta', index: 0, text: 'recovered' });
const STOP = Object.freeze({ type: 'finish', reason: Object.freeze({ kind: 'stop' }) });

function assertInactive(fx) {
  for (const options of fx.dispatched) {
    const headers = new Headers();
    fx.relay.headers(options, headers, () => headers);
    assert.equal(headers.has('session_id'), false);
    assert.equal(headers.has('x-client-request-id'), false);
  }
}

test('a session limit before output rotates once, preserves the request, and suppresses the rejected finish', async () => {
  let closed = 0;
  const fx = setup({ streamFactory: async function* (options, attempt) {
    try {
      if (attempt === 1) { yield USAGE; yield LIMIT; return; }
      yield TEXT;
      yield STOP;
    } finally { closed++; }
  } });
  const original = request({ replay: Object.freeze({ id: 'keep' }), purpose: 'compaction' });
  const chunks = await collect(fx.llm.stream(original));
  assert.deepEqual(chunks, [USAGE, TEXT, STOP]);
  assert.equal(fx.dispatched.length, 2);
  assert.notEqual(fx.dispatched[0].sessionId, fx.dispatched[1].sessionId);
  for (const actual of fx.dispatched) {
    assert.equal(Object.isFrozen(actual), true);
    for (const key of Object.keys(original).filter(key => key !== 'sessionId')) assert.strictEqual(actual[key], original[key]);
  }
  assert.equal(fx.budget.status('managed', 'local-session').generation, 2);
  assert.equal(fx.budget.status('managed', 'local-session').requests, 1);
  assert.equal(fx.budget.status('managed', 'local-session').totalRequests, 2);
  assert.equal(fx.rotations.length, 1);
  assert.equal(closed, 2);
  assertInactive(fx);
  await fx.relay.drain();
});

test('copied delayed recovery streams use a separate one-shot capability for each attempt', async () => {
  for (const repeated of [false, true]) {
    const fx = setup({ transformOptions: options => Object.freeze({ ...options }), deferMiddleware: true, maxCalls: 3,
      streamFactory: async function* (options, attempt) {
        if (attempt === 1 || repeated) yield LIMIT;
        else { yield TEXT; yield STOP; }
      } });
    const original = request({ replay: Object.freeze({ id: 'keep' }) });
    try {
      assert.deepEqual(await collect(fx.llm.stream(original)), repeated ? [LIMIT] : [TEXT, STOP]);
      assert.equal(fx.observed.length, 3);
      assert.equal(fx.dispatched.length, 2);
      assert.notEqual(fx.dispatched[0].sessionId, fx.dispatched[1].sessionId);
      for (const actual of fx.dispatched) {
        for (const key of Object.keys(original).filter(key => key !== 'sessionId')) assert.strictEqual(actual[key], original[key]);
      }
      assert.equal(fx.budget.status('managed', original.sessionId).totalRequests, 2);
      assert.equal(fx.budget.status('managed', original.sessionId).generation, 2);
      assertInactive(fx);
    } finally {
      await fx.relay.drain();
      await fx.budget.close();
    }
  }
});

test('structured errors and supported flattened JSON envelopes recover using the exact upstream code', async () => {
  const payload = { code: 'session_turn_limit_exceeded', message: 'Limit reached' };
  const failures = [
    { code: payload.code, message: 'limit' },
    { code: 'INVALID_REQUEST', message: JSON.stringify(payload) },
    { code: 'INVALID_REQUEST', message: '400 ' + JSON.stringify(payload) },
    { code: 'INVALID_REQUEST', message: 'xingchiap API error (400): ' + JSON.stringify({ error: payload }) },
  ];
  for (const failure of failures) {
    const fx = setup({ streamFactory: async function* (options, attempt) {
      if (attempt === 1) yield { type: 'finish', reason: { kind: 'error', failure } };
      else { yield TEXT; yield STOP; }
    } });
    assert.equal((await collect(fx.llm.stream(request()))).at(-1).reason.kind, 'stop');
    assert.equal(fx.dispatched.length, 2);
    assertInactive(fx);
  }
});

test('ordinary errors, prose mentions, malformed bodies, and other HTTP statuses never rotate', async () => {
  const code = 'session_turn_limit_exceeded';
  const failures = [
    { code: 'INVALID_REQUEST', message: '400 invalid request' },
    { code: 'INVALID_REQUEST', message: 'A user quoted ' + code },
    { code: 'INVALID_REQUEST', message: 'xingchiap API error (400): {"code":' },
    { code: 'INVALID_REQUEST', message: '400 ' + JSON.stringify({ code: 'other_error', message: code }) },
    { code: 'SERVER', message: 'xingchiap API error (500): ' + JSON.stringify({ code }) },
    { code: 'AUTH', message: '401 ' + JSON.stringify({ code }) },
    { code: 'RATE_LIMIT', message: '429 rate limit' },
    { code: 'CONTEXT_WINDOW_EXCEEDED', message: 'context is too long' },
    { code: 'QUOTA_EXCEEDED', message: 'quota exhausted' },
  ];
  for (const failure of failures) {
    const expected = { type: 'finish', reason: { kind: 'error', failure } };
    const fx = setup({ streamFactory: async function* () { yield expected; } });
    assert.deepEqual(await collect(fx.llm.stream(request())), [expected]);
    assert.equal(fx.dispatched.length, 1);
    assert.equal(fx.rotations.length, 0);
    assertInactive(fx);
  }
});

test('a repeated limit is surfaced after one retry and keeps both spent requests', async () => {
  const fx = setup({ streamFactory: async function* () { yield LIMIT; } });
  assert.deepEqual(await collect(fx.llm.stream(request())), [LIMIT]);
  assert.equal(fx.dispatched.length, 2);
  assert.equal(fx.budget.status('managed', 'local-session').totalRequests, 2);
  assert.equal(fx.budget.status('managed', 'local-session').generation, 2);
  assertInactive(fx);
  await fx.relay.drain();
});

test('text, reasoning, tool calls, and block boundaries all disable recovery replay', async () => {
  const prefixes = [
    TEXT,
    { type: 'reasoning-delta', index: 0, text: 'thinking' },
    { type: 'block-start', index: 0, blockType: 'text' },
    { type: 'block-start', index: 0, blockType: 'tool-call' },
    { type: 'tool-call-delta', index: 0, id: 'call-1', name: 'inspect', argumentsDelta: '{}' },
    { type: 'block-end', index: 0, block: { type: 'text', text: '' } },
  ];
  for (const prefix of prefixes) {
    const fx = setup({ streamFactory: async function* () { yield prefix; yield LIMIT; } });
    assert.deepEqual(await collect(fx.llm.stream(request())), [prefix, LIMIT]);
    assert.equal(fx.dispatched.length, 1);
    assert.equal(fx.budget.status('managed', 'local-session').generation, 1);
    assertInactive(fx);
  }
});

test('a thrown session limit can recover, but repeated or unrelated exceptions propagate', async () => {
  const limit = Object.assign(new Error('limit'), { code: 'session_turn_limit_exceeded' });
  const fx = setup({ streamFactory: async function* (options, attempt) {
    if (attempt === 1) throw limit;
    yield TEXT; yield STOP;
  } });
  assert.deepEqual(await collect(fx.llm.stream(request())), [TEXT, STOP]);
  assert.equal(fx.dispatched.length, 2);
  assertInactive(fx);
  for (const error of [limit, new Error('unrelated transport failure')]) {
    const failed = setup({ streamFactory: async function* () { throw error; } });
    await assert.rejects(collect(failed.llm.stream(request())), actual => actual === error);
    assert.equal(failed.dispatched.length, error === limit ? 2 : 1);
    assertInactive(failed);
    await failed.relay.drain();
  }
});

test('cancellation while closing the rejected stream prevents recovery dispatch', async () => {
  for (const shutdownRequested of [false, true]) {
    const controller = new AbortController();
    const shutdown = new AbortController();
    const fx = setup({ shutdown, streamFactory: async function* () {
      try { yield LIMIT; }
      finally { (shutdownRequested ? shutdown : controller).abort(); }
    } });
    const chunks = await collect(fx.llm.stream(request({ signal: controller.signal })));
    assert.equal(chunks.at(-1).reason.kind, 'aborted');
    assert.equal(fx.dispatched.length, 1);
    assert.equal(fx.budget.status('managed', 'local-session').totalRequests, 1);
    assertInactive(fx);
    await fx.relay.drain();
  }
});

test('recovery persistence failure sends no second upstream request', async () => {
  const fx = setup({ streamFactory: async function* () {
    fx.table.put = async () => { throw new Error('recovery disk full'); };
    yield LIMIT;
  } });
  const chunks = await collect(fx.llm.stream(request()));
  assert.equal(chunks.at(-1).reason.failure.code, 'INVALID_CONFIG');
  assert.match(chunks.at(-1).reason.failure.message, /No recovery request was sent/);
  assert.equal(fx.dispatched.length, 1);
  assert.equal(fx.budget.status('managed', 'local-session').generation, 1);
  assert.equal(fx.budget.status('managed', 'local-session').totalRequests, 1);
  assertInactive(fx);
  await fx.relay.drain();
});

test('cancellation during recovery persistence keeps its slot without dispatching a second request', async () => {
  const controller = new AbortController();
  const fx = setup({ streamFactory: async function* () {
    const put = fx.table.put;
    fx.table.put = async (...args) => { await put(...args); controller.abort(); };
    yield LIMIT;
  } });
  const chunks = await collect(fx.llm.stream(request({ signal: controller.signal })));
  assert.equal(chunks.at(-1).reason.kind, 'aborted');
  assert.equal(fx.dispatched.length, 1);
  assert.equal(fx.budget.status('managed', 'local-session').generation, 2);
  assert.equal(fx.budget.status('managed', 'local-session').requests, 1);
  assert.equal(fx.budget.status('managed', 'local-session').totalRequests, 2);
  assertInactive(fx);
  await fx.relay.drain();
});

test('a close failure of the rejected stream propagates and does not send a recovery request', async () => {
  const error = new Error('rejected stream cleanup failed');
  const fx = setup({ streamFactory: async function* () {
    try { yield LIMIT; }
    finally { throw error; }
  } });
  await assert.rejects(collect(fx.llm.stream(request())), actual => actual === error);
  assert.equal(fx.dispatched.length, 1);
  assertInactive(fx);
  await fx.relay.drain();
});

test('concurrent failures of one identity share one recovery generation', async () => {
  const gate = Promise.withResolvers();
  let initialId;
  let rejected = 0;
  const fx = setup({ streamFactory: async function* (options) {
    initialId ??= options.sessionId;
    if (options.sessionId === initialId) {
      if (++rejected === 8) gate.resolve();
      await gate.promise;
      yield LIMIT;
    } else { yield TEXT; yield STOP; }
  } });
  const chunks = await Promise.all(Array.from({ length: 8 }, () => collect(fx.llm.stream(request()))));
  for (const result of chunks) assert.deepEqual(result, [TEXT, STOP]);
  assert.equal(fx.dispatched.length, 16);
  assert.equal(new Set(fx.dispatched.map(options => options.sessionId)).size, 2);
  assert.equal(fx.rotations.length, 1);
  assert.equal(fx.budget.status('managed', 'local-session').generation, 2);
  assert.equal(fx.budget.status('managed', 'local-session').requests, 8);
  assert.equal(fx.budget.status('managed', 'local-session').totalRequests, 16);
  assertInactive(fx);
  await fx.relay.drain();
});

test('a late failure reuses an identity already prepared by manual rotation', async () => {
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const fx = setup({ streamFactory: async function* (options, attempt) {
    if (attempt === 1) { started.resolve(); await release.promise; yield LIMIT; }
    else { yield TEXT; yield STOP; }
  } });
  const pending = collect(fx.llm.stream(request()));
  await started.promise;
  const manual = await fx.budget.rotate('managed', 'local-session');
  release.resolve();
  assert.deepEqual(await pending, [TEXT, STOP]);
  assert.equal(fx.dispatched[1].sessionId, manual.upstreamSessionId);
  assert.equal(fx.budget.status('managed', 'local-session').generation, manual.generation);
  assert.equal(fx.rotations.length, 0);
  assertInactive(fx);
});

test('consumer return during recovery closes the second stream and clears all tracking', async () => {
  let closed = 0;
  const fx = setup({ streamFactory: async function* (options, attempt) {
    try {
      if (attempt === 1) yield LIMIT;
      else { yield TEXT; yield STOP; }
    } finally { closed++; }
  } });
  const iterator = fx.llm.stream(request())[Symbol.asyncIterator]();
  assert.deepEqual((await iterator.next()).value, TEXT);
  await iterator.return();
  assert.equal(closed, 2);
  assert.equal(fx.dispatched.length, 2);
  assertInactive(fx);
  await fx.relay.drain();
});

import assert from 'node:assert/strict';
import test from 'node:test';
import { RequestBudget, stateKey, validateRotateAfter } from '../src/budget.js';

function fixture() {
  const data = new Map();
  let serial = 0;
  const table = {
    get: key => data.get(key),
    async put(key, value) { data.set(key, structuredClone(value)); },
  };
  const options = {
    makeId: () => `00000000-0000-4000-8000-${String(++serial).padStart(12, '0')}`,
    now: () => '2026-12-11T00:00:00.000Z',
  };
  return { data, table, options, budget: new RequestBudget(table, options) };
}

test('250 requests stay under a simulated hard 100-request cap', async () => {
  const { budget } = fixture();
  const server = new Map();
  const counts = [];
  for (let request = 0; request < 250; request++) {
    const reserved = await budget.reserve('gateway', 'local-session');
    const count = (server.get(reserved.upstreamSessionId) ?? 0) + 1;
    assert.ok(count <= 100, 'upstream rejected a request at its hard cap');
    server.set(reserved.upstreamSessionId, count);
    counts.push(reserved.requests);
  }
  assert.deepEqual([...server.values()], [90, 90, 70]);
  assert.equal(counts[89], 90);
  assert.equal(counts[90], 1);
  await budget.close();
});

test('concurrent main, tool-loop, auxiliary and retry calls reserve distinct slots', async () => {
  const { budget } = fixture();
  const requests = await Promise.all(Array.from({ length: 271 }, () => budget.reserve('gateway', 'same-local-id')));
  const groups = Map.groupBy(requests, request => request.upstreamSessionId);
  assert.deepEqual([...groups.values()].map(group => group.length), [90, 90, 90, 1]);
  for (const group of groups.values()) {
    assert.equal(new Set(group.map(request => request.requests)).size, group.length);
  }
});

test('restart retains the upstream identity and its spent slots', async () => {
  const { budget, table, options } = fixture();
  for (let request = 0; request < 89; request++) await budget.reserve('gateway', 'local');
  const oldId = budget.status('gateway', 'local').upstreamSessionId;
  await budget.close();
  const restored = new RequestBudget(table, options);
  const ninetieth = await restored.reserve('gateway', 'local');
  assert.equal(ninetieth.upstreamSessionId, oldId);
  assert.equal(ninetieth.requests, 90);
  const next = await restored.reserve('gateway', 'local');
  assert.notEqual(next.upstreamSessionId, oldId);
  assert.equal(next.generation, 2);
  assert.equal(next.totalRequests, 91);
});

test('providers and local sessions have independent budgets', async () => {
  const { budget } = fixture();
  const first = await budget.reserve('a', 'local');
  const second = await budget.reserve('b', 'local');
  const third = await budget.reserve('a', 'other');
  assert.equal(new Set([first, second, third].map(record => record.upstreamSessionId)).size, 3);
  assert.notEqual(stateKey('a', 'bc'), stateKey('ab', 'c'));
});

test('cancellation before reservation does not spend a slot', async () => {
  const { budget } = fixture();
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(budget.reserve('a', 'local', controller.signal), { name: 'AbortError' });
  assert.equal(budget.status('a', 'local'), undefined);
});

test('cancellation during persistence keeps the conservatively spent slot', async () => {
  const { table, options } = fixture();
  const controller = new AbortController();
  const put = table.put;
  table.put = async (...args) => { await put(...args); controller.abort(); };
  const budget = new RequestBudget(table, options);
  await assert.rejects(budget.reserve('a', 'local', controller.signal), { name: 'AbortError' });
  assert.equal(budget.status('a', 'local').requests, 1);
});

test('a persistence failure cannot authorize dispatch', async () => {
  const { table, options } = fixture();
  table.put = async () => { throw new Error('disk full'); };
  const budget = new RequestBudget(table, options);
  await assert.rejects(budget.reserve('a', 'local'), /disk full/);
  assert.equal(budget.status('a', 'local'), undefined);
});

test('invalid stored state fails rather than resetting an existing session counter', async () => {
  const { data, budget } = fixture();
  data.set(stateKey('a', 'local'), { version: 2 });
  await assert.rejects(budget.reserve('a', 'local'), /Invalid session relay state/);
});

test('manual rotation only changes the next request identity', async () => {
  const { budget } = fixture();
  const first = await budget.reserve('a', 'local');
  const rotated = await budget.rotate('a', 'local');
  assert.equal(rotated.requests, 0);
  assert.equal(rotated.totalRequests, 1);
  const next = await budget.reserve('a', 'local');
  assert.equal(next.upstreamSessionId, rotated.upstreamSessionId);
  assert.notEqual(next.upstreamSessionId, first.upstreamSessionId);
  assert.equal(next.requests, 1);
});

test('threshold changes rotate a session that already exceeds the new threshold', async () => {
  const { table, options } = fixture();
  const before = new RequestBudget(table, { ...options, rotateAfter: 99 });
  for (let request = 0; request < 85; request++) await before.reserve('a', 'local');
  await before.close();
  const after = new RequestBudget(table, { ...options, rotateAfter: 80 });
  assert.equal((await after.reserve('a', 'local')).requests, 1);
});

test('invalid thresholds and requests after shutdown are refused', async () => {
  for (const value of [0, 100, -1, 1.5, '90', NaN]) assert.throws(() => validateRotateAfter(value));
  const { budget } = fixture();
  await budget.close();
  await assert.rejects(budget.reserve('a', 'local'), /shutting down/);
});

test('session-limit recovery atomically rotates and reserves a fresh identity that survives restart', async () => {
  const { budget, table, options } = fixture();
  const original = await budget.reserve('a', 'local');
  const recovered = await budget.reserveAfterLimit('a', 'local', original.upstreamSessionId);
  assert.notEqual(recovered.upstreamSessionId, original.upstreamSessionId);
  assert.equal(recovered.rotated, true);
  assert.equal(recovered.generation, 2);
  assert.equal(recovered.requests, 1);
  assert.equal(recovered.totalRequests, 2);
  await budget.close();
  const restarted = new RequestBudget(table, options);
  const next = await restarted.reserve('a', 'local');
  assert.equal(next.upstreamSessionId, recovered.upstreamSessionId);
  assert.equal(next.requests, 2);
  assert.equal(next.totalRequests, 3);
});

test('concurrent recovery reuses newer identities while still respecting every request cap', async () => {
  const { budget } = fixture();
  const original = await budget.reserve('a', 'local');
  const recovered = await Promise.all(Array.from({ length: 181 }, () =>
    budget.reserveAfterLimit('a', 'local', original.upstreamSessionId)));
  const groups = Map.groupBy(recovered, request => request.upstreamSessionId);
  assert.deepEqual([...groups.values()].map(group => group.length), [90, 90, 1]);
  assert.equal(groups.has(original.upstreamSessionId), false);
  assert.equal(recovered.filter(record => record.rotated).length, 3);
  assert.equal(budget.status('a', 'local').generation, 4);
  assert.equal(budget.status('a', 'local').totalRequests, 182);
});

test('late recovery reuses manual rotation until that newer identity fills its own budget', async () => {
  const { budget } = fixture();
  const original = await budget.reserve('a', 'local');
  const manual = await budget.rotate('a', 'local');
  const first = await budget.reserveAfterLimit('a', 'local', original.upstreamSessionId);
  assert.equal(first.upstreamSessionId, manual.upstreamSessionId);
  assert.equal(first.generation, manual.generation);
  assert.equal(first.rotated, false);
  for (let index = 1; index < 90; index++) await budget.reserve('a', 'local');
  const afterFull = await budget.reserveAfterLimit('a', 'local', original.upstreamSessionId);
  assert.notEqual(afterFull.upstreamSessionId, manual.upstreamSessionId);
  assert.equal(afterFull.generation, manual.generation + 1);
  assert.equal(afterFull.requests, 1);
});

test('cancellation before recovery persistence keeps the rejected identity and dispatch budget unchanged', async () => {
  const { budget } = fixture();
  const original = await budget.reserve('a', 'local');
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(budget.reserveAfterLimit('a', 'local', original.upstreamSessionId, controller.signal), { name: 'AbortError' });
  assert.equal(budget.status('a', 'local').upstreamSessionId, original.upstreamSessionId);
  assert.equal(budget.status('a', 'local').totalRequests, 1);
});

test('cancellation during recovery persistence keeps the conservatively spent new reservation', async () => {
  const { budget, table } = fixture();
  const original = await budget.reserve('a', 'local');
  const controller = new AbortController();
  const put = table.put;
  table.put = async (...args) => { await put(...args); controller.abort(); };
  await assert.rejects(budget.reserveAfterLimit('a', 'local', original.upstreamSessionId, controller.signal), { name: 'AbortError' });
  const record = budget.status('a', 'local');
  assert.notEqual(record.upstreamSessionId, original.upstreamSessionId);
  assert.equal(record.generation, 2);
  assert.equal(record.requests, 1);
  assert.equal(record.totalRequests, 2);
});

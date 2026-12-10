import assert from 'node:assert/strict';
import test from 'node:test';
import { assistantCount, createHistoryGuard, historyProjection, selectHistoryPrefix, selectHistoryRanges, validateHistoryPolicy, MAX_SHRINK_FAILURES } from '../src/history.js';

function fixture(count, { tools = false, compact = true, shutdown, leading = [], instructions = {} } = {}) {
  const events = new Map();
  let serial = 0;
  let state = historyProjection.init();
  const nodes = [];
  function append(type, data = {}) {
    const seq = ++serial;
    const event = { seq, type, data, surfaceOp: 'append' };
    events.set(seq, event);
    state = historyProjection.apply(state, event);
    nodes.push(seq);
    return seq;
  }
  append('system/message');
  for (const type of leading) append(type);
  for (let i = 0; i < count; i++) {
    for (const type of instructions[i] ?? []) append(type);
    append('user/message', { text: `Request ${i}` });
    append('assistant/message', { message: { content: tools
      ? [{ type: 'tool-call', id: `tool-${i}-a` }, { type: 'tool-call', id: `tool-${i}-b` }]
      : [{ type: 'text', text: `Completed ${i}` }] } });
    if (tools) { append('tool/result'); append('tool/result'); }
  }
  const latest = append('user/message', { text: 'Continue with current work.' });
  const session = { surface: { nodes, replaceGeneration: 0 }, eventAt: seq => events.get(seq) };
  const agent = { session };
  const ranges = [];
  const engine = { async compactRegion(start, end, actual, signal) {
    assert.equal(actual, agent);
    signal?.throwIfAborted();
    const from = nodes.indexOf(start);
    const to = nodes.indexOf(end);
    const old = nodes.slice(from, to + 1).map(seq => events.get(seq));
    const assistants = old.filter(event => event.type === 'assistant/message').length;
    assert.ok(assistants > 0 && assistants <= 80, 'summary input stays below the actual gateway cap');
    let pending = 0;
    for (const event of old) {
      if (event.type === 'assistant/message') pending += event.data.message.content.filter(block => block.type === 'tool-call').length;
      if (event.type === 'tool/result') pending--;
      assert.ok(pending >= 0);
    }
    assert.equal(pending, 0, 'no tool pair straddles a replacement boundary');
    ranges.push({ start, end, assistants, seqs: old.map(event => event.seq) });
    const checkpoint = ++serial;
    const event = { seq: checkpoint, type: 'user/message', data: { text: 'Durable summary of completed work.' },
      surfaceOp: { op: 'replace', startSeq: start, endSeq: end } };
    events.set(checkpoint, event);
    state = historyProjection.apply(state, event);
    nodes.splice(from, to - from + 1, checkpoint);
    session.surface.replaceGeneration++;
  } };
  const historyOf = () => state;
  const guard = createHistoryGuard({ compaction: () => compact ? engine : undefined, historyOf, signal: shutdown?.signal });
  return { session, agent, guard, engine, events, nodes, ranges, latest, historyOf, append };
}

test('only assistant surface messages count, not stored raw history or requests', async () => {
  const fx = fixture(89);
  assert.equal(await fx.guard.ensure(fx.agent), 0);
  assert.equal(fx.ranges.length, 0);
  assert.equal(assistantCount(fx.historyOf()), 89);
});

test('90 assistant messages compact once to 20 and preserve the system head and newest request', async () => {
  const fx = fixture(90);
  const rawSize = fx.events.size;
  const system = fx.nodes[0];
  assert.equal(await fx.guard.ensure(fx.agent), 1);
  assert.equal(assistantCount(fx.historyOf()), 20);
  assert.equal(fx.ranges[0].assistants, 70);
  assert.equal(fx.nodes[0], system);
  assert.equal(fx.nodes.at(-1), fx.latest);
  assert.equal(fx.events.size, rawSize + 1, 'shadowed source records are not deleted');
});

test('all leading and interleaved system/developer instructions stay verbatim in surface order', async () => {
  const fx = fixture(101, { tools: true, leading: ['developer/message', 'system/message'],
    instructions: { 35: ['developer/message'], 65: ['system/message', 'developer/message'] } });
  const protectedSeqs = fx.nodes.filter(seq => ['system/message', 'developer/message'].includes(fx.events.get(seq).type));
  const recent = fx.historyOf().nodes.filter(node => node.type === 'assistant/message').slice(-20).map(node => node.seq);
  await fx.guard.ensure(fx.agent);
  assert.ok(assistantCount(fx.historyOf()) < 90);
  assert.deepEqual(fx.nodes.filter(seq => protectedSeqs.includes(seq)), protectedSeqs);
  for (const range of fx.ranges) assert.ok(range.seqs.every(seq => !protectedSeqs.includes(seq)));
  for (const seq of recent) assert.ok(fx.nodes.includes(seq), 'recent replies are not selected after instruction barriers');
  assert.equal(fx.nodes.at(-1), fx.latest);
});

test('a tool pair crossing an instruction barrier is skipped as a whole', () => {
  const state = fixture(101).historyOf();
  const first = state.nodes.findIndex(node => node.type === 'assistant/message');
  const nodes = state.nodes.flatMap((node, index) => index === first
    ? [{ ...node, calls: 1 }, { seq: -1, type: 'developer/message', calls: 0 }, { seq: -2, type: 'tool/result', calls: 0 }]
    : [node]);
  const range = selectHistoryPrefix({ ...state, nodes });
  assert.equal(range.start, state.nodes[first + 1].seq);
  const selected = nodes.slice(nodes.findIndex(node => node.seq === range.start), nodes.findIndex(node => node.seq === range.end) + 1);
  assert.ok(selected.every(node => node.type !== 'developer/message' && node.seq !== -2));
  assert.ok(selected.filter(node => node.type === 'assistant/message').length <= 80);
});

test('protected boundaries never consume a recent reply to find a replacement', () => {
  const nodes = [
    ...Array.from({ length: 70 }, (_, index) => ({ seq: index, type: 'assistant/message', calls: index === 0 ? 1 : 0 })),
    { seq: 70, type: 'developer/message', calls: 0 },
    { seq: 71, type: 'tool/result', calls: 0 },
    ...Array.from({ length: 20 }, (_, index) => ({ seq: 72 + index, type: 'assistant/message', calls: 0 })),
  ];
  assert.throws(() => selectHistoryPrefix({ nodes, assistants: 90 }), /without replacing system\/developer instructions/);
});

test('an existing 101-assistant conversation is repaired using an 80-assistant summary', async () => {
  const fx = fixture(101);
  assert.equal(await fx.guard.ensure(fx.agent), 1);
  assert.equal(fx.ranges[0].assistants, 80);
  assert.equal(assistantCount(fx.historyOf()), 21);
});

test('very long histories compact in bounded batches with non-monotonic replacement seqs', async () => {
  const fx = fixture(300, { tools: true });
  const raw = [...fx.nodes];
  assert.equal(await fx.guard.ensure(fx.agent), 3);
  assert.deepEqual(fx.ranges.map(range => range.assistants), [80, 80, 80]);
  assert.equal(assistantCount(fx.historyOf()), 60);
  assert.ok(fx.ranges[1].start > fx.ranges[1].end, 'selection follows surface order, not numeric seq order');
  for (const seq of raw) assert.ok(fx.events.has(seq));
});

test('multiple tool calls stay together and an unresolved pair is retained', async () => {
  const fx = fixture(101, { tools: true });
  const state = fx.historyOf();
  const openTail = { ...state, nodes: state.nodes.filter(node => ![state.nodes.at(-3).seq, state.nodes.at(-2).seq].includes(node.seq)) };
  const prefix = selectHistoryPrefix(openTail);
  assert.equal(prefix.assistantsBefore, 101);
  assert.ok(prefix.end < state.nodes.at(-4).seq, 'the current unresolved pair stays outside the selected prefix');
  await fx.guard.ensure(fx.agent);
  assert.equal(assistantCount(fx.historyOf()), 21);
  assert.equal(fx.nodes.at(-1), fx.latest);
});

test('no safe prefix, missing backend, and no durable progress stop before an oversized request', async () => {
  const missing = fixture(90, { compact: false });
  await assert.rejects(missing.guard.ensure(missing.agent), /compaction backend/);
  assert.equal(assistantCount(missing.historyOf()), 90);
  const noProgress = fixture(90);
  noProgress.engine.compactRegion = async () => {};
  await assert.rejects(noProgress.guard.ensure(noProgress.agent), /no durable progress/);
  const unbalanced = fixture(90, { tools: true }).historyOf();
  const noResults = { ...unbalanced, nodes: unbalanced.nodes.filter(node => node.type !== 'tool/result') };
  assert.throws(() => selectHistoryPrefix(noResults), /closed tool-pair boundary/);
});

test('summary failure preserves source history and never falls through to a model request', async () => {
  const fx = fixture(101);
  const before = [...fx.nodes];
  fx.engine.compactRegion = async () => { throw new Error('summary failed'); };
  await assert.rejects(fx.guard.ensure(fx.agent), /summary failed/);
  assert.deepEqual(fx.nodes, before);
  await fx.guard.drain();
});

test('pre-cancellation and unload abort compaction and let drain settle', async () => {
  const shutdown = new AbortController();
  const fx = fixture(90, { shutdown });
  shutdown.abort(new Error('disabled'));
  await assert.rejects(fx.guard.ensure(fx.agent), /disabled/);
  assert.equal(fx.ranges.length, 0);
  await fx.guard.drain();
});

test('concurrent checks share one compaction and never summarize a replaced range twice', async () => {
  const fx = fixture(101);
  const original = fx.engine.compactRegion;
  fx.engine.compactRegion = async (...args) => { await Promise.resolve(); return original(...args); };
  await Promise.all([fx.guard.ensure(fx.agent), fx.guard.ensure(fx.agent)]);
  assert.equal(fx.ranges.length, 1);
});

test('joining a running summary respects each callers cancellation without cancelling the owner', async () => {
  const fx = fixture(101);
  let release;
  const gate = new Promise(resolve => { release = resolve; });
  const original = fx.engine.compactRegion;
  fx.engine.compactRegion = async (...args) => { await gate; return original(...args); };
  const owner = fx.guard.ensure(fx.agent);
  const cancelled = new AbortController();
  cancelled.abort(new Error('already cancelled'));
  await assert.rejects(fx.guard.ensure(fx.agent, cancelled.signal), /already cancelled/);
  const later = new AbortController();
  const joining = fx.guard.ensure(fx.agent, later.signal);
  later.abort(new Error('cancel joining'));
  await assert.rejects(joining, /cancel joining/);
  release();
  assert.equal(await owner, 1);
  assert.equal(fx.ranges.length, 1);
  await fx.guard.drain();
});

const shrinkError = () => new Error('summary is not smaller than the shadowed content (1191 estimated framed tokens >= 442)');

function measured(fx, tokens = () => 10) {
  return { nodes: fx.historyOf().nodes.map(node => ({ seq: node.seq, tokens: tokens(node) })) };
}

test('all old instruction-bounded candidates are priced after recent-reply clipping', () => {
  const fx = fixture(90, { instructions: { 1: ['developer/message'], 13: ['system/message'] } });
  const candidates = selectHistoryRanges(fx.historyOf());
  assert.deepEqual(candidates.map(range => range.assistants), [57, 12, 1]);
  const prices = new Map(candidates.map(range => [range.start, { 1: 442, 12: 13308, 57: 10000 }[range.assistants]]));
  const measurement = measured(fx, node => prices.get(node.seq) ?? 0);
  const selected = selectHistoryPrefix(fx.historyOf(), {}, measurement);
  assert.equal(selected.assistants, 12, 'route price wins over the first tiny fragment and raw reply count');
  assert.equal(selected.tokens, 13308);
  const recent = fx.historyOf().nodes.filter(node => node.type === 'assistant/message').slice(-20).map(node => node.seq);
  for (const range of selectHistoryRanges(fx.historyOf(), {}, measurement)) {
    assert.ok(range.assistants > 0 && range.assistants <= 80);
    assert.ok(range.seqs.every(seq => !recent.includes(seq)));
    assert.ok(range.seqs.every(seq => !['system/message', 'developer/message'].includes(fx.events.get(seq).type)));
  }
});

test('a shrink rejection tries a different closed region and leaves the rejected region verbatim', async () => {
  const fx = fixture(90, { tools: true, instructions: { 35: ['developer/message'] } });
  const first = selectHistoryPrefix(fx.historyOf());
  const original = fx.engine.compactRegion;
  const attempted = [];
  fx.engine.compactRegion = async (...args) => {
    attempted.push([args[0], args[1]]);
    if (attempted.length === 1) throw shrinkError();
    return original(...args);
  };
  assert.equal(await fx.guard.ensure(fx.agent), 1);
  assert.equal(attempted.length, 2);
  assert.notDeepEqual(attempted[0], attempted[1]);
  for (const seq of first.seqs) assert.ok(fx.nodes.includes(seq));
  assert.equal(assistantCount(fx.historyOf()), 55);
});

test('unchanged size failures are cached across continue attempts without repeated model calls', async () => {
  const fx = fixture(90);
  let calls = 0;
  fx.engine.compactRegion = async () => { calls++; throw shrinkError(); };
  const before = [...fx.nodes];
  await assert.rejects(fx.guard.ensure(fx.agent), /Every available safe history region/);
  fx.events.set(10000, { seq: 10000, type: 'compaction/end', data: {} });
  await assert.rejects(fx.guard.ensure(fx.agent), /Every available safe history region/);
  assert.equal(calls, 1, 'failed log markers do not invalidate the unchanged candidate');
  assert.deepEqual(fx.nodes, before);
  fx.agent.options = { provider: 'other', model: 'new-model' };
  await assert.rejects(fx.guard.ensure(fx.agent), /Every available safe history region/);
  assert.equal(calls, 2, 'a different summary route may retry the candidate');
});

test('the failure budget is bounded and does not falsely claim all remaining candidates failed', async () => {
  const instructions = Object.fromEntries([10, 20, 30, 40, 50, 60].map(index => [index, ['developer/message']]));
  const fx = fixture(90, { instructions });
  let calls = 0;
  fx.engine.compactRegion = async () => { calls++; throw shrinkError(); };
  await assert.rejects(fx.guard.ensure(fx.agent), /per-check limit of 3 failed summary attempts/);
  assert.equal(calls, MAX_SHRINK_FAILURES);
  await assert.rejects(fx.guard.ensure(fx.agent), /per-check limit of 3 failed summary attempts/);
  assert.equal(calls, 2 * MAX_SHRINK_FAILURES);
  assert.equal(assistantCount(fx.historyOf()), 90);
});

test('a new candidate or route price can be tried without retaining stale rejection entries', async () => {
  const fx = fixture(90);
  let price = 10;
  const guard = createHistoryGuard({ compaction: () => fx.engine, historyOf: fx.historyOf, measureOf: () => measured(fx, () => price) });
  let calls = 0;
  fx.engine.compactRegion = async () => { calls++; throw shrinkError(); };
  await assert.rejects(guard.ensure(fx.agent), /Every available safe history region/);
  price++;
  await assert.rejects(guard.ensure(fx.agent), /Every available safe history region/);
  assert.equal(calls, 2);
  fx.append('assistant/message', { message: { content: [{ type: 'text', text: 'Another reply.' }] } });
  await assert.rejects(guard.ensure(fx.agent), /Every available safe history region/);
  assert.equal(calls, 3, 'the advancing protected tail makes a newly extended old candidate');
});

test('size recovery rejects concurrent surface or price changes before trying another range', async () => {
  for (const change of ['surface', 'price', 'route', 'tools']) {
    const fx = fixture(90, { instructions: { 35: ['developer/message'] } });
    let price = 10;
    let calls = 0;
    const header = { config: { provider: 'test', model: 'test' }, tools: [] };
    if (change === 'tools') fx.session.requestHeader = () => header;
    const guard = createHistoryGuard({ compaction: () => fx.engine, historyOf: fx.historyOf, measureOf: () => measured(fx, () => price) });
    fx.engine.compactRegion = async () => {
      calls++;
      if (change === 'surface') fx.append('user/message', { text: 'Arrived while summarizing.' });
      if (change === 'price') price++;
      if (change === 'route') fx.agent.options = { provider: 'other', model: 'changed' };
      if (change === 'tools') header.tools = [{ name: 'changed', parameters: { type: 'object' } }];
      throw shrinkError();
    };
    await assert.rejects(guard.ensure(fx.agent), /summary is not smaller/);
    assert.equal(calls, 1, change);
    assert.equal(assistantCount(fx.historyOf()), 90);
  }
});

test('replacing a backend permits a new summary attempt with the same source and route', async () => {
  const fx = fixture(90);
  let calls = 0;
  let engine = { async compactRegion() { calls++; throw shrinkError(); } };
  const guard = createHistoryGuard({ compaction: () => engine, historyOf: fx.historyOf });
  await assert.rejects(guard.ensure(fx.agent), /Every available safe history region/);
  await assert.rejects(guard.ensure(fx.agent), /Every available safe history region/);
  assert.equal(calls, 1);
  engine = { async compactRegion() { calls++; throw shrinkError(); } };
  await assert.rejects(guard.ensure(fx.agent), /Every available safe history region/);
  assert.equal(calls, 2);
});

test('cancellation wins over shrink recovery and an aborted rejection is not cached', async () => {
  const fx = fixture(90, { instructions: { 35: ['developer/message'] } });
  const controller = new AbortController();
  const original = fx.engine.compactRegion;
  fx.engine.compactRegion = async () => { controller.abort(new Error('cancel size recovery')); throw shrinkError(); };
  await assert.rejects(fx.guard.ensure(fx.agent, controller.signal), /cancel size recovery/);
  fx.engine.compactRegion = original;
  assert.equal(await fx.guard.ensure(fx.agent), 1);
});

test('only the exact native size error permits recovery and stale measurements dispatch nothing', async () => {
  const fx = fixture(90, { instructions: { 35: ['developer/message'] } });
  let calls = 0;
  fx.engine.compactRegion = async () => { calls++; throw new Error('network failure mentioning summary is not smaller than the shadowed content'); };
  await assert.rejects(fx.guard.ensure(fx.agent), /network failure/);
  assert.equal(calls, 1);
  const guard = createHistoryGuard({ compaction: () => fx.engine, historyOf: fx.historyOf,
    measureOf: () => ({ nodes: measured(fx).nodes.toReversed() }) });
  await assert.rejects(guard.ensure(fx.agent), /measurement does not match/);
  assert.equal(calls, 1);
});

test('history policies reject invalid boundaries', () => {
  for (const after of [0, 1, 100, 2.5, NaN]) assert.throws(() => validateHistoryPolicy(after), /compactAfter/);
  for (const retained of [-1, 90, 2.5, NaN]) assert.throws(() => validateHistoryPolicy(90, retained), /retainAssistants/);
});

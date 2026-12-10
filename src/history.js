import { z } from 'zod';

export const DEFAULT_COMPACT_AFTER = 90;
export const DEFAULT_RETAIN_ASSISTANTS = 20;
// A summary request must itself remain below the gateway's 100-assistant cap.
export const MAX_SUMMARY_ASSISTANTS = 80;

const surfaceTypes = new Set(['system/message', 'developer/message', 'user/message', 'assistant/message', 'tool/result']);
export const historyProjection = {
  key: 'sessionRelayHistory',
  stateVersion: 1,
  stateSchema: z.object({
    nodes: z.array(z.object({ seq: z.number().int().min(0), type: z.string(), calls: z.number().int().min(0) })),
    assistants: z.number().int().min(0),
  }),
  init: () => ({ nodes: [], assistants: 0 }),
  apply(state, event) {
    if (!surfaceTypes.has(event.type)) return state;
    const node = { seq: event.seq, type: event.type,
      calls: event.type === 'assistant/message' ? event.data.message.content.filter(block => block.type === 'tool-call').length : 0 };
    let nodes;
    if (event.surfaceOp === 'append') nodes = [...state.nodes, node];
    else if (event.surfaceOp?.op === 'replace') {
      const start = state.nodes.findIndex(item => item.seq === event.surfaceOp.startSeq);
      const end = state.nodes.findIndex(item => item.seq === event.surfaceOp.endSeq);
      if (start < 0 || end < start) throw new Error('Session relay found an invalid history replacement');
      nodes = [...state.nodes.slice(0, start), node, ...state.nodes.slice(end + 1)];
    } else throw new Error('Session relay found an invalid history surface operation');
    return { nodes, assistants: nodes.filter(item => item.type === 'assistant/message').length };
  },
};

export function validateHistoryPolicy(compactAfter = DEFAULT_COMPACT_AFTER, retainAssistants = DEFAULT_RETAIN_ASSISTANTS) {
  if (!Number.isSafeInteger(compactAfter) || compactAfter < 2 || compactAfter > 99) {
    throw new TypeError('compactAfter must be an integer between 2 and 99');
  }
  if (!Number.isSafeInteger(retainAssistants) || retainAssistants < 0 || retainAssistants >= compactAfter) {
    throw new TypeError('retainAssistants must be an integer below compactAfter');
  }
  return { compactAfter, retainAssistants };
}

export function assistantCount(state) { return state.assistants; }

// Bound failed summary calls per check, independently of successful batches.
export const MAX_SHRINK_FAILURES = 3;

/** Enumerate disjoint old regions; never cross an instruction or split a tool unit. */
export function selectHistoryRanges(state, policy = {}, measurement) {
  const { compactAfter, retainAssistants } = validateHistoryPolicy(policy.compactAfter, policy.retainAssistants);
  const total = state.assistants;
  if (total < compactAfter) return [];
  if (measurement !== undefined && (!Array.isArray(measurement?.nodes) || measurement.nodes.length !== state.nodes.length
    || measurement.nodes.some((node, index) => node.seq !== state.nodes[index].seq
      || !Number.isFinite(node.tokens) || node.tokens < 0))) {
    throw new Error('Session relay token measurement does not match the current history surface');
  }
  const oldAssistants = total - retainAssistants;
  const maxAssistants = Math.min(MAX_SUMMARY_ASSISTANTS, compactAfter - 1, oldAssistants);
  const ranges = [];
  let seenAssistants = 0;
  let pendingCalls = 0;
  let unitStart;
  let unitAssistants = 0;
  let chunk;
  function flush() {
    if (chunk === undefined) return;
    const nodes = state.nodes.slice(chunk.start, chunk.end + 1);
    ranges.push({ start: nodes[0].seq, end: nodes.at(-1).seq, assistants: chunk.assistants,
      assistantsBefore: total, seqs: nodes.map(node => node.seq), order: chunk.start,
      ...(measurement === undefined ? {} : {
        prices: measurement.nodes.slice(chunk.start, chunk.end + 1).map(node => node.tokens),
        tokens: measurement.nodes.slice(chunk.start, chunk.end + 1).reduce((sum, node) => sum + node.tokens, 0),
      }) });
    chunk = undefined;
  }
  for (let index = 0; index < state.nodes.length; index++) {
    const node = state.nodes[index];
    if (node.type === 'assistant/message') {
      if (seenAssistants >= oldAssistants) break;
      seenAssistants++;
    }
    if (node.type === 'system/message' || node.type === 'developer/message') {
      flush();
      unitStart = undefined;
      unitAssistants = 0;
      // Keep global pendingCalls: a tool unit straddling this barrier is excluded.
      continue;
    }
    if (unitStart === undefined && pendingCalls === 0) unitStart = index;
    if (node.type === 'assistant/message') {
      if (unitStart !== undefined) unitAssistants++;
      pendingCalls += node.calls;
    } else if (node.type === 'tool/result') {
      pendingCalls--;
      if (pendingCalls < 0) throw new Error('Session relay found an orphan tool result');
    }
    if (unitStart === undefined || unitAssistants === 0 || pendingCalls !== 0
      || !['assistant/message', 'tool/result'].includes(node.type)) continue;
    if (unitAssistants > maxAssistants) flush();
    else {
      if (chunk !== undefined && chunk.assistants + unitAssistants > maxAssistants) flush();
      chunk ??= { start: unitStart, end: index, assistants: 0 };
      chunk.end = index;
      chunk.assistants += unitAssistants;
      if (chunk.assistants === maxAssistants) flush();
    }
    unitStart = undefined;
    unitAssistants = 0;
  }
  flush();
  // Route prices are exactly the units the native backend uses for its shrink gate.
  // Without an optional meter, rank by removable replies. Ties keep surface order.
  return ranges.sort((a, b) => (b.tokens ?? b.assistants) - (a.tokens ?? a.assistants) || a.order - b.order);
}

export function selectHistoryPrefix(state, policy = {}, measurement) {
  const ranges = selectHistoryRanges(state, policy, measurement);
  if (ranges.length === 0 && state.assistants >= validateHistoryPolicy(policy.compactAfter, policy.retainAssistants).compactAfter) {
    throw new Error('Session relay cannot find a closed tool-pair boundary below the gateway turn limit without replacing system/developer instructions. Instruction barriers, protected recent replies, or an indivisible or outstanding tool-call unit can leave no safe old region. Original history was preserved and this step was stopped.');
  }
  return ranges[0];
}

// Cordis rc.5 creates a fresh traceable proxy for every service read. Its
// exported cordis.original symbol exposes the stable provision without changing
// the receiver used for method calls (which must remain the traceable proxy).
function serviceIdentity(service) { return service?.[Symbol.for('cordis.original')] ?? service; }

function summaryContextKey(agent, state) {
  const header = agent.session.requestHeader?.();
  const config = header?.config ?? agent.options;
  const head = state.nodes[0];
  return JSON.stringify([config?.provider, config?.model,
    head?.type === 'system/message' ? head.seq : null, header?.tools]);
}

function sameSurface(state, measurement, otherState, otherMeasurement) {
  return state.nodes.length === otherState.nodes.length
    && state.nodes.every((node, index) => node.seq === otherState.nodes[index].seq)
    && (measurement === undefined ? otherMeasurement === undefined : otherMeasurement !== undefined
      && measurement.nodes.length === otherMeasurement.nodes.length
      && measurement.nodes.every((node, index) => node.seq === otherMeasurement.nodes[index].seq
        && node.tokens === otherMeasurement.nodes[index].tokens));
}

// This exact rc.5 error has no stable code. Never recover network, cancellation,
// changed-surface, truncation or commit failures as if they were a size rejection.
function isShrinkFailure(error) {
  return error instanceof Error
    && /^summary is not smaller than the shadowed content \(\d+ estimated framed tokens >= \d+\)$/.test(error.message);
}

/** History changes go through DSH's durable compaction service, never a wire-only rewrite. */
export function createHistoryGuard({ compaction, historyOf, measureOf = () => undefined, compactAfter, retainAssistants, signal: shutdownSignal, onCompact = () => {} }) {
  const policy = validateHistoryPolicy(compactAfter, retainAssistants);
  const active = new Set();
  const inFlight = new WeakMap();
  const rejected = new WeakMap();

  function ensure(agent, callerSignal) {
    const signal = shutdownSignal === undefined ? callerSignal
      : callerSignal === undefined ? shutdownSignal : AbortSignal.any([callerSignal, shutdownSignal]);
    if (signal?.aborted) return Promise.reject(signal.reason);
    const pending = inFlight.get(agent.session);
    if (pending) return waitFor(pending, signal);
    const operation = compact(agent, signal);
    inFlight.set(agent.session, operation);
    active.add(operation);
    const retire = () => {
      active.delete(operation);
      if (inFlight.get(agent.session) === operation) inFlight.delete(agent.session);
    };
    void operation.then(retire, retire);
    return operation;
  }

  function waitFor(operation, signal) {
    if (signal === undefined) return operation;
    return new Promise((resolve, reject) => {
      const abort = () => { signal.removeEventListener('abort', abort); reject(signal.reason); };
      signal.addEventListener('abort', abort, { once: true });
      if (signal.aborted) abort();
      void operation.then(value => {
        signal.removeEventListener('abort', abort);
        resolve(value);
      }, error => {
        signal.removeEventListener('abort', abort);
        reject(error);
      });
    });
  }

  async function compact(agent, signal) {
    let replacements = 0;
    let failures = 0;
    let lastError;
    for (;;) {
      signal?.throwIfAborted();
      const state = historyOf(agent.session);
      if (state.assistants < policy.compactAfter) return replacements;
      const engine = compaction(agent);
      if (typeof engine?.compactRegion !== 'function') {
        throw new Error('Session relay needs the DSH compaction backend to reduce assistant history before the gateway limit. Enable the compaction backend, then continue in this conversation.');
      }
      const measurement = measureOf(agent);
      const ranges = selectHistoryRanges(state, policy, measurement);
      if (ranges.length === 0) selectHistoryPrefix(state, policy, measurement); // precise boundary diagnostic
      const contextKey = summaryContextKey(agent, state);
      const identity = serviceIdentity(engine);
      let cache = rejected.get(agent.session);
      if (cache?.engine !== identity || cache.contextKey !== contextKey) {
        cache = { engine: identity, contextKey, errors: new Map() };
        rejected.set(agent.session, cache);
      }
      const keyOf = range => JSON.stringify([range.seqs, range.prices ?? null]);
      const currentKeys = new Set(ranges.map(keyOf));
      for (const key of cache.errors.keys()) if (!currentKeys.has(key)) cache.errors.delete(key);
      const range = ranges.find(candidate => !cache.errors.has(keyOf(candidate)));
      if (range === undefined || failures >= MAX_SHRINK_FAILURES) {
        const reason = range === undefined
          ? 'Every available safe history region was already rejected for producing a summary that was not smaller.'
          : `The per-check limit of ${MAX_SHRINK_FAILURES} failed summary attempts was reached.`;
        throw new Error(`Session relay could not produce a smaller summary. ${reason} Original history was preserved for failed regions; no oversized request was sent.`,
          { cause: lastError ?? cache.errors.values().next().value });
      }
      const generation = agent.session.surface.replaceGeneration;
      try {
        await engine.compactRegion(range.start, range.end, agent, signal);
      } catch (error) {
        signal?.throwIfAborted();
        if (!isShrinkFailure(error)) throw error;
        // A failed transaction adds log markers. Only surface, route and prices
        // identify unchanged input; the overall log revision necessarily changes.
        if (agent.session.surface.replaceGeneration !== generation || serviceIdentity(compaction(agent)) !== identity
          || summaryContextKey(agent, historyOf(agent.session)) !== contextKey
          || !sameSurface(state, measurement, historyOf(agent.session), measureOf(agent))) throw error;
        cache.errors.set(keyOf(range), error);
        lastError = error;
        failures++;
        continue;
      }
      signal?.throwIfAborted();
      const remaining = assistantCount(historyOf(agent.session));
      if (agent.session.surface.replaceGeneration <= generation || remaining >= range.assistantsBefore) {
        throw new Error('Session relay compaction made no durable progress; the oversized request was not sent.');
      }
      replacements++;
      onCompact({ assistantsBefore: range.assistantsBefore, assistantsAfter: remaining });
    }
  }

  return { ensure, async drain() { await Promise.allSettled([...active]); } };
}

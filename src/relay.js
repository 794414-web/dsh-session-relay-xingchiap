function failureChunk(signal, recovering = false) {
  const aborted = signal?.aborted === true;
  return {
    type: 'finish',
    reason: {
      kind: aborted ? 'aborted' : 'error',
      failure: {
        code: aborted ? 'ABORTED' : 'INVALID_CONFIG',
        message: aborted
          ? 'Session relay request cancelled.'
          : recovering
            ? 'Session relay could not durably reserve a recovery request. No recovery request was sent. Check the plugin storage and configuration.'
            : 'Session relay could not durably reserve a request. No upstream request was sent. Check the plugin storage and configuration.',
      },
    },
  };
}

const SESSION_TURN_LIMIT_CODE = 'session_turn_limit_exceeded';

function isSessionTurnLimit(failure) {
  if (failure?.code === SESSION_TURN_LIMIT_CODE) return true;
  if (typeof failure?.message !== 'string') return false;
  // pi-ai flattens HTTP errors into their message. The installed adapter emits
  // `<provider> API error (400): <JSON>`; SDKs may emit `400 <JSON>` instead.
  // Parse the actual error body, never a bare mention in arbitrary prose.
  const body = failure.message.trim().replace(/^(?:[^\r\n{}]*\bAPI error \(400\):\s*|400\s+)/, '');
  try {
    const payload = JSON.parse(body);
    return (payload?.error?.code ?? payload?.code) === SESSION_TURN_LIMIT_CODE;
  } catch {
    return false;
  }
}

/**
 * The public llm/stream waterfall may short-circuit with another public stream.
 * The frozen original request is never mutated. Only model-hidden sessionId and
 * the cancellation signal differ; messages, tools, replay and controls retain
 * their exact references/values. A private enumerable symbol carries a one-shot
 * bypass through shallow copies without changing the original request or JSON.
 */
export function createRelay({ llm, budget, providers, signal: shutdownSignal, onRotate = () => {}, onReserveError = () => {} }) {
  const allowed = new Set(providers);
  const forwardKey = Symbol('session-relay-forward');
  const forwarded = new WeakSet();
  const activeIdentities = new Map();
  const active = new Set();

  function middleware(options, next) {
    const capability = options[forwardKey];
    if (forwarded.has(capability) && capability.provider === options.provider
      && capability.sessionId === options.sessionId) {
      // Consume at entry, even when next() returns a lazy async generator.
      forwarded.delete(capability);
      return next();
    }
    if (!allowed.has(options.provider)
      || typeof options.sessionId !== 'string' || options.sessionId.length === 0) {
      return next();
    }
    return relay(options);
  }

  async function* relay(options) {
    let settle;
    const completion = new Promise(resolve => { settle = resolve; });
    active.add(completion);
    const signal = shutdownSignal === undefined ? options.signal
      : options.signal === undefined ? shutdownSignal
        : AbortSignal.any([options.signal, shutdownSignal]);
    let rejectedSessionId;
    try {
      for (let attempt = 0; attempt < 2; attempt++) {
        let reservation;
        try {
          reservation = attempt === 0
            ? await budget.reserve(options.provider, options.sessionId, signal)
            : await budget.reserveAfterLimit(options.provider, options.sessionId, rejectedSessionId, signal);
        } catch (error) {
          if (!signal?.aborted) onReserveError(error);
          yield failureChunk(signal, attempt > 0);
          return;
        }
        if (reservation.rotated) onRotate({ provider: options.provider, generation: reservation.generation });
        const capability = Object.freeze({ provider: options.provider, sessionId: reservation.upstreamSessionId });
        const forwardedOptions = Object.freeze({
          ...options,
          sessionId: reservation.upstreamSessionId,
          ...signal === undefined ? {} : { signal },
          [forwardKey]: capability,
        });
        forwarded.add(capability);
        const identity = JSON.stringify([options.provider, reservation.upstreamSessionId]);
        activeIdentities.set(identity, (activeIdentities.get(identity) ?? 0) + 1);
        let outputStarted = false;
        let retry = false;
        const canRetry = failure => attempt === 0 && !outputStarted
          && !signal?.aborted && isSessionTurnLimit(failure);
        try {
          try {
            for await (const chunk of llm.stream(forwardedOptions)) {
              if (chunk.type === 'finish' && chunk.reason?.kind === 'error' && canRetry(chunk.reason.failure)) {
                retry = true;
                break;
              }
              // Usage can precede a rejected HTTP response. Any other chunk
              // commits this attempt: retrying could duplicate content or tools.
              if (chunk.type !== 'usage') outputStarted = true;
              yield chunk;
            }
          } catch (error) {
            if (!canRetry(error)) throw error;
            retry = true;
          }
        } finally {
          forwarded.delete(capability);
          const count = activeIdentities.get(identity) - 1;
          if (count === 0) activeIdentities.delete(identity);
          else activeIdentities.set(identity, count);
        }
        if (!retry) return;
        rejectedSessionId = reservation.upstreamSessionId;
      }
    } finally {
      active.delete(completion);
      settle();
    }
  }

  // Override profile-provided affinity headers on our own nested pi-ai call.
  // The SDK builds prompt_cache_key from the same forwarded sessionId.
  function headers(request, headers, next) {
    if (activeIdentities.has(JSON.stringify([request.provider, request.sessionId]))) {
      headers.set('session_id', request.sessionId);
      headers.set('x-client-request-id', request.sessionId);
    }
    return next();
  }

  async function drain() {
    await Promise.all([...active]);
  }

  return { middleware, headers, drain };
}

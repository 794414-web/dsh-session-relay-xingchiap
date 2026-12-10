import { createHash, randomUUID } from 'node:crypto';

export const DEFAULT_ROTATE_AFTER = 90;
export const SERVER_LIMIT = 100;

export function validateRotateAfter(value = DEFAULT_ROTATE_AFTER) {
  if (!Number.isSafeInteger(value) || value < 1 || value >= SERVER_LIMIT) {
    throw new TypeError('rotateAfter must be an integer between 1 and 99');
  }
  return value;
}

export function stateKey(provider, localSessionId) {
  return createHash('sha256').update(JSON.stringify([provider, localSessionId])).digest('hex');
}

export function validateRecord(record) {
  if (record === undefined) return undefined;
  if (record === null || typeof record !== 'object'
    || record.version !== 1
    || typeof record.upstreamSessionId !== 'string'
    || !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(record.upstreamSessionId)
    || !Number.isSafeInteger(record.requests) || record.requests < 0
    || !Number.isSafeInteger(record.generation) || record.generation < 1
    || !Number.isSafeInteger(record.totalRequests) || record.totalRequests < record.requests
    || typeof record.updatedAt !== 'string' || Number.isNaN(Date.parse(record.updatedAt))) {
    throw new TypeError('Invalid session relay state; no request was dispatched');
  }
  return record;
}

/**
 * Reserve before dispatch, including failed requests. A crash may spend a slot,
 * but can never restore a spent slot. The storage table must acknowledge durable
 * writes before resolving put(). No prompts, credentials or messages are stored.
 */
export class RequestBudget {
  #table;
  #limit;
  #queues = new Map();
  #accepting = true;
  #makeId;
  #now;

  constructor(table, { rotateAfter = DEFAULT_ROTATE_AFTER, makeId = randomUUID, now = () => new Date().toISOString() } = {}) {
    this.#table = table;
    this.#limit = validateRotateAfter(rotateAfter);
    this.#makeId = makeId;
    this.#now = now;
  }

  #serialize(key, work) {
    if (!this.#accepting) return Promise.reject(new Error('Session relay is shutting down'));
    const previous = this.#queues.get(key) ?? Promise.resolve();
    const operation = previous.then(work, work);
    // The queue tail handles rejection; callers retain the actual outcome.
    const tail = operation.then(() => undefined, () => undefined);
    this.#queues.set(key, tail);
    void tail.then(() => {
      if (this.#queues.get(key) === tail) this.#queues.delete(key);
    });
    return operation;
  }

  reserve(provider, localSessionId, signal) {
    return this.#reserve(provider, localSessionId, signal);
  }

  reserveAfterLimit(provider, localSessionId, rejectedSessionId, signal) {
    if (typeof rejectedSessionId !== 'string' || rejectedSessionId.length === 0) {
      return Promise.reject(new TypeError('A rejected upstream session id is required'));
    }
    return this.#reserve(provider, localSessionId, signal, rejectedSessionId);
  }

  #reserve(provider, localSessionId, signal, rejectedSessionId) {
    if (typeof provider !== 'string' || provider.length === 0
      || typeof localSessionId !== 'string' || localSessionId.length === 0) {
      return Promise.reject(new TypeError('A provider and local session id are required'));
    }
    const key = stateKey(provider, localSessionId);
    return this.#serialize(key, async () => {
      signal?.throwIfAborted();
      const old = validateRecord(this.#table.get(key));
      // A concurrent recovery or manual rotation may already have replaced the
      // rejected identity. Reuse that generation unless its own budget is full.
      const rotated = old !== undefined && (old.requests >= this.#limit
        || old.upstreamSessionId === rejectedSessionId);
      const generation = old === undefined ? 1 : old.generation + Number(rotated);
      const record = {
        version: 1,
        upstreamSessionId: old === undefined || rotated ? this.#makeId() : old.upstreamSessionId,
        requests: old === undefined || rotated ? 1 : old.requests + 1,
        generation,
        totalRequests: (old?.totalRequests ?? 0) + 1,
        updatedAt: this.#now(),
      };
      validateRecord(record);
      // Keep the reservation even if cancellation occurs during persistence.
      await this.#table.put(key, record);
      signal?.throwIfAborted();
      return Object.freeze({ ...record, rotated, rotateAfter: this.#limit });
    });
  }

  status(provider, localSessionId) {
    const record = validateRecord(this.#table.get(stateKey(provider, localSessionId)));
    return record === undefined ? undefined : Object.freeze({ ...record, rotateAfter: this.#limit });
  }

  rotate(provider, localSessionId, signal) {
    const key = stateKey(provider, localSessionId);
    return this.#serialize(key, async () => {
      signal?.throwIfAborted();
      const old = validateRecord(this.#table.get(key));
      const record = {
        version: 1,
        upstreamSessionId: this.#makeId(),
        requests: 0,
        generation: (old?.generation ?? 0) + 1,
        totalRequests: old?.totalRequests ?? 0,
        updatedAt: this.#now(),
      };
      validateRecord(record);
      await this.#table.put(key, record);
      return Object.freeze({ ...record, rotateAfter: this.#limit });
    });
  }

  async close() {
    this.#accepting = false;
    await Promise.all(this.#queues.values());
  }
}

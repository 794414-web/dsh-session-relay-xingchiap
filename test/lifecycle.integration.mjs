import assert from 'node:assert/strict';
import test from 'node:test';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import * as plugin from '../index.js';

// Run with the installed Desktop runtime in ELECTRON_RUN_AS_NODE mode. All
// storage below stays in memory; this test neither edits a profile nor calls LLMs.
assert.ok(process.env.DSH_INSTALL_DIR, 'Set DSH_INSTALL_DIR to the installation under test');
const requireInstalled = createRequire(pathToFileURL(resolve(process.env.DSH_INSTALL_DIR, 'package.json')));
const { Context } = await import(pathToFileURL(requireInstalled.resolve('@deepseek-ai/cordis')).href);
const { DomainFacility } = await import(pathToFileURL(requireInstalled.resolve('@deepseek-ai/dsh-storage-domain')).href);

function deferred() {
  let resolvePromise;
  const promise = new Promise(resolve => { resolvePromise = resolve; });
  return { promise, resolve: resolvePromise };
}

function fixture({ pendingOpen = false, failFirstOpen = false } = {}) {
  const ctx = new Context();
  const started = deferred();
  const gate = deferred();
  if (!pendingOpen) gate.resolve();
  let opens = 0;
  let closes = 0;
  let commandsRegistered = 0;
  const records = new Map();
  const backend = {
    kv: {
      async open(descriptor) {
        opens++;
        assert.equal(descriptor.name, 'session_relay');
        started.resolve();
        await gate.promise;
        if (failFirstOpen && opens === 1) throw new Error('simulated backend open failure');
        return {
          async loadAll() { return { tables: { sessions: Object.fromEntries(records) }, global: null }; },
          async putRecord(table, key, record) {
            assert.equal(table, 'sessions');
            records.set(key, structuredClone(record));
          },
          async close() { closes++; },
        };
      },
    },
  };
  ctx.provide('storage', { backend: { get: () => backend } });
  const facility = new DomainFacility(ctx, { backend: 'relay-test-memory' });
  ctx.provide('storageDomain', facility);
  ctx.provide('llm', { stream() { throw new Error('Lifecycle test must never dispatch a model request'); } });
  ctx.provide('commands', { register() { commandsRegistered++; } });
  ctx.provide('sessionProjections', { async register() { return { stateOf: () => ({ nodes: [], assistants: 0 }) }; } });
  return {
    ctx, facility, started, gate,
    get opens() { return opens; },
    get closes() { return closes; },
    get commandsRegistered() { return commandsRegistered; },
    hookCount(name) { return ctx.events._hooks[name]?.length ?? 0; },
    async close() { await ctx.fiber.dispose(); await facility.closeAll(); },
  };
}

function assertNoRelayHooks(fx) {
  assert.equal(fx.hookCount('llm/stream'), 0);
  assert.equal(fx.hookCount('llm-pi-ai/request-headers'), 0);
}

test('dispose during pending domain open closes once, installs no late hooks, and permits re-enable', { timeout: 5000 }, async () => {
  const fx = fixture({ pendingOpen: true });
  try {
    const first = fx.ctx.plugin(plugin, {});
    await fx.started.promise;
    const disposal = first.dispose();
    fx.gate.resolve();
    await disposal;
    assert.equal(fx.closes, 1, 'the eventual opened domain must be closed exactly once');
    assert.equal(fx.facility.get('session_relay'), undefined, 'domain name is free after disposal');
    assertNoRelayHooks(fx);
    assert.equal(fx.commandsRegistered, 0, 'pending activation must not install a late command');

    const second = await fx.ctx.plugin(plugin, {});
    assert.equal(fx.opens, 2, 're-enable can open the same domain name');
    assert.ok(fx.facility.get('session_relay'));
    assert.equal(fx.hookCount('llm/stream'), 1);
    assert.equal(fx.hookCount('llm-pi-ai/request-headers'), 1);
    assert.equal(fx.commandsRegistered, 1);
    await second.dispose();
    assert.equal(fx.closes, 2);
    assert.equal(fx.facility.get('session_relay'), undefined);
    assertNoRelayHooks(fx);
  } finally { fx.gate.resolve(); await fx.close(); }
});

test('failed backend open frees its reservation and a later activation succeeds', { timeout: 5000 }, async () => {
  const fx = fixture({ failFirstOpen: true });
  try {
    const first = fx.ctx.plugin(plugin, {});
    await assert.rejects(Promise.resolve(first), /simulated backend open failure/);
    await first.dispose();
    assert.equal(fx.closes, 0, 'no unit was acquired on a failed backend open');
    assert.equal(fx.facility.get('session_relay'), undefined);
    assertNoRelayHooks(fx);
    assert.equal(fx.commandsRegistered, 0);
    const second = await fx.ctx.plugin(plugin, {});
    assert.equal(fx.opens, 2);
    await second.dispose();
    assert.equal(fx.closes, 1);
    assert.equal(fx.facility.get('session_relay'), undefined);
    assertNoRelayHooks(fx);
  } finally { await fx.close(); }
});

test('normal unload closes a real DomainFacility handle once and removes relay listeners', { timeout: 5000 }, async () => {
  const fx = fixture();
  try {
    const fiber = await fx.ctx.plugin(plugin, {});
    assert.equal(fx.opens, 1);
    assert.ok(fx.facility.get('session_relay'));
    assert.equal(fx.hookCount('llm/stream'), 1);
    await fiber.dispose();
    await fiber.dispose();
    assert.equal(fx.closes, 1, 'repeated disposal shares the same cleanup');
    assert.equal(fx.facility.get('session_relay'), undefined);
    assertNoRelayHooks(fx);
  } finally { await fx.close(); }
});

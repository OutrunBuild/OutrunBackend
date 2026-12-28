import type { Logger } from 'pino';
import { describe, expect, it, vi } from 'vitest';

import { shutdownClaimApi, startReconcileLoop } from '../../src/claim-api.ts';
import type { ClaimServer } from '../../src/claim/server.ts';
import { deferred } from '../helpers/claim-fixtures.ts';

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitFor(predicate: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('timed out waiting for condition');
    await sleep(5);
  }
}

function fakeLog(): Logger & { warnings: Array<Record<string, unknown>>; infos: unknown[] } {
  const warnings: Array<Record<string, unknown>> = [];
  const infos: unknown[] = [];
  return {
    warnings,
    infos,
    warn: (object: Record<string, unknown>) => {
      warnings.push(object);
    },
    info: (object: unknown) => {
      infos.push(object);
    },
    error: () => {},
  } as unknown as Logger & { warnings: Array<Record<string, unknown>>; infos: unknown[] };
}

function fakeServer(close: () => Promise<void>): ClaimServer & { forceCloseCalls: number } {
  const server = {
    forceCloseCalls: 0,
    start: async () => 0,
    close,
    forceClose: () => {
      server.forceCloseCalls += 1;
    },
    waitForIdle: async () => {},
    address: () => null,
    handler: async () => {},
  };
  return server;
}

describe('startReconcileLoop', () => {
  it('never overlaps slow rounds and schedules after completion', async () => {
    const gate = deferred<void>();
    let runs = 0;
    const loop = startReconcileLoop({
      run: async () => {
        runs += 1;
        if (runs === 1) await gate.promise;
      },
      intervalMs: 20,
    });
    expect(runs).toBe(1);
    await sleep(80);
    expect(runs).toBe(1);
    gate.resolve();
    await waitFor(() => runs >= 2);
    await loop.stop();
    const afterStop = runs;
    await sleep(50);
    expect(runs).toBe(afterStop);
  });

  it('waits for the in-flight round on stop and logs redacted failures', async () => {
    const gate = deferred<void>();
    let runs = 0;
    const log = fakeLog();
    const loop = startReconcileLoop({
      run: async () => {
        runs += 1;
        await gate.promise;
        throw new Error('round failed https://rpc.example/secret-key-1234567890?apikey=hidden');
      },
      intervalMs: 25,
      log,
    });
    let stopped = false;
    const stopping = loop.stop().then(() => {
      stopped = true;
    });
    await sleep(15);
    expect(stopped).toBe(false);
    gate.resolve();
    await stopping;
    expect(runs).toBe(1);
    expect(log.warnings).toHaveLength(1);
    expect(String(log.warnings[0]?.error)).not.toContain('secret-key-1234567890');
    expect(String(log.warnings[0]?.error)).not.toContain('hidden');
  });

  it('supports delayed first run and one-shot null intervals', async () => {
    let runs = 0;
    const delayed = startReconcileLoop({
      run: async () => {
        runs += 1;
      },
      intervalMs: 25,
      runImmediately: false,
    });
    await sleep(10);
    expect(runs).toBe(0);
    await waitFor(() => runs >= 1);
    await delayed.stop();

    let once = 0;
    const oneShot = startReconcileLoop({
      run: async () => {
        once += 1;
      },
      intervalMs: null,
    });
    await waitFor(() => once === 1);
    await sleep(30);
    expect(once).toBe(1);
    await oneShot.stop();

    const negative = startReconcileLoop({
      run: async () => {},
      intervalMs: -5,
      runImmediately: false,
    });
    await negative.stop();
  });
});

describe('shutdownClaimApi', () => {
  it('drains the loop and server, ends the pool and is idempotent', async () => {
    const stopGate = deferred<void>();
    const closeGate = deferred<void>();
    const server = fakeServer(async () => await closeGate.promise);
    const pool = { end: vi.fn(async () => {}) };
    const log = fakeLog();
    const deps = {
      server,
      pool,
      stopLoop: async () => {
        await stopGate.promise;
      },
      graceMs: 500,
      log,
    };
    const first = shutdownClaimApi(deps);
    const second = shutdownClaimApi(deps);
    expect(first).toBe(second);
    let settled = false;
    void first.then(() => {
      settled = true;
    });
    await sleep(10);
    expect(settled).toBe(false);
    stopGate.resolve();
    closeGate.resolve();
    await first;
    expect(settled).toBe(true);
    expect(pool.end).toHaveBeenCalledTimes(1);
    expect(server.forceCloseCalls).toBe(0);
  });

  it('forces connections closed after the grace budget and logs pool/close failures', async () => {
    const server = fakeServer(async () => {
      throw new Error('close failed');
    });
    const pool = { end: vi.fn(async () => {}) };
    const log = fakeLog();
    const started = Date.now();
    await shutdownClaimApi({
      server,
      pool,
      stopLoop: async () => await new Promise<never>(() => {}),
      graceMs: 25,
      log,
    });
    expect(Date.now() - started).toBeGreaterThanOrEqual(15);
    expect(server.forceCloseCalls).toBe(1);
    expect(pool.end).toHaveBeenCalledOnce();
    expect(log.warnings.length).toBeGreaterThanOrEqual(1);

    const stopFailureServer = fakeServer(async () => {});
    const stopFailurePool = { end: vi.fn(async () => {}) };
    const stopLog = fakeLog();
    await shutdownClaimApi({
      server: stopFailureServer,
      pool: stopFailurePool,
      stopLoop: async () => {
        throw new Error('stop failed');
      },
      graceMs: 200,
      log: stopLog,
    });
    expect(stopFailurePool.end).toHaveBeenCalledOnce();
    expect(stopLog.warnings).toHaveLength(1);
  });
});

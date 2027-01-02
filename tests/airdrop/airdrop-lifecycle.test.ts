import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';

import type { Logger } from 'pino';
import type { Pool } from 'pg';
import type { Hex } from 'viem';
import { describe, expect, it, vi } from 'vitest';

import { shutdownAirdropApi } from '../../src/airdrop-api.ts';
import { startReconcileLoop } from '../../src/airdrop/reconcile-loop.ts';
import type { AirdropServer } from '../../src/airdrop/server.ts';
import { runSignerService } from '../../src/signer-service.ts';
import { deferred } from '../helpers/airdrop-fixtures.ts';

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

function fakeServer(close: () => Promise<void>): AirdropServer & { forceCloseCalls: number } {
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

describe('runSignerService shutdown', () => {
  it('logs a pool close failure and exits non-zero', async () => {
    const probe: Server = createServer();
    await new Promise<void>((resolve) => probe.listen(0, '127.0.0.1', resolve));
    const port = (probe.address() as AddressInfo).port;
    await new Promise<void>((resolve) => probe.close(() => resolve()));
    const log = fakeLog();
    const exitCodes: Array<number | undefined> = [];
    const exitSpy = vi.spyOn(process, 'exit').mockImplementation(((code?: number) => {
      exitCodes.push(code);
    }) as never);
    const beforeSigterm = new Set(process.listeners('SIGTERM'));
    const beforeSigint = new Set(process.listeners('SIGINT'));
    try {
      await runSignerService(
        {
          AIRDROP_ENVIRONMENT: 'testnet',
          AIRDROP_APP_DOMAIN: 'airdrop-testnet.outrun.local',
          AIRDROP_ETHEREUM_START_BLOCK: '100',
          AIRDROP_BASE_START_BLOCK: '200',
          DATABASE_URL: 'postgres://unused',
          SIGNER_SERVICE_TOKEN: 's'.repeat(40),
          SIGNER_SERVICE_PORT: String(port),
        },
        log,
        {
          pool: {
            async end() {
              throw new Error('pool close failed');
            },
          } as unknown as Pool,
          readers: new Map(),
          evmSigner: {
            getAddress: async () => '0x1111111111111111111111111111111111111111',
            signDigest: async () => '0x' as Hex,
          },
          voucherSigner: {
            getAddress: async () => '0x2222222222222222222222222222222222222222',
            signDigest: async () => '0x' as Hex,
          },
        },
      );
      process.emit('SIGTERM');
      await waitFor(() => exitCodes.length === 1);
      expect(exitCodes).toEqual([1]);
      expect(log.warnings.some((entry) => entry.error === 'pool close failed')).toBe(true);
    } finally {
      exitSpy.mockRestore();
      for (const listener of process.listeners('SIGTERM')) {
        if (!beforeSigterm.has(listener)) process.off('SIGTERM', listener);
      }
      for (const listener of process.listeners('SIGINT')) {
        if (!beforeSigint.has(listener)) process.off('SIGINT', listener);
      }
    }
  });
});

describe('shutdownAirdropApi', () => {
  it('drains the server, ends the pool and is idempotent', async () => {
    const closeGate = deferred<void>();
    const server = fakeServer(async () => await closeGate.promise);
    const pool = { end: vi.fn(async () => {}) };
    const log = fakeLog();
    const deps = {
      server,
      pool,
      graceMs: 500,
      log,
    };
    const first = shutdownAirdropApi(deps);
    const second = shutdownAirdropApi(deps);
    expect(first).toBe(second);
    let settled = false;
    void first.then(() => {
      settled = true;
    });
    await sleep(10);
    expect(settled).toBe(false);
    closeGate.resolve();
    await first;
    expect(settled).toBe(true);
    expect(pool.end).toHaveBeenCalledTimes(1);
    expect(server.forceCloseCalls).toBe(0);
  });

  it('forces connections closed after the grace budget and logs pool/close failures', async () => {
    const server = fakeServer(async () => await new Promise<never>(() => {}));
    const pool = {
      end: vi.fn(async () => {
        throw new Error('pool end failed');
      }),
    };
    const log = fakeLog();
    const started = Date.now();
    await shutdownAirdropApi({
      server,
      pool,
      graceMs: 25,
      log,
    });
    expect(Date.now() - started).toBeGreaterThanOrEqual(15);
    expect(server.forceCloseCalls).toBe(1);
    expect(pool.end).toHaveBeenCalledOnce();
    expect(log.warnings.length).toBeGreaterThanOrEqual(1);
  });
});

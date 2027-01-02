import { describe, expect, it, vi } from 'vitest';

import type { FeedReadResult } from '../../src/metrics/api/price.ts';
import { createRankingPriceReader } from '../../src/metrics/api/price.ts';
import { pino } from 'pino';

const silent = pino({ level: 'silent' });

function deferred<T>(): {
  promise: Promise<T>;
  resolve: (value: T) => void;
  reject: (error: unknown) => void;
} {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

describe('ranking price reader', () => {
  it('returns UUSD par, UETH from the feed, and UBNB null as decimal strings', async () => {
    let nowMs = 1_000_000;
    const reader = createRankingPriceReader({
      rpcUrls: ['https://rpc.example'],
      nativeUsdFeed: null,
      ttlMs: 30_000,
      retentionMs: 300_000,
      failureTtlMs: 10_000,
      now: () => nowMs,
      readFeed: async () => ({
        price8: 314_025_000_000n,
        updatedAt: BigInt(Math.floor(nowMs / 1000)),
      }),
      logger: silent,
    });
    expect(await reader.read()).toEqual({
      UUSD: '1.00000000',
      UETH: '3140.25000000',
      UBNB: null,
    });
    expect(reader.current()).toEqual({
      UUSD: '1.00000000',
      UETH: '3140.25000000',
      UBNB: null,
    });
  });

  it('caches a successful price for the TTL and refreshes stale-while-revalidate', async () => {
    let nowMs = 1_000_000;
    let calls = 0;
    let price8 = 100_000_000n;
    const reader = createRankingPriceReader({
      rpcUrls: ['https://rpc.example'],
      nativeUsdFeed: null,
      ttlMs: 30_000,
      retentionMs: 300_000,
      failureTtlMs: 10_000,
      now: () => nowMs,
      readFeed: async () => {
        calls += 1;
        return { price8, updatedAt: BigInt(Math.floor(nowMs / 1000)) };
      },
      logger: silent,
    });
    await reader.read();
    await reader.read();
    expect(calls).toBe(1);
    nowMs += 31_000;
    price8 = 200_000_000n;
    const stale = await reader.read();
    expect(stale.UETH).toBe('1.00000000');
    await vi.waitFor(() => expect(calls).toBe(2));
    expect((await reader.read()).UETH).toBe('2.00000000');
  });

  it('retains the last valid price across a transient failure, then expires and negatively caches', async () => {
    let nowMs = 1_000_000;
    let calls = 0;
    let failing = false;
    const reader = createRankingPriceReader({
      rpcUrls: ['https://rpc.example'],
      nativeUsdFeed: null,
      ttlMs: 30_000,
      retentionMs: 300_000,
      failureTtlMs: 10_000,
      now: () => nowMs,
      readFeed: async () => {
        calls += 1;
        if (failing) throw new Error('rpc down');
        return { price8: 150_000_000n, updatedAt: BigInt(Math.floor(nowMs / 1000)) };
      },
      logger: silent,
    });
    await reader.read();
    failing = true;
    nowMs += 31_000;
    expect((await reader.read()).UETH).toBe('1.50000000');
    await vi.waitFor(() => expect(calls).toBe(2));
    // Still inside the failure backoff: retained price is served without another RPC.
    expect((await reader.read()).UETH).toBe('1.50000000');
    expect(calls).toBe(2);
    // Backoff elapsed: retained price is returned while a background retry runs.
    nowMs += 10_001;
    expect((await reader.read()).UETH).toBe('1.50000000');
    await vi.waitFor(() => expect(calls).toBe(3));
    // Past the retention window with no valid price: fail, then negative-cache.
    nowMs += 300_000;
    expect((await reader.read()).UETH).toBeNull();
    expect(calls).toBe(4);
    expect((await reader.read()).UETH).toBeNull();
    expect(calls).toBe(4);
    nowMs += 10_001;
    expect((await reader.read()).UETH).toBeNull();
    expect(calls).toBe(5);
  });

  it('never serves a feed round older than the freshness bound', async () => {
    const nowMs = 100_000_000_000;
    const reader = createRankingPriceReader({
      rpcUrls: ['https://rpc.example'],
      nativeUsdFeed: null,
      ttlMs: 30_000,
      retentionMs: 300_000,
      failureTtlMs: 10_000,
      now: () => nowMs,
      readFeed: async () => ({ price8: 150_000_000n, updatedAt: 1n }),
      logger: silent,
    });
    expect((await reader.read()).UETH).toBeNull();
  });

  it('coalesces concurrent cold reads', async () => {
    const gate = deferred<FeedReadResult>();
    let calls = 0;
    const reader = createRankingPriceReader({
      rpcUrls: ['https://rpc.example'],
      nativeUsdFeed: null,
      ttlMs: 30_000,
      retentionMs: 300_000,
      failureTtlMs: 10_000,
      now: () => 1_000_000,
      readFeed: () => {
        calls += 1;
        return gate.promise;
      },
      logger: silent,
    });
    const first = reader.read();
    const second = reader.read();
    expect(calls).toBe(1);
    gate.resolve({ price8: 200_000_000n, updatedAt: 1000n });
    expect((await first).UETH).toBe('2.00000000');
    expect((await second).UETH).toBe('2.00000000');
  });
});

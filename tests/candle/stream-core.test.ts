import { mkdtempSync, rmSync } from 'node:fs';
import { get as httpGet } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import {
  composeHistoryPage,
  aggregateBucketsForTf,
  alignBeforeToStep,
  formatUAssetVolume,
  normalizeCandleLimit,
} from '../../src/candles/history.ts';
import {
  createCandleIpcServer,
  createCandleIpcClient,
  type CandleIpcClient,
  type CandleIpcClientOptions,
  type IpcServerMessage,
} from '../../src/candles/ipc.ts';
import { createPoolRegistry, type PoolMetadataResolver } from '../../src/candles/registry.ts';
import { fetchLogsAdaptive, probeFinalizedHead, shardLogFilter } from '../../src/candles/rpc.ts';
import { loadCandleStreamConfig } from '../../src/candles/config.ts';
import { createCandleStreamServer, ipPrefix } from '../../src/candles/stream-server.ts';
import { createTailLedger } from '../../src/candles/tail.ts';
import type {
  BlockHeader,
  CandlePoolRecord,
  CandleStreamState,
  CandleSwap,
} from '../../src/candles/types.ts';
import type { CandleBucketRow } from '../../src/candles/types.ts';
import {
  FakeRpc,
  ZERO_ADDRESS,
  hashOfNumber,
  makeBlock,
  poolAuthorizedEvent,
  poolInitializedEvent,
} from '../helpers/candle-fake.ts';

const Q96 = 1n << 96n;
const POOL_ID = `0x${'a'.repeat(64)}`;
const MEMECOIN = '0x1111111111111111111111111111111111111111';
const UASSET = '0x2222222222222222222222222222222222222222';
const HOOK = '0x6efa0ab3817a215fbfc2adbccb71a12019dea8cc';
const POOL_MANAGER = '0xfb3e0c6f74eb1a21cc1da29aec80d2dfe6c9a317';

function poolRecord(overrides: Partial<CandlePoolRecord> = {}): CandlePoolRecord {
  return {
    chainId: 84532,
    poolId: POOL_ID,
    verseId: 42n,
    currency0: MEMECOIN,
    currency1: UASSET,
    uAsset: UASSET,
    memecoin: MEMECOIN,
    startPriceX96: Q96,
    memecoinDecimals: 18,
    uAssetDecimals: 18,
    initBlockNumber: 10n,
    initBlockHash: hashOfNumber(10n),
    finalized: false,
    ...overrides,
  };
}

function swapAt(
  block: BlockHeader,
  logIndex: number,
  overrides: Partial<CandleSwap> = {},
): CandleSwap {
  return {
    chainId: 84532,
    poolId: POOL_ID,
    verseId: 42n,
    amount0: -100n,
    amount1: 200n,
    sqrtPriceX96: Q96 * 2n,
    liquidity: 1000n,
    tick: 0,
    fee: 3000,
    blockNumber: block.number,
    blockHash: block.hash,
    logIndex,
    blockTimestamp: block.timestamp,
    transactionHash: null,
    ...overrides,
  };
}

function chainBlocks(): BlockHeader[] {
  const b10 = makeBlock(10n, 3600n, hashOfNumber(9n));
  const b11 = makeBlock(11n, 3610n, b10.hash);
  const b12 = makeBlock(12n, 3660n, b11.hash);
  return [b10, b11, b12];
}

function bucketRow(overrides: Partial<CandleBucketRow> = {}): CandleBucketRow {
  return {
    chainId: 84532,
    verseId: 42n,
    bucketStart: 3600n,
    openPrice: 1,
    highPrice: 2,
    lowPrice: 0.5,
    closePrice: 1.5,
    volumeUAsset: 10n ** 18n,
    uAssetDecimals: 18,
    swapCount: 3,
    firstSwapKey: 1n,
    lastSwapKey: 5n,
    ...overrides,
  };
}

function stateAt(promotedThroughTs: bigint): CandleStreamState {
  return {
    chainId: 84532,
    finalizedBlockNumber: 12n,
    finalizedBlockHash: hashOfNumber(12n),
    finalizedBlockTimestamp: promotedThroughTs + 30n,
    promotedThroughTs,
    overlayStartBlock: 10n,
    overlayStartHash: hashOfNumber(10n),
    registryThroughBlock: 12n,
    registryThroughHash: hashOfNumber(12n),
  };
}

describe('tail ledger', () => {
  it('orders same-block logs by logIndex, dedupes and aggregates with continuity', () => {
    const [b10, b11, b12] = chainBlocks();
    const ledger = createTailLedger({
      chainId: 84532,
      overlayStartBlock: 10n,
      overlayStartHash: b10.hash,
      pools: [poolRecord()],
    });
    const swaps = [
      swapAt(b11, 5, { sqrtPriceX96: Q96 * 2n, amount0: -100n, amount1: 200n }),
      swapAt(b11, 2, { sqrtPriceX96: (Q96 * 3n) / 2n, amount0: 50n, amount1: -100n }),
      swapAt(b12, 0, { sqrtPriceX96: Q96 * 4n }),
    ];
    ledger.reconcile({ headers: [b10, b11, b12], swaps });
    expect(ledger.swaps().map((s) => s.logIndex)).toEqual([2, 5, 0]);
    const buckets = ledger.buckets();
    expect(buckets).toHaveLength(2);
    expect(buckets[0]!.bucketStart).toBe(3600n);
    expect(buckets[0]!.openPrice).toBeCloseTo(1);
    expect(buckets[0]!.highPrice).toBeCloseTo(4);
    expect(buckets[0]!.lowPrice).toBeCloseTo(1);
    expect(buckets[0]!.closePrice).toBeCloseTo(4);
    expect(buckets[0]!.volumeUAsset).toBe(300n);
    expect(buckets[1]!.openPrice).toBeCloseTo(4);
    expect(buckets[1]!.closePrice).toBeCloseTo(16);
    // Idempotent replay: same logs are duplicates and buckets stay equal.
    const replay = ledger.reconcile({ headers: [b10, b11, b12], swaps });
    expect(replay.reorg).toBeNull();
    expect(replay.duplicateSwaps).toBe(3);
    expect(ledger.swaps()).toHaveLength(3);
  });

  it('seeds prior close from finalized history and rejects a mismatched block hash', () => {
    const [b10] = chainBlocks();
    const ledger = createTailLedger({
      chainId: 84532,
      overlayStartBlock: 10n,
      overlayStartHash: b10.hash,
      pools: [poolRecord()],
      priorCloseByVerse: new Map([['42', 0.5]]),
    });
    ledger.reconcile({ headers: [b10], swaps: [swapAt(b10, 0)] });
    const bucket = ledger.buckets()[0]!;
    expect(bucket.openPrice).toBeCloseTo(0.5);
    expect(bucket.highPrice).toBeCloseTo(4);
    expect(() => ledger.applySwaps([swapAt(b10, 1, { blockHash: hashOfNumber(999n) })])).toThrow(
      /block hash/i,
    );
  });

  it('rolls back to the common ancestor and rebuilds the tail on a reorg', () => {
    const [b10, b11, b12] = chainBlocks();
    const ledger = createTailLedger({
      chainId: 84532,
      overlayStartBlock: 10n,
      overlayStartHash: b10.hash,
      pools: [poolRecord()],
    });
    ledger.reconcile({
      headers: [b10, b11, b12],
      swaps: [
        swapAt(b11, 0, { sqrtPriceX96: Q96 * 2n }),
        swapAt(b12, 0, { sqrtPriceX96: Q96 * 4n }),
      ],
    });
    const fork11 = makeBlock(11n, 3615n, b10.hash, hashOfNumber(11n, 100));
    const fork12 = makeBlock(12n, 3670n, fork11.hash, hashOfNumber(12n, 100));
    const result = ledger.reconcile({
      headers: [b10, fork11, fork12],
      swaps: [swapAt(fork12, 0, { sqrtPriceX96: Q96 * 3n, amount0: 7n, amount1: -9n })],
    });
    expect(result.reorg).toEqual({ commonAncestor: 10n });
    expect(ledger.latestBlock()?.hash).toBe(fork12.hash);
    expect(ledger.swaps()).toHaveLength(1);
    expect(ledger.swaps()[0]!.blockHash).toBe(fork12.hash);
    expect(ledger.latestSwapTimestamp()).toBe(3670n);
    expect(ledger.buckets()).toHaveLength(1);
    expect(ledger.exceedsMaxTailBlocks(2n)).toBe(true);
  });

  it('detects live gaps/forks and removes promoted swaps with a new overlay boundary', () => {
    const [b10, b11, b12] = chainBlocks();
    const ledger = createTailLedger({
      chainId: 84532,
      overlayStartBlock: 10n,
      overlayStartHash: b10.hash,
      pools: [poolRecord()],
    });
    ledger.reconcile({ headers: [b10, b11], swaps: [swapAt(b11, 0)] });
    const gap = makeBlock(13n, 3720n, b12.hash);
    expect(ledger.applyLive(gap, []).reorgNeeded).toBe(true);
    const live = makeBlock(12n, 3660n, b11.hash);
    expect(ledger.applyLive(live, [swapAt(live, 1)]).added).toBe(1);
    ledger.removePromoted(3660n, 12n, b12.hash);
    expect(ledger.overlayStartBlock()).toBe(12n);
    expect(ledger.swaps().every((s) => s.blockTimestamp >= 3660n)).toBe(true);
  });
});

describe('pool registry', () => {
  const init = poolInitializedEvent({
    poolId: POOL_ID,
    liquidityToken: UASSET,
    currency0: MEMECOIN,
    currency1: UASSET,
    blockNumber: 10n,
    blockHash: hashOfNumber(10n),
    logIndex: 0,
    hook: HOOK,
  });
  const auth = poolAuthorizedEvent({
    poolId: POOL_ID,
    startPriceX96: Q96,
    blockNumber: 10n,
    blockHash: hashOfNumber(10n),
    logIndex: 1,
    hook: HOOK,
  });

  it('pairs out-of-order events, registers the main pool and clears the barrier', async () => {
    const registry = createPoolRegistry({ chainId: 84532 });
    registry.ingestAuthorized(auth);
    expect(registry.barrierBlock()).toBe(10n);
    await registry.resolveAll(async () => ({ kind: 'nonMain' }));
    expect(registry.snapshot().registeredPools).toBe(0);
    const main: PoolMetadataResolver = async () => ({
      kind: 'main',
      verseId: 42n,
      uAsset: UASSET,
      memecoin: MEMECOIN,
      memecoinDecimals: 18,
      uAssetDecimals: 18,
    });
    registry.ingestInitialized(init);
    const released = await registry.resolveAll(main);
    expect(released).toEqual([]);
    expect(registry.registeredByVerse(42n)?.poolId).toBe(POOL_ID);
    expect(registry.barrierBlock()).toBeNull();
    expect(registry.registeredRecords()[0]?.finalized).toBe(false);
  });

  it('keeps a fail-closed barrier for resolver errors and retries until resolved', async () => {
    const registry = createPoolRegistry({ chainId: 84532 });
    registry.ingestInitialized(init);
    registry.ingestAuthorized(auth);
    await registry.resolveAll(async () => {
      throw new Error('launcher read failed');
    });
    expect(registry.snapshot().metadataErrors).toBe(1);
    expect(registry.barrierBlock()).toBe(10n);
    await registry.resolveAll(async () => ({
      kind: 'main',
      verseId: 42n,
      uAsset: UASSET,
      memecoin: MEMECOIN,
      memecoinDecimals: 18,
      uAssetDecimals: 18,
    }));
    expect(registry.snapshot().metadataErrors).toBe(0);
    expect(registry.barrierBlock()).toBeNull();
    expect(registry.snapshot().registeredPools).toBe(1);
  });

  it('buffers unknown swaps with a hard cap and rolls back unfinalized pools', async () => {
    const registry = createPoolRegistry({ chainId: 84532, maxUnknownSwaps: 1 });
    registry.bufferUnknownSwap({
      chainId: 84532,
      poolId: POOL_ID,
      amount0: 1n,
      amount1: -1n,
      sqrtPriceX96: Q96,
      liquidity: 1n,
      tick: 0,
      fee: 0,
      blockNumber: 11n,
      blockHash: hashOfNumber(11n),
      logIndex: 0,
      transactionHash: null,
    });
    expect(registry.barrierBlock()).toBe(11n);
    registry.bufferUnknownSwap({
      chainId: 84532,
      poolId: POOL_ID,
      amount0: 1n,
      amount1: -1n,
      sqrtPriceX96: Q96,
      liquidity: 1n,
      tick: 0,
      fee: 0,
      blockNumber: 12n,
      blockHash: hashOfNumber(12n),
      logIndex: 0,
      transactionHash: null,
    });
    expect(registry.isPaused()).toBe(true);
    registry.ingestInitialized(init);
    registry.ingestAuthorized(auth);
    const released = await registry.resolveAll(async () => ({
      kind: 'main',
      verseId: 42n,
      uAsset: UASSET,
      memecoin: MEMECOIN,
      memecoinDecimals: 18,
      uAssetDecimals: 18,
    }));
    expect(released).toHaveLength(1);
    expect(released[0]!.swaps).toHaveLength(1);
    expect(registry.isPaused()).toBe(false);
    expect(registry.rollbackAfter(9n)).toEqual([POOL_ID]);
    expect(registry.snapshot().registeredPools).toBe(0);
  });
});

describe('candle RPC helpers', () => {
  it('halves the block range on provider range errors and shards pool topics', async () => {
    const rpc = new FakeRpc(84532);
    rpc.maxRange = 2n;
    const logs = await fetchLogsAdaptive(
      rpc,
      { address: POOL_MANAGER, topics: ['0x00', [POOL_ID, `0x${'b'.repeat(64)}`]] },
      1n,
      6n,
      { maxRangeBlocks: 10n, maxPoolsPerFilter: 1 },
    );
    expect(logs).toEqual([]);
    expect(rpc.budget().getLogsCalls).toBeGreaterThanOrEqual(6);
    const shards = shardLogFilter(
      { topics: ['0x00', [POOL_ID, `0x${'b'.repeat(64)}`, `0x${'c'.repeat(64)}`]] },
      2,
    );
    expect(shards).toHaveLength(2);
    expect(shards[0]!.topics![1]).toHaveLength(2);
    expect(shards[1]!.topics![1]).toHaveLength(1);
  });

  it('trusts a finalized tag only when verifiably behind latest and falls back otherwise', async () => {
    const rpc = new FakeRpc(84532);
    rpc.setChain([
      makeBlock(1n, 100n, ZERO_ADDRESS),
      makeBlock(2n, 200n, hashOfNumber(1n)),
      makeBlock(3n, 300n, hashOfNumber(2n)),
      makeBlock(4n, 400n, hashOfNumber(3n)),
    ]);
    rpc.finalized = { kind: 'header', blockNumber: 2n };
    const reliable = await probeFinalizedHead(rpc, { mode: 'tag', confirmations: 2 });
    expect(reliable.mode).toBe('tag');
    expect(reliable.tagReliable).toBe(true);
    expect(reliable.header?.number).toBe(2n);

    rpc.finalized = { kind: 'latest' };
    const silent = await probeFinalizedHead(rpc, { mode: 'tag', confirmations: 2 });
    expect(silent.mode).toBe('confirmations');
    expect(silent.tagReliable).toBe(false);
    expect(silent.header?.number).toBe(2n);

    rpc.finalized = { kind: 'error' };
    const failed = await probeFinalizedHead(rpc, { mode: 'tag', confirmations: 1 });
    expect(failed.mode).toBe('confirmations');
    expect(failed.header?.number).toBe(3n);
  });
});

describe('history composition', () => {
  const promoted = 6660n; // 01:51
  const state = stateAt(promoted);

  it('returns finalized-only pages with cacheable true and omits volatile head/revision', () => {
    const base = [bucketRow({ bucketStart: 0n }), bucketRow({ bucketStart: 300n })];
    const provisional = [bucketRow({ bucketStart: 6600n, openPrice: 2, closePrice: 3 })];
    const result = composeHistoryPage({
      chainId: 84532,
      verseId: 42n,
      tf: '5m',
      limit: 240,
      includeProvisional: false,
      state,
      baseRows: base,
      provisionalRows: provisional,
      indexedThroughTs: 3700n,
      head: { number: 12, hash: hashOfNumber(12n) },
      revision: 'r1',
    });
    expect(result.candles).toHaveLength(2);
    expect(result.cacheable).toBe(true);
    expect(result.provisional).toBe(false);
    expect(result.finalizedThroughTs).toBe(6660);
    expect(result.head).toBeUndefined();
    expect(result.revision).toBeUndefined();
    expect(result.candles[0]!.v).toBe('1');
    expect(result.candles[0]!.t).toBe('1970-01-01T00:00:00.000Z');
  });

  it('includes provisional buckets when requested, marks no-store metadata and paginates', () => {
    const base = Array.from({ length: 70 }, (_, index) =>
      bucketRow({ bucketStart: BigInt(index) * 60n }),
    );
    const provisional = [
      bucketRow({ bucketStart: 6600n, openPrice: 2, closePrice: 3 }),
      bucketRow({ bucketStart: 6660n, openPrice: 3, closePrice: 4 }),
    ];
    const result = composeHistoryPage({
      chainId: 84532,
      verseId: 42n,
      tf: '1m',
      before: 6720,
      limit: 1,
      includeProvisional: true,
      state,
      baseRows: base,
      provisionalRows: provisional,
      indexedThroughTs: 3700n,
      head: { number: 12, hash: hashOfNumber(12n) },
      revision: 'r1',
    });
    expect(result.candles).toHaveLength(60);
    expect(result.candles[result.candles.length - 1]!.t).toBe('1970-01-01T01:51:00.000Z');
    expect(result.hasMore).toBe(true);
    expect(result.provisional).toBe(true);
    expect(result.cacheable).toBe(false);
    expect(result.head).toEqual({ number: 12, hash: hashOfNumber(12n) });
    expect(result.revision).toBe('r1');
  });

  it('exposes the shared granularity/limit helpers and exact volume formatting', () => {
    expect(alignBeforeToStep(3659, '5m')).toBe(3600);
    expect(normalizeCandleLimit(100)).toBe(120);
    expect(normalizeCandleLimit(10_000)).toBe(500);
    expect(formatUAssetVolume(1_500_000_000_000_000_000n, 18)).toBe('1.5');
    expect(formatUAssetVolume(0n, 18)).toBe('0');
  });

  it('aggregates 1m buckets into higher timeframes with OHLCV rules', () => {
    const rows = [
      bucketRow({
        bucketStart: 0n,
        openPrice: 1,
        highPrice: 2,
        lowPrice: 1,
        closePrice: 1.5,
        volumeUAsset: 10n,
      }),
      bucketRow({
        bucketStart: 60n,
        openPrice: 1.5,
        highPrice: 3,
        lowPrice: 0.5,
        closePrice: 2,
        volumeUAsset: 20n,
      }),
      bucketRow({
        bucketStart: 300n,
        openPrice: 2,
        highPrice: 2.5,
        lowPrice: 2,
        closePrice: 2.2,
        volumeUAsset: 5n,
      }),
    ];
    const five = aggregateBucketsForTf(rows, '5m');
    expect(five).toHaveLength(2);
    expect(five[0]).toMatchObject({
      bucketStart: 0n,
      openPrice: 1,
      highPrice: 3,
      lowPrice: 0.5,
      closePrice: 2,
      volumeUAsset: 30n,
      swapCount: 6,
    });
    const hour = aggregateBucketsForTf(rows, '1h');
    expect(hour).toHaveLength(1);
    expect(hour[0]!.closePrice).toBe(2.2);
    expect(hour[0]!.volumeUAsset).toBe(35n);
  });
});

describe('candle IPC and stream server', () => {
  const dirs: string[] = [];
  afterEach(() => {
    for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
  });

  it('authenticates IPC peers and rejects bad tokens', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'candle-ipc-'));
    dirs.push(dir);
    const socketPath = join(dir, 'ipc.sock');
    const server = createCandleIpcServer({
      socketPath,
      token: 'ipc-secret',
      onMessage: () => {},
    });
    await server.start();
    const bad = createCandleIpcClient({
      socketPath,
      token: 'wrong',
      onMessage: () => {},
    });
    await expect(bad.connect()).rejects.toThrow(/authentication|connection/i);
    const messages: IpcServerMessage[] = [];
    const good = createCandleIpcClient({
      socketPath,
      token: 'ipc-secret',
      onMessage: (message) => messages.push(message),
    });
    await good.connect();
    expect(good.isConnected()).toBe(true);
    good.close();
    await server.close();
  });

  function createFakeIpc(): {
    factory: (options: CandleIpcClientOptions) => CandleIpcClient;
    emit(message: IpcServerMessage): void;
    sent: unknown[];
  } {
    let onMessage: ((message: IpcServerMessage) => void) | null = null;
    const sent: unknown[] = [];
    return {
      sent,
      factory: (options) => {
        onMessage = options.onMessage;
        return {
          async connect() {
            return undefined;
          },
          send(message) {
            sent.push(message);
            const subscribe = message as {
              type: string;
              id: string;
              chainId: number;
              verseId: string;
              tf: string;
            };
            if (subscribe.type === 'subscribe') {
              queueMicrotask(() => {
                onMessage?.({
                  type: 'snapshot',
                  id: subscribe.id,
                  snapshot: {
                    chainId: subscribe.chainId,
                    verseId: subscribe.verseId,
                    tf: subscribe.tf as never,
                    revision: 'r1',
                    head: { number: 10, hash: hashOfNumber(10n) },
                    finalizedThroughTs: 3600,
                    tailFromTs: 3600,
                    truncated: false,
                    candles: [
                      { t: '1970-01-01T01:00:00.000Z', o: 1, h: 2, l: 0.5, c: 1.5, v: '1' },
                    ],
                  },
                });
              });
            }
            return true;
          },
          close() {},
          isConnected: () => true,
        };
      },
      emit(message) {
        onMessage?.(message);
      },
    };
  }

  it('serves snapshot/bar/reset with seq, randomized retry, CORS and route isolation', async () => {
    const fake = createFakeIpc();
    const config = loadCandleStreamConfig({
      CANDLE_IPC_TOKEN: 'ipc-secret',
      CANDLE_STREAM_ALLOWED_ORIGINS: 'https://app.example.com',
      CANDLE_STREAM_TRUST_CF_CONNECTING_IP: '0',
      CANDLE_STREAM_TRUST_PROXY: '0',
      CANDLE_STREAM_RETRY_MIN_MS: '5000',
      CANDLE_STREAM_RETRY_MAX_MS: '30000',
    });
    const server = createCandleStreamServer({
      config,
      allowedChainIds: [84532],
      createIpcClient: fake.factory,
      random: () => 0.5,
      nowMs: () => 100_000,
    });
    const port = await server.start(0, '127.0.0.1');
    const url = `http://127.0.0.1:${port}/v1/candles/stream?chainId=84532&verseId=42&tf=1h`;
    const pieces: string[] = [];
    let firstId = '';
    const collected = await new Promise<string>((resolve, reject) => {
      const req = httpGet(url, { headers: { Origin: 'https://app.example.com' } }, (res) => {
        expect(res.statusCode).toBe(200);
        expect(res.headers['content-type']).toContain('text/event-stream');
        expect(res.headers['cache-control']).toBe('no-cache, no-transform');
        expect(res.headers['x-accel-buffering']).toBe('no');
        expect(res.headers['access-control-allow-origin']).toBe('https://app.example.com');
        expect(res.headers.vary).toBe('Origin');
        res.setEncoding('utf8');
        res.on('data', (chunk: string) => {
          pieces.push(chunk);
          if (pieces.join('').includes('event: snapshot') && firstId === '') {
            const subscribe = fake.sent.find(
              (item) => (item as { type: string }).type === 'subscribe',
            ) as { id: string } | undefined;
            firstId = subscribe?.id ?? '';
            fake.emit({
              type: 'bar',
              id: firstId,
              bar: {
                chainId: 84532,
                verseId: '42',
                tf: '1h',
                revision: 'r1',
                candle: { t: '1970-01-01T01:00:00.000Z', o: 1, h: 3, l: 0.5, c: 2, v: '2' },
              },
            });
            fake.emit({
              type: 'reset',
              id: firstId,
              snapshot: {
                chainId: 84532,
                verseId: '42',
                tf: '1h',
                revision: 'r2',
                head: { number: 11, hash: hashOfNumber(11n) },
                finalizedThroughTs: 3660,
                tailFromTs: 3600,
                truncated: false,
                candles: [],
              },
            });
          }
          if (pieces.join('').includes('event: reset')) {
            req.destroy();
            resolve(pieces.join(''));
          }
        });
        res.on('error', () => resolve(pieces.join('')));
      });
      req.on('error', () => resolve(pieces.join('')));
      setTimeout(() => {
        req.destroy();
        reject(new Error(`timed out collecting SSE: ${pieces.join('')}`));
      }, 3000);
    });
    expect(collected).toContain('retry: 17500');
    expect(collected).toContain('event: snapshot');
    expect(collected).toContain('"seq":1');
    expect(collected).toContain('event: bar');
    expect(collected).toContain('"seq":2');
    expect(collected).toContain('event: reset');
    expect(collected).toContain('"seq":3');
    expect(collected).toContain('"revision":"r2"');
    expect(server.stats().connections).toBeGreaterThanOrEqual(1);

    const disallowed = await new Promise<number>((resolve, reject) => {
      const req = httpGet(url, { headers: { Origin: 'https://evil.example' } }, (res) => {
        resolve(res.statusCode ?? 0);
        res.resume();
      });
      req.on('error', reject);
    });
    expect(disallowed).toBe(403);

    const isolated = await new Promise<number>((resolve, reject) => {
      const req = httpGet(
        `http://127.0.0.1:${port}/v1/candles/history?chainId=84532&verseId=42&tf=1h`,
        { headers: { Origin: 'https://app.example.com' } },
        (res) => {
          resolve(res.statusCode ?? 0);
          res.resume();
        },
      );
      req.on('error', reject);
    });
    expect(isolated).toBe(404);

    // Port conflict fails fast instead of sharing the listener.
    const conflict = createCandleStreamServer({
      config,
      allowedChainIds: [84532],
      createIpcClient: fake.factory,
      random: () => 0.5,
    });
    await expect(conflict.start(port, '127.0.0.1')).rejects.toThrow();
    await server.close();
  });

  it('disconnects a slow client whose write buffer exceeds the limit', async () => {
    const fake = createFakeIpc();
    const config = loadCandleStreamConfig({
      CANDLE_IPC_TOKEN: 'ipc-secret',
      CANDLE_STREAM_ALLOWED_ORIGINS: 'https://app.example.com',
      CANDLE_STREAM_MAX_BUFFERED_BYTES: '128',
    });
    const server = createCandleStreamServer({
      config,
      allowedChainIds: [84532],
      createIpcClient: fake.factory,
      random: () => 0.5,
      nowMs: () => 100_000,
    });
    const port = await server.start(0, '127.0.0.1');
    const url = `http://127.0.0.1:${port}/v1/candles/stream?chainId=84532&verseId=42&tf=1h`;
    const closed = await new Promise<boolean>((resolve) => {
      const req = httpGet(url, { headers: { Origin: 'https://app.example.com' } }, (res) => {
        res.on('data', () => {});
        res.on('end', () => resolve(true));
        res.on('error', () => resolve(true));
        res.on('aborted', () => resolve(true));
        res.on('close', () => resolve(true));
      });
      req.on('error', () => resolve(true));
      setTimeout(() => {
        req.destroy();
        resolve(false);
      }, 2000);
    });
    expect(closed).toBe(true);
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(server.stats().connections).toBe(0);
    await server.close();
  });
});

void POOL_MANAGER;

describe('candle stream IPv6 prefix buckets', () => {
  it('maps compressed and expanded addresses in the same /48 to one key', () => {
    expect(ipPrefix('2001:db8::1')).toBe('2001:db8:0::/48');
    expect(ipPrefix('2001:db8::2')).toBe('2001:db8:0::/48');
    expect(ipPrefix('2001:db8:0:0:0:0:0:ffff')).toBe('2001:db8:0::/48');
    expect(ipPrefix('2001:db8:1::')).toBe('2001:db8:1::/48');
    expect(ipPrefix('2001:db8:1::2')).toBe('2001:db8:1::/48');
    expect(ipPrefix('2001:db8:1::2')).not.toBe(ipPrefix('2001:db8::2'));
    expect(ipPrefix('198.51.100.7')).toBe('198.51.100.0/24');
  });
});

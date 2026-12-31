import { describe, expect, it } from 'vitest';

import { loadConfig } from '../../src/config.ts';
import {
  advanceCandleSyncState,
  aggregateSwapsToMinuteBuckets,
  createCandleGraphReader,
  pruneExpiredMinuteCandles,
  rollupHourCandles,
  runCandleLane,
  sqrtPriceToUAssetPrice,
  upsertMinuteCandles,
  type CandleBucketRow,
  type CandleGraphReader,
  type CandlePoolMeta,
  type RawCandleSwap,
} from '../../src/lanes/candle.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const Q96 = 1n << 96n;
const POOL_ID = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';
const MEMECOIN = '0x1111111111111111111111111111111111111111';
const UASSET = '0x2222222222222222222222222222222222222222';
const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

describe('candle math', () => {
  it('converts sqrtPriceX96 accurately for both currency orderings and ultra-low memecoin prices', () => {
    expect(sqrtPriceToUAssetPrice(Q96, true)).toBeCloseTo(1, 12);
    expect(sqrtPriceToUAssetPrice(Q96 * 2n, true)).toBeCloseTo(4, 12);
    expect(sqrtPriceToUAssetPrice(Q96 * 2n, false)).toBeCloseTo(0.25, 12);
    // 18-decimal memecoin quoted in 6-decimal uAsset (e.g. USDC): raw ratio scaled by 10^(18-6)
    expect(sqrtPriceToUAssetPrice(Q96, true, 18, 6)).toBeCloseTo(1e12, 3);
    expect(sqrtPriceToUAssetPrice(Q96 / 1_000_000n, true, 18, 6)).toBeCloseTo(1, 9);
    const ultraLowSqrt = Q96 / 1_000_000n;
    const lowPrice = sqrtPriceToUAssetPrice(ultraLowSqrt, true);
    expect(lowPrice).not.toBeNull();
    expect(lowPrice!).toBeCloseTo(1e-12, 18);
    expect(sqrtPriceToUAssetPrice(0n, true)).toBeNull();
  });

  it('aggregates swaps with open continuity from startPriceX96 and prior close', () => {
    const metas = new Map<string, CandlePoolMeta>([
      [
        POOL_ID,
        {
          poolId: POOL_ID,
          verseId: 42n,
          currency0: MEMECOIN,
          currency1: UASSET,
          uAsset: UASSET,
          startPriceX96: Q96,
          memecoinDecimals: 18,
          uAssetDecimals: 18,
        },
      ],
    ]);
    const swaps: RawCandleSwap[] = [
      {
        id: 's2',
        chainId: 84532,
        poolId: POOL_ID,
        verseId: 42n,
        amount0: -100n,
        amount1: 200n,
        sqrtPriceX96: Q96 * 2n,
        blockNumber: 100n,
        logIndex: 5,
        blockTimestamp: 3660n,
      },
      {
        id: 's1',
        chainId: 84532,
        poolId: POOL_ID,
        verseId: 42n,
        amount0: 50n,
        amount1: -100n,
        sqrtPriceX96: (Q96 * 3n) / 2n,
        blockNumber: 100n,
        logIndex: 2,
        blockTimestamp: 3610n,
      },
    ];

    const buckets = aggregateSwapsToMinuteBuckets(swaps, metas, new Map());
    expect(buckets).toHaveLength(2);
    expect(buckets[0]!.bucketStart).toBe(3600n);
    expect(buckets[0]!.openPrice).toBeCloseTo(1.0, 9);
    expect(buckets[0]!.highPrice).toBeCloseTo(2.25, 9);
    expect(buckets[0]!.lowPrice).toBeCloseTo(1.0, 9);
    expect(buckets[0]!.closePrice).toBeCloseTo(2.25, 9);
    expect(buckets[0]!.volumeUAsset).toBe(100n);
    expect(buckets[0]!.uAssetDecimals).toBe(18);
    expect(buckets[1]!.bucketStart).toBe(3660n);
    expect(buckets[1]!.openPrice).toBeCloseTo(2.25, 9);
    expect(buckets[1]!.highPrice).toBeCloseTo(4.0, 9);
    expect(buckets[1]!.lowPrice).toBeCloseTo(2.25, 9);
    expect(buckets[1]!.closePrice).toBeCloseTo(4.0, 9);
    expect(buckets[1]!.volumeUAsset).toBe(200n);
  });

  it('drops incomplete trailing minute when catch-up page is truncated and halts before unpriced swaps', async () => {
    const config = loadConfig({
      DATABASE_URL: 'postgres://localhost:5432/unused',
      RECOMPUTE_TOKEN: 'candle-unit-token',
      SUBGRAPH_URL_421614: 'http://127.0.0.1:1/arb',
      SUBGRAPH_URL_84532: 'http://127.0.0.1:1/base',
      SUBGRAPH_URL_11155111: 'http://127.0.0.1:1/eth',
    });

    const executedQueries: Array<{ sql: string; params: unknown[] }> = [];
    const mockClient = {
      async query(sql: string, params: unknown[] = []) {
        executedQueries.push({ sql, params });
        return { rows: [], rowCount: 1 };
      },
      release() {},
    };
    const mockPool = {
      async query(sql: string, params: unknown[] = []) {
        executedQueries.push({ sql, params });
        if (sql.includes('FROM candle_sync_state')) {
          return {
            rows: [
              {
                chain_id: 84532,
                last_block_number: '500',
                last_log_index: 1,
                last_swap_ts: '7235',
              },
            ],
            rowCount: 1,
          };
        }
        return { rows: [], rowCount: 0 };
      },
      async connect() {
        return mockClient;
      },
    } as unknown as Parameters<typeof runCandleLane>[0]['pool'];

    const observedFromTs: bigint[] = [];
    const metaMap = new Map<string, CandlePoolMeta>([
      [
        POOL_ID,
        {
          poolId: POOL_ID,
          verseId: 7n,
          currency0: MEMECOIN,
          currency1: UASSET,
          uAsset: UASSET,
          startPriceX96: Q96,
          memecoinDecimals: 18,
          uAssetDecimals: 6,
        },
      ],
    ]);

    const reader: CandleGraphReader = {
      async fetchMainPoolSwaps(chainId, fromTs) {
        observedFromTs.push(fromTs);
        if (chainId !== 84532) return { swaps: [], truncated: false };
        return {
          truncated: true,
          swaps: [
            {
              id: 'm1',
              chainId: 84532,
              poolId: POOL_ID,
              verseId: 7n,
              amount0: 100n,
              amount1: -50n,
              sqrtPriceX96: Q96,
              blockNumber: 510n,
              logIndex: 1,
              blockTimestamp: 7205n,
            },
            {
              id: 'm2-partial',
              chainId: 84532,
              poolId: POOL_ID,
              verseId: 7n,
              amount0: 100n,
              amount1: -50n,
              sqrtPriceX96: Q96 * 2n,
              blockNumber: 515n,
              logIndex: 2,
              blockTimestamp: 7265n,
            },
          ],
        };
      },
      async fetchPoolMetas() {
        return metaMap;
      },
    };

    await runCandleLane({ pool: mockPool, config, reader, nowSeconds: () => 10_000n });
    // Lookback from 7235 - 180 = 7055 must be floored to an exact 60s minute boundary (7020)
    expect(observedFromTs.every((ts) => ts % 60n === 0n)).toBe(true);
    expect(observedFromTs).toContain(7020n);

    // Only the complete minute (7200) may be persisted; the truncated tail minute (7260) is dropped
    const upsertCall = executedQueries.find((q) => q.sql.includes('INSERT INTO verse_candle_1m'));
    expect(upsertCall).toBeDefined();
    expect(upsertCall!.params).toContain('7200');
    expect(upsertCall!.params).not.toContain('7260');

    // Cursor must not advance past block 510 (the last complete minute)
    const cursorCall = executedQueries.find((q) => q.sql.includes('INSERT INTO candle_sync_state'));
    expect(cursorCall).toBeDefined();
    expect(cursorCall!.params[1]).toBe('510');
    const cursorReads = executedQueries.filter((q) => q.sql.includes('FROM candle_sync_state'));
    expect(cursorReads).toHaveLength(1);
    expect(cursorReads[0]!.params[0]).toEqual(config.chains);
  });

  it('caches only resolved pool metas per chain and never negative-caches misses', async () => {
    const config = loadConfig({
      DATABASE_URL: 'postgres://localhost:5432/unused',
      RECOMPUTE_TOKEN: 'candle-cache-token',
      SUBGRAPH_URL_421614: 'http://127.0.0.1:1/arb',
      SUBGRAPH_URL_84532: 'http://127.0.0.1:1/base',
      SUBGRAPH_URL_11155111: 'http://127.0.0.1:1/eth',
    });
    const whitelist = config.treasuryWhitelist;
    const knownUAsset = whitelist[84532]![0]!.address.toLowerCase();
    const arbUAsset = whitelist[421614]![0]!.address.toLowerCase();
    const unknownUAsset = '0x9999999999999999999999999999999999999999';
    const poolB = '0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb';
    const poolC = '0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc';
    const poolD = '0xdddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd';
    const poolE = '0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee';

    const calls: Array<{ op: string; chainUrl: string; vars: Record<string, unknown> }> = [];
    let poolCState: 'missing' | 'unknown_uasset' | 'ready' = 'missing';
    let failPoolD = true;
    let failVerseD = false;
    let poolEStartPrice: string | null = null;

    const originalFetch = globalThis.fetch;
    globalThis.fetch = async (url, init) => {
      const chainUrl = String(url);
      const body = JSON.parse(String(init?.body ?? '{}')) as {
        query: string;
        variables: Record<string, unknown>;
      };
      if (body.query.includes('CandlePoolsMeta')) {
        calls.push({ op: 'pools', chainUrl, vars: body.variables });
        const requested = body.variables.poolIds as string[];
        if (failPoolD && requested.includes(poolD)) {
          return new Response('boom', { status: 500 });
        }
        const pools = [];
        for (const id of requested) {
          if (id === POOL_ID) {
            pools.push({
              poolId: POOL_ID,
              verseId: '1',
              currency0: MEMECOIN,
              currency1: chainUrl.endsWith('/arb') ? arbUAsset : knownUAsset,
              startPriceX96: Q96.toString(),
            });
          } else if (id === poolB) {
            pools.push({
              poolId: poolB,
              verseId: '2',
              currency0: MEMECOIN,
              currency1: knownUAsset,
              startPriceX96: Q96.toString(),
            });
          } else if (id === poolC && poolCState !== 'missing') {
            pools.push({
              poolId: poolC,
              verseId: '3',
              currency0: MEMECOIN,
              currency1: poolCState === 'unknown_uasset' ? unknownUAsset : knownUAsset,
              startPriceX96: Q96.toString(),
            });
          } else if (id === poolD) {
            pools.push({
              poolId: poolD,
              verseId: '4',
              currency0: MEMECOIN,
              currency1: knownUAsset,
              startPriceX96: Q96.toString(),
            });
          } else if (id === poolE) {
            pools.push({
              poolId: poolE,
              verseId: '5',
              currency0: MEMECOIN,
              currency1: knownUAsset,
              startPriceX96: poolEStartPrice,
            });
          }
        }
        return new Response(JSON.stringify({ data: { pools } }), { status: 200 });
      }
      if (body.query.includes('CandleVersesMeta')) {
        calls.push({ op: 'verses', chainUrl, vars: body.variables });
        const requested = body.variables.verseIds as string[];
        if (failVerseD && requested.includes('4')) {
          return new Response('verse boom', { status: 500 });
        }
        const verses = requested.map((verseId) => ({
          verseId,
          uAsset:
            verseId === '3' && poolCState === 'unknown_uasset'
              ? unknownUAsset
              : chainUrl.endsWith('/arb')
                ? arbUAsset
                : knownUAsset,
        }));
        return new Response(JSON.stringify({ data: { verses } }), { status: 200 });
      }
      throw new Error(`unexpected query: ${body.query}`);
    };

    try {
      const reader = createCandleGraphReader(config, whitelist);

      const cold = await reader.fetchPoolMetas(84532, [POOL_ID, poolB], [1n, 2n]);
      expect([...cold.keys()]).toEqual([POOL_ID, poolB]);
      expect(calls.map((entry) => entry.op)).toEqual(['pools', 'verses']);

      calls.length = 0;
      const warm = await reader.fetchPoolMetas(84532, [POOL_ID.toUpperCase(), poolB], [1n, 2n]);
      expect(warm.size).toBe(2);
      expect(calls).toHaveLength(0);
      warm.delete(POOL_ID);

      const partialMiss = await reader.fetchPoolMetas(84532, [POOL_ID, poolC], [1n, 3n]);
      expect([...partialMiss.keys()]).toEqual([POOL_ID]);
      expect(calls).toHaveLength(1);
      expect(calls[0]).toMatchObject({ op: 'pools', vars: { poolIds: [poolC] } });

      calls.length = 0;
      poolCState = 'unknown_uasset';
      const unknownAssetMiss = await reader.fetchPoolMetas(84532, [POOL_ID, poolC], [1n, 3n]);
      expect([...unknownAssetMiss.keys()]).toEqual([POOL_ID]);
      expect(calls.map((entry) => entry.op)).toEqual(['pools', 'verses']);
      expect(calls[0]!.vars.poolIds).toEqual([poolC]);
      expect(calls[1]!.vars.verseIds).toEqual(['3']);

      calls.length = 0;
      poolCState = 'ready';
      const resolvedRetry = await reader.fetchPoolMetas(84532, [POOL_ID, poolC], [1n, 3n]);
      expect([...resolvedRetry.keys()].sort()).toEqual([POOL_ID, poolC]);
      expect(calls.map((entry) => entry.op)).toEqual(['pools', 'verses']);
      expect(calls[0]!.vars.poolIds).toEqual([poolC]);
      expect(calls[1]!.vars.verseIds).toEqual(['3']);

      calls.length = 0;
      const secondWarm = await reader.fetchPoolMetas(84532, [POOL_ID, poolC], [1n, 3n]);
      expect(secondWarm.size).toBe(2);
      expect(calls).toHaveLength(0);

      const otherChain = await reader.fetchPoolMetas(421614, [POOL_ID], [1n]);
      expect(otherChain.get(POOL_ID)?.uAsset).toBe(arbUAsset);
      expect(calls.map((entry) => entry.op)).toEqual(['pools', 'verses']);

      calls.length = 0;
      await expect(reader.fetchPoolMetas(84532, [poolD], [4n])).rejects.toThrow();
      failPoolD = false;
      failVerseD = true;
      await expect(reader.fetchPoolMetas(84532, [poolD], [4n])).rejects.toThrow();
      failVerseD = false;
      const afterError = await reader.fetchPoolMetas(84532, [poolD], [4n]);
      expect([...afterError.keys()]).toEqual([poolD]);

      calls.length = 0;
      const nullStart = await reader.fetchPoolMetas(84532, [poolE], [5n]);
      expect(nullStart.get(poolE)?.startPriceX96).toBeNull();
      expect(calls.map((entry) => entry.op)).toEqual(['pools', 'verses']);

      calls.length = 0;
      poolEStartPrice = Q96.toString();
      const hydratedStart = await reader.fetchPoolMetas(84532, [poolE], [5n]);
      expect(hydratedStart.get(poolE)?.startPriceX96).toBe(Q96);
      expect(calls.map((entry) => entry.op)).toEqual(['pools', 'verses']);

      calls.length = 0;
      await reader.fetchPoolMetas(84532, [poolE], [5n]);
      expect(calls).toHaveLength(0);
    } finally {
      globalThis.fetch = originalFetch;
    }
  });

  it('skips 1h orphan delete when reconcile removed no minutes and propagates post-write abort', async () => {
    const config = loadConfig({
      DATABASE_URL: 'postgres://localhost:5432/unused',
      RECOMPUTE_TOKEN: 'candle-skip-delete-token',
      SUBGRAPH_URL_421614: 'http://127.0.0.1:1/arb',
      SUBGRAPH_URL_84532: 'http://127.0.0.1:1/base',
      SUBGRAPH_URL_11155111: 'http://127.0.0.1:1/eth',
    });
    const executedSql: string[] = [];
    const events: string[] = [];
    const mockClient = {
      async query(sql: string) {
        executedSql.push(sql);
        if (sql.includes('INSERT INTO verse_candle_1m')) {
          events.push('write');
          return { rows: [], rowCount: 1 };
        }
        return { rows: [], rowCount: 0 };
      },
      release() {},
    };
    const mockPool = {
      async query() {
        return { rows: [], rowCount: 0 };
      },
      async connect() {
        return mockClient;
      },
    } as unknown as Parameters<typeof runCandleLane>[0]['pool'];
    const reader: CandleGraphReader = {
      async fetchMainPoolSwaps(chainId) {
        if (chainId !== 84532) return { swaps: [], truncated: false };
        return {
          truncated: false,
          swaps: [
            {
              id: 's1',
              chainId: 84532,
              poolId: POOL_ID,
              verseId: 7n,
              amount0: 100n,
              amount1: -50n,
              sqrtPriceX96: Q96,
              blockNumber: 10n,
              logIndex: 0,
              blockTimestamp: 7200n,
            },
          ],
        };
      },
      async fetchPoolMetas() {
        return new Map<string, CandlePoolMeta>([
          [
            POOL_ID,
            {
              poolId: POOL_ID,
              verseId: 7n,
              currency0: MEMECOIN,
              currency1: UASSET,
              uAsset: UASSET,
              startPriceX96: Q96,
              memecoinDecimals: 18,
              uAssetDecimals: 18,
            },
          ],
        ]);
      },
    };

    const paceCounts: number[] = [];
    await runCandleLane({
      pool: mockPool,
      config,
      reader,
      pacer: {
        async pace(rows) {
          events.push(`pace:${rows}`);
          paceCounts.push(rows);
        },
      },
      nowSeconds: () => 10_000n,
    });
    expect(executedSql.some((sql) => sql.includes('DELETE FROM verse_candle_1h'))).toBe(false);
    expect(events).toEqual(['write', 'pace:1']);
    expect(paceCounts).toEqual([1]);

    const controller = new AbortController();
    const bucket: CandleBucketRow = {
      chainId: 84532,
      verseId: 7n,
      bucketStart: 7200n,
      openPrice: 1,
      highPrice: 1,
      lowPrice: 1,
      closePrice: 1,
      volumeUAsset: 50n,
      uAssetDecimals: 18,
      swapCount: 1,
      firstSwapKey: 1n,
      lastSwapKey: 1n,
    };
    await expect(
      upsertMinuteCandles(
        mockClient as unknown as Parameters<typeof upsertMinuteCandles>[0],
        [bucket],
        {
          async pace(_rows, signal) {
            controller.abort(new Error('stop'));
            signal?.throwIfAborted();
          },
        },
        controller.signal,
      ),
    ).rejects.toThrow('stop');
  });
});

describe.skipIf(!databaseUrl)('candle lane db integration', () => {
  const getPool = useDbSuite(['verse_candle_1m', 'verse_candle_1h', 'candle_sync_state']);

  it('ingests 1m buckets, rolls up 1h candles, heals reorgs, and prunes expired 1m rows', async () => {
    const pool = getPool();
    const config = loadConfig({
      DATABASE_URL: databaseUrl,
      RECOMPUTE_TOKEN: 'candle-test-token',
      SUBGRAPH_URL_421614: 'http://127.0.0.1:1/arb',
      SUBGRAPH_URL_84532: 'http://127.0.0.1:1/base',
      SUBGRAPH_URL_11155111: 'http://127.0.0.1:1/eth',
    });

    const metaMap = new Map<string, CandlePoolMeta>([
      [
        POOL_ID,
        {
          poolId: POOL_ID,
          verseId: 7n,
          currency0: MEMECOIN,
          currency1: UASSET,
          uAsset: UASSET,
          startPriceX96: Q96,
          memecoinDecimals: 18,
          uAssetDecimals: 18,
        },
      ],
    ]);

    let currentSwaps: RawCandleSwap[] = [
      {
        id: 'swap-1',
        chainId: 84532,
        poolId: POOL_ID,
        verseId: 7n,
        amount0: 1000n,
        amount1: -500n,
        sqrtPriceX96: Q96 * 2n,
        blockNumber: 500n,
        logIndex: 1,
        blockTimestamp: 7200n,
      },
      {
        id: 'swap-2',
        chainId: 84532,
        poolId: POOL_ID,
        verseId: 7n,
        amount0: 500n,
        amount1: -300n,
        sqrtPriceX96: (Q96 * 3n) / 2n,
        blockNumber: 501n,
        logIndex: 2,
        blockTimestamp: 7260n,
      },
    ];

    const reader: CandleGraphReader = {
      async fetchMainPoolSwaps(chainId) {
        return { swaps: chainId === 84532 ? currentSwaps : [], truncated: false };
      },
      async fetchPoolMetas() {
        return metaMap;
      },
    };

    const first = await runCandleLane({
      pool,
      config,
      reader,
      nowSeconds: () => 10_000n,
    });
    expect(first.totalSwaps).toBe(2);
    expect(first.totalMinuteBuckets).toBe(2);
    expect(first.totalHourBuckets).toBe(1);

    const { rows: hourRows } = await pool.query<{
      open_price: number;
      high_price: number;
      low_price: number;
      close_price: number;
      volume_uasset: string;
      swap_count: number;
    }>(
      'SELECT open_price, high_price, low_price, close_price, volume_uasset::text, swap_count FROM verse_candle_1h',
    );
    expect(hourRows).toHaveLength(1);
    expect(hourRows[0]!.open_price).toBeCloseTo(1.0, 9);
    expect(hourRows[0]!.high_price).toBeCloseTo(4.0, 9);
    expect(hourRows[0]!.low_price).toBeCloseTo(1.0, 9);
    expect(hourRows[0]!.close_price).toBeCloseTo(2.25, 9);
    expect(hourRows[0]!.volume_uasset).toBe('800');
    expect(hourRows[0]!.swap_count).toBe(2);

    currentSwaps = [
      { ...currentSwaps[0]!, sqrtPriceX96: (Q96 * 122474487139n) / 100000000000n },
      currentSwaps[1]!,
    ];
    await runCandleLane({ pool, config, reader, nowSeconds: () => 10_000n });
    const { rows: healedHour } = await pool.query<{ high_price: number }>(
      'SELECT high_price FROM verse_candle_1h',
    );
    expect(healedHour[0]!.high_price).toBeCloseTo(2.25, 5);

    // Reorg removes the second swap completely: its 1m bucket must be deleted and 1h re-rolled
    currentSwaps = [currentSwaps[0]!];
    await runCandleLane({ pool, config, reader, nowSeconds: () => 10_000n });
    const { rows: remaining1m } = await pool.query<{ bucket_sec: string }>(
      'SELECT EXTRACT(EPOCH FROM bucket_start)::bigint::text AS bucket_sec FROM verse_candle_1m ORDER BY bucket_start',
    );
    expect(remaining1m.map((r) => r.bucket_sec)).toEqual(['7200']);
    const { rows: afterReorgHour } = await pool.query<{
      volume_uasset: string;
      swap_count: number;
    }>('SELECT volume_uasset::text, swap_count FROM verse_candle_1h');
    expect(afterReorgHour).toEqual([{ volume_uasset: '500', swap_count: 1 }]);

    const pruned = await pruneExpiredMinuteCandles(pool, 7250n);
    expect(pruned).toBe(1);
    const { rows: remaining1h } = await pool.query('SELECT 1 FROM verse_candle_1h');
    expect(remaining1h).toHaveLength(1);
  });

  it('guards cursor updated_at, bills pacer by actual rowCount, and deletes orphan 1h rows on direct rollup', async () => {
    const pool = getPool();
    const config = loadConfig({
      DATABASE_URL: databaseUrl,
      RECOMPUTE_TOKEN: 'candle-opt-token',
      SUBGRAPH_URL_421614: 'http://127.0.0.1:1/arb',
      SUBGRAPH_URL_84532: 'http://127.0.0.1:1/base',
      SUBGRAPH_URL_11155111: 'http://127.0.0.1:1/eth',
    });

    await advanceCandleSyncState(pool, 84532, {
      lastBlockNumber: 100n,
      lastLogIndex: 5,
      lastSwapTs: 7200n,
    });
    const readUpdatedAt = async () =>
      (
        await pool.query<{
          last_block_number: string;
          last_log_index: number;
          last_swap_ts: string;
          updated_at: string;
        }>(
          `SELECT last_block_number::text, last_log_index, last_swap_ts::text, updated_at::text
           FROM candle_sync_state WHERE chain_id = 84532`,
        )
      ).rows[0]!;

    await pool.query(
      "UPDATE candle_sync_state SET updated_at = now() - INTERVAL '1 minute' WHERE chain_id = 84532",
    );
    const initial = await readUpdatedAt();
    await advanceCandleSyncState(pool, 84532, {
      lastBlockNumber: 100n,
      lastLogIndex: 5,
      lastSwapTs: 7200n,
    });
    expect((await readUpdatedAt()).updated_at).toBe(initial.updated_at);

    await advanceCandleSyncState(pool, 84532, {
      lastBlockNumber: 99n,
      lastLogIndex: 99,
      lastSwapTs: 7199n,
    });
    expect(await readUpdatedAt()).toEqual(initial);

    await advanceCandleSyncState(pool, 84532, {
      lastBlockNumber: 100n,
      lastLogIndex: 6,
      lastSwapTs: 7200n,
    });
    const afterLogAdvance = await readUpdatedAt();
    expect(afterLogAdvance.last_log_index).toBe(6);
    expect(afterLogAdvance.updated_at).not.toBe(initial.updated_at);

    await advanceCandleSyncState(pool, 84532, {
      lastBlockNumber: 99n,
      lastLogIndex: 0,
      lastSwapTs: 7201n,
    });
    const afterTsAdvance = await readUpdatedAt();
    expect(afterTsAdvance.last_block_number).toBe('100');
    expect(afterTsAdvance.last_log_index).toBe(6);
    expect(afterTsAdvance.last_swap_ts).toBe('7201');

    await advanceCandleSyncState(pool, 84532, {
      lastBlockNumber: 101n,
      lastLogIndex: 0,
      lastSwapTs: 7201n,
    });
    const afterBlockAdvance = await readUpdatedAt();
    expect(afterBlockAdvance.last_block_number).toBe('101');
    expect(afterBlockAdvance.last_log_index).toBe(0);

    await pool.query('TRUNCATE verse_candle_1m, verse_candle_1h, candle_sync_state');
    const metaMap = new Map<string, CandlePoolMeta>([
      [
        POOL_ID,
        {
          poolId: POOL_ID,
          verseId: 7n,
          currency0: MEMECOIN,
          currency1: UASSET,
          uAsset: UASSET,
          startPriceX96: Q96,
          memecoinDecimals: 18,
          uAssetDecimals: 18,
        },
      ],
    ]);
    let currentSwaps: RawCandleSwap[] = [
      {
        id: 'swap-1',
        chainId: 84532,
        poolId: POOL_ID,
        verseId: 7n,
        amount0: 1000n,
        amount1: -500n,
        sqrtPriceX96: Q96 * 2n,
        blockNumber: 500n,
        logIndex: 1,
        blockTimestamp: 7200n,
      },
      {
        id: 'swap-2',
        chainId: 84532,
        poolId: POOL_ID,
        verseId: 7n,
        amount0: 500n,
        amount1: -300n,
        sqrtPriceX96: (Q96 * 3n) / 2n,
        blockNumber: 501n,
        logIndex: 2,
        blockTimestamp: 7260n,
      },
    ];
    const reader: CandleGraphReader = {
      async fetchMainPoolSwaps(chainId) {
        return { swaps: chainId === 84532 ? currentSwaps : [], truncated: false };
      },
      async fetchPoolMetas() {
        return metaMap;
      },
    };
    const paceBills: number[] = [];
    const pacer = {
      async pace(rows: number) {
        paceBills.push(rows);
      },
    };
    const sqlStatements: string[] = [];
    const originalConnect = pool.connect.bind(pool);
    const spiedPool = {
      query: pool.query.bind(pool),
      async connect() {
        const client = await originalConnect();
        const originalQuery = client.query.bind(client);
        const wrapped = Object.create(client);
        wrapped.query = (sql: string, params?: unknown[]) => {
          sqlStatements.push(sql);
          return originalQuery(sql, params);
        };
        wrapped.release = (err?: Error | boolean) => client.release(err);
        return wrapped;
      },
    } as unknown as Parameters<typeof runCandleLane>[0]['pool'];

    await runCandleLane({ pool: spiedPool, config, reader, pacer, nowSeconds: () => 10_000n });
    expect(paceBills).toEqual([2, 1]);
    expect(sqlStatements.some((sql) => sql.includes('DELETE FROM verse_candle_1h'))).toBe(false);
    await pool.query(
      "UPDATE candle_sync_state SET updated_at = now() - INTERVAL '1 minute' WHERE chain_id = 84532",
    );
    const cursorAfterCold = await readUpdatedAt();

    paceBills.length = 0;
    sqlStatements.length = 0;
    await runCandleLane({ pool: spiedPool, config, reader, pacer, nowSeconds: () => 10_000n });
    expect(paceBills).toEqual([]);
    expect(sqlStatements.some((sql) => sql.includes('DELETE FROM verse_candle_1h'))).toBe(false);
    expect((await readUpdatedAt()).updated_at).toBe(cursorAfterCold.updated_at);

    currentSwaps = [];
    paceBills.length = 0;
    sqlStatements.length = 0;
    await runCandleLane({ pool: spiedPool, config, reader, pacer, nowSeconds: () => 10_000n });
    expect(sqlStatements.some((sql) => sql.includes('DELETE FROM verse_candle_1h'))).toBe(true);
    expect(paceBills).toEqual([1]);
    const rollupStatements = sqlStatements.filter((sql) =>
      sql.includes('INSERT INTO verse_candle_1h'),
    );
    expect(rollupStatements).toHaveLength(1);
    expect(rollupStatements[0]).toContain('DELETE FROM verse_candle_1h');
    expect((await pool.query('SELECT 1 FROM verse_candle_1h')).rowCount).toBe(0);

    await pool.query(
      `INSERT INTO verse_candle_1h (
         chain_id, verse_id, bucket_start,
         open_price, high_price, low_price, close_price,
         volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
       ) VALUES (84532, 7, TIMESTAMPTZ 'epoch' + 7200 * INTERVAL '1 second', 1, 1, 1, 1, 100, 18, 1, 1, 1)`,
    );
    paceBills.length = 0;
    const directRolled = await rollupHourCandles(
      pool,
      [{ chainId: 84532, verseId: '7', hourStart: 7200n }],
      pacer,
    );
    expect(directRolled).toBe(0);
    expect(paceBills).toEqual([1]);
    expect((await pool.query('SELECT 1 FROM verse_candle_1h')).rowCount).toBe(0);

    await pool.query(
      `INSERT INTO verse_candle_1m (
         chain_id, verse_id, bucket_start,
         open_price, high_price, low_price, close_price,
         volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
       ) VALUES (84532, 7, TIMESTAMPTZ 'epoch' + 7200 * INTERVAL '1 second', 1, 2, 1, 2, 50, 18, 1, 10, 10)`,
    );
    await pool.query(
      `INSERT INTO verse_candle_1h (
         chain_id, verse_id, bucket_start,
         open_price, high_price, low_price, close_price,
         volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
       ) VALUES (84532, 7, TIMESTAMPTZ 'epoch' + 10800 * INTERVAL '1 second', 1, 1, 1, 1, 100, 18, 1, 1, 1)`,
    );
    paceBills.length = 0;
    const mixedRolled = await rollupHourCandles(
      pool,
      [
        { chainId: 84532, verseId: '7', hourStart: 7200n },
        { chainId: 84532, verseId: '7', hourStart: 10800n },
      ],
      pacer,
    );
    expect(mixedRolled).toBe(1);
    expect(paceBills).toEqual([2]);
    const remainingHours = await pool.query<{ bucket_sec: string }>(
      'SELECT EXTRACT(EPOCH FROM bucket_start)::bigint::text AS bucket_sec FROM verse_candle_1h ORDER BY bucket_start',
    );
    expect(remainingHours.rows.map((row) => row.bucket_sec)).toEqual(['7200']);
  });
});

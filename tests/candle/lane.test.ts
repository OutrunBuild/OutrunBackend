import { describe, expect, it } from 'vitest';

import { loadConfig } from '../../src/config.ts';
import {
  aggregateSwapsToMinuteBuckets,
  pruneExpiredMinuteCandles,
  runCandleLane,
  sqrtPriceToUAssetPrice,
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
            rows: [{ last_block_number: '500', last_log_index: 1, last_swap_ts: '7235' }],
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
});

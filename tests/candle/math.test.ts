import { describe, expect, it } from 'vitest';

import { aggregateSwapsToMinuteBuckets, sqrtPriceToUAssetPrice } from '../../src/candles/math.ts';
import type { CandleBucketRow, CandlePoolMeta, RawCandleSwap } from '../../src/candles/types.ts';

const Q96 = 1n << 96n;
const POOL_ID = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';
const MEMECOIN = '0x1111111111111111111111111111111111111111';
const UASSET = '0x2222222222222222222222222222222222222222';
const BLOCK_HASH = `0x${'1'.repeat(64)}`;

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
        blockHash: BLOCK_HASH,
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
        blockHash: BLOCK_HASH,
        logIndex: 2,
        blockTimestamp: 3610n,
      },
    ];

    const buckets: CandleBucketRow[] = aggregateSwapsToMinuteBuckets(swaps, metas, new Map());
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
});

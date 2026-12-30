import type { Pool } from 'pg';
import type { Logger } from 'pino';

import type { Config } from '../../config.ts';
import type { Pacer } from '../../pacing.ts';

/** Raw main-pool swap row read from the subgraph. */
export type RawCandleSwap = {
  id: string;
  chainId: number;
  poolId: string;
  verseId: bigint;
  amount0: bigint;
  amount1: bigint;
  sqrtPriceX96: bigint;
  blockNumber: bigint;
  logIndex: number;
  blockTimestamp: bigint;
};

/** Pool ordering + seed start price needed to price a main-pool swap. */
export type CandlePoolMeta = {
  poolId: string;
  verseId: bigint;
  currency0: string;
  currency1: string;
  uAsset: string;
  startPriceX96: bigint | null;
  memecoinDecimals: number;
  uAssetDecimals: number;
};

/** One aggregated OHLCV candle row ready for Postgres upsert. */
export type CandleBucketRow = {
  chainId: number;
  verseId: bigint;
  /** UTC bucket start in Unix seconds. */
  bucketStart: bigint;
  openPrice: number;
  highPrice: number;
  lowPrice: number;
  closePrice: number;
  volumeUAsset: bigint;
  uAssetDecimals: number;
  swapCount: number;
  firstSwapKey: bigint;
  lastSwapKey: bigint;
};

export type CandleSyncCursor = {
  lastBlockNumber: bigint;
  lastLogIndex: number;
  lastSwapTs: bigint;
};

export type CandlePoolMetaMap = Map<string, CandlePoolMeta>;

export type CandleSwapPage = {
  swaps: RawCandleSwap[];
  /** True when the reader hit its per-round page cap and more swaps remain. */
  truncated: boolean;
};

export type CandleGraphReader = {
  fetchMainPoolSwaps(
    chainId: number,
    fromTimestampSec: bigint,
    signal?: AbortSignal,
  ): Promise<CandleSwapPage>;
  fetchPoolMetas(
    chainId: number,
    poolIds: readonly string[],
    verseIds: readonly bigint[],
    signal?: AbortSignal,
  ): Promise<CandlePoolMetaMap>;
};

export type CandleLaneDeps = {
  pool: Pool;
  config: Config;
  reader: CandleGraphReader;
  pacer?: Pacer;
  logger?: Logger;
  nowSeconds?: () => bigint;
  signal?: AbortSignal;
};

export type CandleChainSummary = {
  chainId: number;
  swapsRead: number;
  minuteBucketsUpserted: number;
  hourBucketsRolledUp: number;
  prunedMinuteRows: number;
};

export type CandleLaneResult = {
  chains: CandleChainSummary[];
  totalSwaps: number;
  totalMinuteBuckets: number;
  totalHourBuckets: number;
};

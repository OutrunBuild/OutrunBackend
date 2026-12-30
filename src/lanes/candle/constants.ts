/** Default cadence for the incremental main-pool candle lane. */
export const CANDLE_LANE_MS = 30_000;

/** 1-minute candles are retained for 30 days; 1-hour candles are archived permanently. */
export const MINUTE_CANDLE_RETENTION_SECONDS = 30n * 86_400n;

/** Rows per batched upsert into `verse_candle_1m` / `verse_candle_1h`. */
export const CANDLE_BATCH_ROWS = 500;

/** Prune expired 1m rows at most once per hour per worker process. */
export const MINUTE_PRUNE_INTERVAL_MS = 60 * 60_000;

/** Safety lookback in blocks to re-aggregate recent buckets and heal minor reorgs. */
const REORG_LOOKBACK_BY_CHAIN: Readonly<Record<number, bigint>> = {
  11155111: 12n,
  421614: 60n,
  84532: 60n,
};

const DEFAULT_REORG_LOOKBACK_BLOCKS = 32n;

export function reorgLookbackBlocks(chainId: number): bigint {
  return REORG_LOOKBACK_BY_CHAIN[chainId] ?? DEFAULT_REORG_LOOKBACK_BLOCKS;
}

/**
 * Time-based reorg lookback window in seconds (always floored to a 60s minute boundary
 * before querying the subgraph so every re-aggregated minute bucket is 100% complete).
 */
const REORG_LOOKBACK_SECONDS_BY_CHAIN: Readonly<Record<number, bigint>> = {
  11155111: 180n,
  421614: 180n,
  84532: 180n,
};

const DEFAULT_REORG_LOOKBACK_SECONDS = 180n;

export function reorgLookbackSeconds(chainId: number): bigint {
  return REORG_LOOKBACK_SECONDS_BY_CHAIN[chainId] ?? DEFAULT_REORG_LOOKBACK_SECONDS;
}

/** Raw main-pool swap used as input to minute-bucket aggregation. */
export type RawCandleSwap = {
  id: string;
  chainId: number;
  poolId: string;
  verseId: bigint;
  amount0: bigint;
  amount1: bigint;
  sqrtPriceX96: bigint;
  blockNumber: bigint;
  blockHash: string;
  logIndex: number;
  blockTimestamp: bigint;
};

/** Pool ordering, decimals, and seed price needed to price a main-pool swap. */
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

export const CANDLE_TFS = ['1m', '5m', '15m', '1h', '4h', '1d', '1w'] as const;
export type CandleTf = (typeof CANDLE_TFS)[number];

export function isCandleTf(value: string): value is CandleTf {
  return (CANDLE_TFS as readonly string[]).includes(value);
}

export const CANDLE_TF_SECONDS: Readonly<Record<CandleTf, bigint>> = {
  '1m': 60n,
  '5m': 300n,
  '15m': 900n,
  '1h': 3_600n,
  '4h': 14_400n,
  '1d': 86_400n,
  '1w': 604_800n,
};

export const SECOND = 1n;

export type BlockHeader = {
  number: bigint;
  hash: string;
  parentHash: string;
  timestamp: bigint;
};

export type RawRpcLog = {
  address: string;
  topics: readonly string[];
  data: string;
  blockNumber: bigint;
  blockHash: string | null;
  logIndex: number;
  transactionHash: string | null;
  removed?: boolean;
};

export type PoolInitializedEvent = {
  poolId: string;
  liquidityToken: string;
  currency0: string;
  currency1: string;
  dynamicFeeDisabled: boolean;
  blockNumber: bigint;
  blockHash: string;
  logIndex: number;
};

export type PoolAuthorizedEvent = {
  poolId: string;
  startPriceX96: bigint;
  blockNumber: bigint;
  blockHash: string;
  logIndex: number;
};

export type DecodedSwapLog = {
  chainId: number;
  poolId: string;
  amount0: bigint;
  amount1: bigint;
  sqrtPriceX96: bigint;
  liquidity: bigint;
  tick: number;
  fee: number;
  blockNumber: bigint;
  blockHash: string;
  logIndex: number;
  transactionHash: string | null;
};

export type CandleSwap = DecodedSwapLog & {
  verseId: bigint;
  blockTimestamp: bigint;
};

export type CandlePoolRecord = {
  chainId: number;
  poolId: string;
  verseId: bigint;
  currency0: string;
  currency1: string;
  uAsset: string;
  memecoin: string;
  startPriceX96: bigint;
  memecoinDecimals: number;
  uAssetDecimals: number;
  initBlockNumber: bigint;
  initBlockHash: string;
  finalized: boolean;
};

export type CandleStreamState = {
  chainId: number;
  finalizedBlockNumber: bigint;
  finalizedBlockHash: string;
  finalizedBlockTimestamp: bigint;
  promotedThroughTs: bigint;
  overlayStartBlock: bigint;
  overlayStartHash: string;
  registryThroughBlock: bigint;
  registryThroughHash: string;
};

export type CandleBackfillCheckpoint = {
  chainId: number;
  checkpointBlock: bigint;
  checkpointHash: string | null;
  registryScanBlock: bigint;
};

export type CandleDto = {
  /** UTC bucket start, ISO-8601. */
  t: string;
  o: number;
  h: number;
  l: number;
  c: number;
  /** uAsset volume in display units, exact decimal string. */
  v: string;
};

export type CandleHead = {
  number: number;
  hash: string;
};

export type CandleHistoryResponse = {
  chainId: number;
  verseId: string;
  tf: CandleTf;
  candles: CandleDto[];
  hasMore: boolean;
  indexedThroughTs: number | null;
  finalizedThroughTs: number | null;
  provisional: boolean;
  cacheable: boolean;
  head?: CandleHead;
  revision?: string;
};

export type CandleStreamSnapshotPayload = {
  v: 1;
  chainId: number;
  verseId: string;
  tf: CandleTf;
  revision: string;
  seq: number;
  head: CandleHead;
  finalizedThroughTs: number | null;
  tailFromTs: number | null;
  truncated: boolean;
  candles: CandleDto[];
};

export type CandleStreamBarPayload = {
  v: 1;
  chainId: number;
  verseId: string;
  tf: CandleTf;
  revision: string;
  seq: number;
  candle: CandleDto;
};

export type CandleStreamResetPayload = CandleStreamSnapshotPayload;

/** Internal tail snapshot for one (verse, tf) topic, before seq assignment. */
export type CandleTopicSnapshot = {
  chainId: number;
  verseId: string;
  tf: CandleTf;
  head: CandleHead;
  finalizedThroughTs: number | null;
  tailFromTs: number | null;
  truncated: boolean;
  candles: CandleDto[];
};

export type CandlePoolMetaRecord = CandlePoolMeta & {
  chainId: number;
  memecoin: string;
  initBlockNumber: bigint;
  initBlockHash: string;
};

export type TailBucket = {
  bucketStart: bigint;
  row: CandleBucketRow;
};

export type FinalizeResult = {
  promotedThroughTs: bigint;
  promotedBuckets: number;
  rolledHours: number;
  prunedMinutes: number;
  overlayStartBlock: bigint;
  overlayStartHash: string;
  resetRevision: boolean;
};

import { Client, type Pool } from 'pg';
import type { Logger } from 'pino';

import { errorMessageOf } from '../redact.ts';

import {
  POOL_AUTHORIZED_TOPIC,
  POOL_INITIALIZED_TOPIC,
  SWAP_TOPIC,
  classifyLog,
  decodePoolAuthorizedLog,
  decodePoolInitializedLog,
  decodeSwapLog,
} from './abi.ts';
import type { CandleWorkerConfig, ResolvedChainRpc } from './config.ts';
import { CANDLE_RETENTION_SECONDS } from './constants.ts';
import { aggregateBucketsForTf } from './history.ts';
import { aggregateSwapsToMinuteBuckets } from './math.ts';
import type { CandleRpc } from './rpc.ts';
import { fetchLogsAdaptive } from './rpc.ts';
import { upsertMinuteCandles } from './rows.ts';
import {
  createLauncherPoolMetadataResolver,
  createPoolRegistry,
  type PoolMetadataResolver,
} from './registry.ts';
import {
  readCandleBackfillCheckpoint,
  readCandlePools,
  readPriorCloseForVerses,
  upsertCandlePools,
  writeCandleBackfillCheckpoint,
} from './store.ts';
import type {
  BlockHeader,
  CandleBucketRow,
  CandlePoolMeta,
  CandlePoolRecord,
  RawCandleSwap,
} from './types.ts';
import { candleChainLeaseKey } from './worker.ts';

const CU_GET_LOGS = 75;
const CU_GET_BLOCK = 10;

export type BackfillBudget = {
  chainId: number;
  fromBlock: number;
  toBlock: number;
  blocks: number;
  logRangeBlocks: number;
  maxPoolsPerFilter: number;
  poolCount: number;
  getLogsCalls: number;
  headerCalls: number;
  estimatedCu: number;
  estimatedHours: number;
};

export class BackfillBudgetError extends Error {
  readonly budget: BackfillBudget;

  constructor(message: string, budget: BackfillBudget) {
    super(message);
    this.name = 'BackfillBudgetError';
    this.budget = budget;
  }
}

export function estimateBackfillBudget(input: {
  chainId: number;
  fromBlock: bigint;
  toBlock: bigint;
  poolCount: number;
  logRangeBlocks: bigint;
  maxPoolsPerFilter: number;
  blockTimeSeconds: number;
}): BackfillBudget {
  const blocks = input.toBlock >= input.fromBlock ? input.toBlock - input.fromBlock + 1n : 0n;
  const range = input.logRangeBlocks > 0n ? input.logRangeBlocks : 1n;
  const segments = blocks === 0n ? 0 : Number((blocks + range - 1n) / range);
  const poolShards = Math.max(1, Math.ceil(Math.max(1, input.poolCount) / input.maxPoolsPerFilter));
  const getLogsCalls = segments * (input.poolCount === 0 ? 1 : poolShards + 1);
  // Worst-case one block header per block with a log; bounded by the block count.
  const headerCalls = Number(blocks);
  const estimatedCu = getLogsCalls * CU_GET_LOGS + headerCalls * CU_GET_BLOCK;
  return {
    chainId: input.chainId,
    fromBlock: Number(input.fromBlock),
    toBlock: Number(input.toBlock),
    blocks: Number(blocks),
    logRangeBlocks: Number(input.logRangeBlocks),
    maxPoolsPerFilter: input.maxPoolsPerFilter,
    poolCount: input.poolCount,
    getLogsCalls,
    headerCalls,
    estimatedCu,
    estimatedHours: Math.round(((Number(blocks) * input.blockTimeSeconds) / 3600) * 100) / 100,
  };
}

export async function acquireChainLeaseClient(
  pool: Pool,
  chainIds: readonly number[],
): Promise<{ client: Client; release(): Promise<void> }> {
  const client = await pool.connect();
  const held: number[] = [];
  try {
    for (const chainId of chainIds) {
      const res = await client.query<{ locked: boolean }>(
        'SELECT pg_try_advisory_lock($1) AS locked',
        [candleChainLeaseKey(chainId)],
      );
      if (res.rows[0]?.locked !== true) {
        throw new Error(
          `chain ${chainId} lease is held by a live candle worker or another backfill/cutover process`,
        );
      }
      held.push(chainId);
    }
  } catch (error) {
    for (const chainId of held) {
      await client
        .query('SELECT pg_advisory_unlock($1)', [candleChainLeaseKey(chainId)])
        .catch(() => {});
    }
    client.release();
    throw error;
  }
  return {
    client,
    async release() {
      try {
        for (const chainId of held) {
          await client
            .query('SELECT pg_advisory_unlock($1)', [candleChainLeaseKey(chainId)])
            .catch(() => {});
        }
      } finally {
        client.release();
      }
    },
  };
}

export async function upsertHourCandles(
  db: Pick<Client, 'query'> | Pool,
  buckets: readonly CandleBucketRow[],
): Promise<number> {
  let written = 0;
  for (let index = 0; index < buckets.length; index += 500) {
    const batch = buckets.slice(index, index + 500);
    const params: unknown[] = [];
    const tuples = batch.map((row) => {
      params.push(
        row.chainId,
        row.verseId.toString(),
        row.bucketStart.toString(),
        row.openPrice,
        row.highPrice,
        row.lowPrice,
        row.closePrice,
        row.volumeUAsset.toString(),
        row.uAssetDecimals,
        row.swapCount,
        row.firstSwapKey.toString(),
        row.lastSwapKey.toString(),
      );
      const i = params.length;
      return `($${i - 11}::int, $${i - 10}::numeric, TIMESTAMPTZ 'epoch' + $${i - 9}::bigint * INTERVAL '1 second', $${i - 8}::double precision, $${i - 7}::double precision, $${i - 6}::double precision, $${i - 5}::double precision, $${i - 4}::numeric, $${i - 3}::smallint, $${i - 2}::int, $${i - 1}::bigint, $${i}::bigint)`;
    });
    const result = await db.query(
      `INSERT INTO verse_candle_1h (
         chain_id, verse_id, bucket_start,
         open_price, high_price, low_price, close_price,
         volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
       )
       VALUES ${tuples.join(', ')}
       ON CONFLICT (chain_id, verse_id, bucket_start) DO UPDATE
       SET open_price = EXCLUDED.open_price,
           high_price = EXCLUDED.high_price,
           low_price = EXCLUDED.low_price,
           close_price = EXCLUDED.close_price,
           volume_uasset = EXCLUDED.volume_uasset,
           uasset_decimals = EXCLUDED.uasset_decimals,
           swap_count = EXCLUDED.swap_count,
           first_swap_key = EXCLUDED.first_swap_key,
           last_swap_key = EXCLUDED.last_swap_key`,
      params,
    );
    written += result.rowCount ?? 0;
  }
  return written;
}

export async function fetchHeaderAtBlock(
  rpc: Pick<CandleRpc, 'getBlockHeader'>,
  blockNumber: bigint,
): Promise<BlockHeader> {
  const header = await rpc.getBlockHeader(blockNumber);
  if (header === null || header.number !== blockNumber) {
    throw new Error(`block header ${blockNumber.toString()} is unavailable`);
  }
  return header;
}

export async function scanPoolRegistryRange(deps: {
  rpc: Pick<CandleRpc, 'getLogs' | 'call'>;
  chain: ResolvedChainRpc;
  resolver?: PoolMetadataResolver;
  fromBlock: bigint;
  toBlock: bigint;
  logRangeBlocks: bigint;
  maxPoolsPerFilter: number;
}): Promise<CandlePoolRecord[]> {
  const registry = createPoolRegistry({ chainId: deps.chain.chainId });
  if (deps.fromBlock <= deps.toBlock) {
    const logs = await fetchLogsAdaptive(
      deps.rpc,
      {
        address: deps.chain.hook,
        topics: [[POOL_INITIALIZED_TOPIC, POOL_AUTHORIZED_TOPIC]],
      },
      deps.fromBlock,
      deps.toBlock,
      {
        maxRangeBlocks: deps.logRangeBlocks,
        maxPoolsPerFilter: deps.maxPoolsPerFilter,
      },
    );
    for (const raw of logs) {
      const kind = classifyLog(raw);
      if (kind === 'poolInitialized') {
        const event = decodePoolInitializedLog(raw);
        if (event !== null) registry.ingestInitialized(event);
      } else if (kind === 'poolAuthorized') {
        const event = decodePoolAuthorizedLog(raw);
        if (event !== null) registry.ingestAuthorized(event);
      }
    }
  }
  const resolver =
    deps.resolver ??
    createLauncherPoolMetadataResolver({ rpc: deps.rpc, launcher: deps.chain.launcher });
  await registry.resolveAll(resolver);
  const snapshot = registry.snapshot();
  if (snapshot.pendingEvents > 0 || snapshot.metadataErrors > 0) {
    throw new Error(
      `pool metadata barrier unresolved on chain ${deps.chain.chainId}: ` +
        `${snapshot.pendingEvents} pending event(s), ${snapshot.metadataErrors} metadata error(s)`,
    );
  }
  return registry
    .registeredRecords()
    .filter((record) => record.initBlockNumber <= deps.toBlock)
    .map((record) => ({ ...record, finalized: true }));
}

export type RangeScanResult = {
  fromHeader: BlockHeader;
  toHeader: BlockHeader;
  minuteBuckets: CandleBucketRow[];
  hourBuckets: CandleBucketRow[];
  swaps: number;
};

/** Fetch + aggregate a canonical finalized block range for the given pools. */
export async function scanChainRange(deps: {
  rpc: Pick<CandleRpc, 'getLogs' | 'getBlockHeader' | 'call'>;
  chain: ResolvedChainRpc;
  pools: readonly CandlePoolRecord[];
  fromBlock: bigint;
  toBlock: bigint;
  logRangeBlocks: bigint;
  maxPoolsPerFilter: number;
  priorCloseByVerse?: ReadonlyMap<string, number>;
  db?: Pool;
  signal?: AbortSignal;
}): Promise<RangeScanResult> {
  const fromHeader = await fetchHeaderAtBlock(deps.rpc, deps.fromBlock);
  const toHeader = await fetchHeaderAtBlock(deps.rpc, deps.toBlock);
  const metas = new Map<string, CandlePoolMeta>();
  const verseByPool = new Map<string, bigint>();
  for (const pool of deps.pools) {
    metas.set(pool.poolId, {
      poolId: pool.poolId,
      verseId: pool.verseId,
      currency0: pool.currency0,
      currency1: pool.currency1,
      uAsset: pool.uAsset,
      startPriceX96: pool.startPriceX96,
      memecoinDecimals: pool.memecoinDecimals,
      uAssetDecimals: pool.uAssetDecimals,
    });
    verseByPool.set(pool.poolId, pool.verseId);
  }
  const poolIds = deps.pools.map((pool) => pool.poolId);
  const rawLogs =
    poolIds.length === 0
      ? []
      : await fetchLogsAdaptive(
          deps.rpc,
          { address: deps.chain.poolManager, topics: [SWAP_TOPIC, poolIds] },
          deps.fromBlock,
          deps.toBlock,
          {
            maxRangeBlocks: deps.logRangeBlocks,
            maxPoolsPerFilter: deps.maxPoolsPerFilter,
            ...(deps.signal === undefined ? {} : { signal: deps.signal }),
          },
        );
  const decoded = [];
  const blockNumbers = new Set<bigint>();
  for (const raw of rawLogs) {
    const swap = decodeSwapLog(deps.chain.chainId, raw);
    if (swap === null) continue;
    const verseId = verseByPool.get(swap.poolId);
    if (verseId === undefined) continue;
    const header = await fetchHeaderAtBlock(deps.rpc, swap.blockNumber);
    if (header.hash !== swap.blockHash) {
      throw new Error(
        `log block hash at block ${swap.blockNumber.toString()} disagrees with canonical header`,
      );
    }
    blockNumbers.add(swap.blockNumber);
    decoded.push({ ...swap, verseId, blockTimestamp: header.timestamp });
  }
  void blockNumbers;
  const priorClose =
    deps.priorCloseByVerse ??
    (deps.db === undefined
      ? new Map<string, number>()
      : await (async () => {
          const targets = new Map<string, bigint>();
          for (const pool of deps.pools) {
            const earliest = decoded
              .filter((swap) => swap.verseId === pool.verseId)
              .reduce<bigint | null>(
                (min, swap) =>
                  min === null || swap.blockTimestamp < min ? swap.blockTimestamp : min,
                null,
              );
            if (earliest !== null) {
              targets.set(pool.verseId.toString(), (earliest / 60n) * 60n);
            }
          }
          const out = new Map<string, number>();
          for (const [verseId, beforeTs] of targets) {
            const map = await readPriorCloseForVerses(
              deps.db!,
              deps.chain.chainId,
              [BigInt(verseId)],
              beforeTs,
            );
            const found = map.get(verseId);
            if (found !== undefined) out.set(verseId, found);
          }
          return out;
        })());
  const rawSwaps: RawCandleSwap[] = decoded.map((swap) => ({
    id: `${swap.blockNumber.toString()}:${swap.logIndex}`,
    chainId: swap.chainId,
    poolId: swap.poolId,
    verseId: swap.verseId,
    amount0: swap.amount0,
    amount1: swap.amount1,
    sqrtPriceX96: swap.sqrtPriceX96,
    blockNumber: swap.blockNumber,
    blockHash: swap.blockHash,
    logIndex: swap.logIndex,
    blockTimestamp: swap.blockTimestamp,
  }));
  const minuteBuckets = aggregateSwapsToMinuteBuckets(rawSwaps, metas, priorClose);
  const hourCandidates = aggregateBucketsForTf(minuteBuckets, '1h');
  const hourBuckets = hourCandidates.filter(
    (row) =>
      row.bucketStart >= (fromHeader.timestamp / 3600n) * 3600n &&
      row.bucketStart + 3600n <= toHeader.timestamp,
  );
  return { fromHeader, toHeader, minuteBuckets, hourBuckets, swaps: decoded.length };
}

export type BackfillResult = {
  chainId: number;
  budget: BackfillBudget;
  dryRun: boolean;
  pools: number;
  swaps: number;
  minuteBucketsWritten: number;
  hourBucketsWritten: number;
  checkpointBlock: number;
};

export type BackfillDeps = {
  pool: Pool;
  chain: ResolvedChainRpc;
  workerConfig: Pick<CandleWorkerConfig, 'logRangeBlocks' | 'maxPoolsPerFilter'>;
  rpc?: CandleRpc;
  resolver?: PoolMetadataResolver;
  logger?: Logger;
  secrets?: readonly string[];
};

export type BackfillArgs = {
  fromBlock?: bigint;
  toBlock?: bigint;
  dryRun: boolean;
  confirmBudget: boolean;
  signal?: AbortSignal;
};

async function findFirstBlockAtOrAfterTimestamp(
  rpc: Pick<CandleRpc, 'getBlockHeader'>,
  lowBlock: bigint,
  highBlock: bigint,
  targetTs: bigint,
): Promise<bigint | null> {
  const highHeader = await fetchHeaderAtBlock(rpc, highBlock);
  if (highHeader.timestamp < targetTs) return null;
  let low = lowBlock;
  let high = highBlock;
  while (low < high) {
    const mid = low + (high - low) / 2n;
    const header = await fetchHeaderAtBlock(rpc, mid);
    if (header.timestamp >= targetTs) high = mid;
    else low = mid + 1n;
  }
  return low;
}

/**
 * Backfill a finalized range in hour-aligned windows. Each window commits its
 * minute/hour writes and its checkpoint atomically before the next window is
 * fetched, so an interrupted run resumes from the last committed block.
 */
export async function runBackfill(deps: BackfillDeps, args: BackfillArgs): Promise<BackfillResult> {
  const { chain } = deps;
  const lease = await acquireChainLeaseClient(deps.pool, [chain.chainId]);
  try {
    const rpc = deps.rpc;
    if (rpc === undefined) throw new Error('backfill requires an RPC client');
    const checkpoint = await readCandleBackfillCheckpoint(deps.pool, chain.chainId);
    let fromBlock: bigint | undefined = args.fromBlock;
    if (fromBlock === undefined) {
      if (checkpoint !== null && checkpoint.checkpointBlock > 0n) {
        const checkpointHeader = await fetchHeaderAtBlock(rpc, checkpoint.checkpointBlock);
        const checkpointHourStart = (checkpointHeader.timestamp / 3600n) * 3600n;
        fromBlock =
          (await findFirstBlockAtOrAfterTimestamp(
            rpc,
            chain.startBlock,
            checkpoint.checkpointBlock,
            checkpointHourStart,
          )) ?? checkpoint.checkpointBlock + 1n;
      } else {
        fromBlock = chain.startBlock;
      }
    }
    if (fromBlock === undefined) throw new Error('backfill has no start block');
    let toBlock: bigint;
    if (args.toBlock !== undefined) {
      toBlock = args.toBlock;
    } else {
      const { probeFinalizedHead } = await import('./rpc.ts');
      const probe = await probeFinalizedHead(rpc, chain.finality);
      if (probe.header === null) throw new Error('no finalized block available');
      toBlock = probe.header.number;
    }
    if (toBlock < fromBlock) {
      throw new Error('backfill range is empty');
    }
    const registryFrom =
      checkpoint !== null && checkpoint.registryScanBlock > 0n
        ? checkpoint.registryScanBlock + 1n
        : chain.startBlock;
    if (registryFrom === undefined) throw new Error('backfill has no registry start block');
    const existingPools = await readCandlePools(deps.pool, chain.chainId, {
      finalizedOnly: true,
    });
    const scannedPools =
      registryFrom <= toBlock
        ? await scanPoolRegistryRange({
            rpc,
            chain,
            resolver: deps.resolver,
            fromBlock: registryFrom,
            toBlock,
            logRangeBlocks: deps.workerConfig.logRangeBlocks,
            maxPoolsPerFilter: deps.workerConfig.maxPoolsPerFilter,
          })
        : [];
    const poolMap = new Map<string, CandlePoolRecord>();
    for (const pool of existingPools) poolMap.set(pool.poolId, { ...pool, finalized: true });
    for (const pool of scannedPools) poolMap.set(pool.poolId, pool);
    const pools = [...poolMap.values()];
    const budget = estimateBackfillBudget({
      chainId: chain.chainId,
      fromBlock,
      toBlock,
      poolCount: pools.length,
      logRangeBlocks: deps.workerConfig.logRangeBlocks,
      maxPoolsPerFilter: deps.workerConfig.maxPoolsPerFilter,
      blockTimeSeconds: chain.finality.blockTimeSeconds,
    });
    if (args.dryRun) {
      return {
        chainId: chain.chainId,
        budget,
        dryRun: true,
        pools: pools.length,
        swaps: 0,
        minuteBucketsWritten: 0,
        hourBucketsWritten: 0,
        checkpointBlock: Number(checkpoint?.checkpointBlock ?? 0n),
      };
    }
    if (!args.confirmBudget) {
      throw new BackfillBudgetError(
        'backfill budget confirmation required; re-run with --dry-run to inspect and --confirm-budget to execute',
        budget,
      );
    }
    const toBlockHeader = await fetchHeaderAtBlock(rpc, toBlock);
    const cutoff =
      toBlockHeader.timestamp > CANDLE_RETENTION_SECONDS
        ? toBlockHeader.timestamp - CANDLE_RETENTION_SECONDS
        : 0n;
    const recentCutoff = (cutoff / 3600n) * 3600n;
    let skipFirstWindowRollup = false;
    if (fromBlock > chain.startBlock && fromBlock > 0n) {
      const firstHeader = await fetchHeaderAtBlock(rpc, fromBlock);
      const previousHeader = await fetchHeaderAtBlock(rpc, fromBlock - 1n);
      skipFirstWindowRollup = firstHeader.timestamp / 3600n === previousHeader.timestamp / 3600n;
    }
    const client = lease.client;
    let minuteWritten = 0;
    let hourWritten = 0;
    let swapCount = 0;
    const priorCloseByVerse = new Map<string, number>();
    let havePriorClose = false;
    let firstWindow = true;
    let cursor = fromBlock;
    while (cursor <= toBlock) {
      args.signal?.throwIfAborted();
      const cursorHeader = await fetchHeaderAtBlock(rpc, cursor);
      const hourStart = (cursorHeader.timestamp / 3600n) * 3600n;
      const hourEnd = hourStart + 3600n;
      const nextHourBlock = await findFirstBlockAtOrAfterTimestamp(rpc, cursor, toBlock, hourEnd);
      let windowEnd: bigint;
      let nextCursor: bigint;
      let hourComplete: boolean;
      if (nextHourBlock !== null && nextHourBlock > cursor) {
        windowEnd = nextHourBlock - 1n;
        nextCursor = nextHourBlock;
        hourComplete = true;
      } else if (nextHourBlock === cursor) {
        windowEnd = cursor;
        nextCursor = cursor + 1n;
        hourComplete = false;
      } else {
        windowEnd = toBlock;
        nextCursor = toBlock + 1n;
        hourComplete = false;
      }
      const scan =
        pools.length > 0
          ? await scanChainRange({
              rpc,
              chain,
              pools,
              fromBlock: cursor,
              toBlock: windowEnd,
              logRangeBlocks: deps.workerConfig.logRangeBlocks,
              maxPoolsPerFilter: deps.workerConfig.maxPoolsPerFilter,
              ...(havePriorClose ? { priorCloseByVerse } : { db: deps.pool }),
              ...(args.signal === undefined ? {} : { signal: args.signal }),
            })
          : null;
      swapCount += scan?.swaps ?? 0;
      if (scan !== null && scan.minuteBuckets.length > 0) {
        for (const bucket of scan.minuteBuckets) {
          priorCloseByVerse.set(bucket.verseId.toString(), bucket.closePrice);
        }
        havePriorClose = true;
      }
      // Only closed finalized minutes are persisted; the trailing partial
      // minute at the finalized boundary belongs to the candle worker tail.
      const recentMinutes = (scan?.minuteBuckets ?? []).filter(
        (row) =>
          row.bucketStart >= recentCutoff && row.bucketStart + 60n <= toBlockHeader.timestamp,
      );
      const hourBuckets =
        scan !== null &&
        hourComplete &&
        !(firstWindow && skipFirstWindowRollup) &&
        hourStart + 3600n <= toBlockHeader.timestamp
          ? aggregateBucketsForTf(scan.minuteBuckets, '1h').filter(
              (row) => row.bucketStart === hourStart,
            )
          : [];
      const windowHeader =
        windowEnd === toBlock ? toBlockHeader : await fetchHeaderAtBlock(rpc, windowEnd);
      await client.query('BEGIN');
      try {
        if (pools.length > 0) {
          await upsertCandlePools(client, pools);
        }
        if (recentMinutes.length > 0) {
          minuteWritten += await upsertMinuteCandles(
            client as unknown as import('pg').PoolClient,
            recentMinutes,
          );
        }
        if (hourBuckets.length > 0) {
          hourWritten += await upsertHourCandles(client, hourBuckets);
        }
        await writeCandleBackfillCheckpoint(client, {
          chainId: chain.chainId,
          checkpointBlock: windowEnd,
          checkpointHash: windowHeader.hash,
          registryScanBlock: toBlock,
        });
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK').catch(() => {});
        throw error;
      }
      firstWindow = false;
      cursor = nextCursor;
    }
    deps.logger?.info(
      {
        chainId: chain.chainId,
        fromBlock: budget.fromBlock,
        toBlock: budget.toBlock,
        pools: pools.length,
        swaps: swapCount,
      },
      'candle backfill finished',
    );
    return {
      chainId: chain.chainId,
      budget,
      dryRun: false,
      pools: pools.length,
      swaps: swapCount,
      minuteBucketsWritten: minuteWritten,
      hourBucketsWritten: hourWritten,
      checkpointBlock: Number(toBlock),
    };
  } catch (error) {
    if (error instanceof BackfillBudgetError) throw error;
    throw new Error(errorMessageOf(error, deps.secrets ?? []));
  } finally {
    await lease.release();
  }
}

import type { Pool } from 'pg';
import type { Logger } from 'pino';

import type { CandleBucketRow } from './types.ts';
import { upsertMinuteCandles } from './rows.ts';
import { errorMessageOf } from '../redact.ts';

import {
  acquireChainLeaseClient,
  fetchHeaderAtBlock,
  scanChainRange,
  scanPoolRegistryRange,
  upsertHourCandles,
} from './backfill.ts';
import type { CandleWorkerConfig, ResolvedChainRpc } from './config.ts';
import { probeFinalizedHead, type CandleRpc } from './rpc.ts';
import type { PoolMetadataResolver } from './registry.ts';
import { upsertCandlePools, writeCandleStreamState } from './store.ts';

export type CutoverResult = {
  chainId: number;
  cutoverBlock: number;
  cutoverHash: string;
  promotedThroughTs: number;
  overlayStartBlock: number;
  pools: number;
  repairFromBlock: number;
  repairFromTs: number;
  minuteBucketsWritten: number;
  hourBucketsWritten: number;
  deletedMinutes: number;
  deletedHours: number;
};

export type CutoverDeps = {
  pool: Pool;
  chains: readonly ResolvedChainRpc[];
  workerConfig: Pick<CandleWorkerConfig, 'logRangeBlocks' | 'maxPoolsPerFilter'>;
  rpcFactory: (chain: ResolvedChainRpc) => CandleRpc;
  resolverFactory?: (chain: ResolvedChainRpc, rpc: CandleRpc) => PoolMetadataResolver;
  logger?: Logger;
  secrets?: readonly string[];
  nowMs?: () => number;
};

export type CutoverArgs = {
  chainIds?: readonly number[];
  cutoverBlock?: bigint;
  dryRun?: boolean;
  signal?: AbortSignal;
};

async function findFirstBlockAtOrAfter(
  rpc: Pick<CandleRpc, 'getBlockHeader'>,
  lowBlock: bigint,
  highBlock: bigint,
  targetTs: bigint,
): Promise<bigint> {
  let low = lowBlock;
  let high = highBlock;
  const lowHeader = await fetchHeaderAtBlock(rpc, low);
  if (lowHeader.timestamp >= targetTs) return low;
  while (low < high) {
    const mid = low + (high - low) / 2n;
    const header = await fetchHeaderAtBlock(rpc, mid);
    if (header.timestamp >= targetTs) high = mid;
    else low = mid + 1n;
  }
  return low;
}

/**
 * Atomic cutover for one or more chains: take the chain leases (mutually
 * exclusive with live workers and backfill), recompute the trailing three-hour
 * finalized history from RPC, drop incomplete minute/hour rows, verify the
 * finalized boundary and initialize `candle_stream_state`.
 */
export async function runCutover(
  deps: CutoverDeps,
  args: CutoverArgs = {},
): Promise<CutoverResult[]> {
  const selected =
    args.chainIds === undefined
      ? deps.chains
      : deps.chains.filter((chain) => args.chainIds!.includes(chain.chainId));
  if (selected.length === 0) throw new Error('no chains selected for cutover');
  const lease = await acquireChainLeaseClient(
    deps.pool,
    selected.map((chain) => chain.chainId),
  );
  const results: CutoverResult[] = [];
  try {
    for (const chain of selected) {
      const rpc = deps.rpcFactory(chain);
      let cutoverHeader;
      if (args.cutoverBlock !== undefined) {
        const probe = await probeFinalizedHead(rpc, chain.finality);
        if (probe.header === null) throw new Error('no finalized block available');
        if (args.cutoverBlock > probe.header.number) {
          throw new Error('cutover block is beyond the finalized head');
        }
        cutoverHeader = await fetchHeaderAtBlock(rpc, args.cutoverBlock);
      } else {
        const probe = await probeFinalizedHead(rpc, chain.finality);
        if (probe.header === null) throw new Error('no finalized block available');
        cutoverHeader = probe.header;
      }
      const cutoverBlock = cutoverHeader.number;
      const promotedThroughTs = (cutoverHeader.timestamp / 60n) * 60n;
      const resolver =
        deps.resolverFactory !== undefined ? deps.resolverFactory(chain, rpc) : undefined;
      const pools = await scanPoolRegistryRange({
        rpc,
        chain,
        ...(resolver === undefined ? {} : { resolver }),
        fromBlock: chain.startBlock,
        toBlock: cutoverBlock,
        logRangeBlocks: deps.workerConfig.logRangeBlocks,
        maxPoolsPerFilter: deps.workerConfig.maxPoolsPerFilter,
      });

      const repairWindow = 3n * 3600n;
      const repairAnchor =
        cutoverHeader.timestamp > repairWindow ? cutoverHeader.timestamp - repairWindow : 0n;
      const repairFromTs = (repairAnchor / 3600n) * 3600n;
      const startHeader = await fetchHeaderAtBlock(rpc, chain.startBlock);
      const effectiveRepairTs =
        repairFromTs > startHeader.timestamp ? repairFromTs : startHeader.timestamp;
      const repairFromBlock = await findFirstBlockAtOrAfter(
        rpc,
        chain.startBlock,
        cutoverBlock,
        (effectiveRepairTs / 3600n) * 3600n,
      );
      const scan = await scanChainRange({
        rpc,
        chain,
        pools,
        fromBlock: repairFromBlock,
        toBlock: cutoverBlock,
        logRangeBlocks: deps.workerConfig.logRangeBlocks,
        maxPoolsPerFilter: deps.workerConfig.maxPoolsPerFilter,
        db: deps.pool,
        ...(args.signal === undefined ? {} : { signal: args.signal }),
      });
      const repairFromHour = (scan.fromHeader.timestamp / 3600n) * 3600n;
      const promotedHourEnd = (promotedThroughTs / 3600n) * 3600n;
      const completeHours = scan.hourBuckets.filter(
        (row) =>
          row.bucketStart >= repairFromHour &&
          row.bucketStart + 3600n <= promotedThroughTs &&
          row.bucketStart + 3600n <= promotedHourEnd + 3600n,
      );
      const recentMinutes = scan.minuteBuckets.filter(
        (row) =>
          row.bucketStart >= repairFromHour &&
          row.bucketStart < promotedThroughTs &&
          row.bucketStart >=
            (promotedThroughTs > 30n * 86_400n ? promotedThroughTs - 30n * 86_400n : 0n),
      );
      const overlayStartBlock = await findFirstBlockAtOrAfter(
        rpc,
        chain.startBlock,
        cutoverBlock,
        promotedThroughTs,
      );
      const overlayStartHeader = await fetchHeaderAtBlock(rpc, overlayStartBlock);
      if (overlayStartHeader.timestamp < promotedThroughTs) {
        throw new Error('overlay boundary timestamp precedes promoted_through_ts');
      }
      if (args.dryRun === true) {
        results.push({
          chainId: chain.chainId,
          cutoverBlock: Number(cutoverBlock),
          cutoverHash: cutoverHeader.hash,
          promotedThroughTs: Number(promotedThroughTs),
          overlayStartBlock: Number(overlayStartBlock),
          pools: pools.length,
          repairFromBlock: Number(repairFromBlock),
          repairFromTs: Number(repairFromHour),
          minuteBucketsWritten: recentMinutes.length,
          hourBucketsWritten: completeHours.length,
          deletedMinutes: 0,
          deletedHours: 0,
        });
        continue;
      }
      const client = lease.client;
      await client.query('BEGIN');
      let deletedMinutes = 0;
      let deletedHours = 0;
      let minutesWritten = 0;
      let hoursWritten = 0;
      try {
        await upsertCandlePools(client, pools);
        // Drop all unfinalized minute rows and any incomplete hour row.
        const delMinutes = await client.query(
          `DELETE FROM verse_candle_1m
           WHERE chain_id = $1
             AND (
               bucket_start >= TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second'
               OR (
                 bucket_start >= TIMESTAMPTZ 'epoch' + $3::bigint * INTERVAL '1 second'
                 AND bucket_start < TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second'
               )
             )`,
          [chain.chainId, promotedThroughTs.toString(), repairFromHour.toString()],
        );
        deletedMinutes += delMinutes.rowCount ?? 0;
        const delHours = await client.query(
          `DELETE FROM verse_candle_1h
           WHERE chain_id = $1
             AND (
               bucket_start + INTERVAL '1 hour' > TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second'
               OR (
                 bucket_start >= TIMESTAMPTZ 'epoch' + $3::bigint * INTERVAL '1 second'
                 AND bucket_start + INTERVAL '1 hour' <= TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second'
               )
             )`,
          [chain.chainId, promotedThroughTs.toString(), repairFromHour.toString()],
        );
        deletedHours += delHours.rowCount ?? 0;
        minutesWritten = await upsertMinuteCandles(
          client as unknown as import('pg').PoolClient,
          recentMinutes,
        );
        hoursWritten = await upsertHourCandles(client, completeHours);
        await writeCandleStreamState(client, {
          chainId: chain.chainId,
          finalizedBlockNumber: cutoverBlock,
          finalizedBlockHash: cutoverHeader.hash,
          finalizedBlockTimestamp: cutoverHeader.timestamp,
          promotedThroughTs,
          overlayStartBlock,
          overlayStartHash: overlayStartHeader.hash,
          registryThroughBlock: cutoverBlock,
          registryThroughHash: cutoverHeader.hash,
        });
        const checkMinutes = await client.query<{ count: string }>(
          `SELECT count(*)::text AS count FROM verse_candle_1m
           WHERE chain_id = $1 AND bucket_start >= TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second'`,
          [chain.chainId, promotedThroughTs.toString()],
        );
        const checkHours = await client.query<{ count: string }>(
          `SELECT count(*)::text AS count FROM verse_candle_1h
           WHERE chain_id = $1
             AND bucket_start + INTERVAL '1 hour' > TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second'`,
          [chain.chainId, promotedThroughTs.toString()],
        );
        if (Number(checkMinutes.rows[0]?.count ?? '0') !== 0) {
          throw new Error('validation failed: unfinalized minute rows remain');
        }
        if (Number(checkHours.rows[0]?.count ?? '0') !== 0) {
          throw new Error('validation failed: incomplete hour rows remain');
        }
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK').catch(() => {});
        throw new Error(errorMessageOf(error, deps.secrets ?? []));
      }
      deps.logger?.info(
        {
          chainId: chain.chainId,
          cutoverBlock: cutoverBlock.toString(),
          promotedThroughTs: promotedThroughTs.toString(),
          overlayStartBlock: overlayStartBlock.toString(),
        },
        'candle cutover completed',
      );
      results.push({
        chainId: chain.chainId,
        cutoverBlock: Number(cutoverBlock),
        cutoverHash: cutoverHeader.hash,
        promotedThroughTs: Number(promotedThroughTs),
        overlayStartBlock: Number(overlayStartBlock),
        pools: pools.length,
        repairFromBlock: Number(repairFromBlock),
        repairFromTs: Number(repairFromHour),
        minuteBucketsWritten: minutesWritten,
        hourBucketsWritten: hoursWritten,
        deletedMinutes,
        deletedHours,
      });
    }
    return results;
  } finally {
    await lease.release();
  }
}

export type { CandleBucketRow };

import { logger as defaultLogger } from '../../logger.ts';
import { createSharedWritePacer } from '../../pacing.ts';

import {
  MINUTE_CANDLE_RETENTION_SECONDS,
  MINUTE_PRUNE_INTERVAL_MS,
  reorgLookbackSeconds,
} from './constants.ts';
import { aggregateSwapsToMinuteBuckets } from './math.ts';
import {
  advanceCandleSyncState,
  pruneExpiredMinuteCandles,
  readCandleSyncStateBatch,
  readPreviousClosePrices,
  reconcileMinuteWindow,
  rollupHourCandles,
  upsertMinuteCandles,
  type HourRollupTarget,
} from './store.ts';
import type {
  CandleChainSummary,
  CandleLaneDeps,
  CandleLaneResult,
  RawCandleSwap,
} from './types.ts';

let lastPrunedAtMs = 0;

function minuteStartOf(tsSec: bigint): bigint {
  return (tsSec / 60n) * 60n;
}

function hourStartOf(bucketSec: bigint): bigint {
  return (bucketSec / 3600n) * 3600n;
}

export async function runCandleLane(deps: CandleLaneDeps): Promise<CandleLaneResult> {
  const log = deps.logger ?? defaultLogger;
  const pacer = deps.pacer ?? createSharedWritePacer(deps.config.writeRate);
  const nowSeconds = deps.nowSeconds ?? (() => BigInt(Math.floor(Date.now() / 1000)));
  const chains: CandleChainSummary[] = [];
  let totalSwaps = 0;
  let totalMinuteBuckets = 0;
  let totalHourBuckets = 0;
  if (deps.config.chains.length > 0) deps.signal?.throwIfAborted();
  const cursors = await readCandleSyncStateBatch(deps.pool, deps.config.chains);

  for (const chainId of deps.config.chains) {
    deps.signal?.throwIfAborted();
    const cursor = cursors.get(chainId) ?? null;
    const lookbackSec = reorgLookbackSeconds(chainId);
    const fromTs =
      cursor === null || cursor.lastSwapTs <= 0n
        ? 0n
        : cursor.lastSwapTs > lookbackSec
          ? minuteStartOf(cursor.lastSwapTs - lookbackSec)
          : 0n;

    const page = await deps.reader.fetchMainPoolSwaps(chainId, fromTs, deps.signal);
    let swaps: RawCandleSwap[] = page.swaps;

    if (swaps.length === 0) {
      let hourUpserted = 0;
      if (cursor !== null && cursor.lastSwapTs >= fromTs) {
        const client = await deps.pool.connect();
        try {
          await client.query('BEGIN');
          const removedHours = await reconcileMinuteWindow(
            client,
            chainId,
            fromTs,
            minuteStartOf(cursor.lastSwapTs),
            [],
          );
          if (removedHours.length > 0) {
            hourUpserted = await rollupHourCandles(client, removedHours, pacer, deps.signal);
          }
          await client.query('COMMIT');
        } catch (error) {
          await client.query('ROLLBACK').catch(() => {});
          throw error;
        } finally {
          client.release();
        }
      }
      chains.push({
        chainId,
        swapsRead: 0,
        minuteBucketsUpserted: 0,
        hourBucketsRolledUp: hourUpserted,
        prunedMinuteRows: 0,
      });
      continue;
    }

    // When catch-up hits the per-round page limit, drop the trailing open minute so we never
    // persist a half-truncated minute bucket; the next round resumes cleanly from its boundary.
    if (page.truncated) {
      let maxMinute = 0n;
      for (const swap of swaps) {
        const m = minuteStartOf(swap.blockTimestamp);
        if (m > maxMinute) maxMinute = m;
      }
      const completeOnly = swaps.filter((swap) => minuteStartOf(swap.blockTimestamp) < maxMinute);
      if (completeOnly.length > 0) {
        swaps = completeOnly;
      }
    }

    const poolIds = [...new Set(swaps.map((s) => s.poolId))];
    const verseIds = [...new Set(swaps.map((s) => s.verseId))];
    const metas = await deps.reader.fetchPoolMetas(chainId, poolIds, verseIds, deps.signal);

    // Fail-closed metadata guard: never advance the sync cursor past a swap whose pool metadata
    // or uAsset decimals could not be resolved.
    let earliestUnpricedMinute: bigint | null = null;
    for (const swap of swaps) {
      if (!metas.has(swap.poolId.toLowerCase())) {
        const m = minuteStartOf(swap.blockTimestamp);
        if (earliestUnpricedMinute === null || m < earliestUnpricedMinute) {
          earliestUnpricedMinute = m;
        }
      }
    }
    if (earliestUnpricedMinute !== null) {
      log.warn(
        { chainId, earliestUnpricedMinute: earliestUnpricedMinute.toString() },
        'candle lane pausing cursor before unpriced swap metadata',
      );
      swaps = swaps.filter((swap) => minuteStartOf(swap.blockTimestamp) < earliestUnpricedMinute);
      if (swaps.length === 0) {
        chains.push({
          chainId,
          swapsRead: page.swaps.length,
          minuteBucketsUpserted: 0,
          hourBucketsRolledUp: 0,
          prunedMinuteRows: 0,
        });
        continue;
      }
    }

    const earliestByVerse = new Map<string, bigint>();
    let maxBlock = 0n;
    let maxLogIndex = -1;
    let maxTs = 0n;
    let maxMinuteInBatch = fromTs;

    for (const swap of swaps) {
      const minuteStart = minuteStartOf(swap.blockTimestamp);
      const vKey = swap.verseId.toString();
      const prevMin = earliestByVerse.get(vKey);
      if (prevMin === undefined || minuteStart < prevMin) {
        earliestByVerse.set(vKey, minuteStart);
      }
      if (minuteStart > maxMinuteInBatch) maxMinuteInBatch = minuteStart;
      if (
        swap.blockNumber > maxBlock ||
        (swap.blockNumber === maxBlock && swap.logIndex > maxLogIndex)
      ) {
        maxBlock = swap.blockNumber;
        maxLogIndex = swap.logIndex;
      }
      if (swap.blockTimestamp > maxTs) maxTs = swap.blockTimestamp;
    }

    const reconcileThroughMinute =
      page.truncated || earliestUnpricedMinute !== null
        ? maxMinuteInBatch
        : cursor !== null && minuteStartOf(cursor.lastSwapTs) > maxMinuteInBatch
          ? minuteStartOf(cursor.lastSwapTs)
          : maxMinuteInBatch;

    let minuteUpserted = 0;
    let hourUpserted = 0;
    const client = await deps.pool.connect();
    try {
      await client.query('BEGIN');
      const priorClose = await readPreviousClosePrices(client, chainId, earliestByVerse);
      const minuteBuckets = aggregateSwapsToMinuteBuckets(swaps, metas, priorClose);
      const removedHours = await reconcileMinuteWindow(
        client,
        chainId,
        fromTs,
        reconcileThroughMinute,
        minuteBuckets,
      );
      minuteUpserted = await upsertMinuteCandles(client, minuteBuckets, pacer, deps.signal);

      const hourTargetMap = new Map<string, HourRollupTarget>();
      for (const bucket of minuteBuckets) {
        const hourStart = hourStartOf(bucket.bucketStart);
        const key = `${bucket.verseId.toString()}:${hourStart.toString()}`;
        if (!hourTargetMap.has(key)) {
          hourTargetMap.set(key, {
            chainId: bucket.chainId,
            verseId: bucket.verseId.toString(),
            hourStart,
          });
        }
      }
      for (const removed of removedHours) {
        const key = `${removed.verseId}:${removed.hourStart.toString()}`;
        if (!hourTargetMap.has(key)) {
          hourTargetMap.set(key, removed);
        }
      }
      hourUpserted = await rollupHourCandles(
        client,
        [...hourTargetMap.values()],
        pacer,
        deps.signal,
        { pruneEmptyHours: removedHours.length > 0 },
      );

      await advanceCandleSyncState(client, chainId, {
        lastBlockNumber: maxBlock,
        lastLogIndex: maxLogIndex,
        lastSwapTs: maxTs,
      });
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }

    let prunedMinuteRows = 0;
    const nowMs = Date.now();
    if (nowMs - lastPrunedAtMs >= MINUTE_PRUNE_INTERVAL_MS) {
      const cutoff = nowSeconds() - MINUTE_CANDLE_RETENTION_SECONDS;
      if (cutoff > 0n) {
        prunedMinuteRows = await pruneExpiredMinuteCandles(deps.pool, cutoff, deps.signal);
        lastPrunedAtMs = nowMs;
      }
    }

    totalSwaps += swaps.length;
    totalMinuteBuckets += minuteUpserted;
    totalHourBuckets += hourUpserted;
    chains.push({
      chainId,
      swapsRead: swaps.length,
      minuteBucketsUpserted: minuteUpserted,
      hourBucketsRolledUp: hourUpserted,
      prunedMinuteRows,
    });
    log.debug(
      {
        chainId,
        swaps: swaps.length,
        minuteBuckets: minuteUpserted,
        hourBuckets: hourUpserted,
        prunedMinuteRows,
      },
      'candle lane chain round finished',
    );
  }

  return { chains, totalSwaps, totalMinuteBuckets, totalHourBuckets };
}

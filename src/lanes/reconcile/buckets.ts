import type { Logger } from 'pino';

import { chunked as chunkedBy } from '../../chunk.ts';
import { canRetryPerRow, queryWithRetry as query } from '../../db.ts';
import {
  BUCKET_BATCH_ROWS,
  HOUR_BUCKET_RETENTION_SECONDS,
  buildBucketRepairUpsert,
  type BucketWrite,
  type HourBucket,
} from '../../ingest/hour-buckets.ts';
import type { Pacer } from '../../pacing.ts';

import { HOUR_SECONDS } from './constants.ts';
import { fail } from './state.ts';
import type { BucketAgeBand, ChainReportState, ReconcileDeps } from './types.ts';

/**
 * Age of a repaired bucket measured from its hour start. The price lane covers
 * an hour until roughly one hour past its close; older corrections are the
 * daily pass's job. A material share in the >=6h bands is the evidence that a
 * 6h repair cadence would reduce real staleness; without that share the extra
 * full-window reads buy nothing.
 */
export function bucketAgeBand(ageSeconds: bigint): BucketAgeBand {
  if (ageSeconds < 2n * HOUR_SECONDS) return 'lt2h';
  if (ageSeconds < 6n * HOUR_SECONDS) return '2to6h';
  if (ageSeconds < 12n * HOUR_SECONDS) return '6to12h';
  if (ageSeconds < 24n * HOUR_SECONDS) return '12to24h';
  return 'gte24h';
}

export async function reconcileHourBuckets(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  readPacer: Pacer,
  writePacer: Pacer,
  state: ChainReportState,
): Promise<void> {
  const nowSec = BigInt(Math.floor(Date.now() / 1000));
  const since = nowSec - HOUR_BUCKET_RETENTION_SECONDS;
  let buckets: HourBucket[];
  try {
    buckets = await deps.hourBuckets.fetchHourBuckets(chainId, since, deps.signal);
  } catch (error) {
    if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
    fail(
      state,
      log,
      'reconcile hour-bucket read failed; local volume window stays as stored',
      error,
    );
    return;
  }
  await readPacer.pace(buckets.length, deps.signal);
  const writes: BucketWrite[] = buckets.map((bucket) => ({
    verseId: bucket.verseId.toString(),
    chainId: bucket.chainId,
    hourStart: bucket.hourStart.toString(),
    volume: bucket.volumeUAsset.toString(),
  }));
  const bucketAge: Record<BucketAgeBand, number> = {
    lt2h: 0,
    '2to6h': 0,
    '6to12h': 0,
    '12to24h': 0,
    gte24h: 0,
  };
  let repairedHere = 0;
  for (const batch of chunkedBy(writes, BUCKET_BATCH_ROWS)) {
    deps.signal?.throwIfAborted();
    try {
      const { sql, params } = buildBucketRepairUpsert(batch);
      const result = await query<{
        verse_id: string;
        chain_id: number;
        hour_start: string;
      }>(deps.pool, sql, params);
      const changed = result.rows;
      if (changed.length === 0) continue;
      state.bucketsRepaired += changed.length;
      repairedHere += changed.length;
      for (const row of changed) {
        const age = nowSec - BigInt(row.hour_start);
        bucketAge[bucketAgeBand(age > 0n ? age : 0n)] += 1;
      }
      await writePacer.pace(changed.length, deps.signal);
    } catch (error) {
      if (deps.signal?.aborted) throw error;
      // A row-scoped data error leaves the other buckets repairable this
      // round; any other failure aborts it instead of retrying per row.
      if (!canRetryPerRow(error)) throw error;
      fail(state, log, 'reconcile hour-bucket write failed; local volume rows stay stale', error);
    }
  }
  if (repairedHere > 0) {
    // Production evidence for the repair cadence: the share in the older bands
    // is what would justify a shorter (6h) full-window pass.
    log.info({ chainId, repaired: repairedHere, bucketAge }, 'reconcile hour-bucket repair');
  }
}

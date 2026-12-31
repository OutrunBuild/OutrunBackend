import { chunked as chunkedBy } from '../../chunk.ts';
import { queryWithRetry as query } from '../../db.ts';
import { GraphError } from '../../ingest/graph.ts';
import {
  BUCKET_BATCH_ROWS,
  buildBucketUpsert,
  readHourBucketThroughBatch,
  type BucketWrite,
} from '../../ingest/hour-buckets.ts';

import { errorMessage } from './apr.ts';
import { HOUR_SECONDS } from './constants.ts';
import type { RollupRoundContext } from './types.ts';

/**
 * Fill the hour-bucket gap only when ingestion is behind. The price lane
 * advances `hour_bucket_state.through_hour` after each successful window read,
 * so the cursor, not the presence of rows, is the coverage signal: a quiet hour
 * with no trades produces no rows but is fully ingested. A fresh database (null
 * cursor) or an outage leaves the cursor behind the last completed hour; only
 * then fetch the missing hours.
 *
 * Returns the number of bucket rows whose stored value changed (the pacer's
 * billing unit). A database failure aborts the round: the local table is the
 * sum's only source, so continuing would publish a gapped 24h volume as healthy.
 * A Graph read failure is best-effort; the stored rows still decay.
 */
export async function fillHourGap(
  ctx: RollupRoundContext,
  hourStart: bigint,
  sinceHour: bigint,
): Promise<number> {
  const { deps, log, pacer } = ctx;
  const lastCompletedHour = hourStart - HOUR_SECONDS;
  let upsertedBuckets = 0;
  deps.signal?.throwIfAborted();
  let hourBucketThrough: Map<number, bigint>;
  try {
    hourBucketThrough = await readHourBucketThroughBatch(deps.pool, deps.config.chains);
  } catch (error) {
    if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
    log.error(
      { chains: deps.config.chains, error: errorMessage(error) },
      'rollup lane hour-bucket cursor read failed; aborting the round',
    );
    throw error;
  }
  for (const chainId of deps.config.chains) {
    deps.signal?.throwIfAborted();
    const through = hourBucketThrough.get(chainId) ?? null;
    if (through !== null && through >= lastCompletedHour) continue;
    // A null cursor is a fresh database: read the whole retention window. A
    // lagging cursor is a gap: read only the hours after it, clamped to the
    // retention floor so an outage longer than 25h cannot walk past it.
    const resumed = through === null ? sinceHour : through + HOUR_SECONDS;
    const from = resumed > sinceHour ? resumed : sinceHour;
    try {
      // Bound the read to complete hours: the current partial bucket belongs
      // to the price lane's window and must not extend the gap read.
      const buckets = await deps.reader.fetchHourBuckets(
        chainId,
        from,
        deps.signal,
        lastCompletedHour + HOUR_SECONDS,
      );
      const writes: BucketWrite[] = buckets.map((bucket) => ({
        verseId: bucket.verseId.toString(),
        chainId: bucket.chainId,
        hourStart: bucket.hourStart.toString(),
        volume: bucket.volumeUAsset.toString(),
      }));
      for (const batch of chunkedBy(writes, BUCKET_BATCH_ROWS)) {
        deps.signal?.throwIfAborted();
        if (batch.length === 0) continue;
        const { sql, params } = buildBucketUpsert(batch);
        const result = await query(deps.pool, sql, params);
        // The value guard suppresses unchanged rows, so only real writes bill
        // the shared pacer (same accounting as the verse_totals writes).
        const changed = result.rowCount ?? 0;
        upsertedBuckets += changed;
        if (changed > 0) await pacer.pace(changed, deps.signal);
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // A database failure aborts the round: the local table is the sum's only
      // source, so continuing would publish a gapped 24h volume as healthy.
      // Only a Graph read failure is best-effort; the stored rows still decay.
      if (!(error instanceof GraphError)) throw error;
      log.error(
        { chainId, error: errorMessage(error) },
        'rollup lane hour-bucket fill failed; chain contributes no new buckets this round',
      );
    }
  }
  deps.signal?.throwIfAborted();
  return upsertedBuckets;
}

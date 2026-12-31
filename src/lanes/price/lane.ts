// Price lane: the 10-minute writer of the two per-chain market columns
// (local_market_value_uasset, chain_market_cap_uasset on verse_metrics) and the
// verse total (market_cap_uasset, one row in verse_totals).
// Candidate set per round: verses with a VerseHourData bucket in the current
// or last complete hour (hour-start aligned) ∪ dirty(price) — swaps never
// trigger per-event. The same bucket read is the write source for
// `verse_volume_hour`: the rollup lane sums the local table instead of
// re-reading 25h every hour, and the daily reconcile repairs the local window.
// The bucket rows are value-guarded, so a replay rewrites nothing and only
// real changes bill the shared pacer.
// The write unit is the batch: one UPDATE writes every landed chain row of up
// to PRICE_WRITE_BATCH_VERSES verses, then one upsert writes their verse_totals
// rows. A failed batch falls back to per-verse writes so one bad row does not
// park its neighbours. Single-writer discipline keeps this lane off every
// column it does not own.
// Null propagation: a chain whose price/supply/stage cannot be
// resolved contributes nothing; the published total is the readable chains'
// sum — a partial sum, not a whole-verse null. Every read failure here is
// treated as transient (subgraph indexing lag, one chain's Graph outage, a
// worker restart, a pool not yet initialized), so a verse with NO readable
// chain this round skips both writes and keeps every stored column (and
// updated_at): a stored sum survives the outage, and only a verse that has
// never been computed stays NULL.
// Money-path numerics are bigint in memory and strings across SQL.

import { chunked as chunkedBy } from '../../chunk.ts';
import { canRetryPerRow, queryWithRetry as query, readDatabaseNowPrecise } from '../../db.ts';
import { dirtyRefKey, type DirtyRow } from '../../ingest/dirty.ts';
import {
  BUCKET_BATCH_ROWS,
  HOUR_BUCKET_RETENTION_SECONDS,
  advanceHourBucketThrough,
  buildBucketUpsert,
  readHourBucketThroughBatch,
  type BucketWrite,
  type HourBucket,
} from '../../ingest/hour-buckets.ts';
import { logger as defaultLogger } from '../../logger.ts';
import { createSharedWritePacer } from '../../pacing.ts';

import { runPriceBatch } from './batch.ts';
import { byBigint, errorMessage } from './compute.ts';
import {
  DIRTY_BATCH_ROWS,
  GAP_FILL_HOURS,
  HOUR_SECONDS,
  PRICE_WINDOW_SECONDS,
} from './constants.ts';
import type { PriceLaneDeps, PriceLaneResult } from './types.ts';

// ---------------------------------------------------------------------------
// Lane
// ---------------------------------------------------------------------------

export type PriceLaneDepsWithClock = PriceLaneDeps & {
  /** Epoch seconds; tests pin the hour boundary. Defaults to the wall clock. */
  clock?: () => bigint;
};

/**
 * One price-lane round: the current + last complete hour's activity buckets
 * per chain plus dirty(price), processed in batches. The round is bounded by
 * the write rate, not by a fixed row count: with a drain budget the lane keeps
 * taking dirty batches until the queue drains (a short batch) or the budget is
 * spent. Without one (the /recompute request path) it takes exactly one batch.
 *
 * Each batch settles its dirty rows from that batch's outcomes before the next
 * take: takeDirty is a plain SELECT (it does not claim rows), so an unsettled
 * row would be handed out again.
 */
export async function runPriceLane(deps: PriceLaneDepsWithClock): Promise<PriceLaneResult> {
  const log = deps.logger ?? defaultLogger;
  deps.signal?.throwIfAborted();
  const pacer = deps.pacer ?? createSharedWritePacer(deps.writeRate ?? deps.config.writeRate);

  // The current + last complete hour is the per-round candidate source (swaps
  // never trigger per-event). The hour-start alignment matters: a timestamp
  // window (`now - 1h`) would drop the previous bucket the moment a new hour
  // starts, leaving a swap from the previous hour unpriced. The same read is
  // the local `verse_volume_hour` write for the rollup lane. A persisted
  // cursor fills the older 25h history once after a start/downtime in bounded
  // chunks; the steady state reads only the window.
  const nowSec = deps.clock === undefined ? BigInt(Math.floor(Date.now() / 1000)) : deps.clock();
  const hourStart = (nowSec / HOUR_SECONDS) * HOUR_SECONDS;
  const lastCompletedHour = hourStart - HOUR_SECONDS;
  const windowSince = hourStart - PRICE_WINDOW_SECONDS;
  const windowCandidates = new Map<string, bigint>();

  const upsertBuckets = async (buckets: readonly HourBucket[]): Promise<void> => {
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
      // Value-guarded upsert: only real changes bill the shared pacer.
      const changed = result.rowCount ?? 0;
      if (changed > 0) await pacer.pace(changed, deps.signal);
    }
  };
  let hourBucketThrough: Map<number, bigint> | null = null;
  if (deps.ingestHourBuckets !== false && deps.config.chains.length > 0) {
    try {
      hourBucketThrough = await readHourBucketThroughBatch(deps.pool, deps.config.chains);
    } catch (error) {
      if (deps.signal?.aborted) throw error;
      log.error(
        { chains: deps.config.chains, error: errorMessage(error) },
        'price lane hour-bucket cursor read failed; skipping the history fill this round',
      );
    }
  }

  for (const chainId of deps.config.chains) {
    deps.signal?.throwIfAborted();
    // The request path (recompute) must not read or write the shared bucket
    // window, nor move its cursor; this gates the whole per-chain section.
    if (deps.ingestHourBuckets === false) continue;
    // Older history: only when the cursor has not reached the last completed
    // hour (a fresh database or a worker outage). Bounded to GAP_FILL_HOURS per
    // round so one bootstrap cannot pin the lane for the whole 25h window.
    let chainWindowSince = windowSince;
    if (hourBucketThrough !== null) {
      try {
        const through = hourBucketThrough.get(chainId) ?? null;
        const earliest = hourStart - HOUR_BUCKET_RETENTION_SECONDS;
        const resumed = through === null ? earliest : through + HOUR_SECONDS;
        // A cursor older than the retention (a long outage) resumes from the
        // oldest retained hour, not from months of history the rollup prunes.
        const from = resumed > earliest ? resumed : earliest;
        if (from <= lastCompletedHour) {
          const chunkEnd =
            from + (GAP_FILL_HOURS - 1n) * HOUR_SECONDS < lastCompletedHour
              ? from + (GAP_FILL_HOURS - 1n) * HOUR_SECONDS
              : lastCompletedHour;
          const gap = await deps.reader.fetchHourBuckets(
            chainId,
            from,
            deps.signal,
            chunkEnd + HOUR_SECONDS,
          );
          await upsertBuckets(gap);
          // Advance only after the rows commit; a failed fill retries the same
          // range next round.
          await advanceHourBucketThrough(deps.pool, chainId, chunkEnd);
          if (chunkEnd === lastCompletedHour && from <= windowSince) {
            // The committed gap already covers the last completed hour: keep only
            // in-window buckets as candidates and start the next read at hourStart.
            for (const bucket of gap) {
              if (bucket.hourStart >= lastCompletedHour) {
                windowCandidates.set(bucket.verseId.toString(), bucket.verseId);
              }
            }
            chainWindowSince = hourStart;
          }
        }
      } catch (error) {
        if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
        log.error(
          { chainId, error: errorMessage(error) },
          'price lane hour-bucket history fill failed; the cursor stays at the previous hour',
        );
      }
    }

    let buckets: HourBucket[];
    try {
      buckets = await deps.reader.fetchHourBuckets(chainId, chainWindowSince, deps.signal);
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      log.error(
        { chainId, error: errorMessage(error) },
        'price lane hour-bucket read failed; chain contributes no candidates this round',
      );
      continue;
    }
    for (const bucket of buckets) {
      windowCandidates.set(bucket.verseId.toString(), bucket.verseId);
    }
    try {
      await upsertBuckets(buckets);
    } catch (error) {
      if (deps.signal?.aborted) throw error;
      // A row-scoped error leaves the other buckets and this round's pricing
      // intact; anything else (connection, timeout, unknown) aborts the round.
      if (!canRetryPerRow(error)) throw error;
      // The price write can still proceed from the read rows; the missing
      // bucket rows are retried next round and the reconcile repairs them.
      log.error(
        { chainId, error: errorMessage(error) },
        'price lane hour-bucket write failed; chain volume rows stay stale this round',
      );
    }
  }

  const budgetMs = deps.drainBudgetMs ?? 0;
  const startedAt = Date.now();
  // Rows this round already attempted. A failed row's backoff can elapse
  // before the drain ends, and re-taking it would spend a second attempt on
  // the same evidence, so the filter leaves such rows for the next round.
  // Fresh mid-round enqueues are never delayed — they were never attempted.
  const attempted = new Set<string>();
  let scanned = 0;
  let written = 0;
  let staleKept = 0;
  let firstBatch = true;
  for (;;) {
    deps.signal?.throwIfAborted();
    const taken = await deps.dirty.takeDirty('price', DIRTY_BATCH_ROWS);
    const dirtyRows = taken.filter((row) => !attempted.has(dirtyRefKey(row)));
    // The batch's reads start after this DB-clock stamp; a row invalidated
    // while they are in flight gets a newer stamp and survives the clear.
    const settledAt = dirtyRows.length > 0 ? await readDatabaseNowPrecise(deps.pool) : null;
    const candidates = new Map<string, bigint>();
    if (firstBatch) {
      for (const [key, verseId] of windowCandidates) candidates.set(key, verseId);
      firstBatch = false;
    }
    for (const row of dirtyRows) candidates.set(row.verseId.toString(), row.verseId);

    const verseIds = [...candidates.values()].sort(byBigint);
    if (verseIds.length > 0) {
      const batch = await runPriceBatch(deps, pacer, log, verseIds);
      scanned += verseIds.length;
      written += batch.written;
      staleKept += batch.staleKept;
      // One statement per settlement class instead of one per row: the store
      // batches the VALUES list, and the drain budget pays for every trip.
      const settled: DirtyRow[] = [];
      const failed = new Map<string, DirtyRow[]>();
      for (const row of dirtyRows) {
        const outcome = batch.outcomes.get(row.verseId.toString());
        if (outcome !== undefined && outcome !== null) {
          const group = failed.get(outcome);
          if (group === undefined) failed.set(outcome, [row]);
          else group.push(row);
        } else {
          settled.push(row);
        }
      }
      if (settled.length > 0) await deps.dirty.clearDirty(settled, settledAt ?? undefined);
      for (const [message, group] of failed) {
        for (const row of group) attempted.add(dirtyRefKey(row));
        await deps.dirty.markDirtyFailed(group, message);
      }
    }

    // A short batch means the queue is drained; the budget keeps one round
    // from running into the next tick. A full batch of already-attempted rows
    // would otherwise spin without making progress.
    if (taken.length < DIRTY_BATCH_ROWS) break;
    if (dirtyRows.length === 0) break;
    if (Date.now() - startedAt >= budgetMs) break;
  }
  return { scanned, written, staleKept };
}

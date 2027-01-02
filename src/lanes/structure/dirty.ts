import { readDatabaseNowPrecise } from '../../db.ts';
import { dirtyRefKey, type DirtyRow } from '../../ingest/dirty.ts';
import type { VerseRow } from '../../ingest/graph.ts';

import { DIRTY_BATCH_ROWS } from './constants.ts';
import { invalidateIndexerReadiness } from './readiness.ts';
import { processVerses } from './scan.ts';
import type { RoundContext } from './types.ts';
import { byVerseId } from './util.ts';
import { errorMessageOf as errorMessage } from '../../redact.ts';

/**
 * dirty(structure) drain: take batches until the queue drains or the round's
 * drain budget is spent, settling each batch before the next take (takeDirty
 * does not claim rows, so an unsettled row would come back in the next batch).
 * Rows this round already attempted are filtered out: their backoff can elapse
 * mid-drain and re-taking them would spend a second attempt on the same
 * evidence — they stay queued for the next round instead.
 */
export async function drainDirty(ctx: RoundContext): Promise<number> {
  const budgetMs = ctx.deps.drainBudgetMs ?? 0;
  const startedAt = Date.now();
  const attempted = new Set<string>();
  let written = 0;
  for (;;) {
    ctx.deps.signal?.throwIfAborted();
    // Ask for the rows this round can serve: an unready chain's backlog must
    // not fill the take window and starve the ready chains behind it.
    const taken = await ctx.deps.dirty.takeDirty(
      'structure',
      DIRTY_BATCH_ROWS,
      ctx.notReady.size > 0 ? { excludeChainIds: [...ctx.notReady] } : undefined,
    );
    const rows = taken.filter((row) => !attempted.has(dirtyRefKey(row)));
    if (rows.length === 0) break;
    const batch = await drainDirtyBatch(ctx, rows);
    written += batch.written;
    for (const row of batch.failed) attempted.add(dirtyRefKey(row));
    // Taken but not attempted (unready chain): re-reading a take that skips the
    // round must not spin on the same rows until the drain budget runs out.
    for (const row of batch.skipped) attempted.add(dirtyRefKey(row));
    if (taken.length < DIRTY_BATCH_ROWS) break;
    if (Date.now() - startedAt >= budgetMs) break;
  }
  return written;
}

/** One dirty(structure) batch: reprocess by id, clear on success, report failure. */
async function drainDirtyBatch(
  ctx: RoundContext,
  rows: readonly DirtyRow[],
): Promise<{ written: number; failed: DirtyRow[]; skipped: DirtyRow[] }> {
  const byChain = new Map<number, DirtyRow[]>();
  for (const row of rows) {
    const list = byChain.get(row.chainId) ?? [];
    list.push(row);
    byChain.set(row.chainId, list);
  }
  let written = 0;
  const failed: DirtyRow[] = [];
  const skipped: DirtyRow[] = [];
  for (const [chainId, group] of byChain) {
    // An unready chain cannot answer the by-id read: leave its rows due for the
    // next round instead of failing them toward the retry cap.
    if (ctx.notReady.has(chainId)) {
      skipped.push(...group);
      continue;
    }
    let verses: VerseRow[];
    let settledAt: string;
    try {
      // The settle stamp is taken before the Graph read: an invalidation enqueued
      // while that read is in flight is newer and must survive the clear.
      settledAt = await readDatabaseNowPrecise(ctx.deps.pool);
      verses = (
        await ctx.deps.reader.fetchVersesByIds(
          chainId,
          group.map((row) => row.verseId),
          ctx.deps.signal,
        )
      ).verses;
    } catch (error) {
      if (ctx.deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      const endpoint = ctx.deps.config.subgraphUrls[chainId];
      if (endpoint !== undefined) invalidateIndexerReadiness(endpoint);
      const message = errorMessage(error);
      ctx.log.error({ chainId, error: message }, 'dirty(structure) re-read failed');
      await ctx.deps.dirty.markDirtyFailed(group, message);
      failed.push(...group);
      continue;
    }
    const sorted = [...verses].sort(byVerseId);
    const outcomes = new Map(
      (await processVerses(ctx, chainId, sorted)).map((outcome) => [
        outcome.verseId.toString(),
        outcome,
      ]),
    );
    // One statement per settlement class instead of one per row: the store
    // batches the VALUES list, and the drain budget pays for every trip.
    const settled: DirtyRow[] = [];
    const failedByMessage = new Map<string, DirtyRow[]>();
    const pushFailed = (message: string, row: DirtyRow): void => {
      const existing = failedByMessage.get(message);
      if (existing === undefined) failedByMessage.set(message, [row]);
      else existing.push(row);
    };
    for (const row of group) {
      const outcome = outcomes.get(row.verseId.toString());
      if (outcome === undefined) {
        pushFailed('verse missing from subgraph', row);
        continue;
      }
      if (outcome.error === null) {
        settled.push(row);
        written += 1;
      } else {
        ctx.log.error(
          { chainId, verseId: row.verseId.toString(), error: outcome.error },
          'dirty(structure) reprocess failed',
        );
        pushFailed(outcome.error, row);
      }
    }
    if (settled.length > 0) await ctx.deps.dirty.clearDirty(settled, settledAt);
    for (const [message, rows] of failedByMessage) {
      await ctx.deps.dirty.markDirtyFailed(rows, message);
      failed.push(...rows);
    }
  }
  return { written, failed, skipped };
}

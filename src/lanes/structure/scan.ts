import { chunked } from '../../chunk.ts';
import { queryWithRetry as query } from '../../db.ts';
import type { VerseRow } from '../../ingest/graph.ts';

import { STRUCTURE_BATCH_ROWS, STRUCTURE_LOOKBACK_SECONDS } from './constants.ts';
import type { ExistingVerseRow, RoundContext, SiblingLegRow, VerseOutcome } from './types.ts';
import { byVerseId, errorMessage } from './util.ts';
import { writeVerse } from './write.ts';

export async function processVerses(
  ctx: RoundContext,
  chainId: number,
  verses: readonly VerseRow[],
): Promise<VerseOutcome[]> {
  const pool = ctx.deps.pool;
  const ids = verses.map((verse) => verse.verseId.toString());

  const existing = new Map<string, ExistingVerseRow>();
  const siblings = new Map<string, SiblingLegRow[]>();
  for (const chunk of chunked(ids, STRUCTURE_BATCH_ROWS)) {
    const selfRows = await query<ExistingVerseRow>(
      pool,
      `SELECT verse_id, stage, local_supply
       FROM verse_metrics
       WHERE chain_id = $1 AND verse_id = ANY($2::numeric[])`,
      [chainId, chunk],
    );
    for (const row of selfRows.rows) existing.set(row.verse_id, row);
    const legRows = await query<SiblingLegRow>(
      pool,
      `SELECT m.verse_id, m.chain_id, COALESCE(t.landed_chain_ids, '{}'::int[]) AS landed_chain_ids,
              m.genesis_raised, m.leverage_interest, m.local_holders, m.local_supply
       FROM verse_metrics m
       LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
       WHERE m.verse_id = ANY($1::numeric[])`,
      [chunk],
    );
    for (const row of legRows.rows) {
      const list = siblings.get(row.verse_id) ?? [];
      list.push(row);
      siblings.set(row.verse_id, list);
    }
  }

  // One supply multicall per chain per call, for every row that has no stored
  // supply yet or just changed stage. The read is not stage-bound: the memecoin
  // exists from registration (totalSupply is 0 until the chain locks, plus
  // whatever OFT moved in), so a first-sight genesis row reads it like a
  // locked one, and a failed read leaves the row without a supply for the next
  // reprocess to retry. A row first seen at `unlocked` (rebuild or a worker
  // outage spanning the lock transition) gets the read too, or it stays null
  // and drops out of the market-cap ranking.
  const needSupply = verses.filter((verse) => {
    const prior = existing.get(verse.verseId.toString());
    return prior === undefined || prior.stage !== verse.stage || prior.local_supply === null;
  });
  const supplies = new Map<string, bigint>();
  if (needSupply.length > 0) {
    try {
      const read = await ctx.deps.ports.readTotalSupplies(
        chainId,
        needSupply.map((verse) => verse.verseId),
      );
      for (const [id, supply] of read) {
        if (supply !== null) supplies.set(id, supply);
      }
    } catch (error) {
      if (ctx.deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      ctx.log.warn(
        { chainId, error: errorMessage(error) },
        'totalSupply multicall failed; local_supply stays null this round',
      );
    }
  }

  const outcomes: VerseOutcome[] = [];
  for (const verse of verses) {
    const verseIdStr = verse.verseId.toString();
    try {
      await writeVerse(
        ctx,
        chainId,
        verse,
        existing.get(verseIdStr),
        siblings.get(verseIdStr),
        supplies,
      );
      outcomes.push({ verseId: verse.verseId, error: null });
    } catch (error) {
      if (ctx.deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      outcomes.push({ verseId: verse.verseId, error: errorMessage(error) });
    }
  }
  return outcomes;
}

export async function scanChain(
  ctx: RoundContext,
  chainId: number,
): Promise<{ scanned: number; written: number }> {
  const watermark = await ctx.deps.watermark.readWatermark(chainId);
  // Walk rows after "bookmark − 10 minutes". The round-start cursor
  // is the time window with an empty id component: the reader filters
  // `lastActivityAt_gte $since`, so resuming from the watermark's verse id
  // would exclude every verse at or before that id — including the bookmark
  // verse's own next change, the lane's core change-detection case. Inside a
  // walk the reader itself advances the (lastActivityAt, id) cursor page by
  // page. The watermark advances after EACH fully written page: after backfill
  // seeds it at 0, one round can walk a million rows, so buffering the whole
  // walk would write nothing until the end and lose all progress on a crash.
  // Writes are idempotent, so a crash replays at most the current page.
  const since =
    watermark === null || watermark.lastActivityTs <= STRUCTURE_LOOKBACK_SECONDS
      ? 0n
      : watermark.lastActivityTs - STRUCTURE_LOOKBACK_SECONDS;

  const batchSize = ctx.deps.batchSize ?? STRUCTURE_BATCH_ROWS;
  let scanned = 0;
  let written = 0;
  const walk = ctx.deps.reader.fetchChangedVerses(chainId, since, '', undefined, ctx.deps.signal);
  for await (const page of walk) {
    ctx.deps.signal?.throwIfAborted();
    if (page.verses.length === 0) continue;
    // Verse-id order inside the page keeps the lock order consistent; the
    // page itself is already in (lastActivityAt, id) order, so its last row is
    // the safe watermark target.
    const sorted = [...page.verses].sort(byVerseId);
    const failures: VerseOutcome[] = [];
    for (const chunk of chunked(sorted, batchSize)) {
      // A page must be whole before its watermark moves: cut short here, the
      // next round replays the page (writes are idempotent).
      ctx.deps.signal?.throwIfAborted();
      const outcomes = await processVerses(ctx, chainId, chunk);
      for (const outcome of outcomes) {
        if (outcome.error === null) written += 1;
        else failures.push(outcome);
      }
    }
    for (const failure of failures) {
      ctx.log.error(
        { chainId, verseId: failure.verseId.toString(), error: failure.error },
        'verse write failed; queued for dirty(structure) retry',
      );
      await ctx.deps.dirty.enqueueDirty(chainId, failure.verseId, 'structure');
    }
    const last = page.verses[page.verses.length - 1]!;
    await ctx.deps.watermark.advanceWatermark(chainId, last.lastActivityAt, last.verseId);
    await ctx.deps.watermark.advanceScanned(chainId, last.lastActivityAt, page.headBlock);
    scanned += page.verses.length;
  }
  return { scanned, written };
}

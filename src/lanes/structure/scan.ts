import { chunked } from '../../chunk.ts';
import { queryWithRetry as query } from '../../db.ts';
import type { VerseRow } from '../../ingest/graph.ts';

import { STRUCTURE_BATCH_ROWS, STRUCTURE_LOOKBACK_SECONDS } from './constants.ts';
import type { ExistingVerseRow, RoundContext, SiblingLegRow, VerseOutcome } from './types.ts';
import { byVerseId } from './util.ts';
import { errorMessageOf as errorMessage } from '../../redact.ts';
import { writeVersesBatch } from './write.ts';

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
    const legRows = await query<SiblingLegRow & { stage: string }>(
      pool,
      `SELECT m.verse_id, m.chain_id, m.stage,
              COALESCE(t.landed_chain_ids, '{}'::int[]) AS landed_chain_ids,
              m.genesis_raised, m.leverage_interest, m.local_holders, m.local_supply
       FROM verse_metrics m
       LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
       WHERE m.verse_id = ANY($1::numeric[])`,
      [chunk],
    );
    for (const { stage, ...row } of legRows.rows) {
      if (row.chain_id === chainId) {
        existing.set(row.verse_id, {
          verse_id: row.verse_id,
          stage,
          local_supply: row.local_supply,
        });
      }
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

  return writeVersesBatch(ctx, chainId, verses, existing, siblings, supplies);
}

export async function scanChain(
  ctx: RoundContext,
  chainId: number,
): Promise<{ scanned: number; written: number }> {
  const watermarkTs = ctx.syncTs.get(chainId);
  // Walk rows after "bookmark − 10 minutes". The round-start watermark comes
  // from the single sync_state snapshot loaded into ctx.syncTs; the time
  // window has an empty id component: the reader filters
  // `lastActivityAt_gte $since`, so resuming from the watermark's verse id
  // would exclude every verse at or before that id — including the bookmark
  // verse's own next change, the lane's core change-detection case. Inside a
  // walk the reader itself advances the (lastActivityAt, id) cursor page by
  // page. The watermark advances after EACH fully written page: after backfill
  // seeds it at 0, one round can walk a million rows, so buffering the whole
  // walk would write nothing until the end and lose all progress on a crash.
  // Writes are idempotent, so a crash replays at most the current page.
  const since =
    watermarkTs === undefined || watermarkTs <= STRUCTURE_LOOKBACK_SECONDS
      ? 0n
      : watermarkTs - STRUCTURE_LOOKBACK_SECONDS;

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
    for (const chunk of chunked(sorted, STRUCTURE_BATCH_ROWS)) {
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
    if (ctx.deps.watermark.advanceProgress !== undefined) {
      await ctx.deps.watermark.advanceProgress(
        chainId,
        last.lastActivityAt,
        last.verseId,
        last.lastActivityAt,
        page.headBlock,
      );
    } else {
      await ctx.deps.watermark.advanceWatermark(chainId, last.lastActivityAt, last.verseId);
      await ctx.deps.watermark.advanceScanned(chainId, last.lastActivityAt, page.headBlock);
    }
    scanned += page.verses.length;
  }
  return { scanned, written };
}

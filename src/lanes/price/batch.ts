import type { Logger } from 'pino';

import { chunked as chunkedBy } from '../../chunk.ts';
import { canRetryPerRow, queryWithRetry as query } from '../../db.ts';
import { raiseAssetAddress } from '../../metrics/treasury-assets.ts';
import type { Pacer } from '../../pacing.ts';

import {
  byBigint,
  buildBatchUpdate,
  buildVerseUpdate,
  computeVerse,
  errorMessage,
  uAssetDecimals,
} from './compute.ts';
import { PRICE_BATCH_ROWS, PRICE_WRITE_BATCH_VERSES } from './constants.ts';
import type { PriceLaneDeps, PricePool, VerseChainRow, VerseWrite } from './types.ts';

function isUnchangedWrite(write: VerseWrite, storedRows: readonly VerseChainRow[]): boolean {
  const storedByChain = new Map(storedRows.map((row) => [row.chain_id, row]));
  for (const row of write.rows) {
    const stored = storedByChain.get(row.chainId);
    if (stored === undefined) return false;
    if (stored.local_market_value_uasset !== row.localValue) return false;
    if (stored.chain_market_cap_uasset !== row.chainCap) return false;
  }
  if (write.raiseAsset !== null) {
    const totalsRow = storedRows.find((row) => row.raise_asset !== null);
    if (totalsRow === undefined) return false;
    if (totalsRow.market_cap_uasset !== write.marketCap) return false;
  }
  return true;
}

/**
 * One candidate batch: batch-load the verse rows and the main pools the
 * candidates need, then write batches of `writeBatchSize` verses in ascending
 * verse_id order (deterministic statement content and fallback order; a
 * multi-row UPDATE may still lock rows in a different order, so a deadlock is
 * retried once and aborts the round if it recurs). A failed batch falls back to
 * per-verse writes so the failure is attributed to the row that caused it; the
 * caller settles the batch's dirty rows from the returned outcomes.
 */
export async function runPriceBatch(
  deps: PriceLaneDeps,
  pacer: Pacer,
  log: Logger,
  verseIds: readonly bigint[],
): Promise<{ written: number; staleKept: number; outcomes: Map<string, string | null> }> {
  // Batch-load every candidate verse's rows (all landed chains at once).
  const rowsByVerse = new Map<string, VerseChainRow[]>();
  for (const chunk of chunkedBy(verseIds, deps.batchSize ?? PRICE_BATCH_ROWS)) {
    const result = await query<VerseChainRow>(
      deps.pool,
      `SELECT m.verse_id::text AS verse_id, m.chain_id, m.stage,
              t.raise_asset AS raise_asset,
              m.genesis_raised::text AS genesis_raised, m.leverage_interest::text AS leverage_interest,
              m.leverage_debt::text AS leverage_debt,
              m.preorder_raised::text AS preorder_raised, m.local_supply::text AS local_supply,
              m.local_market_value_uasset::text AS local_market_value_uasset,
              m.chain_market_cap_uasset::text AS chain_market_cap_uasset,
              t.market_cap_uasset::text AS market_cap_uasset,
              COALESCE(t.landed_chain_ids, '{}'::int[]) AS landed_chain_ids
       FROM verse_metrics m
       LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
       WHERE m.verse_id = ANY($1::numeric[])`,
      [chunk.map((verseId) => verseId.toString())],
    );
    for (const row of result.rows) {
      const list = rowsByVerse.get(row.verse_id) ?? [];
      list.push(row);
      rowsByVerse.set(row.verse_id, list);
    }
  }

  // Pool reads: one batched query per chain that hosts a locked/unlocked
  // candidate row. Genesis/refund chains have no pool to read.
  const poolNeeds = new Map<number, bigint[]>();
  for (const [verseIdStr, rows] of rowsByVerse) {
    for (const row of rows) {
      if (row.stage !== 'locked' && row.stage !== 'unlocked') continue;
      if (!deps.config.chains.includes(row.chain_id)) continue;
      const list = poolNeeds.get(row.chain_id) ?? [];
      list.push(BigInt(verseIdStr));
      poolNeeds.set(row.chain_id, list);
    }
  }
  const poolsByChain = new Map<number, ReadonlyMap<string, PricePool>>();
  for (const [chainId, verseIdsNeedingPools] of poolNeeds) {
    try {
      // Sorted ids keep the batched document deterministic regardless of the
      // database's row order.
      const sorted = [...verseIdsNeedingPools].sort(byBigint);
      poolsByChain.set(chainId, await deps.reader.fetchMainPools(chainId, sorted, deps.signal));
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // A failed pool read prices those chains as missing this round — a
      // legitimate null for the unreadable main-pool price, not a lane failure.
      log.warn(
        { chainId, error: errorMessage(error) },
        'price lane pool read failed; affected verses price as missing this round',
      );
      poolsByChain.set(chainId, new Map());
    }
  }

  let written = 0;
  let staleKept = 0;
  const outcomes = new Map<string, string | null>();
  const writeBatchSize = deps.writeBatchSize ?? PRICE_WRITE_BATCH_VERSES;
  let pendingWrites: VerseWrite[] = [];

  const writeGroup = async (writes: readonly VerseWrite[]): Promise<void> => {
    const single = writes.length === 1 ? writes[0] : null;
    const { sql, params, totals } =
      single === null ? buildBatchUpdate(writes) : buildVerseUpdate(single);
    const metrics = await query(deps.pool, sql, params);
    const verseTotal = totals === null ? null : await query(deps.pool, totals.sql, totals.params);
    // Value-guarded writes only count changed rows or inserted totals rows;
    // the shared pacer bills those row versions in bounded slices so a
    // concurrent lane's small write is not queued behind the whole batch.
    const billed = (metrics.rowCount ?? 0) + (verseTotal?.rowCount ?? 0);
    if (billed > 0) await pacer.pace(billed, deps.signal);
    written += writes.length;
    for (const write of writes) outcomes.set(write.verseId.toString(), null);
  };

  const flushWrites = async (): Promise<void> => {
    if (pendingWrites.length === 0) return;
    const group = pendingWrites;
    pendingWrites = [];
    try {
      await writeGroup(group);
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // Only a row-scoped data/integrity error is worth one-row retries; any
      // other failure (connection, timeout, unknown) aborts the round.
      if (!canRetryPerRow(error)) throw error;
      const message = errorMessage(error);
      if (group.length === 1) {
        outcomes.set(group[0].verseId.toString(), message);
        log.error(
          { verseId: group[0].verseId.toString(), error: message },
          'price lane verse write failed',
        );
        return;
      }
      // A bad row must not park its whole batch: retry one verse at a time so
      // the failure is attributed to the row that caused it.
      log.warn(
        { verses: group.length, error: message },
        'price lane batched write failed; retrying verse by verse',
      );
      for (const write of group) {
        try {
          await writeGroup([write]);
        } catch (inner) {
          if (deps.signal?.aborted) throw inner;
          if (!canRetryPerRow(inner)) throw inner;
          const innerMessage = errorMessage(inner);
          outcomes.set(write.verseId.toString(), innerMessage);
          log.error(
            { verseId: write.verseId.toString(), error: innerMessage },
            'price lane verse write failed',
          );
        }
      }
    }
  };

  for (const verseId of verseIds) {
    const verseIdStr = verseId.toString();
    const rows = rowsByVerse.get(verseIdStr) ?? [];
    if (rows.length === 0) {
      // No rows yet (structure lane has not processed the verse): the
      // recompute is vacuously done and the structure lane's own write will
      // enqueue a fresh dirty(price).
      outcomes.set(verseIdStr, null);
      continue;
    }
    let pendingFlush = false;
    try {
      deps.signal?.throwIfAborted();
      const write = computeVerse(
        verseId,
        rows,
        poolsByChain,
        deps.config.chains,
        (chainId, raiseAsset) =>
          raiseAssetAddress(deps.config.treasuryWhitelist, chainId, raiseAsset),
        (chainId, raiseAsset) => uAssetDecimals(deps.config.treasuryWhitelist, chainId, raiseAsset),
      );
      if (write.readableChains === 0) {
        // A verse with NO readable chain this round has no aggregate to
        // publish — skip the write and keep every column (and updated_at)
        // exactly as stored. A stored value survives the outage;
        // a first-read verse enters the ranking on its first readable round.
        // Writing the 0n empty sum would pass a locked verse off as a refund
        // verse at 0.
        log.warn(
          { verseId: verseIdStr, chainId: write.unreadableChains[0] ?? null },
          'price lane found no readable chain; keeping the stored market cap',
        );
        staleKept += 1;
        // A dirty row is a one-shot recompute request: a deterministic
        // unpriced conclusion may settle it, but a transient failure must keep
        // it for the next tick (the attempt cap bounds a genuinely poison row).
        outcomes.set(
          verseIdStr,
          write.transient ? 'no readable chain this round (transient)' : null,
        );
        continue;
      }
      // Settle the outcome before the flush: a failed batch overwrites it with
      // the per-verse error, and the later success path must not erase that.
      outcomes.set(verseIdStr, null);
      if (write.rows.length > 0) {
        if (isUnchangedWrite(write, rows)) {
          written += 1;
        } else {
          pendingWrites.push(write);
          pendingFlush = pendingWrites.length >= writeBatchSize;
        }
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      const message = errorMessage(error);
      outcomes.set(verseIdStr, message);
      log.error({ verseId: verseIdStr, error: message }, 'price lane verse write failed');
    }
    // A flush failure belongs to the whole batch, not to the verse that
    // triggered it: keep it outside the per-verse catch so it aborts the round
    // before any outcome can settle a dirty row whose write did not happen.
    if (pendingFlush) await flushWrites();
  }
  await flushWrites();

  return { written, staleKept, outcomes };
}

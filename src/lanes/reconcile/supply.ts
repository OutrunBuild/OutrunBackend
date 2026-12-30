import { type QueryResult } from 'pg';
import type { Logger } from 'pino';

import { queryLong, queryWithRetry as query } from '../../db.ts';
import { DIRTY_MAX_ATTEMPTS } from '../../ingest/dirty.ts';
import type { Pacer } from '../../pacing.ts';

import { SUPPLY_BATCH } from './constants.ts';
import { SUPPLY_PAGE_SQL } from './sql.ts';
import { fail } from './state.ts';
import type { ChainReportState, ReconcileDeps, SupplyPageRow } from './types.ts';

// One atomic statement commits the page's supply writes and price nudges
// together, so a failure rolls the whole page back for the next daily pass
// instead of leaving supply updated without its recompute. Locking
// verse_metrics in ascending verse_id order (and ordering the dirty upsert
// the same way) keeps lock order aligned with other ordered batch writers;
// against unordered writers, a deadlock still relies on queryWithRetry's
// single 40P01 retry (and aborts the chain pass if it recurs).
// The upsert mirrors enqueueOrReviveDirty: a fresh invalidation, and
// attempts reset only at the cap.
const SUPPLY_BATCH_UPDATE_SQL = `
  WITH input AS (
    SELECT verse_id, local_supply
    FROM unnest($2::numeric[], $3::numeric[]) AS v(verse_id, local_supply)
  ),
  locked AS (
    SELECT m.verse_id
    FROM verse_metrics m
    WHERE m.chain_id = $1::int
      AND m.verse_id = ANY($2::numeric[])
    ORDER BY m.verse_id ASC
    FOR NO KEY UPDATE
  ),
  updated AS (
    UPDATE verse_metrics m
    SET local_supply = i.local_supply, updated_at = now()
    FROM input i
    JOIN locked l ON l.verse_id = i.verse_id
    WHERE m.chain_id = $1::int AND m.verse_id = i.verse_id
    RETURNING m.verse_id
  )
  INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
  SELECT $1::int, updated.verse_id, 'price', 0, now()
  FROM updated
  ORDER BY updated.verse_id ASC
  ON CONFLICT (chain_id, verse_id, lane) DO UPDATE
  SET invalidated_at = now(),
      attempts = CASE WHEN dirty.attempts >= $4::int THEN 0 ELSE dirty.attempts END,
      next_attempt_at = CASE WHEN dirty.attempts >= $4::int THEN now() ELSE dirty.next_attempt_at END
  RETURNING verse_id::text`;

// ---------------------------------------------------------------------------
// Daily totalSupply re-read
// ---------------------------------------------------------------------------

/**
 * Daily totalSupply re-read for every sealed row on the chain. This is the
 * lane's only metric write: cross-chain OFT transfers change the per-chain
 * distribution without changing the verse total, so the locked-time read goes
 * stale. Reads are paced as well as writes; a failed batch stops this chain's
 * pass (no zero is ever written) and marks the round partial.
 */
export async function refreshSupplies(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  writePacer: Pacer,
  readPacer: Pacer,
  state: ChainReportState,
): Promise<void> {
  // verse_id is non-negative, so -1 is a valid "before the first row" cursor
  // and the query never needs a NULL-cursor OR branch.
  let cursor = '-1';
  while (true) {
    deps.signal?.throwIfAborted();
    // The daily supply pass walks every sealed row; it is the second known
    // long scan and gets the elevated per-query timeout.
    const page: QueryResult<SupplyPageRow> = await queryLong<SupplyPageRow>(
      deps.pool,
      SUPPLY_PAGE_SQL,
      [chainId, cursor, SUPPLY_BATCH],
    );
    if (page.rows.length === 0) return;
    const verseIds = page.rows.map((row) => BigInt(row.verse_id));
    let read: Map<string, bigint | null>;
    try {
      read = await deps.ports.readTotalSupplies(chainId, verseIds);
    } catch (error) {
      fail(
        state,
        log,
        'reconcile totalSupply read failed; remaining sealed rows keep their stored supply',
        error,
      );
      return;
    }
    await readPacer.pace(verseIds.length, deps.signal);
    const updates: { verseId: bigint; verseIdText: string; supply: string }[] = [];
    for (const row of page.rows) {
      const value = read.get(row.verse_id);
      if (value === undefined || value === null) continue;
      if (row.local_supply !== null && BigInt(row.local_supply) === value) continue;
      updates.push({
        verseId: BigInt(row.verse_id),
        verseIdText: row.verse_id,
        supply: value.toString(),
      });
    }
    let updated = 0;
    if (updates.length > 0) {
      updates.sort((left, right) =>
        left.verseId < right.verseId ? -1 : left.verseId > right.verseId ? 1 : 0,
      );
      const result = await query<{ verse_id: string }>(deps.pool, SUPPLY_BATCH_UPDATE_SQL, [
        chainId,
        updates.map((item) => item.verseIdText),
        updates.map((item) => item.supply),
        DIRTY_MAX_ATTEMPTS,
      ]);
      updated = result.rows.length;
      state.supplyUpdated += updated;
    }
    await writePacer.pace(updated, deps.signal);
    cursor = page.rows[page.rows.length - 1]!.verse_id;
    if (page.rows.length < SUPPLY_BATCH) return;
  }
}

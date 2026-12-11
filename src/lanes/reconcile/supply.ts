import { type QueryResult } from 'pg';
import type { Logger } from 'pino';

import { queryLong, queryWithRetry as query } from '../../db.ts';
import { DIRTY_MAX_ATTEMPTS } from '../../ingest/dirty.ts';
import type { Pacer } from '../../pacing.ts';

import { SUPPLY_BATCH } from './constants.ts';
import { SUPPLY_PAGE_SQL } from './sql.ts';
import { fail } from './state.ts';
import type { ChainReportState, ReconcileDeps, SupplyPageRow } from './types.ts';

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
    let updated = 0;
    for (const row of page.rows) {
      const value = read.get(row.verse_id);
      if (value === undefined || value === null) continue;
      if (row.local_supply !== null && BigInt(row.local_supply) === value) continue;
      // The supply write and its price nudge must not diverge: one statement
      // commits both, so a failure leaves the row stale for the next daily
      // pass instead of updating supply without its recompute. The upsert
      // mirrors enqueueOrReviveDirty: a fresh invalidation, and attempts reset
      // only at the cap.
      await query(
        deps.pool,
        `WITH updated AS (
           UPDATE verse_metrics
           SET local_supply = $3::numeric, updated_at = now()
           WHERE chain_id = $1 AND verse_id = $2::numeric
           RETURNING verse_id
         )
         INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         SELECT $1::int, updated.verse_id, 'price', 0, now()
         FROM updated
         ON CONFLICT (chain_id, verse_id, lane) DO UPDATE
         SET invalidated_at = now(),
             attempts = CASE WHEN dirty.attempts >= $4::int THEN 0 ELSE dirty.attempts END,
             next_attempt_at = CASE WHEN dirty.attempts >= $4::int THEN now() ELSE dirty.next_attempt_at END`,
        [chainId, row.verse_id, value.toString(), DIRTY_MAX_ATTEMPTS],
      );
      state.supplyUpdated += 1;
      updated += 1;
    }
    await writePacer.pace(updated, deps.signal);
    cursor = page.rows[page.rows.length - 1]!.verse_id;
    if (page.rows.length < SUPPLY_BATCH) return;
  }
}

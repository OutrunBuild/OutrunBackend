import type { Logger } from 'pino';

import { queryLong } from '../../db.ts';

import { fail } from './state.ts';
import type { ChainReportState, ReconcileDeps } from './types.ts';

// ---------------------------------------------------------------------------
// Round assembly
// ---------------------------------------------------------------------------

/** Stored rows on one chain; null when the count read failed (round partial). */
export async function countChainRows(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  state: ChainReportState,
): Promise<number | null> {
  try {
    // A full-table count is a known long scan: it runs under the elevated
    // statement timeout instead of the 5 s pool default.
    const { rows } = await queryLong<{ count: string }>(
      deps.pool,
      'SELECT count(*)::text AS count FROM verse_metrics WHERE chain_id = $1',
      [chainId],
    );
    return Number(rows[0]?.count ?? 0);
  } catch (error) {
    fail(state, log, 'reconcile row count failed; coverage unknown this round', error);
    return null;
  }
}

/**
 * Effective rows examined per chain per round. The floor keeps small tables
 * cheap; for large tables the sample grows to ceil(rows / coverageDays) so a
 * full cycle finishes on the target cadence instead of spanning years. A
 * non-positive floor disables sampling (reconcile rounds that only run the
 * omni-backfill channel).
 */
export function reconcileSampleSize(rows: number, floor: number, coverageDays: number): number {
  if (floor <= 0) return floor;
  if (!Number.isFinite(rows) || rows <= 0 || coverageDays <= 0) return floor;
  return Math.max(floor, Math.ceil(rows / coverageDays));
}

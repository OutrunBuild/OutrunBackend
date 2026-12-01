// Backfill gate (spec §8.1: `backfill_done` is the auto-mode gate, §16 startup
// order): the site reads the derived tables only when every configured chain has
// finished its historical load. Two persisted facts define that state:
//   1. the walk reached its end — recorded inside `backfill_cursor.finished` by
//      the process that observed the iterator return done (the CLI);
//   2. no retryable `dirty(treasury)` row remains for the chain — the worker's
//      retry drain is what clears the last one.
// The flag is therefore DERIVED, not owned: the CLI and the worker re-run the
// same evaluation from persisted state, so a chain whose last blocker clears
// after the CLI exits still opens without a second manual backfill run.
import type { Pool } from 'pg';

import { DIRTY_MAX_ATTEMPTS } from './dirty.ts';

export type PendingTreasuryRetries = {
  /** Rows the lanes will still take on their own (`attempts < cap`). */
  retryable: number;
  /** Rows at the cap: health reports them; they do not pin the gate (spec §8.1). */
  exhausted: number;
};

/**
 * `opened` is a transition (this call flipped the flag), `already-open` means
 * the facts hold and a previous call had already opened it, `blocked` means a
 * persisted fact is missing. Callers log only on `opened`.
 */
export type BackfillGateOutcome = 'opened' | 'already-open' | 'blocked';

/** `dirty(treasury)` depth for one chain, split at the retry cap. */
export async function countPendingTreasuryRetries(
  pool: Pool,
  chainId: number,
): Promise<PendingTreasuryRetries> {
  // Gate only on work the backfill can still drive. Exhausted rows are
  // terminal until reconcile/manual handling: health counts them, but they
  // must not pin backfill_done (and the site's db-mode switch) forever.
  const { rows } = await pool.query<{ retryable: string; exhausted: string }>(
    `SELECT count(*) FILTER (WHERE attempts < $2)::text AS retryable,
            count(*) FILTER (WHERE attempts >= $2)::text AS exhausted
     FROM dirty
     WHERE chain_id = $1 AND lane = 'treasury'`,
    [chainId, DIRTY_MAX_ATTEMPTS],
  );
  return {
    retryable: Number(rows[0]?.retryable ?? 0),
    exhausted: Number(rows[0]?.exhausted ?? 0),
  };
}

type BackfillGateState = {
  /** The walk's completion marker; false when the cursor is missing or partial. */
  finished: boolean;
  /** The persisted flag, independent of the facts that produced it. */
  open: boolean;
};

/** One read for both facts the gate is derived from. */
async function readBackfillGateState(pool: Pool, chainId: number): Promise<BackfillGateState> {
  const { rows } = await pool.query<{ backfill_cursor: unknown; backfill_done: boolean }>(
    'SELECT backfill_cursor, backfill_done FROM sync_state WHERE chain_id = $1',
    [chainId],
  );
  const row = rows[0];
  const raw = row?.backfill_cursor;
  const finished =
    typeof raw === 'object' && raw !== null && !Array.isArray(raw)
      ? (raw as Record<string, unknown>).finished === true
      : false;
  return { finished, open: row?.backfill_done === true };
}

/**
 * True only when the backfill walk recorded its own end. A cursor alone is not
 * proof: a `--limit` run or a crash leaves one mid-walk, and the gate must not
 * read that as "history loaded".
 */
export async function isBackfillWalkFinished(pool: Pool, chainId: number): Promise<boolean> {
  return (await readBackfillGateState(pool, chainId)).finished;
}

/**
 * Re-derive `sync_state.backfill_done` from persisted state. An open gate is
 * terminal — it records that a chain's history was loaded once, not that it is
 * fresh — so the function returns early on it, and a steady-state tick costs
 * one read and no write. With the gate still closed, a retryable dirty row
 * blocks the transition.
 */
export async function openBackfillGateIfReady(
  pool: Pool,
  chainId: number,
): Promise<BackfillGateOutcome> {
  const state = await readBackfillGateState(pool, chainId);
  if (state.open) return 'already-open';
  if (!state.finished) return 'blocked';
  const pending = await countPendingTreasuryRetries(pool, chainId);
  if (pending.retryable > 0) return 'blocked';
  // Only the gate flag: the live bookmark columns are not ours to touch. The
  // WHERE keeps two concurrent callers from both claiming the transition;
  // rowCount tells the winner from the loser.
  const result = await pool.query(
    `INSERT INTO sync_state
       (chain_id, backfill_done, last_activity_ts, last_activity_verse,
        scanned_through_ts, scanned_through_block, updated_at)
     VALUES ($1, true, 0, NULL, 0, 0, now())
     ON CONFLICT (chain_id) DO UPDATE SET backfill_done = true
     WHERE sync_state.backfill_done IS NOT TRUE`,
    [chainId],
  );
  return (result.rowCount ?? 0) > 0 ? 'opened' : 'already-open';
}

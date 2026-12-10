import { type Pool } from 'pg';

import { errorMessageOf } from '../../redact.ts';

import { APR_SCALE, APR_WINDOW_DAYS, DAY_SECONDS } from './constants.ts';
import type { AprState, RollupVault } from './types.ts';

export function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

export function byBigint(a: bigint, b: bigint): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Exact fixed-point rendering of an integer scaled by `scale` (10^6 here). */
function formatScaled(scaled: bigint, scale: bigint): string {
  const negative = scaled < 0n;
  const magnitude = negative ? -scaled : scaled;
  const whole = magnitude / scale;
  const fraction = (magnitude % scale).toString().padStart(6, '0');
  return `${negative ? '-' : ''}${whole}.${fraction}`;
}

/**
 * `(lastRate / startRate7d − 1) × 365 / 7`, as a ratio kept in
 * numeric(20,6), from the mapping-maintained `Vault` row. The window is the one
 * ending at the latest accrual: a vault younger than the window has no value
 * (null), and an accrual older than the window means the share price did not
 * move inside it (a real 0). A zero rate is a malformed row, never a fabricated
 * 0.
 */
export function computeVaultApr(vault: RollupVault, nowSec: bigint): string | null {
  const windowSeconds = APR_WINDOW_DAYS * DAY_SECONDS;
  if (vault.deployedAt <= 0n || vault.lastRateAt < vault.deployedAt) return null;
  if (nowSec - vault.deployedAt < windowSeconds) return null;
  // A malformed rate is unknown, not a quiet window: validate before the
  // stale-window conclusion can turn it into a fabricated 0.
  if (vault.startRate7d <= 0n || vault.lastRate <= 0n) return null;
  if (vault.lastRateAt <= nowSec - windowSeconds) return '0.000000';
  const change = vault.lastRate - vault.startRate7d;
  if (change === 0n) return '0.000000';
  // One exact division; truncation only at the final representable digit.
  return formatScaled(
    (change * 365n * APR_SCALE) / (vault.startRate7d * APR_WINDOW_DAYS),
    APR_SCALE,
  );
}

export async function readAprState(pool: Pool, chainId: number): Promise<AprState | null> {
  const { rows } = await pool.query<{
    changed_through: string | null;
    sweep_cursor: string | null;
    swept_at: string | null;
    swept_head: string | null;
    failures: number;
    bootstrapped: boolean;
  }>(
    `SELECT changed_through::text AS changed_through, sweep_cursor, swept_at::text AS swept_at,
            swept_head::text AS swept_head, failures, bootstrapped
     FROM rollup_apr_state WHERE chain_id = $1`,
    [chainId],
  );
  const row = rows[0];
  if (row === undefined) return null;
  return {
    changedThrough: row.changed_through === null ? null : BigInt(row.changed_through),
    sweepCursor: row.sweep_cursor,
    sweptAt: row.swept_at === null ? null : BigInt(row.swept_at),
    sweptHead: row.swept_head === null ? null : BigInt(row.swept_head),
    failures: row.failures,
    bootstrapped: row.bootstrapped,
  };
}

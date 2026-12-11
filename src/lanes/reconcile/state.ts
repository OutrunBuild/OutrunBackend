import type { Logger } from 'pino';

import { queryWithRetry as query } from '../../db.ts';
import { RECONCILE_LANE_ID } from '../../health/records.ts';
import { errorMessageOf } from '../../redact.ts';

import { RECONCILE_START_ID } from './constants.ts';
import { PREVIOUS_STATE_SQL } from './sql.ts';
import type { ChainReportState, PreviousState, ReconcileDeps } from './types.ts';

export function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

/** Mark the round partial and count one swallowed failure. */
export function fail(state: ChainReportState, log: Logger, message: string, error?: unknown): void {
  state.errors += 1;
  state.partial = true;
  log.error(
    error === undefined
      ? { chainId: state.chainId, partial: true }
      : { chainId: state.chainId, partial: true, error: errorMessage(error) },
    message,
  );
}

// ---------------------------------------------------------------------------
// Self-gate + cursor state
// ---------------------------------------------------------------------------

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function decimalCursor(value: unknown): bigint | null {
  if (typeof value !== 'string' || !/^\d+$/.test(value)) return null;
  return BigInt(value);
}

/**
 * Parse the previous round's note: the cursors are the only part reused. A
 * note whose shape does not match is ignored (fresh cursor), never an error.
 */
function parseCursors(
  note: string | null,
): Map<number, { sample: bigint; omni: bigint; sampleHoldRounds: number }> {
  const out = new Map<number, { sample: bigint; omni: bigint; sampleHoldRounds: number }>();
  if (note === null) return out;
  let parsed: unknown;
  try {
    parsed = JSON.parse(note);
  } catch {
    return out;
  }
  if (!isRecord(parsed) || !isRecord(parsed.cursors)) return out;
  for (const [key, value] of Object.entries(parsed.cursors)) {
    const chainId = Number(key);
    if (!Number.isSafeInteger(chainId) || !isRecord(value)) continue;
    const sample = decimalCursor(value.sampleVerseId) ?? 0n;
    const omni = decimalCursor(value.omniVerseId) ?? 0n;
    // A missing or invalid hold counter means "no holds".
    const sampleHoldRounds =
      typeof value.sampleHoldRounds === 'number' &&
      Number.isSafeInteger(value.sampleHoldRounds) &&
      value.sampleHoldRounds >= 0
        ? value.sampleHoldRounds
        : 0;
    out.set(chainId, { sample, omni, sampleHoldRounds });
  }
  return out;
}

export async function loadPreviousState(
  deps: ReconcileDeps,
  log: Logger,
  runIntervalMs: number,
): Promise<PreviousState> {
  try {
    const { rows } = await query<{ note: string | null; recent: boolean }>(
      deps.pool,
      PREVIOUS_STATE_SQL,
      [RECONCILE_LANE_ID, RECONCILE_START_ID, runIntervalMs.toString()],
    );
    const row = rows[0];
    if (row === undefined) return { recent: false, cursors: new Map() };
    return { recent: row.recent, cursors: parseCursors(row.note) };
  } catch (error) {
    // Failing to read the gate must not silently double-run the daily scan:
    // proceed (fail-open) but make the read failure visible in the log.
    log.warn(
      { error: errorMessage(error) },
      'reconcile previous-state read failed; gate and cursors unavailable this round',
    );
    return { recent: false, cursors: new Map() };
  }
}

/**
 * Give back the daily slot of a round that a graceful shutdown cut short: it
 * never wrote a report, so its start stamp would hold the self-gate for a whole
 * interval and the next process would skip the round the day was still owed.
 * Only a round that knows it was interrupted does this — a crash leaves the
 * stamp, which is what keeps a crash loop from re-walking the Graph.
 */
export async function releaseStartStamp(deps: ReconcileDeps, log: Logger): Promise<void> {
  try {
    await query(deps.pool, 'DELETE FROM service_heartbeat WHERE id = $1', [RECONCILE_START_ID]);
  } catch (error) {
    log.warn(
      { error: errorMessage(error) },
      'reconcile start stamp could not be released; the next round waits for the daily interval',
    );
  }
}

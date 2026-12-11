import type { Pool } from 'pg';

import { beatHeartbeat } from '../ingest/watermark.ts';
import type { TreasuryRefreshResult } from '../lanes/treasury.ts';
import { errorMessageOf } from '../redact.ts';

export const WORKER_HEARTBEAT_ID = 'worker';
/** Written once when a worker acquires the lock; lets health distinguish "lane
 *  has not run yet" from "lane never ran while the process aged". */
export const WORKER_START_ID = 'worker-start';
export const INDEXER_READINESS_ID = 'indexer-readiness';
export const TREASURY_LANE_ID = 'treasury-lane';
/** The governance-event feed's cursor row (written by src/lanes/treasury.ts). */
export const TREASURY_EVENTS_LANE_ID = 'treasury-events';
/** The daily reconcile lane's diff report (written by src/lanes/reconcile.ts). */
export const RECONCILE_LANE_ID = 'reconcile-lane';
/** Per-round lane heartbeat rows; treasury/reconcile persist their own notes. */
export const STRUCTURE_LANE_ID = 'structure-lane';
export const PRICE_LANE_ID = 'price-lane';
export const ROLLUP_LANE_ID = 'rollup-lane';

/**
 * Lanes whose liveness health reports. `fallbackMs` is the default cadence,
 * used when a note does not carry its own interval (the reconcile report is
 * such a note). A lane is stale at 2x cadence.
 */
export const LANE_HEARTBEATS = [
  { lane: 'structure', id: STRUCTURE_LANE_ID, fallbackMs: 5 * 60_000 },
  { lane: 'price', id: PRICE_LANE_ID, fallbackMs: 10 * 60_000 },
  { lane: 'rollup', id: ROLLUP_LANE_ID, fallbackMs: 60 * 60_000 },
  { lane: 'treasury', id: TREASURY_LANE_ID, fallbackMs: 20 * 60_000 },
  // Matches RECONCILE_LANE_MS (1 day).
  { lane: 'reconcile', id: RECONCILE_LANE_ID, fallbackMs: 24 * 60 * 60_000 },
] as const;

export type LaneHeartbeatName = (typeof LANE_HEARTBEATS)[number]['lane'];

/** Shared ops message for a failed governance-event feed (worker status + health). */
export function treasuryEventFeedError(chains: readonly number[]): string {
  return `treasury event feed failed on chain(s) ${chains.join(', ')}`;
}

export function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

/** Persist the worker's startup self-check outcome for health to report. */
export async function recordIndexerReadiness(
  pool: Pool,
  state: { ready: boolean; reason: string | null; chainId: number | null },
): Promise<void> {
  await beatHeartbeat(pool, {
    id: INDEXER_READINESS_ID,
    note: JSON.stringify({ ...state, checkedAt: new Date().toISOString() }),
  });
}

/** The pass summary the lane persists; only the tally is required. */
export type TreasurySummaryInput = Pick<TreasuryRefreshResult, 'unpricedAssets'> &
  Partial<
    Pick<
      TreasuryRefreshResult,
      | 'candidates'
      | 'written'
      | 'skippedStable'
      | 'skippedUnchangedPrices'
      | 'durationMs'
      | 'intervalMs'
      | 'lastDurationMs'
      | 'skipped'
      | 'targetCycleSeconds'
      | 'budgetPerSecond'
      | 'measuredCycleSeconds'
      | 'cursor'
    >
  > & {
    priceHash?: string | null;
    previousRoundAt?: number | null;
    priceSnapshotAgeSeconds?: number | null;
  };

/** Persist the treasury lane's last pass: the tally health reads plus pacing. */
export async function recordTreasurySummary(
  pool: Pool,
  result: TreasurySummaryInput,
): Promise<void> {
  await beatHeartbeat(pool, {
    id: TREASURY_LANE_ID,
    note: JSON.stringify({
      unpricedAssets: result.unpricedAssets,
      ...(result.priceHash === undefined ? {} : { priceHash: result.priceHash }),
      ...(result.skipped === undefined ? {} : { skipped: result.skipped }),
      ...(result.candidates === undefined ? {} : { candidates: result.candidates }),
      ...(result.written === undefined ? {} : { written: result.written }),
      ...(result.skippedStable === undefined ? {} : { skippedStable: result.skippedStable }),
      ...(result.skippedUnchangedPrices === undefined
        ? {}
        : { skippedUnchangedPrices: result.skippedUnchangedPrices }),
      ...(result.durationMs === undefined ? {} : { durationMs: result.durationMs }),
      ...(result.intervalMs === undefined ? {} : { intervalMs: result.intervalMs }),
      ...(result.lastDurationMs === undefined ? {} : { lastDurationMs: result.lastDurationMs }),
      ...(result.targetCycleSeconds === undefined
        ? {}
        : { targetCycleSeconds: result.targetCycleSeconds }),
      ...(result.budgetPerSecond === undefined ? {} : { budgetPerSecond: result.budgetPerSecond }),
      ...(result.measuredCycleSeconds === undefined
        ? {}
        : { measuredCycleSeconds: result.measuredCycleSeconds }),
      ...(result.cursor === undefined ? {} : { cursor: result.cursor }),
      // Lane state, not a health field: the start time the next pass measures its cycle from.
      ...(result.previousRoundAt === undefined ? {} : { previousRoundAt: result.previousRoundAt }),
      ...(result.priceSnapshotAgeSeconds === undefined
        ? {}
        : { priceSnapshotAgeSeconds: result.priceSnapshotAgeSeconds }),
      checkedAt: new Date().toISOString(),
    }),
  });
}

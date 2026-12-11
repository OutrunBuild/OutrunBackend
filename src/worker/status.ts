import type { StructureLaneResult } from '../lanes/structure.ts';
import { errorMessageOf } from '../redact.ts';

import type { LaneName, LaneStatus, LaneSpec, WorkerFreshness } from './types.ts';

/**
 * The worker's single "derived data is being maintained" signal, written into
 * the worker heartbeat note. A fresh worker beat alone only proves the process
 * is alive; the site must also know that every lane is still completing rounds.
 * A lane is unhealthy when it carries a last error, is stuck in a round past
 * 2x its cadence, never completed a first round past that grace, or has not
 * completed a round past 2x its cadence.
 */
export function workerFreshness(
  lanes: Record<LaneName, LaneStatus>,
  specs: readonly LaneSpec[],
  processStartedAtMs: number | null,
  now = Date.now(),
): WorkerFreshness {
  if (specs.length === 0) return { ok: false, reason: 'lanes not started' };
  for (const spec of specs) {
    const lane = lanes[spec.name];
    if (lane === undefined) {
      return { ok: false, reason: `${spec.name}: missing lane status` };
    }
    if (lane.lastError !== null) {
      return { ok: false, reason: `${spec.name}: ${lane.lastError}` };
    }
    const started = lane.lastStartedAt === null ? null : Date.parse(lane.lastStartedAt);
    const finished = lane.lastFinishedAt === null ? null : Date.parse(lane.lastFinishedAt);
    if (lane.running) {
      if (started === null || !Number.isFinite(started) || now - started > spec.intervalMs * 2) {
        return { ok: false, reason: `${spec.name}: round running past 2x cadence` };
      }
      continue;
    }
    if (finished === null) {
      const graceFrom = processStartedAtMs;
      if (graceFrom === null || now - graceFrom > spec.intervalMs * 2) {
        return { ok: false, reason: `${spec.name}: no completed round` };
      }
      continue;
    }
    if (!Number.isFinite(finished) || now - finished > spec.intervalMs * 2) {
      return { ok: false, reason: `${spec.name}: last round older than 2x cadence` };
    }
  }
  return { ok: true, reason: null };
}

export function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

/**
 * Reconcile results are the lane's own contract (the hook stays `unknown` so
 * tests may inject any shape). A partial round must be visible on the lane
 * status, not buried in the log: health and ops read `lastError`.
 */
export function reconcileOutcome(result: unknown): {
  partial: boolean;
  errors: number;
  skipped: boolean;
} {
  if (typeof result !== 'object' || result === null) {
    return { partial: false, errors: 0, skipped: false };
  }
  const record = result as Record<string, unknown>;
  const errors =
    typeof record.errors === 'number' && Number.isSafeInteger(record.errors) ? record.errors : 0;
  return {
    partial: record.partial === true,
    errors,
    skipped: record.skipped === true,
  };
}

/**
 * The structure lane reports an unready indexer as a result field, not a throw
 * (the hook stays `unknown` like reconcileOutcome). Returns the unready chain
 * ids, or null for any result that carries none.
 */
export function unreadyChains(result: unknown): number[] | null {
  const notReady = (result as StructureLaneResult | null)?.notReady;
  if (notReady === undefined || notReady.length === 0) return null;
  return notReady.map((chain) => chain.chainId);
}

function emptyLaneStatus(): LaneStatus {
  return {
    running: false,
    runs: 0,
    skipped: 0,
    lastStartedAt: null,
    lastFinishedAt: null,
    lastError: null,
  };
}

export function emptyLaneStatuses(): Record<LaneName, LaneStatus> {
  return {
    structure: emptyLaneStatus(),
    price: emptyLaneStatus(),
    rollup: emptyLaneStatus(),
    treasury: emptyLaneStatus(),
    reconcile: emptyLaneStatus(),
  };
}

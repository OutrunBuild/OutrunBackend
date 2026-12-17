import type { Client } from 'pg';
import type { Logger } from 'pino';

import {
  PRICE_LANE_ID,
  ROLLUP_LANE_ID,
  STRUCTURE_LANE_ID,
  WORKER_HEARTBEAT_ID,
  recordIndexerReadiness,
} from '../health/records.ts';
import { beatHeartbeat } from '../ingest/watermark.ts';
import { probeIndexerReadiness, type StructureLaneResult } from '../lanes/structure.ts';
import type { RecomputeServer } from '../recompute.ts';
import { errorMessageOf } from '../redact.ts';

import { ADVISORY_LOCK_KEY } from './constants.ts';
import type {
  LaneName,
  LaneStatus,
  LaneSpec,
  WorkerDeps,
  WorkerFreshness,
  WorkerStatus,
} from './types.ts';

/**
 * The worker's mutable lifecycle state. Helpers that read or write it take this
 * object as their first argument; start/stop/onLockLost stay in runtime.ts with
 * the object they mutate.
 */
export type WorkerRuntime = {
  deps: WorkerDeps;
  log: Logger;
  lanes: Record<LaneName, LaneStatus>;
  timers: Set<NodeJS.Timeout>;
  inFlight: Map<LaneName, Promise<void>>;
  shutdown: AbortController;
  started: boolean;
  lanesRunning: boolean;
  lockClient: Client | null;
  recomputeServer: RecomputeServer | null;
  recomputePort: number | null;
  indexerNotReady: { chainId: number | null; reason: string } | null;
  readinessAttempt: number;
  lockLost: boolean;
  stopPromise: Promise<void> | null;
  processStartedAtMs: number | null;
  laneSpecs: LaneSpec[];
};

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

/** Lanes that persist the generic per-round heartbeat. Treasury and
 *  reconcile write their own richer notes from their lane implementations. */
const LANE_HEARTBEAT_IDS: Partial<Record<LaneName, string>> = {
  structure: STRUCTURE_LANE_ID,
  price: PRICE_LANE_ID,
  rollup: ROLLUP_LANE_ID,
};

export function status(runtime: WorkerRuntime): WorkerStatus {
  return {
    started: runtime.started,
    indexerReady: runtime.indexerNotReady === null && runtime.started,
    indexerNotReady: runtime.indexerNotReady,
    recomputePort: runtime.recomputePort,
    lanes: {
      structure: { ...runtime.lanes.structure },
      price: { ...runtime.lanes.price },
      rollup: { ...runtime.lanes.rollup },
      treasury: { ...runtime.lanes.treasury },
      reconcile: { ...runtime.lanes.reconcile },
    },
  };
}

export async function checkReadiness(runtime: WorkerRuntime): Promise<{
  ready: boolean;
  chainId: number | null;
  reason: string | null;
}> {
  for (const chainId of runtime.deps.config.chains) {
    const endpoint = runtime.deps.config.subgraphUrls[chainId];
    if (endpoint === undefined) {
      return { ready: false, chainId, reason: 'no subgraph endpoint configured' };
    }
    // Deliberately no shutdown signal: start() is not covered by stop(), and
    // a probe cut short by one would turn a shutdown during startup into a
    // failed start.
    const reason = await probeIndexerReadiness(endpoint, runtime.deps.config.graphRequestTimeoutMs);
    if (reason !== null) return { ready: false, chainId, reason };
  }
  return { ready: true, chainId: null, reason: null };
}

export async function persistReadiness(
  runtime: WorkerRuntime,
  state: { ready: boolean; chainId: number | null; reason: string | null },
): Promise<void> {
  try {
    await recordIndexerReadiness(runtime.deps.pool, {
      ready: state.ready,
      reason: state.reason,
      chainId: state.chainId,
    });
  } catch (error) {
    // The readiness record is the only write allowed while not ready; if it
    // fails the worker still refuses to write metrics and health shows an
    // unknown indexer state.
    runtime.log.error({ error: errorMessage(error) }, 'could not record indexer readiness');
  }
}

/**
 * Persist the generic lanes' per-round heartbeat. The worker
 * beat proves the process is alive; this row is what health uses to tell a
 * failed or skipped lane from a healthy one. A heartbeat failure must not
 * fail the round (the data write already happened), so it is logged only.
 */
export async function beatLane(
  runtime: WorkerRuntime,
  spec: LaneSpec,
  lane: LaneStatus,
): Promise<void> {
  const id = LANE_HEARTBEAT_IDS[spec.name];
  if (id === undefined) return;
  try {
    await beatHeartbeat(runtime.deps.pool, {
      id,
      note: JSON.stringify({
        intervalMs: spec.intervalMs,
        runs: lane.runs,
        skipped: lane.skipped,
        lastError: lane.lastError,
        lastStartedAt: lane.lastStartedAt,
        lastFinishedAt: lane.lastFinishedAt,
      }),
    });
  } catch (error) {
    runtime.log.error(
      { lane: spec.name, error: errorMessage(error) },
      'lane heartbeat write failed',
    );
  }
}

/**
 * Serialize the worker heartbeat note. `lanes` is the cross-repo contract the
 * site reads: each lane name maps to its last error or null. The shape is
 * mirrored in contracts/heartbeat-note.json.
 */
export function workerHeartbeatNote(
  freshness: WorkerFreshness,
  lanes: Record<LaneName, string | null>,
): string {
  return JSON.stringify({ ...freshness, lanes });
}

export function beat(runtime: WorkerRuntime): void {
  const freshness = workerFreshness(runtime.lanes, runtime.laneSpecs, runtime.processStartedAtMs);
  const laneErrors = Object.fromEntries(
    runtime.laneSpecs.map((spec) => [spec.name, runtime.lanes[spec.name]?.lastError ?? null]),
  ) as Record<LaneName, string | null>;
  beatHeartbeat(runtime.deps.pool, {
    id: WORKER_HEARTBEAT_ID,
    note: workerHeartbeatNote(freshness, laneErrors),
  }).catch((error: unknown) => {
    runtime.log.error({ error: errorMessage(error) }, 'heartbeat write failed');
  });
}

/**
 * The lock session holds nothing but the lock, so it never writes on its own:
 * a connection that dies without a FIN (a dropped NAT mapping, a host that
 * vanished) would report nothing until the server reclaims the session and
 * another process takes the lock. Asking it for a statement turns that into
 * the same onLockLost path a server-side disconnect takes; the statement's
 * client-side deadline is what keeps that answer on the heartbeat's scale,
 * with TCP keepalive as a second, slower line of defence.
 */
export function probeLock(runtime: WorkerRuntime, onLockLost: (error: Error) => void): void {
  const client = runtime.lockClient;
  if (client === null) return;
  client.query('SELECT 1').catch((error: unknown) => {
    if (runtime.lockClient !== client) return; // the loss is already handled
    onLockLost(error instanceof Error ? error : new Error(errorMessage(error)));
  });
}

export async function releaseLock(runtime: WorkerRuntime): Promise<void> {
  const client = runtime.lockClient;
  runtime.lockClient = null;
  if (client === null) return;
  try {
    await client.query('SELECT pg_advisory_unlock($1)', [ADVISORY_LOCK_KEY]);
  } catch (error) {
    runtime.log.warn(
      { error: errorMessage(error) },
      'advisory unlock failed; session close releases it',
    );
  }
  try {
    await client.end();
  } catch (error) {
    runtime.log.warn({ error: errorMessage(error) }, 'advisory lock session close failed');
  }
}

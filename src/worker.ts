// Worker main loop: one process owns the timed lanes, the startup
// self-check, the heartbeat and the local recompute endpoint.
//
// Discipline encoded here:
//   - a lane never stacks on itself: a tick that fires while the previous round
//     is still running is skipped and counted, not queued;
//   - stop() aborts the shutdown signal first, so an in-flight lane round
//     unwinds at its next checkpoint instead of running to the end of the
//     round; that exit is not a lane failure;
//   - pg_try_advisory_lock on a dedicated session keeps a second process out
//     (it is rejected immediately, never allowed to write concurrently);
//   - the worker heartbeat runs on its own timer, so a long lane round can never
//     make the service look dead; each lane also writes a per-round heartbeat
//     row that health uses for lane-level liveness;
//   - the startup self-check applies the structure lane's own readiness probe;
//     when it fails the worker writes NO metric rows and records the
//     "indexer not ready" state that health reports, retrying with backoff;
//   - the recompute server is mounted with the worker's exact dependency shape.
// The treasury lane's 20-minute pass consumes a cached Chainlink USD snapshot
// (refreshed by the price lane, so the pass itself is zero RPC). The daily
// reconcile lane is supplied by main() through the `reconcile` hook.
import { pathToFileURL } from 'node:url';

import { Client, type Pool } from 'pg';
import type { Logger } from 'pino';

import type { Config } from './config.ts';
import { DB_CONNECTION_TIMEOUT_MS, readDatabaseNowPrecise } from './db.ts';
import {
  PRICE_LANE_ID,
  ROLLUP_LANE_ID,
  STRUCTURE_LANE_ID,
  recordIndexerReadiness,
  treasuryEventFeedError,
  WORKER_HEARTBEAT_ID,
  WORKER_START_ID,
} from './health.ts';
import { dirtyRefKey, type DirtyRow, type DirtyStore } from './ingest/dirty.ts';
import { createSharedWritePacer } from './pacing.ts';
import { openBackfillGateIfReady } from './ingest/gate.ts';
import type { GraphReader, TreasuryEventReader } from './ingest/graph.ts';
import { createHourBucketReader } from './ingest/hour-buckets.ts';
import type { WatermarkStore } from './ingest/watermark.ts';
import { beatHeartbeat } from './ingest/watermark.ts';
import { runPriceLane, type PriceGraphReader } from './lanes/price.ts';
import { RECONCILE_LANE_MS, runReconcile } from './lanes/reconcile.ts';
import { createRollupGraphReader, runRollupLane } from './lanes/rollup.ts';
import {
  probeIndexerReadiness,
  runStructureLane,
  type StructureLanePorts,
  type StructureLaneResult,
} from './lanes/structure.ts';
import {
  createTreasuryLane,
  type TreasuryBalanceReader,
  type TreasuryGovernorReader,
  type TreasuryLane,
  type TreasurySyncResult,
} from './lanes/treasury.ts';
import { logger as defaultLogger } from './logger.ts';
import { errorMessageOf } from './redact.ts';
import {
  buildWhitelistByChain as treasuryWhitelist,
  type TreasuryAsset,
  type TreasuryPriceSnapshot,
} from './metrics/treasury-assets.ts';
import type { UsdSnapshotReader } from './prices/usd-snapshot.ts';
import { createRecomputeServer, RECOMPUTE_PORT, type RecomputeServer } from './recompute.ts';
import { createRuntime } from './runtime.ts';

/** Lane cadences: structure 5 min, price 10 min, rollup 1 h, treasury 20 min. */
export const STRUCTURE_LANE_MS = 5 * 60_000;
export const ROLLUP_LANE_MS = 60 * 60_000;
export const TREASURY_LANE_MS = 20 * 60_000;
/** Frequent enough that a 5-minute lane round can never look like a dead worker. */
export const HEARTBEAT_MS = 30_000;
/**
 * How often the lock session is asked for a statement. The session is otherwise
 * idle, so this probe is what turns a connection that died without a FIN into
 * the same lost-lock path a server-side disconnect takes.
 */
export const LOCK_HEARTBEAT_MS = 30_000;
/**
 * Client-side deadline for every statement on the lock session. Without it a
 * probe landing on a half-open connection waits for the kernel's retransmit
 * budget (minutes), so the probe would not bound detection at all; with it, a
 * session that cannot answer is declared lost on the heartbeat's own scale.
 */
export const LOCK_PROBE_TIMEOUT_MS = 30_000;
/** TCP keepalive delay for the lock session: a second, slower line of defence. */
const LOCK_KEEPALIVE_DELAY_MS = 10_000;
/** Cross-instance mutex: one fixed key for the service. */
export const ADVISORY_LOCK_KEY = 742_119_021;
export const READINESS_RETRY_MS = 5_000;
export const READINESS_RETRY_MAX_MS = 5 * 60_000;
/**
 * dirty(treasury) rows per take. A batch size, not the round's work cap: the
 * drain keeps taking batches until the queue empties or the round's drain
 * budget is spent (rate-limit semantics).
 */
const TREASURY_DIRTY_BATCH = 500;

/**
 * Half the lane period: the dirty drain may use at most this much of a round.
 * The budget covers the drain only — the lane's own scan/valuation phases run
 * outside it — so a slow phase can still overrun the period; the tick is then
 * skipped (never stacked), which is why the drain itself stays bounded.
 */
function dirtyDrainBudgetMs(periodMs: number): number {
  return Math.floor(periodMs / 2);
}

/**
 * How long a shutdown waits for the in-flight lane rounds to unwind. Rounds
 * leave at their next checkpoint once stop() aborts, but a call that cannot be
 * interrupted (an RPC read, a long scan) still bounds that by its own timeout;
 * past the grace the process exits the way a crash would and the lanes replay
 * the interrupted work.
 */
export const SHUTDOWN_GRACE_MS = 30_000;

/**
 * Cap the shutdown wait: true when `stopping` settled inside the grace, false
 * when it did not. `stop()` resolves only once every in-flight round has
 * unwound, so the deadline belongs at the process edge — letting stop() itself
 * give up would release the advisory lock while a lane is still writing.
 */
export async function stopWithinGrace(stopping: Promise<void>, graceMs: number): Promise<boolean> {
  let timer: NodeJS.Timeout | undefined;
  const settled = stopping.then(() => true);
  try {
    return await Promise.race([
      settled,
      new Promise<false>((resolve) => {
        timer = setTimeout(() => resolve(false), graceMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
    // Past the deadline nothing awaits the stop any more: a later failure of
    // its own must not surface as an unhandled rejection while exiting.
    settled.catch(() => {});
  }
}

export type LaneName = 'structure' | 'price' | 'rollup' | 'treasury' | 'reconcile';

/** Lanes that persist the generic per-round heartbeat. Treasury and
 *  reconcile write their own richer notes from their lane implementations. */
const LANE_HEARTBEAT_IDS: Partial<Record<LaneName, string>> = {
  structure: STRUCTURE_LANE_ID,
  price: PRICE_LANE_ID,
  rollup: ROLLUP_LANE_ID,
};

export type LaneStatus = {
  running: boolean;
  runs: number;
  skipped: number;
  lastStartedAt: string | null;
  lastFinishedAt: string | null;
  lastError: string | null;
};

export type WorkerStatus = {
  started: boolean;
  indexerReady: boolean;
  indexerNotReady: { chainId: number | null; reason: string } | null;
  recomputePort: number | null;
  lanes: Record<LaneName, LaneStatus>;
};

export type WorkerDeps = {
  config: Config;
  pool: Pool;
  /** The same collaborators the recompute endpoint uses. */
  structure: {
    reader: GraphReader;
    watermark: WatermarkStore;
    dirty: DirtyStore;
    ports: StructureLanePorts;
  };
  priceReader: PriceGraphReader;
  /**
   * Cached Chainlink USD snapshot. The price lane refreshes it before its round;
   * the treasury lane only reads `treasury.prices`, so that pass stays zero-RPC.
   */
  usdSnapshot?: UsdSnapshotReader;
  treasury: {
    balances: TreasuryBalanceReader;
    governors: TreasuryGovernorReader;
    prices: () => TreasuryPriceSnapshot;
    /**
     * Governance-event feed. Optional so worker tests that
     * only exercise the rotation can omit it.
     */
    events?: TreasuryEventReader;
  };
  logger?: Logger;
  /** Lane cadence overrides; production uses the default cadences. */
  intervals?: Partial<Record<LaneName, number>>;
  heartbeatMs?: number;
  /** Interval between lock-session probes; defaults to LOCK_HEARTBEAT_MS. */
  lockHeartbeatMs?: number;
  /** Client-side deadline for one lock-session statement; defaults to LOCK_PROBE_TIMEOUT_MS. */
  lockProbeTimeoutMs?: number;
  /** First readiness-retry delay; doubles to READINESS_RETRY_MAX_MS. */
  readinessRetryMs?: number;
  /**
   * Daily reconcile lane. main() supplies runReconcile; tests may
   * inject a fake. Without it the slot stays empty and its status is all zeros.
   * The signal is the worker's shutdown: once it aborts, the round must leave
   * at its next checkpoint instead of running to the end of the round.
   */
  reconcile?: (signal: AbortSignal) => Promise<unknown>;
  /** Recompute endpoint port; 0 = ephemeral (tests), false = do not mount. */
  recomputePort?: number | false;
  /**
   * When true, stop() ends the pool. main() passes true; a test passes true
   * only when it owns the pool and expects the worker to close it.
   */
  closePool?: boolean;
  /**
   * Test seam: builds the advisory-lock session. Production omits it and gets a
   * real client with the lock-session timeouts; tests supply one to hold
   * `connect()` open.
   */
  createLockClient?: () => Client;
  /**
   * Called the moment a fatal condition leaves the worker unable to keep its
   * contract (the advisory lock session was lost), before any in-flight
   * round has unwound — with the lock gone, waiting is a write without it. The
   * worker never exits the process itself: a process owner ends it here and
   * leaves the restart to the supervisor. Without `onFatal` the worker only
   * stops, and a round that ignores the shutdown signal runs to its end.
   */
  onFatal?: (error: Error) => void;
};

/** Raised when another process holds the advisory lock. */
export class WorkerBusyError extends Error {
  constructor() {
    super('another worker holds the advisory lock');
    this.name = 'WorkerBusyError';
  }
}

/**
 * EX_CONFIG: a duplicate instance is a deployment/configuration error, not a
 * crash. The supervisor must not auto-restart it; a real crash stays exit 1.
 */
export const WORKER_BUSY_EXIT_CODE = 78;

export function startupExitCode(error: unknown): number {
  return error instanceof WorkerBusyError ? WORKER_BUSY_EXIT_CODE : 1;
}

export type Worker = {
  start(): Promise<WorkerStatus>;
  stop(): Promise<void>;
  status(): WorkerStatus;
};

type LaneSpec = {
  name: LaneName;
  intervalMs: number;
  /**
   * One lane round. It receives the worker's shutdown signal and leaves at
   * its next checkpoint once that aborts.
   */
  run: (signal: AbortSignal) => Promise<unknown>;
  /**
   * True when the runner owns `lastError` (reconcile distinguishes a skipped
   * round from a clean one). The generic success path then leaves it alone.
   */
  managesOwnError?: boolean;
};

export type WorkerFreshness = { ok: boolean; reason: string | null };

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

function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

/**
 * Reconcile results are the lane's own contract (the hook stays `unknown` so
 * tests may inject any shape). A partial round must be visible on the lane
 * status, not buried in the log: health and ops read `lastError`.
 */
function reconcileOutcome(result: unknown): {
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
function unreadyChains(result: unknown): number[] | null {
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

function emptyLaneStatuses(): Record<LaneName, LaneStatus> {
  return {
    structure: emptyLaneStatus(),
    price: emptyLaneStatus(),
    rollup: emptyLaneStatus(),
    treasury: emptyLaneStatus(),
    reconcile: emptyLaneStatus(),
  };
}

/**
 * dirty(treasury) drain: first-sight, settlement, governance-event
 * and backfill-failure rows all land here. Only those verses are re-read — the
 * 20-minute pass itself stays RPC-free — clearing on success and backing off
 * on failure. Batches repeat until the queue empties or the drain budget is
 * spent; each batch settles before the next take because takeDirty does not
 * claim rows, and rows this round already attempted are filtered out: their
 * backoff can elapse mid-drain and re-taking them would spend a second
 * attempt on the same evidence.
 */
async function drainTreasuryDirty(
  pool: Pool,
  lane: Pick<TreasuryLane, 'syncBalancesBatch'>,
  dirty: DirtyStore,
  log: Logger,
  budgetMs: number,
  signal?: AbortSignal,
): Promise<{ retried: number; failed: number }> {
  const startedAt = Date.now();
  const attempted = new Set<string>();
  let retried = 0;
  let failed = 0;
  for (;;) {
    signal?.throwIfAborted();
    const taken = await dirty.takeDirty('treasury', TREASURY_DIRTY_BATCH);
    const rows = taken.filter((row) => !attempted.has(dirtyRefKey(row)));
    if (rows.length > 0) {
      // The read that settles this batch starts after this stamp: anything
      // enqueued later is newer than the snapshot and must survive the clear.
      const settledAt = await readDatabaseNowPrecise(pool);
      // One governor query per chain for the whole batch (the lane batches),
      // then one balance multicall per affected verse. A batch-level failure
      // (subgraph/transport) backs every row off once; it never writes a
      // placeholder, so a retry cannot mask a governor that is not indexed yet.
      const unique = [
        ...new Map(rows.map((row) => [row.verseId.toString(), row.verseId])).values(),
      ];
      let results: Map<string, TreasurySyncResult> | null = null;
      try {
        results = await lane.syncBalancesBatch(unique, {
          retrySealedWithoutGovernor: true,
        });
      } catch (error) {
        const reason = errorMessage(error);
        await dirty.markDirtyFailed(rows, reason);
        for (const row of rows) attempted.add(dirtyRefKey(row));
        failed += rows.length;
        log.warn(
          { rows: rows.length, error: reason },
          'dirty(treasury) batch failed; every row was backed off',
        );
      }
      if (results !== null) {
        // One statement per settlement class instead of one per row: the store
        // batches the VALUES list, and the drain budget pays for every trip.
        const settled: DirtyRow[] = [];
        const failedByReason = new Map<string, DirtyRow[]>();
        for (const row of rows) {
          const result = results.get(row.verseId.toString());
          if (result?.written) {
            settled.push(row);
            retried += 1;
            continue;
          }
          failed += 1;
          const reason =
            result === undefined
              ? 'treasury batch returned no result'
              : result.failedTokens.length > 0
                ? `balance read failed: ${result.failedTokens.join(', ')}`
                : 'treasury sync did not write';
          const group = failedByReason.get(reason);
          if (group === undefined) failedByReason.set(reason, [row]);
          else group.push(row);
        }
        if (settled.length > 0) await dirty.clearDirty(settled, settledAt);
        for (const [reason, group] of failedByReason) {
          for (const row of group) attempted.add(dirtyRefKey(row));
          await dirty.markDirtyFailed(group, reason);
        }
      }
    }
    if (rows.length < TREASURY_DIRTY_BATCH) break;
    if (Date.now() - startedAt >= budgetMs) break;
  }
  if (failed > 0) log.warn({ retried, failed }, 'dirty(treasury) retry round had failures');
  return { retried, failed };
}

export function startWorker(deps: WorkerDeps): Worker {
  const log = deps.logger ?? defaultLogger;
  const lanes = emptyLaneStatuses();
  const timers = new Set<NodeJS.Timeout>();
  const inFlight = new Map<LaneName, Promise<void>>();
  // Cooperative shutdown: stop() aborts this first, so an in-flight lane round
  // unwinds at its next checkpoint instead of running to the end of the round.
  const shutdown = new AbortController();

  let started = false;
  let lanesRunning = false;
  let lockClient: Client | null = null;
  let recomputeServer: RecomputeServer | null = null;
  let recomputePort: number | null = null;
  let indexerNotReady: { chainId: number | null; reason: string } | null = null;
  let readinessAttempt = 0;
  let lockLost = false;
  let stopPromise: Promise<void> | null = null;
  let processStartedAtMs: number | null = null;
  /** Populated before the first beat so the note carries lane freshness. */
  let laneSpecs: LaneSpec[] = [];

  function status(): WorkerStatus {
    return {
      started,
      indexerReady: indexerNotReady === null && started,
      indexerNotReady,
      recomputePort,
      lanes: {
        structure: { ...lanes.structure },
        price: { ...lanes.price },
        rollup: { ...lanes.rollup },
        treasury: { ...lanes.treasury },
        reconcile: { ...lanes.reconcile },
      },
    };
  }

  async function checkReadiness(): Promise<{
    ready: boolean;
    chainId: number | null;
    reason: string | null;
  }> {
    for (const chainId of deps.config.chains) {
      const endpoint = deps.config.subgraphUrls[chainId];
      if (endpoint === undefined) {
        return { ready: false, chainId, reason: 'no subgraph endpoint configured' };
      }
      // Deliberately no shutdown signal: start() is not covered by stop(), and
      // a probe cut short by one would turn a shutdown during startup into a
      // failed start.
      const reason = await probeIndexerReadiness(endpoint, deps.config.graphRequestTimeoutMs);
      if (reason !== null) return { ready: false, chainId, reason };
    }
    return { ready: true, chainId: null, reason: null };
  }

  async function persistReadiness(state: {
    ready: boolean;
    chainId: number | null;
    reason: string | null;
  }): Promise<void> {
    try {
      await recordIndexerReadiness(deps.pool, {
        ready: state.ready,
        reason: state.reason,
        chainId: state.chainId,
      });
    } catch (error) {
      // The readiness record is the only write allowed while not ready; if it
      // fails the worker still refuses to write metrics and health shows an
      // unknown indexer state.
      log.error({ error: errorMessage(error) }, 'could not record indexer readiness');
    }
  }

  /**
   * Persist the generic lanes' per-round heartbeat. The worker
   * beat proves the process is alive; this row is what health uses to tell a
   * failed or skipped lane from a healthy one. A heartbeat failure must not
   * fail the round (the data write already happened), so it is logged only.
   */
  async function beatLane(spec: LaneSpec, lane: LaneStatus): Promise<void> {
    const id = LANE_HEARTBEAT_IDS[spec.name];
    if (id === undefined) return;
    try {
      await beatHeartbeat(deps.pool, {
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
      log.error({ lane: spec.name, error: errorMessage(error) }, 'lane heartbeat write failed');
    }
  }

  function tick(spec: LaneSpec): void {
    const lane = lanes[spec.name];
    if (lane.running) {
      lane.skipped += 1;
      log.warn({ lane: spec.name }, 'lane tick skipped: previous round still running');
      return;
    }
    lane.running = true;
    lane.runs += 1;
    lane.lastStartedAt = new Date().toISOString();
    const round = (async () => {
      try {
        const result = await spec.run(shutdown.signal);
        const notReady = unreadyChains(result);
        if (notReady !== null) {
          // A round that had to skip an unready chain is not a clean round, even
          // when the other chains wrote: it stays on the lane (and so in health)
          // until a round finds every chain ready.
          lane.lastError = `indexer not ready: ${notReady.join(', ')}`;
        } else if (spec.managesOwnError !== true) {
          // A successful round clears a transient failure; without this a single
          // bad read stays visible in status() forever. Reconcile decides for
          // itself (its skipped rounds must preserve the previous partial flag).
          lane.lastError = null;
        }
        log.info({ lane: spec.name, result }, 'lane round finished');
      } catch (error) {
        if (error === shutdown.signal.reason) {
          // The round left at a checkpoint because the worker is stopping. That
          // is not a lane failure: lastError feeds health, which would report
          // the lane failed until its next clean round.
          log.info({ lane: spec.name }, 'lane round aborted by shutdown');
        } else {
          lane.lastError = errorMessage(error);
          log.error({ lane: spec.name, error: lane.lastError }, 'lane round failed');
        }
      } finally {
        lane.lastFinishedAt = new Date().toISOString();
        // Keep `running` true until the heartbeat lands: a tick that fires
        // during this write is a skip, never a second overlapping round.
        await beatLane(spec, lane);
        lane.running = false;
        inFlight.delete(spec.name);
      }
    })();
    inFlight.set(spec.name, round);
  }

  function buildLaneSpecs(whitelist: Record<number, readonly TreasuryAsset[]>): LaneSpec[] {
    const rollupReader = createRollupGraphReader(deps.config);
    const treasuryIntervalMs = deps.intervals?.treasury ?? TREASURY_LANE_MS;
    const structureIntervalMs = deps.intervals?.structure ?? STRUCTURE_LANE_MS;
    const priceIntervalMs = deps.intervals?.price ?? deps.config.priceLaneMs;
    const treasuryLane = createTreasuryLane({
      pool: deps.pool,
      whitelist,
      balances: deps.treasury.balances,
      governors: deps.treasury.governors,
      prices: deps.treasury.prices,
      // The event feed is the only path that re-reads a snapshot already
      // written; without it the lane is first-sight + reconcile only.
      ...(deps.treasury.events === undefined
        ? {}
        : {
            events: {
              reader: deps.treasury.events,
              chains: deps.config.chains,
            },
          }),
      dirty: deps.structure.dirty,
      thresholdBps: deps.config.treasuryRevalueThresholdBps,
      targetCycleSeconds: deps.config.treasuryTargetCycleSeconds,
      // The adaptive interval is reported against the interval this worker
      // actually schedules, not the lane's built-in 20-minute fallback.
      intervalMs: treasuryIntervalMs,
      // Health reports the age of the price snapshot each pass valued with.
      priceSnapshotAgeSeconds: () => deps.usdSnapshot?.ageSeconds() ?? null,
      // The lane outlives one round, and the shutdown signal lives as long as
      // the worker, so both of its passes can leave at their next boundary.
      signal: shutdown.signal,
      pacer: createSharedWritePacer(deps.config.writeRate),
      logger: log,
    });

    const specs: LaneSpec[] = [
      {
        name: 'structure',
        intervalMs: structureIntervalMs,
        run: (signal) =>
          runStructureLane({
            pool: deps.pool,
            config: deps.config,
            chains: deps.config.chains,
            reader: deps.structure.reader,
            watermark: deps.structure.watermark,
            dirty: deps.structure.dirty,
            ports: deps.structure.ports,
            logger: log,
            drainBudgetMs: dirtyDrainBudgetMs(structureIntervalMs),
            signal,
          }),
      },
      {
        name: 'price',
        intervalMs: priceIntervalMs,
        run: async (signal) => {
          // Refresh the cached feed snapshot first: the treasury pass consumes
          // this cache and must not issue feed RPC of its own. A failed read
          // keeps the previous snapshot (the reader logs it).
          await deps.usdSnapshot?.read();
          return runPriceLane({
            pool: deps.pool,
            config: deps.config,
            reader: deps.priceReader,
            dirty: deps.structure.dirty,
            logger: log,
            drainBudgetMs: dirtyDrainBudgetMs(priceIntervalMs),
            signal,
          });
        },
      },
      {
        name: 'rollup',
        intervalMs: deps.intervals?.rollup ?? ROLLUP_LANE_MS,
        run: (signal) =>
          runRollupLane({
            pool: deps.pool,
            config: deps.config,
            reader: rollupReader,
            logger: log,
            signal,
          }),
      },
      {
        name: 'treasury',
        intervalMs: treasuryIntervalMs,
        // The run has two independent halves (event feed, valuation); a feed
        // failure must surface in health as lane.lastError without discarding
        // a completed valuation, so this lane owns its error flag.
        managesOwnError: true,
        run: async (signal) => {
          // Both passes honour the lane's shutdown signal (see pollEvents and
          // refreshValuation); the lane checks here as well so a stopped worker
          // never starts either of them.
          signal.throwIfAborted();
          // Invalidate first (enqueue the verses governance touched), then
          // revalue the stored snapshots, then drain the dirty re-reads.
          const events = await treasuryLane.pollEvents();
          if (events.errorChains.length > 0) {
            lanes.treasury.lastError = treasuryEventFeedError(events.errorChains);
          } else {
            lanes.treasury.lastError = null;
          }
          signal.throwIfAborted();
          const result = await treasuryLane.refreshValuation();
          signal.throwIfAborted();
          const retries = await drainTreasuryDirty(
            deps.pool,
            treasuryLane,
            deps.structure.dirty,
            log,
            dirtyDrainBudgetMs(treasuryIntervalMs),
            signal,
          );
          // The gate is derived state: this tick may have cleared its last
          // blocker, or a CLI may have recorded completion and exited before
          // evaluating it. Re-derive every tick so a closed gate cannot outlive
          // the facts; a failure is reported, never thrown, so the completed
          // valuation and drain tally survive.
          for (const chainId of deps.config.chains) {
            try {
              if ((await openBackfillGateIfReady(deps.pool, chainId)) === 'opened') {
                log.info({ chainId }, 'backfill gate opened');
              }
            } catch (error) {
              log.warn({ chainId, error: errorMessage(error) }, 'backfill gate evaluation failed');
            }
          }
          // The lane persists its own note (unpriced tally, cursor, pacing);
          // health reads those fields from the same heartbeat row.
          return {
            ...result,
            eventsQueued: events.queued,
            eventsFailed: events.errors,
            dirtyRetried: retries.retried,
            dirtyFailed: retries.failed,
          };
        },
      },
    ];
    // The daily reconcile lane is mounted when the caller supplies runReconcile
    // (main() does); no reconcile logic lives in this file.
    if (deps.reconcile !== undefined) {
      const reconcile = deps.reconcile;
      specs.push({
        name: 'reconcile',
        intervalMs: deps.intervals?.reconcile ?? RECONCILE_LANE_MS,
        managesOwnError: true,
        run: async (signal) => {
          const result = await reconcile(signal);
          const outcome = reconcileOutcome(result);
          // A skipped round must not erase the previous round's partial flag:
          // the last real run is still the one ops must act on.
          if (!outcome.skipped) {
            lanes.reconcile.lastError = outcome.partial
              ? `reconcile partial: ${outcome.errors} error(s)`
              : null;
          }
          return result;
        },
      });
    }
    return specs;
  }

  function beat(): void {
    const freshness = workerFreshness(lanes, laneSpecs, processStartedAtMs);
    const laneErrors = Object.fromEntries(
      laneSpecs.map((spec) => [spec.name, lanes[spec.name]?.lastError ?? null]),
    );
    beatHeartbeat(deps.pool, {
      id: WORKER_HEARTBEAT_ID,
      note: JSON.stringify({ ...freshness, lanes: laneErrors }),
    }).catch((error: unknown) => {
      log.error({ error: errorMessage(error) }, 'heartbeat write failed');
    });
  }

  async function startReadyLanes(): Promise<void> {
    if (lanesRunning) return;
    if (recomputeServer === null && deps.recomputePort !== false) {
      const server = createRecomputeServer({
        config: deps.config,
        pool: deps.pool,
        structure: deps.structure,
        priceReader: deps.priceReader,
        logger: log,
      });
      recomputePort = await server.start(
        deps.recomputePort ?? RECOMPUTE_PORT,
        deps.config.recomputeHost,
      );
      recomputeServer = server;
      log.info({ port: recomputePort }, 'recompute endpoint listening');
    }

    // Prime the USD snapshot before any lane tick. Ticks start concurrently and
    // the treasury tick may run first; without this await it would value the
    // first pass against the empty snapshot and leave native assets unpriced
    // until the next 20-minute round. The reader never throws, but an injected
    // one may: a failed prime must not block startup.
    if (deps.usdSnapshot !== undefined) {
      try {
        await deps.usdSnapshot.read();
      } catch (error) {
        log.warn(
          { error: errorMessage(error) },
          'usd snapshot prime failed; lanes start with the previous snapshot',
        );
      }
    }

    const specs = buildLaneSpecs(treasuryWhitelist(deps.config));
    laneSpecs = specs;
    lanesRunning = true;
    beat();
    timers.add(setInterval(beat, deps.heartbeatMs ?? HEARTBEAT_MS));
    for (const spec of specs) {
      timers.add(setInterval(() => tick(spec), spec.intervalMs));
      tick(spec);
    }
  }

  function scheduleReadinessRetry(): void {
    const base = deps.readinessRetryMs ?? READINESS_RETRY_MS;
    const delay = Math.min(READINESS_RETRY_MAX_MS, base * 2 ** readinessAttempt);
    readinessAttempt += 1;
    const timer = setTimeout(() => {
      timers.delete(timer);
      void (async () => {
        if (!started) return;
        const state = await checkReadiness();
        // The probe can take a while (one per chain, each up to the graph
        // deadline); a shutdown may have landed in the meantime. Re-check after
        // the await: a stopped worker must not record readiness, start lanes or
        // schedule another retry — all three would outlive stop().
        if (!started) return;
        indexerNotReady = state.ready
          ? null
          : { chainId: state.chainId, reason: state.reason ?? 'indexer not ready' };
        await persistReadiness(state);
        if (state.ready) {
          readinessAttempt = 0;
          await startReadyLanes();
        } else {
          scheduleReadinessRetry();
        }
      })().catch((error: unknown) => {
        log.error({ error: errorMessage(error) }, 'indexer readiness retry failed');
        if (started) scheduleReadinessRetry();
      });
    }, delay);
    timers.add(timer);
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
  function probeLock(): void {
    const client = lockClient;
    if (client === null) return;
    client.query('SELECT 1').catch((error: unknown) => {
      if (lockClient !== client) return; // the loss is already handled
      onLockLost(error instanceof Error ? error : new Error(errorMessage(error)));
    });
  }

  /**
   * The advisory lock lives and dies with its session. Once that session is
   * gone another process may take the lock at once, so this worker must stop
   * writing. The rounds are aborted, but nothing waits for them: with the lock
   * gone, every moment spent draining is a write without it, and a round that
   * ignores the signal would run to its end. The owner is told at once and
   * decides the exit (main() ends the process); an owner that does not still
   * gets a worker that unwinds to a standstill. Nothing is unlocked or closed
   * here — the session is already gone. Reached from the client's `error`
   * event (a server-side disconnect) and from a failed probe alike.
   */
  function onLockLost(error: Error): void {
    if (lockLost) return; // a dying session can emit more than one error
    lockLost = true;
    log.error({ error: errorMessage(error) }, 'advisory lock session lost; stopping the worker');
    lockClient = null;
    void stop().catch(() => {});
    // The callback runs inside the lock session's `error` event: one that
    // throws would resurface as the uncaught exception this path exists to end.
    try {
      deps.onFatal?.(error);
    } catch (callbackError) {
      log.error({ error: errorMessage(callbackError) }, 'onFatal callback failed');
    }
  }

  async function releaseLock(): Promise<void> {
    const client = lockClient;
    lockClient = null;
    if (client === null) return;
    try {
      await client.query('SELECT pg_advisory_unlock($1)', [ADVISORY_LOCK_KEY]);
    } catch (error) {
      log.warn({ error: errorMessage(error) }, 'advisory unlock failed; session close releases it');
    }
    try {
      await client.end();
    } catch (error) {
      log.warn({ error: errorMessage(error) }, 'advisory lock session close failed');
    }
  }

  async function start(): Promise<WorkerStatus> {
    if (started) return status();

    const client =
      deps.createLockClient?.() ??
      new Client({
        connectionString: deps.config.databaseUrl,
        connectionTimeoutMillis: DB_CONNECTION_TIMEOUT_MS,
        keepAlive: true,
        keepAliveInitialDelayMillis: LOCK_KEEPALIVE_DELAY_MS,
        // Bounds the probe (and the lock/unlock statements) independently of the
        // kernel's retransmit schedule; a slow answer is treated as a lost lock.
        query_timeout: deps.lockProbeTimeoutMs ?? LOCK_PROBE_TIMEOUT_MS,
      });
    // The lock session sits idle for the worker's whole life, so the only way
    // it reports a lost connection is an `error` event, which Node treats as an
    // uncaught exception when nothing listens. Listen from construction on: a
    // session can die while connecting too, and that only fails start().
    client.on('error', (error: Error) => {
      if (lockClient === client) onLockLost(error);
    });
    try {
      await client.connect();
    } catch (error) {
      await client.end().catch(() => {});
      throw error;
    }
    // A stop() that ran while the session was connecting must not be undone by
    // the lock that follows: the worker it stopped would come back to life.
    if (stopPromise !== null) {
      await client.end().catch(() => {});
      return status();
    }
    const acquired = await client.query<{ locked: boolean }>(
      'SELECT pg_try_advisory_lock($1) AS locked',
      [ADVISORY_LOCK_KEY],
    );
    if (acquired.rows[0]?.locked !== true) {
      await client.end().catch(() => {});
      throw new WorkerBusyError();
    }
    // Same window, one statement later: acquiring the lock is itself an await.
    if (stopPromise !== null) {
      // Closing the session releases the advisory lock it just took.
      await client.end().catch(() => {});
      return status();
    }
    lockClient = client;
    started = true;
    processStartedAtMs = Date.now();
    // Process-age anchor for health: a lane that never wrote a heartbeat while
    // this process has been up past 2x its cadence is not "not yet run".
    await beatHeartbeat(deps.pool, { id: WORKER_START_ID }).catch((error: unknown) => {
      log.warn({ error: errorMessage(error) }, 'worker start marker write failed');
    });
    // Probed from the moment the lock is held, not from the first lane tick:
    // a worker that never becomes ready still must notice losing the lock.
    timers.add(setInterval(probeLock, deps.lockHeartbeatMs ?? LOCK_HEARTBEAT_MS));

    const state = await checkReadiness();
    indexerNotReady = state.ready
      ? null
      : { chainId: state.chainId, reason: state.reason ?? 'indexer not ready' };
    await persistReadiness(state);
    if (!started) {
      // stop() raced the self-check; release the lock without starting lanes.
      await releaseLock();
      return status();
    }
    if (!state.ready) {
      log.error(
        { chainId: state.chainId, reason: state.reason, indexerNotReady: true },
        'indexer not ready: worker will not write metrics until the probe passes',
      );
      scheduleReadinessRetry();
      return status();
    }

    try {
      await startReadyLanes();
    } catch (error) {
      await stop();
      throw error;
    }
    return status();
  }

  function stop(): Promise<void> {
    if (stopPromise !== null) return stopPromise;
    stopPromise = (async () => {
      // Abort first: an in-flight round then leaves at its next checkpoint
      // instead of running to the end (a lane round can span its whole
      // period). Each round's own finally still completes before the lock and
      // the pool are released below, so nothing writes after stop() resolves.
      shutdown.abort();
      started = false;
      lanesRunning = false;
      for (const timer of timers) clearInterval(timer);
      timers.clear();
      await Promise.allSettled([...inFlight.values()]);
      if (recomputeServer !== null) {
        const server = recomputeServer;
        recomputeServer = null;
        try {
          await server.close();
        } catch (error) {
          log.warn({ error: errorMessage(error) }, 'recompute endpoint close failed');
        }
        recomputePort = null;
      }
      // End the pool before releasing the lock: the advisory lock keeps a
      // second process from writing concurrently, and pg-pool's end() is the
      // write barrier — it rejects statements issued after it and resolves
      // only once already-dispatched ones settle. A /recompute run abandoned
      // by its timeout is not waited for by stop(), so without this order its
      // last in-flight statements could commit after the lock is gone.
      if (deps.closePool === true) await deps.pool.end();
      await releaseLock();
    })();
    return stopPromise;
  }

  return { start, stop, status };
}

async function main(): Promise<void> {
  const runtime = createRuntime();
  const worker = startWorker({
    ...runtime,
    closePool: true,
    onFatal: (error) => {
      defaultLogger.error(
        { error: errorMessage(error) },
        'exiting at once: nothing may write without the advisory lock; ' +
          'the process supervisor restarts the worker',
      );
      // No drain and no grace: the lock is already gone (see onFatal's contract).
      process.exit(1);
    },
    // The daily reconcile lane reuses the structure lane's Graph reader/RPC
    // ports, the treasury lane's governor resolver, and the same subgraph
    // endpoint for the 25h bucket repair: no new external surface.
    reconcile: (signal) =>
      runReconcile({
        pool: runtime.pool,
        config: runtime.config,
        reader: runtime.structure.reader,
        hourBuckets: createHourBucketReader(runtime.config),
        ports: runtime.structure.ports,
        dirty: runtime.structure.dirty,
        governors: runtime.treasury.governors,
        logger: defaultLogger,
        signal,
      }),
  });

  // stop() returns once every in-flight round has unwound; the grace keeps a
  // round stuck in a call that cannot be interrupted from pinning the exit.
  const exitAfterStop = (code: number): void => {
    void stopWithinGrace(worker.stop(), SHUTDOWN_GRACE_MS).then(
      (stopped) => {
        if (!stopped) {
          const stillRunning = Object.entries(worker.status().lanes)
            .filter(([, lane]) => lane.running)
            .map(([name]) => name);
          defaultLogger.error(
            { graceMs: SHUTDOWN_GRACE_MS, lanes: stillRunning },
            'shutdown grace exceeded; exiting with lane rounds still in flight',
          );
        }
        process.exit(stopped ? code : 1);
      },
      (error: unknown) => {
        defaultLogger.error({ error: errorMessage(error) }, 'worker stop failed');
        process.exit(1);
      },
    );
  };

  const shutdown = (signal: string): void => {
    defaultLogger.info({ signal }, 'shutting down worker');
    exitAfterStop(0);
  };
  process.once('SIGINT', () => shutdown('SIGINT'));
  process.once('SIGTERM', () => shutdown('SIGTERM'));

  try {
    const state = await worker.start();
    defaultLogger.info(state, 'worker started');
  } catch (error) {
    defaultLogger.error({ error: errorMessage(error) }, 'worker failed to start');
    await worker.stop();
    process.exitCode = 1;
  }
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  // createRuntime/startWorker throw before main's own try: without this catch a
  // startup failure is only an unhandled rejection — no structured log, and
  // exit code 0 under --unhandled-rejections=warn.
  main().catch((error: unknown) => {
    defaultLogger.error(
      { error: errorMessage(error) },
      error instanceof WorkerBusyError
        ? 'worker not started: another instance holds the advisory lock'
        : 'worker failed to start',
    );
    process.exitCode = startupExitCode(error);
  });
}

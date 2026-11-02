// Worker main loop (spec §8): one process owns the timed lanes, the startup
// self-check, the heartbeat and the local recompute endpoint.
//
// Discipline encoded here:
//   - a lane never stacks on itself: a tick that fires while the previous round
//     is still running is skipped and counted, not queued;
//   - pg_try_advisory_lock on a dedicated session keeps a second process out
//     (it is rejected immediately, never allowed to write concurrently);
//   - the heartbeat runs on its own timer, so a long lane round can never make
//     the service look dead;
//   - the startup self-check applies the structure lane's own readiness probe;
//     when it fails the worker writes NO metric rows and records the
//     "indexer not ready" state that health reports, retrying with backoff;
//   - the recompute server is mounted with Task 10's exact dependency shape.
// The treasury lane's 20-minute pass consumes a cached Chainlink USD snapshot
// (refreshed by the price lane, so the pass itself is zero RPC). The daily
// reconcile lane is supplied by main() through the `reconcile` hook.
import { pathToFileURL } from 'node:url';

import { Client, type Pool } from 'pg';
import type { Logger } from 'pino';

import type { Config } from './config.ts';
import {
  recordIndexerReadiness,
  recordTreasurySummary,
  WORKER_HEARTBEAT_ID,
} from './health.ts';
import type { DirtyStore } from './ingest/dirty.ts';
import type { GraphReader } from './ingest/graph.ts';
import type { WatermarkStore } from './ingest/watermark.ts';
import { beatHeartbeat } from './ingest/watermark.ts';
import { runPriceLane, type PriceGraphReader } from './lanes/price.ts';
import { RECONCILE_LANE_MS, runReconcile } from './lanes/reconcile.ts';
import { createRollupGraphReader, runRollupLane } from './lanes/rollup.ts';
import { probeIndexerReadiness, runStructureLane, type StructureLanePorts } from './lanes/structure.ts';
import {
  createTreasuryLane,
  type TreasuryBalanceReader,
  type TreasuryGovernorReader,
  type TreasuryLane,
} from './lanes/treasury.ts';
import { logger as defaultLogger } from './logger.ts';
import { errorMessageOf } from './redact.ts';
import { buildWhitelist, type TreasuryAsset, type TreasuryPriceSnapshot } from './metrics/treasury-assets.ts';
import type { UsdSnapshotReader } from './prices/usd-snapshot.ts';
import { createRecomputeServer, type RecomputeServer } from './recompute.ts';
import { createRuntime } from './runtime.ts';

/** Spec §8.1 cadences: structure 5 min, price 10 min, rollup 1 h, treasury 20 min. */
export const STRUCTURE_LANE_MS = 5 * 60_000;
export const ROLLUP_LANE_MS = 60 * 60_000;
export const TREASURY_LANE_MS = 20 * 60_000;
/** Task 16's daily reconcile lane mounts on this cadence. */
export { RECONCILE_LANE_MS };
/** Frequent enough that a 5-minute lane round can never look like a dead worker. */
export const HEARTBEAT_MS = 30_000;
/** Spec §8.3: cross-instance mutex, one fixed key for the service. */
export const ADVISORY_LOCK_KEY = 742_119_021;
export const READINESS_RETRY_MS = 5_000;
export const READINESS_RETRY_MAX_MS = 5 * 60_000;
/** dirty(treasury) rows retried per treasury tick (backfill enqueues them). */
const TREASURY_DIRTY_LIMIT = 500;

export type LaneName = 'structure' | 'price' | 'rollup' | 'treasury' | 'reconcile';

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
  /** The same collaborators the recompute endpoint uses (Task 10). */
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
  };
  logger?: Logger;
  /** Lane cadence overrides; production uses the spec cadences. */
  intervals?: Partial<Record<LaneName, number>>;
  heartbeatMs?: number;
  /** First readiness-retry delay; doubles to READINESS_RETRY_MAX_MS. */
  readinessRetryMs?: number;
  /**
   * Daily reconcile lane (Task 16). main() supplies runReconcile; tests may
   * inject a fake. Without it the slot stays empty and its status is all zeros.
   */
  reconcile?: () => Promise<unknown>;
  /** Recompute endpoint port; 0 = ephemeral (tests), false = do not mount. */
  recomputePort?: number | false;
  /** main() passes true; tests own their pool and pass false/omit. */
  closePool?: boolean;
};

/** Raised when another process holds the advisory lock. */
export class WorkerBusyError extends Error {
  constructor() {
    super('another worker holds the advisory lock');
    this.name = 'WorkerBusyError';
  }
}

export type Worker = {
  start(): Promise<WorkerStatus>;
  stop(): Promise<void>;
  status(): WorkerStatus;
};

type LaneSpec = {
  name: LaneName;
  intervalMs: number;
  run: () => Promise<unknown>;
  /**
   * True when the runner owns `lastError` (reconcile distinguishes a skipped
   * round from a clean one). The generic success path then leaves it alone.
   */
  managesOwnError?: boolean;
};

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

function treasuryWhitelist(config: Config): Record<number, readonly TreasuryAsset[]> {
  const out: Record<number, readonly TreasuryAsset[]> = {};
  for (const chainId of config.chains) {
    out[chainId] = buildWhitelist(chainId, config.treasuryWhitelist[chainId] ?? []);
  }
  return out;
}

/**
 * dirty(treasury) drain (spec §8.1): backfill queues the verses whose balance
 * read was incomplete. Only those verses are re-read — the 20-minute pass
 * itself stays RPC-free — clearing on success and backing off on failure.
 */
async function drainTreasuryDirty(
  lane: Pick<TreasuryLane, 'syncBalances'>,
  dirty: DirtyStore,
  log: Logger,
): Promise<{ retried: number; failed: number }> {
  const rows = await dirty.takeDirty('treasury', TREASURY_DIRTY_LIMIT);
  let retried = 0;
  let failed = 0;
  for (const row of rows) {
    try {
      const result = await lane.syncBalances(row.verseId);
      if (result.written) {
        await dirty.clearDirty([row]);
        retried += 1;
        continue;
      }
      failed += 1;
      const reason =
        result.failedTokens.length > 0
          ? `balance read failed: ${result.failedTokens.join(', ')}`
          : 'treasury sync did not write';
      await dirty.markDirtyFailed([row], reason);
    } catch (error) {
      failed += 1;
      await dirty.markDirtyFailed([row], errorMessage(error));
    }
  }
  if (failed > 0) log.warn({ retried, failed }, 'dirty(treasury) retry round had failures');
  return { retried, failed };
}

export function startWorker(deps: WorkerDeps): Worker {
  const log = deps.logger ?? defaultLogger;
  const lanes = emptyLaneStatuses();
  const timers = new Set<NodeJS.Timeout>();
  const inFlight = new Map<LaneName, Promise<void>>();

  let started = false;
  let lanesRunning = false;
  let lockClient: Client | null = null;
  let recomputeServer: RecomputeServer | null = null;
  let recomputePort: number | null = null;
  let indexerNotReady: { chainId: number | null; reason: string } | null = null;
  let readinessAttempt = 0;
  let stopPromise: Promise<void> | null = null;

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
      const reason = await probeIndexerReadiness(endpoint);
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
        const result = await spec.run();
        // A successful round clears a transient failure; without this a single
        // bad read stays visible in status() forever. Reconcile decides for
        // itself (its skipped rounds must preserve the previous partial flag).
        if (spec.managesOwnError !== true) lane.lastError = null;
        log.info({ lane: spec.name, result }, 'lane round finished');
      } catch (error) {
        lane.lastError = errorMessage(error);
        log.error({ lane: spec.name, error: lane.lastError }, 'lane round failed');
      } finally {
        lane.running = false;
        lane.lastFinishedAt = new Date().toISOString();
        inFlight.delete(spec.name);
      }
    })();
    inFlight.set(spec.name, round);
  }

  function buildLaneSpecs(whitelist: Record<number, readonly TreasuryAsset[]>): LaneSpec[] {
    const rollupReader = createRollupGraphReader(deps.config);
    const treasuryIntervalMs = deps.intervals?.treasury ?? TREASURY_LANE_MS;
    const treasuryLane = createTreasuryLane({
      pool: deps.pool,
      whitelist,
      balances: deps.treasury.balances,
      governors: deps.treasury.governors,
      prices: deps.treasury.prices,
      thresholdBps: deps.config.treasuryRevalueThresholdBps,
      // The adaptive interval is reported against the interval this worker
      // actually schedules, not the lane's built-in 20-minute fallback.
      intervalMs: treasuryIntervalMs,
      logger: log,
    });

    const specs: LaneSpec[] = [
      {
        name: 'structure',
        intervalMs: deps.intervals?.structure ?? STRUCTURE_LANE_MS,
        run: () =>
          runStructureLane({
            pool: deps.pool,
            config: deps.config,
            reader: deps.structure.reader,
            watermark: deps.structure.watermark,
            dirty: deps.structure.dirty,
            ports: deps.structure.ports,
            logger: log,
          }),
      },
      {
        name: 'price',
        intervalMs: deps.intervals?.price ?? deps.config.priceLaneMs,
        run: async () => {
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
          });
        },
      },
      {
        name: 'rollup',
        intervalMs: deps.intervals?.rollup ?? ROLLUP_LANE_MS,
        run: () => runRollupLane({ pool: deps.pool, config: deps.config, reader: rollupReader, logger: log }),
      },
      {
        name: 'treasury',
        intervalMs: treasuryIntervalMs,
        run: async () => {
          const result = await treasuryLane.refreshValuation();
          const retries = await drainTreasuryDirty(treasuryLane, deps.structure.dirty, log);
          // Health reads the unpriced tally from this record (T9's return value).
          try {
            await recordTreasurySummary(deps.pool, result);
          } catch (error) {
            log.warn({ error: errorMessage(error) }, 'could not record the treasury lane summary');
          }
          return { ...result, dirtyRetried: retries.retried, dirtyFailed: retries.failed };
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
        run: async () => {
          const result = await reconcile();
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
    beatHeartbeat(deps.pool, { id: WORKER_HEARTBEAT_ID }).catch((error: unknown) => {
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
      recomputePort = await server.start(deps.recomputePort ?? deps.config.recomputePort);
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

    const client = new Client({ connectionString: deps.config.databaseUrl });
    try {
      await client.connect();
    } catch (error) {
      await client.end().catch(() => {});
      throw error;
    }
    const acquired = await client.query<{ locked: boolean }>(
      'SELECT pg_try_advisory_lock($1) AS locked',
      [ADVISORY_LOCK_KEY],
    );
    if (acquired.rows[0]?.locked !== true) {
      await client.end().catch(() => {});
      throw new WorkerBusyError();
    }
    lockClient = client;
    started = true;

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
      await releaseLock();
      if (deps.closePool === true) await deps.pool.end();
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
    // The daily reconcile lane reuses the structure lane's Graph reader/RPC
    // ports and the treasury lane's governor resolver: no new external surface.
    reconcile: () =>
      runReconcile({
        pool: runtime.pool,
        config: runtime.config,
        reader: runtime.structure.reader,
        ports: runtime.structure.ports,
        dirty: runtime.structure.dirty,
        governors: runtime.treasury.governors,
        logger: defaultLogger,
      }),
  });

  const shutdown = (signal: string): void => {
    defaultLogger.info({ signal }, 'shutting down worker');
    void worker.stop().finally(() => {
      process.exit(0);
    });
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
  void main();
}

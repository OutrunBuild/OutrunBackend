import type { Client, Pool } from 'pg';
import type { Logger } from 'pino';

import type { Config } from '../config.ts';
import type { DirtyStore } from '../ingest/dirty.ts';
import type { GraphReader, TreasuryEventReader } from '../ingest/graph.ts';
import type { WatermarkStore } from '../ingest/watermark.ts';
import type { CandleGraphReader } from '../lanes/candle.ts';
import type { PriceGraphReader } from '../lanes/price.ts';
import type { StructureLanePorts } from '../lanes/structure.ts';
import type { TreasuryBalanceReader, TreasuryGovernorReader } from '../lanes/treasury.ts';
import type { TreasuryPriceSnapshot } from '../metrics/treasury-assets.ts';
import type { UsdSnapshotReader } from '../prices/usd-snapshot.ts';

export type LaneName = 'structure' | 'price' | 'rollup' | 'treasury' | 'reconcile' | 'candle';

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
  /** Optional candle subgraph reader override (tests inject fakes; production uses createCandleGraphReader). */
  candleReader?: CandleGraphReader;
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

export type Worker = {
  start(): Promise<WorkerStatus>;
  stop(): Promise<void>;
  status(): WorkerStatus;
};

export type LaneSpec = {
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

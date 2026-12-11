// Worker main loop contract:
//   - startup self-check: an indexer that is not ready means ZERO metric writes
//     (no verse_metrics/sync_state/dirty, no heartbeat), only the readiness
//     record health reports;
//   - pg_try_advisory_lock keeps a second process out (it is rejected, not queued);
//   - a lane never stacks on itself: a tick during a running round is skipped
//     and counted;
//   - the heartbeat keeps beating while a lane is still working;
//   - the recompute server is mounted with the worker's exact dependency shape;
//   - the treasury lane gets its price snapshot injected (zero RPC revalue) and
//     its unpriced tally reaches health.
// The graph readiness probe is real HTTP against a fake indexer; the lanes run
// with a fake reader/ports so no outbound network is touched.
import { createServer, type Server } from 'node:http';
import { fileURLToPath } from 'node:url';

import { pino, type Logger } from 'pino';
import { Client, Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import {
  createPublicClient,
  custom,
  defineChain,
  encodeAbiParameters,
  toFunctionSelector,
  type Address,
  type Hex,
} from 'viem';

import { loadConfig, type Config } from '../src/config.ts';
import { STRUCTURE_LANE_ID, health } from '../src/health.ts';
import { createDirtyStore, type DirtyStore } from '../src/ingest/dirty.ts';
import type { GraphReader, VersePage } from '../src/ingest/graph.ts';
import { createWatermarkStore } from '../src/ingest/watermark.ts';
import type { PriceGraphReader } from '../src/lanes/price.ts';
import type { StructureLanePorts } from '../src/lanes/structure.ts';
import type { TreasuryBalanceReader, TreasuryGovernorReader } from '../src/lanes/treasury.ts';
import { USD_SCALE, type TreasuryPriceSnapshot } from '../src/metrics/treasury-assets.ts';
import {
  createUsdSnapshotReader,
  toTreasuryPriceSnapshot,
  type UsdSnapshotReader,
} from '../src/prices/usd-snapshot.ts';
import {
  ADVISORY_LOCK_KEY,
  startWorker,
  stopWithinGrace,
  WorkerBusyError,
  type WorkerDeps,
} from '../src/worker.ts';

const CHAIN_A = 421614;
const GOVERNOR = '0x00000000000000000000000000000000000000e0' as Address;
const FEED_CHAIN = 11_155_111;
const FEED = '0x694AA1769357215DE4FAC081bf1f309aDC325306' as Address;
const DECIMALS_SELECTOR = toFunctionSelector('function decimals() view returns (uint8)');
const ROUND_SELECTOR = toFunctionSelector(
  'function latestRoundData() view returns (uint80, int256, uint256, uint256, uint80)',
);
const silentLogger = pino({ enabled: false });
const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

// ---------------------------------------------------------------------------
// Fake indexer: only the readiness probe is answered (all lane data is fake).
// ---------------------------------------------------------------------------

class FakeIndexer {
  url: string;
  mode: 'ready' | 'error' = 'ready';
  /** Holds a readiness answer back, so a shutdown can land while it is in flight. */
  probeDelayMs = 0;

  private readonly server: Server;

  private constructor(server: Server, url: string) {
    this.server = server;
    this.url = url;
  }

  static async start(): Promise<FakeIndexer> {
    let indexer: FakeIndexer | undefined;
    const server: Server = createServer((req, res) => {
      const target = indexer;
      const chunks: Buffer[] = [];
      req.on('data', (chunk: Buffer) => chunks.push(chunk));
      req.on('end', () => {
        const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as { query: string };
        res.setHeader('content-type', 'application/json');
        if (body.query.includes('IndexerReadiness')) {
          if (target?.mode === 'error') {
            res.end(
              JSON.stringify({
                errors: [{ message: 'Cannot query field `lastActivityAt` on type `Verse`' }],
              }),
            );
            return;
          }
          const answer = JSON.stringify({ data: { verses: [{ lastActivityAt: '1700000000' }] } });
          const delayMs = target?.probeDelayMs ?? 0;
          if (delayMs > 0) {
            setTimeout(() => {
              if (!res.destroyed) res.end(answer);
            }, delayMs);
            return;
          }
          res.end(answer);
          return;
        }
        // Every other lane document reads an empty dataset.
        res.end(JSON.stringify({ data: {} }));
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (address === null || typeof address === 'string') {
      throw new Error('fake indexer did not return an ephemeral port');
    }
    indexer = new FakeIndexer(server, `http://127.0.0.1:${address.port}/graphql`);
    return indexer;
  }

  async close(): Promise<void> {
    await new Promise<void>((resolve, reject) =>
      this.server.close((error) => (error === undefined ? resolve() : reject(error))),
    );
  }
}

// ---------------------------------------------------------------------------
// Fake lane collaborators
// ---------------------------------------------------------------------------

const idleReader: GraphReader = {
  async *fetchChangedVerses(): AsyncGenerator<VersePage, void, unknown> {},
  async fetchVersesByIds() {
    return { verses: [], headBlock: 0n };
  },
};

const idlePriceReader: PriceGraphReader = {
  async fetchHourBuckets() {
    return [];
  },
  async fetchMainPools() {
    return new Map();
  },
};

function idleTreasury(): WorkerDeps['treasury'] {
  const balances: TreasuryBalanceReader = {
    async readBalances() {
      return new Map<string, bigint | null>();
    },
  };
  const governors: TreasuryGovernorReader = {
    async resolveGovernor() {
      return null;
    },
    async resolveGovernors() {
      return { resolved: new Map(), failed: 0 };
    },
  };
  return { balances, governors, prices: () => ({}) };
}

type FakeFeed = {
  reader: UsdSnapshotReader;
  decimalsCalls: number;
  roundCalls: number;
};

/**
 * A real snapshot reader over a fake viem transport. Call counters prove the
 * treasury pass never touches the feed; the optional delay exercises the
 * startup race between the first price tick and the first treasury pass.
 */
function createFakeFeed(
  options: { answer?: bigint; readDelayMs?: number; ttlMs?: number } = {},
): FakeFeed {
  const state: FakeFeed = {
    reader: undefined as unknown as UsdSnapshotReader,
    decimalsCalls: 0,
    roundCalls: 0,
  };
  const answer = options.answer ?? 2_000n * USD_SCALE;
  const readDelayMs = options.readDelayMs ?? 0;
  const updatedAt = BigInt(Math.floor(Date.now() / 1_000) - 60);
  const client = createPublicClient({
    chain: defineChain({
      id: FEED_CHAIN,
      name: 'ethereum-sepolia',
      nativeCurrency: { name: 'Ether', symbol: 'ETH', decimals: 18 },
      rpcUrls: { default: { http: ['http://127.0.0.1:1'] } },
    }),
    transport: custom(
      {
        async request({ method, params }) {
          if (method !== 'eth_call') throw new Error(`unexpected method ${method}`);
          if (readDelayMs > 0) await new Promise((resolve) => setTimeout(resolve, readDelayMs));
          const data = (params as [{ data: Hex }])[0].data;
          const selector = data.slice(0, 10);
          if (selector === DECIMALS_SELECTOR) {
            state.decimalsCalls += 1;
            return encodeAbiParameters([{ type: 'uint8' }], [8]);
          }
          if (selector === ROUND_SELECTOR) {
            state.roundCalls += 1;
            return encodeAbiParameters(
              [
                { type: 'uint80' },
                { type: 'int256' },
                { type: 'uint256' },
                { type: 'uint256' },
                { type: 'uint80' },
              ],
              [1n, answer, 0n, updatedAt, 1n],
            );
          }
          throw new Error(`unexpected selector ${selector}`);
        },
      },
      // No viem retries: the counter must reflect the reader's own reads.
      { retryCount: 0 },
    ),
  });
  state.reader = createUsdSnapshotReader({
    client,
    nativeUsdFeed: FEED,
    ttlMs: options.ttlMs ?? 600_000,
    logger: silentLogger,
  });
  return state;
}

type SlowPorts = {
  ports: StructureLanePorts;
  maxConcurrency: number;
  calls: number;
};

/** readThresholds blocks until the gate opens; concurrency is recorded. */
function createSlowPorts(gate: Promise<void>): SlowPorts {
  let active = 0;
  const state: SlowPorts = {
    maxConcurrency: 0,
    calls: 0,
    ports: {
      async readThresholds() {
        state.calls += 1;
        active += 1;
        state.maxConcurrency = Math.max(state.maxConcurrency, active);
        try {
          await gate;
          return new Map<string, bigint | null>();
        } finally {
          active -= 1;
        }
      },
      async readTotalSupplies() {
        return new Map<string, bigint | null>();
      },
      async readUAssetDecimals() {
        return new Map<string, number | null>();
      },
    },
  };
  return state;
}

function createGate(): { promise: Promise<void>; release: () => void } {
  let release: () => void = () => {};
  const promise = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { promise, release };
}

async function waitFor(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 2_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error('condition not reached before the deadline');
}

type CapturedLog = Record<string, unknown> & { msg: string };

/** Records the worker's log lines so a swallowed failure can be observed. */
function capturingLogger(level: string): { logger: Logger; logs: CapturedLog[] } {
  const logs: CapturedLog[] = [];
  const logger = pino(
    { level },
    {
      write(line: string) {
        logs.push(JSON.parse(line) as CapturedLog);
      },
    },
  );
  return { logger, logs };
}

/**
 * Wraps the real pool but rejects the service_heartbeat upsert carrying `id`,
 * so the swallowed heartbeat paths can be exercised. Everything else (lane
 * reads, dirty, other heartbeat ids) passes through.
 */
function poolRejectingHeartbeat(real: Pool, id: string): Pool {
  return new Proxy(real, {
    get(target, property, receiver) {
      if (property === 'query') {
        return (text: string, params?: unknown[]) => {
          if (text.includes('INSERT INTO service_heartbeat') && params?.[0] === id) {
            return Promise.reject(new Error(`synthetic ${id} heartbeat failure`));
          }
          return target.query(text, params as unknown[]);
        };
      }
      return Reflect.get(target, property, receiver) as unknown;
    },
  });
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe.skipIf(!databaseUrl)('worker main loop', () => {
  let pool: Pool;
  let indexer: FakeIndexer;
  let config: Config;

  beforeAll(async () => {
    pool = new Pool({ connectionString: databaseUrl });
    indexer = await FakeIndexer.start();
    config = loadConfig({
      DATABASE_URL: databaseUrl,
      RECOMPUTE_TOKEN: 'worker-test-token',
      SUBGRAPH_URL_421614: indexer.url,
      SUBGRAPH_URL_84532: indexer.url,
      SUBGRAPH_URL_11155111: indexer.url,
    });
    await runner({
      databaseUrl,
      dir: fileURLToPath(new URL('../migrations', import.meta.url)),
      direction: 'up',
      migrationsTable: 'pgmigrations',
      advisoryLockMode: 'wait',
      log: () => {},
    });
  });

  beforeEach(async () => {
    indexer.mode = 'ready';
    // Same set as the rollup suite: the rollup lane persists volume buckets and
    // its APR failure counter, which would otherwise outlive a test and flip
    // the next test's health verdict.
    await pool.query(
      `TRUNCATE verse_metrics, verse_totals, verse_volume_hour, hour_bucket_state, sync_state,
                threshold_state, dirty, service_heartbeat, rollup_apr_state`,
    );
  });

  afterAll(async () => {
    await indexer.close();
    await pool.end();
  });

  function baseDeps(overrides: Partial<WorkerDeps> = {}): WorkerDeps {
    return {
      config,
      pool,
      structure: {
        reader: idleReader,
        watermark: createWatermarkStore(pool),
        dirty: createDirtyStore(pool),
        ports: {
          async readThresholds() {
            return new Map<string, bigint | null>();
          },
          async readTotalSupplies() {
            return new Map<string, bigint | null>();
          },
          async readUAssetDecimals() {
            return new Map<string, number | null>();
          },
        },
      },
      priceReader: idlePriceReader,
      treasury: idleTreasury(),
      logger: silentLogger,
      recomputePort: false,
      intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 3_600_000 },
      heartbeatMs: 3_600_000,
      ...overrides,
    };
  }

  /** Reads every whitelisted balance as zero behind a governor: syncBalances writes. */
  function drainingTreasury(): WorkerDeps['treasury'] {
    return {
      balances: {
        async readBalances(_chainId, _holder, tokens) {
          const out = new Map<string, bigint | null>();
          for (const token of tokens) out.set(token.address.toLowerCase(), 0n);
          return out;
        },
      },
      governors: {
        async resolveGovernor() {
          return GOVERNOR;
        },
        async resolveGovernors(_chainId, verseIds) {
          return {
            resolved: new Map(verseIds.map((verseId) => [verseId.toString(), GOVERNOR])),
            failed: 0,
          };
        },
      },
      prices: () => ({}),
    };
  }

  /** One verse + a treasury retry, as a CLI run that closed the gate leaves them. */
  async function seedClosedGateRetry(cursor: string): Promise<void> {
    await pool.query(
      `INSERT INTO sync_state
         (chain_id, backfill_done, last_activity_ts, last_activity_verse,
          scanned_through_ts, scanned_through_block, updated_at, backfill_cursor)
       VALUES ($1, false, 1000000, '1', 1000000, 900, now(), $2::jsonb)`,
      [CHAIN_A, cursor],
    );
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('1', $1, 'locked')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids)
       VALUES ('1', 'UUSD', false, ARRAY[$1::int])`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, '1', 'treasury', 0, now())`,
      [CHAIN_A],
    );
  }

  it('takes no lock and starts nothing when stop() lands while the lock session is connecting', async () => {
    const gate = createGate();
    const client = new Client({ connectionString: databaseUrl });
    const realConnect = client.connect.bind(client);
    // Hold the session open: the shutdown below lands inside start()'s await.
    client.connect = async () => {
      await gate.promise;
      return realConnect();
    };
    const worker = startWorker(baseDeps({ createLockClient: () => client }));
    try {
      const starting = worker.start();
      await new Promise((resolve) => setTimeout(resolve, 50));
      await worker.stop();
      expect(worker.status().started).toBe(false);
      gate.release();
      await starting.catch(() => undefined);
      await new Promise((resolve) => setTimeout(resolve, 400));
      // The stopped worker must not come back to life through the lock that was
      // already on its way in.
      expect(worker.status().started).toBe(false);
      expect(Object.values(worker.status().lanes).map((lane) => lane.runs)).toEqual([
        0, 0, 0, 0, 0,
      ]);
      const holders = await pool.query(
        `SELECT 1 FROM pg_locks
          WHERE locktype = 'advisory' AND classid = 0 AND objid = $1 AND objsubid = 1 AND granted
            AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
        [ADVISORY_LOCK_KEY],
      );
      expect(holders.rows).toHaveLength(0);
    } finally {
      gate.release();
      await worker.stop();
      await client.end().catch(() => {});
    }
  }, 15_000);

  it('starts nothing from a readiness retry that was in flight when stop() ran', async () => {
    indexer.mode = 'error';
    // Long enough that the first retry is still ahead when the delay is armed.
    const worker = startWorker(baseDeps({ readinessRetryMs: 200 }));
    try {
      const status = await worker.start();
      expect(status.indexerReady).toBe(false);
      // The retry now in flight will answer "ready", but only after the stop.
      indexer.mode = 'ready';
      indexer.probeDelayMs = 300;
      await new Promise((resolve) => setTimeout(resolve, 250));
      await worker.stop();
      // Past the delayed answer (three chains are probed in sequence): a stopped
      // worker may start nothing and write nothing.
      await new Promise((resolve) => setTimeout(resolve, 1_200));
      expect(worker.status().started).toBe(false);
      expect(Object.values(worker.status().lanes).map((lane) => lane.runs)).toEqual([
        0, 0, 0, 0, 0,
      ]);
      const beats = await pool.query<{ id: string }>(
        'SELECT id FROM service_heartbeat ORDER BY id',
      );
      expect(beats.rows.map((row) => row.id)).toEqual(['indexer-readiness', 'worker-start']);
    } finally {
      indexer.probeDelayMs = 0;
      await worker.stop();
    }
  }, 15_000);

  it('writes no metrics and records the indexer not-ready state when the probe fails', async () => {
    indexer.mode = 'error';
    const worker = startWorker(baseDeps({ readinessRetryMs: 3_600_000 }));
    try {
      const status = await worker.start();
      expect(status.started).toBe(true);
      expect(status.indexerReady).toBe(false);
      expect(status.indexerNotReady?.reason).toContain('lastActivityAt');
      expect(status.recomputePort).toBeNull();

      // Zero metric writes: only the readiness record exists.
      for (const table of ['verse_metrics', 'sync_state', 'dirty'] as const) {
        const result = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM ${table}`,
        );
        expect(result.rows[0]?.rows).toBe('0');
      }
      const beats = await pool.query<{ id: string }>(
        'SELECT id FROM service_heartbeat ORDER BY id',
      );
      expect(beats.rows.map((row) => row.id)).toEqual(['indexer-readiness', 'worker-start']);

      const report = await health({ pool, config });
      expect(report.indexer.ready).toBe(false);
      expect(report.indexer.reason).toContain('lastActivityAt');
      expect(report.ok).toBe(false);
    } finally {
      await worker.stop();
    }
  });

  it('keeps a runtime not-ready round on the structure lane as its last error until a ready round', async () => {
    // A watermark for every chain keeps the lagging-chain signal out of the way,
    // so ok flips on the lane error alone.
    for (const chainId of config.chains) {
      await pool.query(
        `INSERT INTO sync_state
           (chain_id, backfill_done, last_activity_ts, last_activity_verse,
            scanned_through_ts, scanned_through_block, updated_at)
         VALUES ($1, true, 1, '1', 1, 1, now())`,
        [chainId],
      );
    }
    const structureError = async (): Promise<string | null | undefined> => {
      const { rows } = await pool.query<{ note: string | null }>(
        'SELECT note FROM service_heartbeat WHERE id = $1',
        [STRUCTURE_LANE_ID],
      );
      return rows[0]?.note == null
        ? undefined
        : (JSON.parse(rows[0].note) as { lastError: string | null }).lastError;
    };

    // Ready at startup, so the lanes start; only the structure lane ticks fast.
    const worker = startWorker(
      baseDeps({
        intervals: { structure: 40, price: 3_600_000, rollup: 3_600_000, treasury: 3_600_000 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => (await structureError()) === null);
      expect((await health({ pool, config })).ok).toBe(true);

      // A subgraph redeployed after startup loses the readiness field: every
      // structure round now writes nothing, which is not a clean round.
      indexer.mode = 'error';
      await waitFor(async () => (await structureError())?.includes('indexer not ready') === true);
      const degraded = await health({ pool, config });
      expect(
        degraded.lanes
          .filter((lane) => lane.stale || lane.lastError !== null)
          .map((lane) => lane.lane),
      ).toEqual(['structure']);
      expect(degraded.ok).toBe(false);

      // The next ready round clears it by itself.
      indexer.mode = 'ready';
      await waitFor(async () => (await structureError()) === null);
      expect((await health({ pool, config })).ok).toBe(true);
    } finally {
      await worker.stop();
    }
  });

  it('rejects a second worker through the advisory lock and releases it on stop', async () => {
    const first = startWorker(baseDeps());
    const second = startWorker(baseDeps());
    try {
      await first.start();
      expect(first.status().started).toBe(true);

      await expect(second.start()).rejects.toBeInstanceOf(WorkerBusyError);
      expect(second.status().started).toBe(false);
      await second.stop();

      // The first worker still holds its lock and keeps running.
      expect(first.status().started).toBe(true);
    } finally {
      await first.stop();
    }

    // After a clean stop the lock is free for the next process.
    const successor = startWorker(baseDeps());
    try {
      await expect(successor.start()).resolves.toMatchObject({ started: true });
    } finally {
      await successor.stop();
    }
  });

  it('releases the advisory lock only after the pool write barrier has drained', async () => {
    // A dedicated pool: stop() ends it, while the shared `pool` stays open to
    // observe the lock. Holding a client parks pool.end() inside the write
    // barrier, so the lock assertion below runs while stop() is still parked.
    const workerPool = new Pool({ connectionString: databaseUrl });
    const held = await workerPool.connect();
    let released = false;
    const releaseHeld = (): void => {
      if (!released) {
        released = true;
        held.release();
      }
    };
    // The lock session records whether the unlock statement is issued before
    // or after the pool's write barrier resolves; a non-awaited pool.end()
    // would flip this false even with the calls in the right order.
    const lockClient = new Client({ connectionString: databaseUrl });
    let endResolved = false;
    let unlockedAfterEnd = false;
    const realLockQuery = lockClient.query.bind(lockClient) as (
      text: string,
      values?: unknown[],
    ) => Promise<unknown>;
    lockClient.query = ((text: string, values?: unknown[]) => {
      if (text.includes('pg_advisory_unlock')) unlockedAfterEnd = endResolved;
      return realLockQuery(text, values);
    }) as Client['query'];
    let endStarted = false;
    const realEnd = workerPool.end.bind(workerPool) as () => Promise<void>;
    workerPool.end = (() => {
      endStarted = true;
      return realEnd().then((value) => {
        endResolved = true;
        return value;
      });
    }) as Pool['end'];
    const worker = startWorker(
      baseDeps({ pool: workerPool, closePool: true, createLockClient: () => lockClient }),
    );
    try {
      await worker.start();
      const stopping = worker.stop();
      await waitFor(() => endStarted, 5_000);
      // pool.end() is now parked on `held`: until it resolves, statements
      // already dispatched may still commit, so the advisory lock must still
      // be ours. Releasing the lock before this barrier would let a successor
      // write concurrently with them.
      const holders = await pool.query(
        `SELECT 1 FROM pg_locks
          WHERE locktype = 'advisory' AND classid = 0 AND objid = $1 AND objsubid = 1 AND granted
            AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
        [ADVISORY_LOCK_KEY],
      );
      expect(holders.rows).toHaveLength(1);
      releaseHeld();
      await stopping;
      expect(unlockedAfterEnd).toBe(true);
      const after = await pool.query(
        `SELECT 1 FROM pg_locks
          WHERE locktype = 'advisory' AND classid = 0 AND objid = $1 AND objsubid = 1 AND granted
            AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
        [ADVISORY_LOCK_KEY],
      );
      expect(after.rows).toHaveLength(0);
    } finally {
      releaseHeld();
      await worker.stop();
      await workerPool.end().catch(() => {});
      await lockClient.end().catch(() => {});
    }
  }, 15_000);

  it('keeps beating while a lane runs, never stacks rounds, and mounts the recompute server', async () => {
    const gate = createGate();
    const slow = createSlowPorts(gate.promise);
    const worker = startWorker(
      baseDeps({
        structure: {
          reader: idleReader,
          watermark: createWatermarkStore(pool),
          dirty: createDirtyStore(pool),
          ports: slow.ports,
        },
        intervals: { structure: 5, price: 3_600_000, rollup: 3_600_000, treasury: 3_600_000 },
        heartbeatMs: 10,
        recomputePort: 0,
      }),
    );
    try {
      const status = await worker.start();
      expect(status.recomputePort).toBeGreaterThan(0);

      const unauthorized = await fetch(
        `http://127.0.0.1:${String(status.recomputePort)}/recompute`,
        { method: 'POST' },
      );
      expect(unauthorized.status).toBe(401);

      await waitFor(() => worker.status().lanes.structure.running);
      const firstBeat = await pool.query<{ beat_at: Date }>(
        `SELECT beat_at FROM service_heartbeat WHERE id = 'worker'`,
      );
      // The structure lane is still blocked on its threshold read.
      await new Promise((resolve) => setTimeout(resolve, 80));
      expect(worker.status().lanes.structure.running).toBe(true);
      expect(worker.status().lanes.structure.skipped).toBeGreaterThan(0);
      expect(slow.maxConcurrency).toBe(1);

      const secondBeat = await pool.query<{ beat_at: Date }>(
        `SELECT beat_at FROM service_heartbeat WHERE id = 'worker'`,
      );
      expect(secondBeat.rows[0]?.beat_at.getTime()).toBeGreaterThan(
        firstBeat.rows[0]?.beat_at.getTime() ?? 0,
      );
    } finally {
      gate.release();
      await worker.stop();
    }
  });

  it('feeds the treasury lane its injected price snapshot and reports unpriced assets to health', async () => {
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('1', $1, 'locked')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, treasury_assets)
       VALUES ('1', 'UUSD', false, ARRAY[$1::int], '{"UETH":"1000000000000000000"}'::jsonb)`,
      [CHAIN_A],
    );
    const worker = startWorker(
      baseDeps({
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ id: string }>(
          `SELECT id FROM service_heartbeat WHERE id = 'treasury-lane'`,
        );
        return row.rows.length === 1;
      });
      const report = await health({ pool, config });
      // No ETH feed in the injected snapshot: the balance stays and the value is NULL.
      expect(report.unpricedTreasuryAssets).toEqual({ UETH: 1 });
      expect(report.unpricedTreasuryAssetTotal).toBe(1);
    } finally {
      await worker.stop();
    }
  });

  it('takes the treasury revaluation threshold from config', async () => {
    const prices = (): TreasuryPriceSnapshot => ({
      [CHAIN_A]: { ETH: 2_000n * USD_SCALE, BNB: null },
    });
    const seed = async (verseId: string, storedUsd = 2020): Promise<void> => {
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage)
         VALUES ($1::numeric, $2, 'locked')`,
        [verseId, CHAIN_A],
      );
      await pool.query(
        `INSERT INTO verse_totals
           (verse_id, raise_asset, flash_genesis, landed_chain_ids, treasury_assets, treasury_usd)
         VALUES ($1::numeric, 'UUSD', false, ARRAY[$2::int],
                 '{"UETH":"1000000000000000000"}'::jsonb, $3::numeric)`,
        [verseId, CHAIN_A, storedUsd],
      );
    };
    const storedUsd = async (verseId: string): Promise<string | undefined> => {
      const { rows } = await pool.query<{ treasury_usd: string }>(
        `SELECT treasury_usd::text AS treasury_usd FROM verse_totals
         WHERE verse_id = $1::numeric`,
        [verseId],
      );
      return rows[0]?.treasury_usd;
    };
    const passRecorded = async (): Promise<boolean> => {
      const { rows } = await pool.query<{ id: string }>(
        `SELECT id FROM service_heartbeat WHERE id = 'treasury-lane'`,
      );
      return rows.length === 1;
    };
    const runOnePass = async (deps: WorkerDeps): Promise<void> => {
      const worker = startWorker(deps);
      try {
        await worker.start();
        await waitFor(passRecorded);
      } finally {
        await worker.stop();
      }
    };
    const intervals = {
      structure: 3_600_000,
      price: 3_600_000,
      rollup: 3_600_000,
      treasury: 10,
    };

    // 500 bps from config: a 1% move is inside the band, so the row is kept.
    await seed('71');
    const wide: Config = { ...config, treasuryRevalueThresholdBps: 500 };
    await runOnePass(
      baseDeps({ config: wide, treasury: { ...idleTreasury(), prices }, intervals }),
    );
    expect(await storedUsd('71')).toBe('2020.000000');

    // Default 300 bps (3%): a 4% move is outside the band and is rewritten.
    await pool.query(`DELETE FROM service_heartbeat WHERE id = 'treasury-lane'`);
    await seed('72', 2080);
    await runOnePass(baseDeps({ treasury: { ...idleTreasury(), prices }, intervals }));
    expect(await storedUsd('72')).toBe('2000.000000');
  });

  it('primes the usd snapshot before lanes and keeps later treasury passes feed-free', async () => {
    // TTL 0 makes every read() hit the feed, so the counters expose exactly who
    // refreshed the cache: the startup prime and the price lane, never treasury.
    const feed = createFakeFeed({ ttlMs: 0 });
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('5', $1, 'locked')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, treasury_assets)
       VALUES ('5', 'UUSD', false, ARRAY[$1::int], '{"UETH":"1000000000000000000"}'::jsonb)`,
      [CHAIN_A],
    );
    const treasury: WorkerDeps['treasury'] = {
      ...idleTreasury(),
      prices: () => toTreasuryPriceSnapshot(feed.reader.current(), config.chains),
    };
    const worker = startWorker(
      baseDeps({
        usdSnapshot: feed.reader,
        treasury,
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      // The prime ran before any tick, so the cache already carries the price.
      expect(feed.reader.current().priceFamily.native).toBe(2_000n * USD_SCALE);
      expect(feed.roundCalls).toBeGreaterThanOrEqual(1);

      // One price-lane round refreshes the cache (decimals() stays cached).
      await waitFor(() => worker.status().lanes.price.lastFinishedAt !== null);
      const afterPriceTick = feed.roundCalls;
      expect(afterPriceTick).toBe(2);
      expect(feed.decimalsCalls).toBe(1);
      expect(feed.reader.current().priceFamily.native).toBe(2_000n * USD_SCALE);

      // Treasury rounds only read the cache: no additional feed RPC.
      await waitFor(async () => {
        const row = await pool.query<{ id: string }>(
          `SELECT id FROM service_heartbeat WHERE id = 'treasury-lane'`,
        );
        return row.rows.length === 1;
      });
      await waitFor(() => worker.status().lanes.treasury.runs >= 2);
      expect(feed.roundCalls).toBe(afterPriceTick);

      const row = await pool.query<{ treasury_usd: string }>(
        `SELECT treasury_usd::text AS treasury_usd FROM verse_totals
         WHERE verse_id = '5'::numeric`,
      );
      expect(row.rows[0]?.treasury_usd).toBe('2000.000000');
    } finally {
      await worker.stop();
    }
  });

  it('values the first treasury pass with UETH even when the feed read is slow', async () => {
    // The prime must complete before lanes start: a slow feed cannot let the
    // first treasury pass write an empty-snapshot (UETH-unpriced) total.
    const feed = createFakeFeed({ readDelayMs: 150 });
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('7', $1, 'locked')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, treasury_assets)
       VALUES ('7', 'UUSD', false, ARRAY[$1::int], '{"UETH":"1000000000000000000"}'::jsonb)`,
      [CHAIN_A],
    );
    const treasury: WorkerDeps['treasury'] = {
      ...idleTreasury(),
      prices: () => toTreasuryPriceSnapshot(feed.reader.current(), config.chains),
    };
    const worker = startWorker(
      baseDeps({
        usdSnapshot: feed.reader,
        treasury,
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ id: string }>(
          `SELECT id FROM service_heartbeat WHERE id = 'treasury-lane'`,
        );
        return row.rows.length === 1;
      });
      const row = await pool.query<{ treasury_usd: string }>(
        `SELECT treasury_usd::text AS treasury_usd FROM verse_totals
         WHERE verse_id = '7'::numeric`,
      );
      expect(row.rows[0]?.treasury_usd).toBe('2000.000000');
    } finally {
      await worker.stop();
    }
  });

  it('drains dirty(treasury) rows on the treasury tick', async () => {
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('1', $1, 'locked')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids)
       VALUES ('1', 'UUSD', false, ARRAY[$1::int])`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, '1', 'treasury', 0, now())`,
      [CHAIN_A],
    );
    let multicalls = 0;
    const treasury: WorkerDeps['treasury'] = {
      balances: {
        async readBalances(_chainId, _holder, tokens) {
          multicalls += 1;
          const out = new Map<string, bigint | null>();
          for (const token of tokens) out.set(token.address.toLowerCase(), 0n);
          return out;
        },
      },
      governors: {
        async resolveGovernor() {
          return GOVERNOR;
        },
        async resolveGovernors(_chainId, verseIds) {
          return {
            resolved: new Map(verseIds.map((verseId) => [verseId.toString(), GOVERNOR])),
            failed: 0,
          };
        },
      },
      prices: () => ({}),
    };
    const worker = startWorker(
      baseDeps({
        treasury,
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM dirty WHERE chain_id = $1 AND lane = 'treasury'`,
          [CHAIN_A],
        );
        return row.rows[0]?.rows === '0';
      });
      // The retry went through the lane's one multicall, not the SQL-only pass.
      expect(multicalls).toBeGreaterThan(0);
    } finally {
      await worker.stop();
    }
  });

  it('drains dirty(treasury) past one batch inside a tick when the round has budget', async () => {
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       SELECT g, $1::int, 'locked' FROM generate_series(1, 600) AS g`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids)
       SELECT g, 'UUSD', false, ARRAY[$1::int] FROM generate_series(1, 600) AS g`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       SELECT $1::int, g, 'treasury', 0, now() FROM generate_series(1, 600) AS g`,
      [CHAIN_A],
    );
    let multicalls = 0;
    const treasury: WorkerDeps['treasury'] = {
      balances: {
        async readBalances(_chainId, _holder, tokens) {
          multicalls += 1;
          const out = new Map<string, bigint | null>();
          for (const token of tokens) out.set(token.address.toLowerCase(), 0n);
          return out;
        },
      },
      governors: {
        async resolveGovernor() {
          return GOVERNOR;
        },
        async resolveGovernors(_chainId, verseIds) {
          return {
            resolved: new Map(verseIds.map((verseId) => [verseId.toString(), GOVERNOR])),
            failed: 0,
          };
        },
      },
      prices: () => ({}),
    };
    const worker = startWorker(
      baseDeps({
        treasury,
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 60_000 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM dirty WHERE chain_id = $1 AND lane = 'treasury'`,
          [CHAIN_A],
        );
        return row.rows[0]?.rows === '0';
      }, 20_000);
      // 600 rows went through the lane, more than one batch of 500.
      expect(multicalls).toBeGreaterThan(500);
    } finally {
      await worker.stop();
    }
  }, 30_000);

  it('drains dirty(price) past one batch inside a tick when the round has budget', async () => {
    // Rows without a verse_metrics row are vacuously done and cleared, so the
    // drain itself is observable without seeding a price graph.
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       SELECT $1::int, g, 'price', 0, now() FROM generate_series(1, 600) AS g`,
      [CHAIN_A],
    );
    const worker = startWorker(baseDeps());
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM dirty WHERE chain_id = $1 AND lane = 'price'`,
          [CHAIN_A],
        );
        return row.rows[0]?.rows === '0';
      }, 20_000);
    } finally {
      await worker.stop();
    }
  }, 30_000);

  it('drains dirty(structure) past one batch inside a tick when the round has budget', async () => {
    // The fake reader knows no verse ids, so every taken row is marked failed
    // instead of cleared: attempts > 0 on all 600 proves two batches ran.
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       SELECT $1::int, g, 'structure', 0, now() FROM generate_series(1, 600) AS g`,
      [CHAIN_A],
    );
    const worker = startWorker(baseDeps());
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM dirty
           WHERE chain_id = $1 AND lane = 'structure' AND attempts > 0`,
          [CHAIN_A],
        );
        return row.rows[0]?.rows === '600';
      }, 20_000);
    } finally {
      await worker.stop();
    }
  }, 30_000);

  it('opens the backfill gate when the drain clears the last retryable treasury row', async () => {
    // A CLI run finished the walk but exited with the gate closed (pending
    // retries); the cursor carries that fact so the drain can re-derive it.
    await seedClosedGateRetry('{"lastActivityTs":"1000000","verseId":"1","finished":true}');
    const worker = startWorker(
      baseDeps({
        treasury: drainingTreasury(),
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ backfill_done: boolean }>(
          'SELECT backfill_done FROM sync_state WHERE chain_id = $1',
          [CHAIN_A],
        );
        return row.rows[0]?.backfill_done === true;
      });
    } finally {
      await worker.stop();
    }
  });

  it('keeps the gate closed when the cursor carries no completion marker', async () => {
    // A --limit run leaves a mid-walk cursor: draining its retries must not
    // open a gate whose backfill never completed.
    await seedClosedGateRetry('{"lastActivityTs":"1000000","verseId":"1"}');
    const worker = startWorker(
      baseDeps({
        treasury: drainingTreasury(),
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM dirty WHERE chain_id = $1 AND lane = 'treasury'`,
          [CHAIN_A],
        );
        return row.rows[0]?.rows === '0' && !worker.status().lanes.treasury.running;
      });
      const gate = await pool.query<{ backfill_done: boolean }>(
        'SELECT backfill_done FROM sync_state WHERE chain_id = $1',
        [CHAIN_A],
      );
      expect(gate.rows[0]?.backfill_done).toBe(false);
    } finally {
      await worker.stop();
    }
  });

  it('opens the gate when the walk is finished and nothing is pending', async () => {
    // The CLI can persist completion and die before evaluating; with an empty
    // retry queue no drain can trigger the check, so every tick must re-derive
    // the flag from the cursor.
    await pool.query(
      `INSERT INTO sync_state
         (chain_id, backfill_done, last_activity_ts, last_activity_verse,
          scanned_through_ts, scanned_through_block, updated_at, backfill_cursor)
       VALUES ($1, false, 1000000, '1', 1000000, 900, now(),
               '{"lastActivityTs":"1000000","verseId":"1","finished":true}'::jsonb)`,
      [CHAIN_A],
    );
    const worker = startWorker(
      baseDeps({
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ backfill_done: boolean }>(
          'SELECT backfill_done FROM sync_state WHERE chain_id = $1',
          [CHAIN_A],
        );
        return row.rows[0]?.backfill_done === true;
      });
    } finally {
      await worker.stop();
    }
  });

  it('treats a superseded balance write as settled without touching the newer snapshot', async () => {
    // The stored snapshot carries a read stamp newer than this drain's: the
    // write is skipped, the retry is cleared, and the newer value survives.
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('1', $1, 'locked')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids,
                                 treasury_assets, treasury_usd, treasury_as_of)
       VALUES ('1', 'UUSD', false, ARRAY[$1::int],
               '{"UUSD":"7000000000000000000"}'::jsonb, 7, now() + interval '1 hour')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, '1', 'treasury', 0, now())`,
      [CHAIN_A],
    );
    const worker = startWorker(
      baseDeps({
        treasury: drainingTreasury(),
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM dirty WHERE chain_id = $1 AND lane = 'treasury'`,
          [CHAIN_A],
        );
        return row.rows[0]?.rows === '0' && !worker.status().lanes.treasury.running;
      });
      const row = await pool.query<{ treasury_usd: string }>(
        `SELECT treasury_usd::text AS treasury_usd FROM verse_totals WHERE verse_id = '1'::numeric`,
      );
      expect(row.rows[0]?.treasury_usd).toBe('7.000000');
    } finally {
      await worker.stop();
    }
  });

  it('clears a lane lastError after the next successful round', async () => {
    const base = createDirtyStore(pool);
    let failing = true;
    const dirty: DirtyStore = {
      ...base,
      async takeDirty(lane, limit, options) {
        if (failing && lane === 'price') throw new Error('synthetic price failure');
        return base.takeDirty(lane, limit, options);
      },
    };
    const worker = startWorker(
      baseDeps({
        structure: {
          reader: idleReader,
          watermark: createWatermarkStore(pool),
          dirty,
          ports: {
            async readThresholds() {
              return new Map<string, bigint | null>();
            },
            async readTotalSupplies() {
              return new Map<string, bigint | null>();
            },
            async readUAssetDecimals() {
              return new Map<string, number | null>();
            },
          },
        },
        intervals: { structure: 3_600_000, price: 10, rollup: 3_600_000, treasury: 3_600_000 },
      }),
    );
    try {
      await worker.start();
      await waitFor(() => worker.status().lanes.price.lastError !== null);
      // The lane heartbeat is the persisted liveness signal health reads, so
      // the round error must land there, not only in the in-memory status.
      await waitFor(async () => {
        const { rows } = await pool.query<{ note: string | null }>(
          `SELECT note FROM service_heartbeat WHERE id = 'price-lane'`,
        );
        return rows[0]?.note?.includes('synthetic price failure') ?? false;
      });
      const failed = await pool.query<{ note: string | null }>(
        `SELECT note FROM service_heartbeat WHERE id = 'price-lane'`,
      );
      expect(JSON.parse(failed.rows[0]?.note ?? '{}')).toMatchObject({
        intervalMs: 10,
        lastError: 'synthetic price failure',
      });

      failing = false;
      await waitFor(
        () =>
          worker.status().lanes.price.runs >= 2 && worker.status().lanes.price.lastError === null,
      );
      await waitFor(async () => {
        const { rows } = await pool.query<{ note: string | null }>(
          `SELECT note FROM service_heartbeat WHERE id = 'price-lane'`,
        );
        const note = JSON.parse(rows[0]?.note ?? '{}') as { lastError?: unknown };
        return note.lastError === null;
      });
      const recovered = await pool.query<{ note: string | null }>(
        `SELECT note FROM service_heartbeat WHERE id = 'price-lane'`,
      );
      expect(JSON.parse(recovered.rows[0]?.note ?? '{}')).toMatchObject({
        intervalMs: 10,
        lastError: null,
      });
    } finally {
      await worker.stop();
    }
  });

  it('leaves the reconcile lane as an empty slot', async () => {
    const worker = startWorker(baseDeps());
    try {
      await worker.start();
      expect(worker.status().lanes.reconcile).toMatchObject({ runs: 0, running: false });
    } finally {
      await worker.stop();
    }
  });

  /** The backend running this worker's advisory lock session. */
  async function lockSessionPid(): Promise<number> {
    // Advisory locks are per database while pg_locks is instance-wide: a worker
    // running against another database of the same server holds the same key
    // and must be neither counted here nor terminated. objsubid = 1 is the
    // single-bigint-key form the worker takes; the (int4, int4) pair made of the
    // same numbers is a different lock.
    const holder = await pool.query<{ pid: number }>(
      `SELECT pid FROM pg_locks
        WHERE locktype = 'advisory' AND classid = 0 AND objid = $1 AND objsubid = 1 AND granted
          AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
      [ADVISORY_LOCK_KEY],
    );
    expect(holder.rows).toHaveLength(1);
    return holder.rows[0]!.pid;
  }

  /** The last statement a backend ran. */
  async function lastStatementOf(pid: number): Promise<string> {
    const { rows } = await pool.query<{ query: string }>(
      'SELECT query FROM pg_stat_activity WHERE pid = $1',
      [pid],
    );
    return rows[0]?.query ?? '';
  }

  /** Ends the session that holds this worker's advisory lock, as a server restart would. */
  async function terminateLockHolder(): Promise<void> {
    await pool.query('SELECT pg_terminate_backend($1)', [await lockSessionPid()]);
  }

  /** Names of the lanes with a round in flight right now. */
  const lanesRunning = (worker: ReturnType<typeof startWorker>): string[] =>
    Object.entries(worker.status().lanes)
      .filter(([, lane]) => lane.running)
      .map(([name]) => name);

  it('probes the lock session on its own cadence, so a silently dead session is noticed', async () => {
    // The lock session is otherwise idle for the worker's whole life: a
    // half-open connection would only surface at the next write without this.
    const worker = startWorker(baseDeps({ lockHeartbeatMs: 20 }));
    try {
      await worker.start();
      const pid = await lockSessionPid();
      await waitFor(async () => /^select 1/i.test((await lastStatementOf(pid)).trim()));
    } finally {
      await worker.stop();
    }
  });

  it('stops in a controlled way when the server terminates the advisory lock session', async () => {
    const fatal: Error[] = [];
    const worker = startWorker(baseDeps({ onFatal: (error) => fatal.push(error) }));
    try {
      await worker.start();
      await terminateLockHolder();
      await waitFor(() => fatal.length === 1);
      expect(worker.status().started).toBe(false);
      await worker.stop();
      // A dying session emits more than one error; the owner is told once.
      await new Promise((resolve) => setTimeout(resolve, 300));
      expect(fatal).toHaveLength(1);
      expect(fatal[0]?.message).toMatch(/terminating connection|Connection terminated/);
    } finally {
      await Promise.race([worker.stop(), new Promise((resolve) => setTimeout(resolve, 2_000))]);
    }
  });

  it('tells the owner at once when the lock session is lost under a round that ignores the signal', async () => {
    const fatal: Error[] = [];
    // A round that only ends once it is told to.
    const round = createGate();
    const worker = startWorker(
      baseDeps({
        onFatal: (error) => {
          fatal.push(error);
        },
        intervals: {
          structure: 3_600_000,
          price: 3_600_000,
          rollup: 3_600_000,
          treasury: 3_600_000,
          reconcile: 3_600_000,
        },
        // The rollup / treasury-pass shape: takes the signal, never looks at it.
        reconcile: () => round.promise,
      }),
    );
    try {
      await worker.start();
      await waitFor(() => lanesRunning(worker).join() === 'reconcile', 4_000);
      const lostAt = Date.now();
      await terminateLockHolder();
      await waitFor(() => fatal.length === 1, 4_000);
      // Nothing may write without the lock: the owner learns of the loss right
      // away, not once the round that ignores the signal has run out.
      expect(Date.now() - lostAt).toBeLessThan(1_000);
      expect(worker.status().started).toBe(false);
    } finally {
      round.release();
      await worker.stop();
    }
  }, 15_000);

  it("stays stopped when the owner's onFatal itself throws", async () => {
    const uncaught: unknown[] = [];
    const listener = (error: unknown): void => {
      uncaught.push(error);
    };
    process.on('uncaughtException', listener);
    const worker = startWorker(
      baseDeps({
        onFatal: () => {
          throw new Error('owner bug');
        },
      }),
    );
    try {
      await worker.start();
      await terminateLockHolder();
      // The callback runs inside the lock session's error event: a throw there
      // must not resurface as the uncaught exception this path exists to end.
      await new Promise((resolve) => setTimeout(resolve, 300));
      expect(uncaught).toEqual([]);
      expect(worker.status().started).toBe(false);
      await worker.stop();
    } finally {
      process.off('uncaughtException', listener);
      await Promise.race([worker.stop(), new Promise((resolve) => setTimeout(resolve, 2_000))]);
    }
  });

  it('stop() unwinds a round that observes the shutdown signal instead of waiting it out', async () => {
    let observed: AbortSignal | undefined;
    const worker = startWorker(
      baseDeps({
        intervals: {
          structure: 3_600_000,
          price: 3_600_000,
          rollup: 3_600_000,
          treasury: 3_600_000,
          reconcile: 3_600_000,
        },
        reconcile: (...args: unknown[]) => {
          const signal = args[0] as AbortSignal | undefined;
          observed = signal;
          // A round that only ends once it is told to.
          return new Promise<never>((_resolve, reject) => {
            signal?.addEventListener('abort', () => reject(signal.reason), { once: true });
          });
        },
      }),
    );
    try {
      await worker.start();
      // The other lanes' first rounds end on their own; only the round under
      // test may still be in flight when the clock starts.
      await waitFor(() => lanesRunning(worker).join() === 'reconcile');
      const settled = await Promise.race([
        worker.stop().then(() => true),
        new Promise<false>((resolve) => setTimeout(() => resolve(false), 1_000)),
      ]);
      expect(settled).toBe(true);
      expect(observed?.aborted).toBe(true);
      // A round cut short by stop() is not a lane failure.
      expect(worker.status().lanes.reconcile).toMatchObject({ running: false, lastError: null });
    } finally {
      await Promise.race([worker.stop(), new Promise((resolve) => setTimeout(resolve, 2_000))]);
    }
  });

  it('stop() unwinds a structure walk at its next page instead of finishing the round', async () => {
    const pages = 60;
    const pageMs = 50;
    let served = 0;
    let walks = 0;
    const slowWalk: GraphReader = {
      // One page every pageMs, so a whole walk takes pages × pageMs per chain.
      async *fetchChangedVerses() {
        walks += 1;
        for (let index = 0; index < pages; index += 1) {
          await new Promise((resolve) => setTimeout(resolve, pageMs));
          served += 1;
          yield { verses: [], headBlock: 0n };
        }
      },
      async fetchVersesByIds() {
        return { verses: [], headBlock: 0n };
      },
    };
    const worker = startWorker(
      baseDeps({
        structure: {
          reader: slowWalk,
          watermark: createWatermarkStore(pool),
          dirty: createDirtyStore(pool),
          ports: {
            async readThresholds() {
              return new Map<string, bigint | null>();
            },
            async readTotalSupplies() {
              return new Map<string, bigint | null>();
            },
            async readUAssetDecimals() {
              return new Map<string, number | null>();
            },
          },
        },
      }),
    );
    try {
      await worker.start();
      // The other lanes' first rounds end on their own; only the walk under
      // test may still be in flight when the clock starts.
      await waitFor(() => served >= 2 && lanesRunning(worker).join() === 'structure');
      const startedAt = Date.now();
      await worker.stop();
      // Left alone, the round would have walked three chains × pages × pageMs = 9 s.
      expect(Date.now() - startedAt).toBeLessThan(1_000);
      expect(served).toBeLessThan(pages);
      // The shutdown must leave the round outright, not be caught as one
      // chain's scan failure while the next chain starts walking.
      expect(walks).toBe(1);
      expect(worker.status().lanes.structure).toMatchObject({ running: false, lastError: null });
    } finally {
      await worker.stop();
    }
  }, 20_000);

  it('keeps a lane round running when its heartbeat write fails', async () => {
    const { logger, logs } = capturingLogger('error');
    const failingPool = poolRejectingHeartbeat(pool, 'structure-lane');
    const worker = startWorker(
      baseDeps({
        pool: failingPool,
        logger,
        intervals: { structure: 10, price: 3_600_000, rollup: 3_600_000, treasury: 3_600_000 },
      }),
    );
    try {
      await worker.start();
      // The data write already happened; only the heartbeat fails. The round
      // must finish, the lane must keep ticking, and the failure must stay off
      // the lane status.
      await waitFor(() => worker.status().lanes.structure.runs >= 2);
      expect(worker.status().started).toBe(true);
      expect(worker.status().lanes.structure.lastError).toBeNull();
      await waitFor(() => logs.some((entry) => entry.msg === 'lane heartbeat write failed'));
      expect(logs.find((entry) => entry.msg === 'lane heartbeat write failed')).toMatchObject({
        lane: 'structure',
      });
      const beat = await pool.query<{ id: string }>(
        `SELECT id FROM service_heartbeat WHERE id = 'structure-lane'`,
      );
      expect(beat.rows).toHaveLength(0);
    } finally {
      await worker.stop();
    }
  }, 15_000);

  it('records the in-memory readiness state when the readiness write fails', async () => {
    indexer.mode = 'error';
    const { logger, logs } = capturingLogger('error');
    const failingPool = poolRejectingHeartbeat(pool, 'indexer-readiness');
    const worker = startWorker(
      baseDeps({ pool: failingPool, logger, readinessRetryMs: 3_600_000 }),
    );
    try {
      const status = await worker.start();
      // The startup self-check still refuses to write metrics, and its result
      // is visible in memory even though the record write failed.
      expect(status.started).toBe(true);
      expect(status.indexerReady).toBe(false);
      expect(status.indexerNotReady?.reason).toContain('lastActivityAt');
      expect(logs.some((entry) => entry.msg === 'could not record indexer readiness')).toBe(true);
      const beats = await pool.query<{ id: string }>(
        'SELECT id FROM service_heartbeat ORDER BY id',
      );
      expect(beats.rows.map((row) => row.id)).toEqual(['worker-start']);
    } finally {
      await worker.stop();
    }
  }, 15_000);

  it('keeps the worker heartbeat timer running after a write failure', async () => {
    const { logger, logs } = capturingLogger('error');
    const failingPool = poolRejectingHeartbeat(pool, 'worker');
    const worker = startWorker(baseDeps({ pool: failingPool, logger, heartbeatMs: 10 }));
    try {
      await worker.start();
      // Two swallowed failures prove the timer fired again after the first.
      await waitFor(
        () => logs.filter((entry) => entry.msg === 'heartbeat write failed').length >= 2,
      );
      expect(worker.status().started).toBe(true);
      const beats = await pool.query<{ id: string }>(
        `SELECT id FROM service_heartbeat WHERE id = 'worker'`,
      );
      expect(beats.rows).toHaveLength(0);
    } finally {
      await worker.stop();
    }
  }, 15_000);

  it('stops the worker instead of throwing when the lock probe fails', async () => {
    const fatal: Error[] = [];
    const { logger, logs } = capturingLogger('error');
    const lockClient = new Client({ connectionString: databaseUrl });
    const realQuery = lockClient.query.bind(lockClient) as (
      text: string,
      values?: unknown[],
    ) => Promise<unknown>;
    lockClient.query = ((text: string, values?: unknown[]) => {
      if (text.trim() === 'SELECT 1') {
        return Promise.reject(new Error('synthetic lock probe failure'));
      }
      return realQuery(text, values);
    }) as Client['query'];
    const worker = startWorker(
      baseDeps({
        createLockClient: () => lockClient,
        logger,
        lockHeartbeatMs: 10,
        onFatal: (error) => fatal.push(error),
      }),
    );
    try {
      await worker.start();
      await waitFor(() => fatal.length === 1);
      // The probe failure takes the same lost-lock path as a server-side
      // disconnect: the owner is told once and the worker stops cleanly.
      expect(fatal[0]?.message).toBe('synthetic lock probe failure');
      expect(worker.status().started).toBe(false);
      expect(logs.some((entry) => String(entry.msg).includes('advisory lock session lost'))).toBe(
        true,
      );
      await expect(worker.stop()).resolves.toBeUndefined();
    } finally {
      await Promise.race([worker.stop(), new Promise((resolve) => setTimeout(resolve, 2_000))]);
      await lockClient.end().catch(() => {});
    }
  }, 15_000);

  it('releases the advisory lock through the session close when the unlock statement fails', async () => {
    const { logger, logs } = capturingLogger('warn');
    const lockClient = new Client({ connectionString: databaseUrl });
    const realQuery = lockClient.query.bind(lockClient) as (
      text: string,
      values?: unknown[],
    ) => Promise<unknown>;
    lockClient.query = ((text: string, values?: unknown[]) => {
      if (text.includes('pg_advisory_unlock')) {
        return Promise.reject(new Error('synthetic unlock failure'));
      }
      return realQuery(text, values);
    }) as Client['query'];
    const worker = startWorker(baseDeps({ createLockClient: () => lockClient, logger }));
    try {
      await worker.start();
      // stop() must swallow the failed unlock and still close the session,
      // which releases the advisory lock.
      await expect(worker.stop()).resolves.toBeUndefined();
      expect(worker.status().started).toBe(false);
      expect(
        logs.some((entry) => entry.msg === 'advisory unlock failed; session close releases it'),
      ).toBe(true);
      const holders = await pool.query(
        `SELECT 1 FROM pg_locks
          WHERE locktype = 'advisory' AND classid = 0 AND objid = $1 AND objsubid = 1 AND granted
            AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
        [ADVISORY_LOCK_KEY],
      );
      expect(holders.rows).toHaveLength(0);
    } finally {
      await worker.stop();
      await lockClient.end().catch(() => {});
    }
  }, 15_000);
});

describe('stopWithinGrace', () => {
  it('resolves true once the stop settles inside the grace period', async () => {
    await expect(stopWithinGrace(Promise.resolve(), 1_000)).resolves.toBe(true);
  });

  it('resolves false when the stop outlives the grace period', async () => {
    await expect(stopWithinGrace(new Promise<void>(() => {}), 20)).resolves.toBe(false);
  });
});

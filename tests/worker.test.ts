// Worker main loop contract (spec §8.3):
//   - startup self-check: an indexer that is not ready means ZERO metric writes
//     (no verse_metrics/sync_state/dirty, no heartbeat), only the readiness
//     record health reports;
//   - pg_try_advisory_lock keeps a second process out (it is rejected, not queued);
//   - a lane never stacks on itself: a tick during a running round is skipped
//     and counted;
//   - the heartbeat keeps beating while a lane is still working;
//   - the recompute server is mounted with Task 10's exact dependency shape;
//   - the treasury lane gets its price snapshot injected (zero RPC revalue) and
//     its unpriced tally reaches health.
// The graph readiness probe is real HTTP against a fake indexer; the lanes run
// with a fake reader/ports so no outbound network is touched.
import { createServer, type Server } from 'node:http';
import { fileURLToPath } from 'node:url';

import { pino } from 'pino';
import { Pool } from 'pg';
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
import { health } from '../src/health.ts';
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
import { startWorker, WorkerBusyError, type WorkerDeps } from '../src/worker.ts';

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
          res.end(JSON.stringify({ data: { verses: [{ lastActivityAt: '1700000000' }] } }));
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
  async fetchActiveVerseIds() {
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

async function waitFor(predicate: () => boolean | Promise<boolean>, timeoutMs = 2_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error('condition not reached before the deadline');
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('worker main loop', () => {
  let pool: Pool;
  let indexer: FakeIndexer;
  let config: Config;

  beforeAll(async () => {
    if (!databaseUrl) return;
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
      log: () => {},
    });
  });

  beforeEach(async () => {
    if (!databaseUrl) return;
    indexer.mode = 'ready';
    await pool.query('TRUNCATE verse_metrics, verse_totals, sync_state, threshold_state, dirty, service_heartbeat');
  });

  afterAll(async () => {
    if (!databaseUrl) return;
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
      const beats = await pool.query<{ id: string }>('SELECT id FROM service_heartbeat ORDER BY id');
      expect(beats.rows.map((row) => row.id)).toEqual(['indexer-readiness']);

      const report = await health({ pool, config });
      expect(report.indexer.ready).toBe(false);
      expect(report.indexer.reason).toContain('lastActivityAt');
      expect(report.ok).toBe(false);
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
      // No ETH feed in the injected snapshot: the balance stays, USD excludes it.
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

  it('clears a lane lastError after the next successful round', async () => {
    const base = createDirtyStore(pool);
    let failing = true;
    const dirty: DirtyStore = {
      ...base,
      async takeDirty(lane, limit) {
        if (failing && lane === 'price') throw new Error('synthetic price failure');
        return base.takeDirty(lane, limit);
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
      failing = false;
      await waitFor(
        () =>
          worker.status().lanes.price.runs >= 2 &&
          worker.status().lanes.price.lastError === null,
      );
    } finally {
      await worker.stop();
    }
  });

  it('leaves the reconcile lane as an empty slot (Task 16)', async () => {
    const worker = startWorker(baseDeps());
    try {
      await worker.start();
      expect(worker.status().lanes.reconcile).toMatchObject({ runs: 0, running: false });
    } finally {
      await worker.stop();
    }
  });
});

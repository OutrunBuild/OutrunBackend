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

import { pino, type Logger } from 'pino';
import { Pool } from 'pg';
import { expect } from 'vitest';
import {
  createPublicClient,
  custom,
  defineChain,
  encodeAbiParameters,
  toFunctionSelector,
  type Address,
  type Hex,
} from 'viem';

import { type Config } from '../../src/config.ts';
import { createDirtyStore } from '../../src/ingest/dirty.ts';
import type { GraphReader, VersePage } from '../../src/ingest/graph.ts';
import { createWatermarkStore } from '../../src/ingest/watermark.ts';
import type { PriceGraphReader } from '../../src/lanes/price.ts';
import type { StructureLanePorts } from '../../src/lanes/structure.ts';
import type { TreasuryBalanceReader, TreasuryGovernorReader } from '../../src/lanes/treasury.ts';
import { USD_SCALE } from '../../src/metrics/treasury-assets.ts';
import { createUsdSnapshotReader, type UsdSnapshotReader } from '../../src/prices/usd-snapshot.ts';
import { ADVISORY_LOCK_KEY, startWorker, type WorkerDeps } from '../../src/worker.ts';

export const CHAIN_A = 421614;
export const GOVERNOR = '0x00000000000000000000000000000000000000e0' as Address;
export const FEED_CHAIN = 11_155_111;
export const FEED = '0x694AA1769357215DE4FAC081bf1f309aDC325306' as Address;
export const DECIMALS_SELECTOR = toFunctionSelector('function decimals() view returns (uint8)');
export const ROUND_SELECTOR = toFunctionSelector(
  'function latestRoundData() view returns (uint80, int256, uint256, uint256, uint80)',
);
export const silentLogger = pino({ enabled: false });
export const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

// ---------------------------------------------------------------------------
// Fake indexer: only the readiness probe is answered (all lane data is fake).
// ---------------------------------------------------------------------------

export class FakeIndexer {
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

export const idleReader: GraphReader = {
  async *fetchChangedVerses(): AsyncGenerator<VersePage, void, unknown> {},
  async fetchVersesByIds() {
    return { verses: [], headBlock: 0n };
  },
};

export const idlePriceReader: PriceGraphReader = {
  async fetchHourBuckets() {
    return [];
  },
  async fetchMainPools() {
    return new Map();
  },
};

export function idleTreasury(): WorkerDeps['treasury'] {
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

export type FakeFeed = {
  reader: UsdSnapshotReader;
  decimalsCalls: number;
  roundCalls: number;
};

/**
 * A real snapshot reader over a fake viem transport. Call counters prove the
 * treasury pass never touches the feed; the optional delay exercises the
 * startup race between the first price tick and the first treasury pass.
 */
export function createFakeFeed(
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

export type SlowPorts = {
  ports: StructureLanePorts;
  maxConcurrency: number;
  calls: number;
};

/** readThresholds blocks until the gate opens; concurrency is recorded. */
export function createSlowPorts(gate: Promise<void>): SlowPorts {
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

export function createGate(): { promise: Promise<void>; release: () => void } {
  let release: () => void = () => {};
  const promise = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { promise, release };
}

export async function waitFor(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 6_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error('condition not reached before the deadline');
}

export type CapturedLog = Record<string, unknown> & { msg: string };

/** Records the worker's log lines so a swallowed failure can be observed. */
export function capturingLogger(level: string): { logger: Logger; logs: CapturedLog[] } {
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
export function poolRejectingHeartbeat(real: Pool, id: string): Pool {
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

export function makeBaseDeps(
  ctx: { config: Config; pool: Pool },
  overrides: Partial<WorkerDeps> = {},
): WorkerDeps {
  const { config, pool } = ctx;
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
export function drainingTreasury(): WorkerDeps['treasury'] {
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
export async function seedClosedGateRetryIn(pool: Pool, cursor: string): Promise<void> {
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

/** The backend running this worker's advisory lock session. */
export async function lockSessionPidIn(pool: Pool): Promise<number> {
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
export async function lastStatementOfIn(pool: Pool, pid: number): Promise<string> {
  const { rows } = await pool.query<{ query: string }>(
    'SELECT query FROM pg_stat_activity WHERE pid = $1',
    [pid],
  );
  return rows[0]?.query ?? '';
}

/** Ends the session that holds this worker's advisory lock, as a server restart would. */
export async function terminateLockHolderIn(pool: Pool): Promise<void> {
  await pool.query('SELECT pg_terminate_backend($1)', [await lockSessionPidIn(pool)]);
}

/** Names of the lanes with a round in flight right now. */
export const lanesRunning = (worker: ReturnType<typeof startWorker>): string[] =>
  Object.entries(worker.status().lanes)
    .filter(([, lane]) => lane.running)
    .map(([name]) => name);

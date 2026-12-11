// Treasury lane contract: real Postgres rows behind fake RPC/governor ports.
// Two properties are load-bearing:
//   1. refreshValuation (the 20-minute pass) never touches RPC: it recomputes
//      treasury_usd from the balances already stored in treasury_assets and the
//      current per-chain native price snapshot. The fake balances port asserts
//      zero calls.
//   2. syncBalances (event / first row) is the only balance reader: exactly ONE
//      multicall per verse, covering only that chain's whitelist subset.
// The whitelist is the 7-asset universe with a per-chain subset:
// an asset absent from a chain is not a zero-balance pseudo-entry.
// Money-path numerics round-trip as strings -> BigInt; nothing here touches Number.
import { fileURLToPath } from 'node:url';

import { pino } from 'pino';
import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Address } from 'viem';

import { ConfigError, parseChainsConfig } from '../src/config.ts';
import { health, TREASURY_EVENTS_LANE_ID, TREASURY_LANE_ID } from '../src/health.ts';
import type { DirtyRef } from '../src/ingest/dirty.ts';
import type { TreasuryEventCursors } from '../src/ingest/graph.ts';
import {
  buildWhitelist,
  createTreasuryPriceResolver,
  formatUsdMicros,
  treasuryUsdMicros,
  USD_SCALE,
  type TreasuryAsset,
  type TreasuryAssetEntry,
  type TreasuryFeedPrices,
  type TreasuryPriceSnapshot,
} from '../src/metrics/treasury-assets.ts';
import {
  createTreasuryLane,
  treasuryBudgetPerSecond,
  TREASURY_EVENT_EPOCH,
  TREASURY_MAX_WINDOW_ROWS,
  type TreasuryBalanceReader,
  type TreasuryGovernorReader,
} from '../src/lanes/treasury.ts';

// Ascending order matters: the refresh pass prefers the lowest whitelisted
// landed chain as the interpreter of the stored snapshot.
const CHAIN_A = 84532;
const CHAIN_B = 421614;
const CHAIN_C = 11155111;

// UAsset addresses match the testnet deployment.
const UUSD = '0x2f5aEebaD7A7273d48fC1418bFDf61a3B0966D44';
const UETH = '0x111644088892a3475920f34197413DF4e5330571';
const UBNB = '0xb8dD7f57bfBd59BaBa3786b0CBA2344CC832347C';
// Synthetic entries for the families this testnet chain set does not carry.
const USDC = '0x00000000000000000000000000000000000000c1';
const GOVERNOR = '0x00000000000000000000000000000000000000e0';

const UUSD_ENTRY: TreasuryAssetEntry = {
  symbol: 'UUSD',
  address: UUSD,
  decimals: 18,
  priceFamily: 'uusd',
};
const UETH_ENTRY: TreasuryAssetEntry = {
  symbol: 'UETH',
  address: UETH,
  decimals: 18,
  priceFamily: 'native',
};
const UBNB_ENTRY: TreasuryAssetEntry = {
  symbol: 'UBNB',
  address: UBNB,
  decimals: 18,
  priceFamily: 'bnb',
};
const USDC_ENTRY: TreasuryAssetEntry = {
  symbol: 'USDC',
  address: USDC,
  decimals: 6,
  priceFamily: 'stable',
};

const silentLogger = pino({ enabled: false });
const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
// JIT is left at the server default on purpose: the long statements turn it off
// themselves inside queryLong, and the suite must exercise that path instead of
// hiding it behind a pool-wide override.
const poolConfig = { connectionString: databaseUrl };

// ---------------------------------------------------------------------------
// Fake ports: balances (the only RPC surface) + governor resolution (Graph)
// ---------------------------------------------------------------------------

type FakePorts = {
  multicalls: number;
  governorLookups: number;
  /** resolveGovernors calls (one per chain per batch, not per verse). */
  governorBatchCalls: number;
  requested: string[][];
  balances: Map<string, bigint | null>;
  failures: Set<string>;
  governor: { chainId: number; address: Address } | null;
  reader: TreasuryBalanceReader;
  governors: TreasuryGovernorReader;
};

function createFakePorts(): FakePorts {
  const ports: FakePorts = {
    multicalls: 0,
    governorLookups: 0,
    governorBatchCalls: 0,
    requested: [],
    balances: new Map(),
    failures: new Set(),
    governor: null,
    reader: {
      async readBalances(_chainId, _holder, tokens) {
        ports.multicalls += 1;
        ports.requested.push(tokens.map((token) => token.symbol));
        const out = new Map<string, bigint | null>();
        for (const token of tokens) {
          const key = token.address.toLowerCase();
          out.set(key, ports.failures.has(key) ? null : (ports.balances.get(key) ?? 0n));
        }
        return out;
      },
    },
    governors: {
      async resolveGovernor(chainId) {
        ports.governorLookups += 1;
        return ports.governor !== null && ports.governor.chainId === chainId
          ? ports.governor.address
          : null;
      },
      async resolveGovernors(chainId, verseIds) {
        ports.governorBatchCalls += 1;
        const out = new Map<string, Address | null>();
        for (const verseId of verseIds) {
          ports.governorLookups += 1;
          out.set(
            verseId.toString(),
            ports.governor !== null && ports.governor.chainId === chainId
              ? ports.governor.address
              : null,
          );
        }
        return { resolved: out, failed: 0 };
      },
    },
  };
  return ports;
}

// Per-chain subsets differ on purpose: A has the stablecoin, B does not, C
// carries UBNB but no BNB feed (and no USDC).
const subsetWhitelist: Record<number, readonly TreasuryAsset[]> = {
  [CHAIN_A]: buildWhitelist(CHAIN_A, [UUSD_ENTRY, USDC_ENTRY, UETH_ENTRY, UBNB_ENTRY]),
  [CHAIN_B]: buildWhitelist(CHAIN_B, [UUSD_ENTRY, UETH_ENTRY]),
  [CHAIN_C]: buildWhitelist(CHAIN_C, [UUSD_ENTRY, UETH_ENTRY, UBNB_ENTRY]),
};

type World = {
  pool: Pool;
  ports: FakePorts;
  prices: TreasuryPriceSnapshot;
  lane: ReturnType<typeof createTreasuryLane>;
};

function setupWorld(
  prices: TreasuryPriceSnapshot,
  chainWhitelist = subsetWhitelist,
  options: { now?: () => number; intervalMs?: number; thresholdBps?: number } = {},
): World {
  const pool = new Pool(poolConfig);
  const ports = createFakePorts();
  const lane = createTreasuryLane({
    pool,
    whitelist: chainWhitelist,
    balances: ports.reader,
    governors: ports.governors,
    prices: () => prices,
    logger: silentLogger,
    ...(options.now === undefined ? {} : { now: options.now }),
    ...(options.intervalMs === undefined ? {} : { intervalMs: options.intervalMs }),
    ...(options.thresholdBps === undefined ? {} : { thresholdBps: options.thresholdBps }),
  });
  return { pool, ports, prices, lane };
}

async function seedRow(
  pool: Pool,
  row: {
    verseId: bigint;
    chainId: number;
    landed: number[];
    stage?: string;
    assets?: Record<string, string>;
  },
): Promise<void> {
  await pool.query(
    `INSERT INTO verse_metrics (verse_id, chain_id, stage)
     VALUES ($1::numeric, $2, $3)`,
    [row.verseId.toString(), row.chainId, row.stage ?? 'locked'],
  );
  // Treasury is verse-level: one row per verse. Sibling chain calls only union
  // the landed set and never clobber a snapshot with the empty default.
  await pool.query(
    `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids, treasury_assets)
     VALUES ($1::numeric, 'UUSD', $2::int[], $3::jsonb)
     ON CONFLICT (verse_id) DO UPDATE SET
       landed_chain_ids = (
         SELECT ARRAY(SELECT DISTINCT u FROM unnest(verse_totals.landed_chain_ids || EXCLUDED.landed_chain_ids) AS u ORDER BY u)
       ),
       treasury_assets = CASE
         WHEN EXCLUDED.treasury_assets = '{}'::jsonb THEN verse_totals.treasury_assets
         ELSE EXCLUDED.treasury_assets
       END`,
    [row.verseId.toString(), row.landed, JSON.stringify(row.assets ?? {})],
  );
}

type TreasuryRow = { treasury_assets: Record<string, string>; treasury_usd: string | null };

async function treasuryRow(pool: Pool, verseId: bigint): Promise<TreasuryRow | undefined> {
  const { rows } = await pool.query<TreasuryRow>(
    `SELECT treasury_assets, treasury_usd::text AS treasury_usd
     FROM verse_totals WHERE verse_id = $1::numeric`,
    [verseId.toString()],
  );
  return rows[0];
}

/** Microsecond-precise rendering so "untouched" is an exact comparison. */
async function rowUpdatedAt(pool: Pool, verseId: bigint): Promise<string> {
  const { rows } = await pool.query<{ updated_at: string }>(
    `SELECT to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US') AS updated_at
     FROM verse_totals WHERE verse_id = $1::numeric`,
    [verseId.toString()],
  );
  return rows[0]?.updated_at ?? '';
}

// A pool wrapper that records every revaluation UPDATE's window parameters
// ($3 = cursor, $4 = window rows) and can fail the Nth one on demand. The
// lane only ever touches query/connect/release, so a plain object suffices.
function instrumentedPool(
  real: Pool,
  updates: Array<{ cursor: string; win: string }>,
  failAt: { current: number | null } = { current: null },
): Pool {
  let updateIndex = 0;
  return {
    query: (text: string, params?: unknown[]) => real.query(text, params as unknown[]),
    end: () => real.end(),
    async connect() {
      const client = await real.connect();
      return {
        query: async (text: string, params?: unknown[]) => {
          if (/UPDATE\s+verse_totals/i.test(String(text))) {
            updateIndex += 1;
            updates.push({ cursor: String(params?.[2]), win: String(params?.[3]) });
            if (failAt.current === updateIndex) {
              failAt.current = null;
              throw new Error('sub-batch statement boom');
            }
          }
          return client.query(text, params as unknown[]);
        },
        release: () => client.release(),
      };
    },
  } as unknown as Pool;
}

/** Seed `rows` verses on one chain, every one holding 1 UETH. */
async function seedUniformRows(db: Pool, rows: number): Promise<void> {
  await db.query(
    `INSERT INTO verse_metrics (verse_id, chain_id, stage)
     SELECT g, $1, 'locked' FROM generate_series(1, $2::int) AS g`,
    [CHAIN_A, rows],
  );
  await db.query(
    `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids, treasury_assets)
     SELECT g, 'UUSD', ARRAY[$1::int], '{"UETH":"1000000000000000000"}'::jsonb
     FROM generate_series(1, $2::int) AS g`,
    [CHAIN_A, rows],
  );
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe.skipIf(!databaseUrl)('treasury lane', () => {
  let pool: Pool;

  beforeAll(async () => {
    pool = new Pool(poolConfig);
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
    await pool.query(
      'TRUNCATE verse_metrics, verse_totals, sync_state, threshold_state, dirty, service_heartbeat',
    );
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  afterAll(async () => {
    await pool.end();
  });

  it('recomputes treasury_usd from stored balances at current prices without any RPC', async () => {
    const priceTable: Record<number, TreasuryFeedPrices> = {
      [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: 600n * USD_SCALE }, // BNB feed injected (fake)
      [CHAIN_B]: { ETH: 2000n * USD_SCALE, BNB: null },
      [CHAIN_C]: { ETH: null, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      // Verse 7: three landed rows holding 100 UUSD + 50 USDC + a non-whitelisted
      // DOGE. The landed set includes A, which lists USDC, so it counts.
      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        await seedRow(pool, {
          verseId: 7n,
          chainId,
          landed: [CHAIN_A, CHAIN_B, CHAIN_C],
          assets: {
            UUSD: (100n * 10n ** 18n).toString(),
            USDC: '50000000',
            DOGE: '999999999',
          },
        });
      }
      // Verse 9: 2 ETH held, interpreted on B (2000). No A row.
      for (const chainId of [CHAIN_B, CHAIN_C]) {
        await seedRow(pool, {
          verseId: 9n,
          chainId,
          landed: [CHAIN_B, CHAIN_C],
          assets: { UETH: (2n * 10n ** 18n).toString() },
        });
      }
      // Verse 11: UETH on C, where the ETH feed has no price -> reported, not counted.
      await seedRow(pool, {
        verseId: 11n,
        chainId: CHAIN_C,
        landed: [CHAIN_C],
        assets: { UETH: (1n * 10n ** 18n).toString() },
      });
      // Verse 15: same USDC holding as verse 7, but C's subset has no USDC.
      await seedRow(pool, {
        verseId: 15n,
        chainId: CHAIN_C,
        landed: [CHAIN_C],
        assets: { UUSD: (10n * 10n ** 18n).toString(), USDC: '50000000' },
      });
      // Verse 17: UBNB on C, where there is no BNB feed -> balance stays, USD excludes it.
      await seedRow(pool, {
        verseId: 17n,
        chainId: CHAIN_C,
        landed: [CHAIN_C],
        assets: { UBNB: (1n * 10n ** 18n).toString() },
      });
      // Verse 19: UBNB on A, where the fake BNB feed is available -> priced at 600.
      await seedRow(pool, {
        verseId: 19n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UBNB: (1n * 10n ** 18n).toString() },
      });
      // Verse 13: no treasury snapshot at all -> not a candidate, column stays null.
      await seedRow(pool, { verseId: 13n, chainId: CHAIN_A, landed: [CHAIN_A] });

      const first = await world.lane.refreshValuation();
      // candidates counts distinct verses with a snapshot (6); written is the
      // pass statement's RETURNING count: 11/17 compute NULL and are already
      // NULL, so they are not rewritten.
      expect(first).toMatchObject({
        candidates: 6,
        written: 4,
        skippedStable: 2,
        skippedUnchangedPrices: false,
        unpricedAssets: { UETH: 1, UBNB: 1 },
      });

      const seven = await treasuryRow(pool, 7n);
      expect(seven?.treasury_usd).toBe('150.000000'); // 100 UUSD + 50 USDC, DOGE ignored
      expect(seven?.treasury_assets).toEqual({
        UUSD: (100n * 10n ** 18n).toString(),
        USDC: '50000000',
        DOGE: '999999999', // stored snapshot untouched
      });
      expect((await treasuryRow(pool, 9n))?.treasury_usd).toBe('4000.000000');
      // An unpriced held asset makes the whole verse NULL, never a partial sum.
      expect((await treasuryRow(pool, 11n))?.treasury_usd).toBeNull();
      // C's subset excludes USDC: only the 10 UUSD count here.
      expect((await treasuryRow(pool, 15n))?.treasury_usd).toBe('10.000000');
      // No BNB feed on C: the real balance is kept, the verse value is NULL.
      expect((await treasuryRow(pool, 17n))?.treasury_usd).toBeNull();
      expect((await treasuryRow(pool, 17n))?.treasury_assets).toEqual({
        UBNB: (1n * 10n ** 18n).toString(),
      });
      // A BNB feed (injected here) makes UBNB priceable without code changes.
      expect((await treasuryRow(pool, 19n))?.treasury_usd).toBe('600.000000');
      expect((await treasuryRow(pool, 13n))?.treasury_usd).toBeNull();

      // The 20-minute pass did not touch the RPC port or the governor reader.
      expect(world.ports.multicalls).toBe(0);
      expect(world.ports.governorLookups).toBe(0);

      // A new ETH price is the only input needed to move the USD scalar.
      priceTable[CHAIN_B] = { ETH: 3000n * USD_SCALE, BNB: null };
      const second = await world.lane.refreshValuation();
      // Only verse 9 moves >3%; 11/17 stay NULL and the rest keep their value.
      expect(second).toMatchObject({
        candidates: 6,
        written: 1,
        skippedStable: 5,
        skippedUnchangedPrices: false,
        unpricedAssets: { UETH: 1, UBNB: 1 },
      });
      expect((await treasuryRow(pool, 9n))?.treasury_usd).toBe('6000.000000');
      expect((await treasuryRow(pool, 7n))?.treasury_usd).toBe('150.000000');
      expect((await treasuryRow(pool, 19n))?.treasury_usd).toBe('600.000000');
      expect(world.ports.multicalls).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('issues exactly one multicall for the target verse and reads only that chain subset', async () => {
    const priceTable: TreasuryPriceSnapshot = {
      [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null },
      [CHAIN_B]: { ETH: 2000n * USD_SCALE, BNB: null },
      [CHAIN_C]: { ETH: null, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      // Governor lives on B, which has no USDC entry: USDC is never requested.
      world.ports.governor = { chainId: CHAIN_B, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 100n * 10n ** 18n);
      world.ports.balances.set(UETH.toLowerCase(), 2n * 10n ** 18n);
      world.ports.balances.set(USDC.toLowerCase(), 50_000_000n);

      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        await seedRow(pool, { verseId: 7n, chainId, landed: [CHAIN_A, CHAIN_B, CHAIN_C] });
      }
      // A bystander verse must not be read or written.
      await seedRow(pool, { verseId: 8n, chainId: CHAIN_A, landed: [CHAIN_A] });

      const result = await world.lane.syncBalances(7n);
      expect(result).toEqual({
        verseId: '7',
        treasuryChainId: CHAIN_B,
        written: true,
        superseded: false,
        failedTokens: [],
      });
      expect(world.ports.multicalls).toBe(1);
      expect(world.ports.requested).toHaveLength(1);
      expect(world.ports.requested[0]).toEqual(['UUSD', 'UETH']);

      const expectedAssets = {
        UUSD: (100n * 10n ** 18n).toString(),
        UETH: (2n * 10n ** 18n).toString(),
      };
      const row = await treasuryRow(pool, 7n);
      expect(row?.treasury_assets).toEqual(expectedAssets);
      expect(row?.treasury_usd).toBe('4100.000000'); // 100 + 2 x 2000
      // The three landed chain rows share one verse-level row: no fan-out.
      const { rows: countRows } = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM verse_totals WHERE verse_id = '7'::numeric`,
      );
      expect(countRows[0]?.count).toBe('1');
      const bystander = await treasuryRow(pool, 8n);
      expect(bystander).toEqual({ treasury_assets: {}, treasury_usd: null });
    } finally {
      await world.pool.end();
    }
  });

  it('skips a stale balance write when a newer snapshot is already stored', async () => {
    const priceTable: TreasuryPriceSnapshot = {
      [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null },
      [CHAIN_B]: { ETH: 2000n * USD_SCALE, BNB: null },
      [CHAIN_C]: { ETH: null, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      world.ports.governor = { chainId: CHAIN_B, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 100n * 10n ** 18n);
      await seedRow(pool, { verseId: 41n, chainId: CHAIN_B, landed: [CHAIN_B] });
      // A live read newer than anything this read could see: the balance moved
      // to 7 UUSD after the stored snapshot was taken.
      await pool.query(
        `UPDATE verse_totals
         SET treasury_assets = '{"UUSD":"7000000000000000000"}'::jsonb,
             treasury_usd = 7,
             treasury_as_of = now() + interval '1 hour'
         WHERE verse_id = '41'::numeric`,
      );

      const result = await world.lane.syncBalances(41n);

      // The settle counts as done (the stored state is fresher than this read),
      // but the stale 100 must not land over the 7.
      expect(result).toEqual({
        verseId: '41',
        treasuryChainId: CHAIN_B,
        written: true,
        superseded: true,
        failedTokens: [],
      });
      const row = await treasuryRow(pool, 41n);
      expect(row?.treasury_assets).toEqual({ UUSD: (7n * 10n ** 18n).toString() });
      expect(row?.treasury_usd).toBe('7.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('lets a fresher balance read overwrite an older stored snapshot', async () => {
    const priceTable: TreasuryPriceSnapshot = {
      [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null },
      [CHAIN_B]: { ETH: 2000n * USD_SCALE, BNB: null },
      [CHAIN_C]: { ETH: null, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      world.ports.governor = { chainId: CHAIN_B, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 7n * 10n ** 18n);
      await seedRow(pool, { verseId: 42n, chainId: CHAIN_B, landed: [CHAIN_B] });
      await pool.query(
        `UPDATE verse_totals
         SET treasury_assets = '{"UUSD":"1000000000000000000"}'::jsonb,
             treasury_usd = 100,
             treasury_as_of = now() - interval '1 hour'
         WHERE verse_id = '42'::numeric`,
      );

      const result = await world.lane.syncBalances(42n);

      expect(result).toMatchObject({ written: true, superseded: false });
      const row = await treasuryRow(pool, 42n);
      expect(row?.treasury_assets).toEqual({ UUSD: (7n * 10n ** 18n).toString() });
      expect(row?.treasury_usd).toBe('7.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('does not let a revaluation overwrite a snapshot read after the pass started', async () => {
    // The pass values the assets it read in its statement snapshot. A balance
    // sync whose read started later (treasury_as_of in the future here, standing
    // in for a concurrent commit) is newer and must win even when its stored USD
    // is far from this pass's valuation.
    const world = setupWorld({});
    try {
      await seedRow(pool, {
        verseId: 70n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UUSD: (100n * 10n ** 18n).toString() },
      });
      await pool.query(
        `UPDATE verse_totals
         SET treasury_usd = 1,
             treasury_as_of = now() + interval '1 hour'
         WHERE verse_id = '70'::numeric`,
      );

      const result = await world.lane.refreshValuation();

      expect(result.written).toBe(0);
      expect((await treasuryRow(pool, 70n))?.treasury_usd).toBe('1.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('does not pair a concurrent newer asset snapshot with the pass older valuation', async () => {
    const world = setupWorld({});
    const writer = await pool.connect();
    try {
      await seedRow(pool, {
        verseId: 71n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UUSD: (100n * 10n ** 18n).toString() },
      });
      await pool.query(
        `UPDATE verse_totals SET treasury_usd = 1, treasury_as_of = NULL
         WHERE verse_id = '71'::numeric`,
      );

      // A balance read that started before the pass but commits while its
      // statement is running: the pass snapshot still sees the old assets.
      await writer.query('BEGIN');
      await writer.query(
        `UPDATE verse_totals
         SET treasury_assets = '{"UUSD":"200000000000000000000"}'::jsonb,
             treasury_usd = 1,
             treasury_as_of = now() - interval '1 hour'
         WHERE verse_id = '71'::numeric`,
      );
      const pending = world.lane.refreshValuation();
      let blocked = false;
      for (let attempt = 0; attempt < 100; attempt += 1) {
        const { rows } = await pool.query(
          `SELECT 1 FROM pg_stat_activity
           WHERE wait_event_type = 'Lock' AND query LIKE '%window_page%' LIMIT 1`,
        );
        if (rows.length > 0) {
          blocked = true;
          break;
        }
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      expect(blocked).toBe(true);
      await writer.query('COMMIT');

      const result = await pending;
      expect(result.written).toBe(0);
      const row = await treasuryRow(pool, 71n);
      expect(row?.treasury_assets).toEqual({ UUSD: (200n * 10n ** 18n).toString() });
      expect(row?.treasury_usd).toBe('1.000000');
    } finally {
      await writer.query('ROLLBACK').catch(() => {});
      writer.release();
      await world.pool.end();
    }
  });

  it('leaves treasury_usd null for a verse without a governor and never reads balances', async () => {
    const world = setupWorld({});
    try {
      await seedRow(pool, { verseId: 21n, chainId: CHAIN_A, landed: [CHAIN_A, CHAIN_B] });
      await seedRow(pool, { verseId: 21n, chainId: CHAIN_B, landed: [CHAIN_A, CHAIN_B] });

      const result = await world.lane.syncBalances(21n);
      expect(result).toEqual({
        verseId: '21',
        treasuryChainId: null,
        written: true,
        superseded: false,
        failedTokens: [],
      });
      expect(world.ports.multicalls).toBe(0);
      // NULL keeps the row in reconcile's missing-treasury repair channel; a
      // zero here would look like a verified empty treasury forever.
      expect((await treasuryRow(pool, 21n))?.treasury_usd).toBeNull();
      expect((await treasuryRow(pool, 21n))?.treasury_assets).toEqual({});
    } finally {
      await world.pool.end();
    }
  });

  it('batch-syncs with one governor query per chain and one multicall per verse', async () => {
    const world = setupWorld({});
    try {
      world.ports.governor = { chainId: CHAIN_B, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 100n * 10n ** 18n);
      await seedRow(pool, { verseId: 7n, chainId: CHAIN_B, landed: [CHAIN_B] });
      await seedRow(pool, { verseId: 8n, chainId: CHAIN_B, landed: [CHAIN_B] });

      const results = await world.lane.syncBalancesBatch([7n, 8n], {
        retrySealedWithoutGovernor: true,
      });

      const expected = {
        treasuryChainId: CHAIN_B,
        written: true,
        superseded: false,
        failedTokens: [],
      };
      expect(results.get('7')).toEqual({ verseId: '7', ...expected });
      expect(results.get('8')).toEqual({ verseId: '8', ...expected });
      // One resolveGovernors call for the batch (only chain B has candidates),
      // not one per verse; balances are still one multicall each (the RPC floor).
      expect(world.ports.governorBatchCalls).toBe(1);
      expect(world.ports.multicalls).toBe(2);
      expect((await treasuryRow(pool, 7n))?.treasury_usd).toBe('100.000000');
      expect((await treasuryRow(pool, 8n))?.treasury_usd).toBe('100.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('preserves a stored snapshot when the governor briefly reads as absent', async () => {
    const world = setupWorld({});
    try {
      // Momentarily-null subgraph governor: the verse already has balances.
      await seedRow(pool, {
        verseId: 23n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UUSD: (7n * 10n ** 18n).toString() },
      });
      await pool.query(`UPDATE verse_totals SET treasury_usd = 7 WHERE verse_id = '23'::numeric`);

      const result = await world.lane.syncBalances(23n);
      expect(result).toEqual({
        verseId: '23',
        treasuryChainId: null,
        written: false,
        superseded: false,
        failedTokens: [],
      });
      expect((await treasuryRow(pool, 23n))?.treasury_assets).toEqual({
        UUSD: (7n * 10n ** 18n).toString(),
      });
      expect((await treasuryRow(pool, 23n))?.treasury_usd).toBe('7.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('preserves the stored snapshot when a whitelisted balance read fails', async () => {
    const world = setupWorld({});
    try {
      world.ports.governor = { chainId: CHAIN_A, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 7n * 10n ** 18n);
      world.ports.failures.add(USDC.toLowerCase());
      await seedRow(pool, {
        verseId: 31n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UUSD: (7n * 10n ** 18n).toString() },
      });

      const result = await world.lane.syncBalances(31n);
      expect(result).toEqual({
        verseId: '31',
        treasuryChainId: CHAIN_A,
        written: false,
        superseded: false,
        failedTokens: ['USDC'],
      });
      expect(world.ports.multicalls).toBe(1);
      const row = await treasuryRow(pool, 31n);
      expect(row?.treasury_assets).toEqual({ UUSD: (7n * 10n ** 18n).toString() });
      expect(row?.treasury_usd).toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('keeps a bnb-family balance while writing a NULL verse value without a BNB feed', async () => {
    const world = setupWorld({ [CHAIN_C]: { ETH: null, BNB: null } });
    try {
      world.ports.governor = { chainId: CHAIN_C, address: GOVERNOR };
      world.ports.balances.set(UBNB.toLowerCase(), 10n ** 18n);
      await seedRow(pool, { verseId: 51n, chainId: CHAIN_C, landed: [CHAIN_C] });

      const sync = await world.lane.syncBalances(51n);
      expect(sync.written).toBe(true);
      expect(world.ports.multicalls).toBe(1);
      const afterSync = await treasuryRow(pool, 51n);
      expect(afterSync?.treasury_assets).toEqual({ UBNB: (10n ** 18n).toString() });
      expect(afterSync?.treasury_usd).toBeNull();

      const refresh = await world.lane.refreshValuation();
      expect(refresh).toMatchObject({
        candidates: 1,
        written: 0,
        skippedStable: 1,
        unpricedAssets: { UBNB: 1 },
      });
      const afterRefresh = await treasuryRow(pool, 51n);
      // The balance is a real onchain reading; only its price is missing, so
      // the verse value is NULL rather than a partial (zero) sum.
      expect(afterRefresh?.treasury_assets).toEqual({ UBNB: (10n ** 18n).toString() });
      expect(afterRefresh?.treasury_usd).toBeNull();
      expect(world.ports.multicalls).toBe(1); // the refresh pass added no RPC
    } finally {
      await world.pool.end();
    }
  });

  it('writes NULL for a mixed priced/unpriced snapshot instead of a partial sum', async () => {
    const world = setupWorld({ [CHAIN_C]: { ETH: null, BNB: null } });
    try {
      world.ports.governor = { chainId: CHAIN_C, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 100n * 10n ** 18n);
      world.ports.balances.set(UBNB.toLowerCase(), 10n ** 18n);
      await seedRow(pool, { verseId: 52n, chainId: CHAIN_C, landed: [CHAIN_C] });

      const assets = {
        UUSD: (100n * 10n ** 18n).toString(),
        UBNB: (10n ** 18n).toString(),
      };

      const sync = await world.lane.syncBalances(52n);
      expect(sync.written).toBe(true);
      const afterSync = await treasuryRow(pool, 52n);
      expect(afterSync?.treasury_assets).toEqual(assets);
      expect(afterSync?.treasury_usd).toBeNull();

      const refresh = await world.lane.refreshValuation();
      expect(refresh).toMatchObject({
        candidates: 1,
        written: 0,
        skippedStable: 1,
        unpricedAssets: { UBNB: 1 },
      });
      const afterRefresh = await treasuryRow(pool, 52n);
      expect(afterRefresh?.treasury_assets).toEqual(assets);
      expect(afterRefresh?.treasury_usd).toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('writes the priced sum when an unpriced asset has a zero balance', async () => {
    const world = setupWorld({ [CHAIN_C]: { ETH: null, BNB: null } });
    try {
      world.ports.governor = { chainId: CHAIN_C, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 100n * 10n ** 18n);
      await seedRow(pool, { verseId: 53n, chainId: CHAIN_C, landed: [CHAIN_C] });

      const sync = await world.lane.syncBalances(53n);
      expect(sync.written).toBe(true);
      const row = await treasuryRow(pool, 53n);
      expect(row?.treasury_assets).toEqual({ UUSD: (100n * 10n ** 18n).toString() });
      expect(row?.treasury_usd).toBe('100.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('never counts assets outside the whitelist even when they sit in treasury_assets', async () => {
    const world = setupWorld({ [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null } });
    try {
      await seedRow(pool, {
        verseId: 41n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { DOGE: (1_000_000n * 10n ** 18n).toString() },
      });
      const result = await world.lane.refreshValuation();
      expect(result).toMatchObject({
        candidates: 1,
        written: 1,
        unpricedAssets: {},
      });
      expect((await treasuryRow(pool, 41n))?.treasury_usd).toBe('0.000000');
      expect(world.ports.multicalls).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('counts the whitelisted part and ignores a stored symbol outside the whitelist', async () => {
    const world = setupWorld({ [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null } });
    try {
      await seedRow(pool, {
        verseId: 42n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: {
          DOGE: (1_000_000n * 10n ** 18n).toString(),
          UUSD: (100n * 10n ** 18n).toString(),
        },
      });
      const result = await world.lane.refreshValuation();
      expect(result).toMatchObject({
        candidates: 1,
        written: 1,
        unpricedAssets: {},
      });
      const row = await treasuryRow(pool, 42n);
      expect(row?.treasury_assets).toEqual({
        DOGE: (1_000_000n * 10n ** 18n).toString(),
        UUSD: (100n * 10n ** 18n).toString(),
      });
      expect(row?.treasury_usd).toBe('100.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('revalues and thresholds in one UPDATE with no per-row SELECT', async () => {
    const recorded: Array<{ text: string; params: unknown[] }> = [];
    const fakePool = {
      async query(text: string, params: unknown[] = []) {
        recorded.push({ text, params });
        if (text.includes('service_heartbeat')) return { rows: [], rowCount: 0 };
        if (text.includes('SELECT now() AS now'))
          return { rows: [{ now: new Date() }], rowCount: 1 };
        if (text.includes('to_char(now()')) {
          return { rows: [{ now: new Date().toISOString() }], rowCount: 1 };
        }
        if (text.includes('count(*)::text AS rows FROM verse_totals')) {
          return { rows: [{ rows: '3' }], rowCount: 1 };
        }
        if (text.includes('AS window_rows')) {
          // The stats and the write ride one statement, so `written` is that
          // statement's own RETURNING count — a top-level SELECT is one row.
          return {
            rows: [
              {
                window_rows: '3',
                last_verse_id: '3',
                has_more: false,
                candidates: '3',
                unpriced: {},
                written: '2',
              },
            ],
            rowCount: 1,
          };
        }
        return { rows: [], rowCount: 0 };
      },
      async connect() {
        return {
          query: (text: string, params?: unknown[]) => fakePool.query(text, params ?? []),
          release() {},
        };
      },
    };
    const lane = createTreasuryLane({
      pool: fakePool as unknown as Pool,
      whitelist: subsetWhitelist,
      balances: {
        async readBalances() {
          return new Map<string, bigint | null>();
        },
      },
      governors: {
        async resolveGovernor() {
          return null;
        },
        async resolveGovernors() {
          return { resolved: new Map<string, Address | null>(), failed: 0 };
        },
      },
      prices: () => ({ [CHAIN_A]: { ETH: 2_500n * USD_SCALE, BNB: null } }),
      logger: silentLogger,
    });

    const result = await lane.refreshValuation();
    expect(result).toMatchObject({ candidates: 3, written: 2, skippedStable: 1 });

    const passes = recorded.filter((entry) => /UPDATE\s+verse_totals/i.test(entry.text));
    expect(passes).toHaveLength(1);
    expect(passes[0]!.text).toMatch(/RETURNING 1/i);
    // Stats and write are one statement: the window aggregates and the count of
    // the write's RETURNING rows live in the same text.
    expect(passes[0]!.text).toMatch(/AS window_rows/i);
    expect(passes[0]!.text).toMatch(/count\(\*\)::text FROM upd/i);
    expect(passes[0]!.text).toMatch(
      /abs\(v\.usd - t\.treasury_usd\) \* 10000 > t\.treasury_usd \* \$5::numeric/,
    );
    // No per-verse SELECT: the pass is one count and one window statement
    // (each windowed by LIMIT, never one query per verse).
    expect(recorded.some((entry) => /WHERE\s+verse_id\s*=\s*\$1/i.test(entry.text))).toBe(false);
    expect(recorded.filter((entry) => /verse_totals/i.test(entry.text))).toHaveLength(2);
  });

  it('does not rewrite an unchanged UUSD-only value when the feed moves', async () => {
    const priceTable: Record<number, TreasuryFeedPrices> = {
      [CHAIN_A]: { ETH: 2_500n * USD_SCALE, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      await seedRow(pool, {
        verseId: 67n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UUSD: (100n * 10n ** 18n).toString() },
      });
      const first = await world.lane.refreshValuation();
      expect(first).toMatchObject({ candidates: 1, written: 1 });
      await pool.query(
        `UPDATE verse_totals SET updated_at = timestamptz '2020-01-01 00:00:00+00'
         WHERE verse_id = '67'::numeric`,
        [],
      );
      const before = await rowUpdatedAt(pool, 67n);

      // A different feed vector forces a real pass; the UUSD value is exactly
      // unchanged (par), so the row is not rewritten.
      priceTable[CHAIN_A] = { ETH: 2_600n * USD_SCALE, BNB: null };
      const second = await world.lane.refreshValuation();
      expect(second).toMatchObject({
        candidates: 1,
        written: 0,
        skippedStable: 1,
        skippedUnchangedPrices: false,
      });
      expect((await treasuryRow(pool, 67n))?.treasury_usd).toBe('100.000000');
      expect(await rowUpdatedAt(pool, 67n)).toBe(before);
    } finally {
      await world.pool.end();
    }
  });

  it('truncates fractional micros per asset exactly like treasuryUsdMicros', async () => {
    // A 6-decimal UETH entry; priced by the native feed at $1.50, 3 base units
    // are 4.5 micro-USD. BigInt division truncates to 4; numeric division in
    // SQL must do the same (rounding would write 5).
    const fractional = buildWhitelist(CHAIN_A, [{ ...UETH_ENTRY, decimals: 6 }]);
    const chainWhitelist = { [CHAIN_A]: fractional };
    const prices: TreasuryPriceSnapshot = {
      [CHAIN_A]: { ETH: 150_000_000n, BNB: null },
    };
    const world = setupWorld(prices, chainWhitelist);
    try {
      await seedRow(pool, {
        verseId: 69n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UETH: '3' },
      });
      const result = await world.lane.refreshValuation();
      expect(result).toMatchObject({ candidates: 1, written: 1 });

      const expected = formatUsdMicros(
        treasuryUsdMicros(
          fractional,
          new Map([['UETH', 3n]]),
          createTreasuryPriceResolver([CHAIN_A], chainWhitelist, prices),
        ).usdMicros,
      );
      expect(expected).toBe('0.000004');
      expect((await treasuryRow(pool, 69n))?.treasury_usd).toBe(expected);
    } finally {
      await world.pool.end();
    }
  });

  it('skips the whole pass when the price vector is unchanged, with zero SQL updates', async () => {
    const priceTable: Record<number, TreasuryFeedPrices> = {
      [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      await seedRow(pool, {
        verseId: 61n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UETH: (10n * 10n ** 18n).toString() },
      });
      const first = await world.lane.refreshValuation();
      expect(first).toMatchObject({ candidates: 1, written: 1, skippedUnchangedPrices: false });

      const spy = vi.spyOn(world.pool, 'query');
      const second = await world.lane.refreshValuation();
      expect(second).toMatchObject({
        candidates: 0,
        written: 0,
        skippedUnchangedPrices: true,
        skipped: true,
      });
      const updates = spy.mock.calls.filter((call) =>
        /UPDATE\s+verse_totals/i.test(String(call[0])),
      );
      expect(updates).toHaveLength(0);
      // The stored value survives untouched (the pass never read a row).
      expect((await treasuryRow(pool, 61n))?.treasury_usd).toBe('25000.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the stored row when a revaluation moves less than the threshold', async () => {
    const priceTable: Record<number, TreasuryFeedPrices> = {
      [CHAIN_A]: { ETH: 10_000n * USD_SCALE, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      await seedRow(pool, {
        verseId: 63n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UETH: (10n ** 18n).toString() },
      });
      const first = await world.lane.refreshValuation();
      expect(first).toMatchObject({ written: 1 });
      await pool.query(
        `UPDATE verse_totals SET updated_at = timestamptz '2020-01-01 00:00:00+00'
         WHERE verse_id = '63'::numeric`,
        [],
      );
      const before = await rowUpdatedAt(pool, 63n);

      // +2%: inside the default 3% (300 bps) band, so no row version is made.
      priceTable[CHAIN_A] = { ETH: 10_200n * USD_SCALE, BNB: null };
      const stable = await world.lane.refreshValuation();
      expect(stable).toMatchObject({
        candidates: 1,
        written: 0,
        skippedStable: 1,
        skippedUnchangedPrices: false,
      });
      const afterStable = await treasuryRow(pool, 63n);
      expect(afterStable?.treasury_usd).toBe('10000.000000');
      expect(await rowUpdatedAt(pool, 63n)).toBe(before);

      // +4%: outside the band, so the row is rewritten and updated_at advances.
      priceTable[CHAIN_A] = { ETH: 10_400n * USD_SCALE, BNB: null };
      const moved = await world.lane.refreshValuation();
      expect(moved).toMatchObject({ written: 1, skippedStable: 0 });
      expect((await treasuryRow(pool, 63n))?.treasury_usd).toBe('10400.000000');
      expect(await rowUpdatedAt(pool, 63n)).not.toBe(before);
    } finally {
      await world.pool.end();
    }
  });

  it('doubles the effective interval when a pass runs longer than its window', async () => {
    const priceTable: Record<number, TreasuryFeedPrices> = {
      [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null },
    };
    // Fake clock: the pass starts at 0 and ends 25 minutes later.
    let clock = 0;
    const world = setupWorld(priceTable, subsetWhitelist, {
      intervalMs: 20 * 60_000,
      now: () => {
        const value = clock;
        clock += 25 * 60_000;
        return value;
      },
    });
    try {
      await seedRow(pool, {
        verseId: 65n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UETH: (10n ** 18n).toString() },
      });
      const result = await world.lane.refreshValuation();
      expect(result.lastDurationMs).toBe(25 * 60_000);
      // max(20 min configured, 2 × 25 min measured)
      expect(result.intervalMs).toBe(50 * 60_000);

      const report = await health({
        pool: world.pool,
        config: { chains: [CHAIN_A, CHAIN_B, CHAIN_C] },
      });
      expect(report.treasury).toMatchObject({
        intervalMs: 50 * 60_000,
        lastDurationMs: 25 * 60_000,
      });
      expect(report.treasury.freshnessSeconds).not.toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('rolls a 10k-row table exactly once per cycle at a constant rate', async () => {
    const rows = 10_000;
    const targetCycleSeconds = 100;
    const budget = 100;
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       SELECT g, $1, 'locked' FROM generate_series(1, $2::int) AS g`,
      [CHAIN_A, rows],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids, treasury_assets)
       SELECT g, 'UUSD', ARRAY[$1::int], '{"UETH":"1000000000000000000"}'::jsonb
       FROM generate_series(1, $2::int) AS g`,
      [CHAIN_A, rows],
    );

    // A fresh price vector every round defeats the unchanged-price skip; the
    // stored usd is NULL, so every processed verse is written exactly once.
    let round = 0;
    // The cycle is measured from the spacing of real passes, so the clock is
    // ours: one tick interval between pass starts.
    let clockMs = 1_700_000_000_000;
    const ports = createFakePorts();
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      targetCycleSeconds,
      now: () => clockMs,
      logger: silentLogger,
    });
    let writtenTotal = 0;
    for (let index = 0; index < rows / budget; index += 1) {
      round += 1;
      const result = await lane.refreshValuation();
      expect(result.budgetPerSecond).toBe(budget);
      // Nothing to measure before the second pass; at nominal cadence the
      // measured cycle lands on the target.
      expect(result.measuredCycleSeconds).toBe(index === 0 ? null : rows / budget);
      expect(result.targetCycleSeconds).toBe(targetCycleSeconds);
      expect(result.written).toBe(budget);
      writtenTotal += result.written;
      const expectedCursor = index === rows / budget - 1 ? '0' : String((index + 1) * budget + 1);
      expect(result.cursor).toBe(expectedCursor);
      clockMs += 1_000;
    }
    expect(writtenTotal).toBe(rows);
    const { rows: nullRows } = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_totals WHERE treasury_usd IS NULL',
    );
    expect(nullRows[0]?.count).toBe('0');

    const report = await health({
      pool,
      config: { chains: [CHAIN_A, CHAIN_B, CHAIN_C] },
    });
    expect(report.treasury).toMatchObject({
      targetCycleSeconds,
      budgetPerSecond: budget,
      measuredCycleSeconds: rows / budget,
      cursor: '0',
    });
    // Ten 100-row passes over a 10k-row table: ~3 s on an idle database and well
    // past the 5 s default once the rest of the suite runs beside it.
  }, 30_000);

  it('measures the cycle from real pass spacing, so a skipped tick doubles it', async () => {
    const rows = 1_000;
    const targetCycleSeconds = 100;
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       SELECT g, $1, 'locked' FROM generate_series(1, $2::int) AS g`,
      [CHAIN_A, rows],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids, treasury_assets)
       SELECT g, 'UUSD', ARRAY[$1::int], '{"UETH":"1000000000000000000"}'::jsonb
       FROM generate_series(1, $2::int) AS g`,
      [CHAIN_A, rows],
    );

    // budget = ceil(1000 / 100) = 10 rows per pass at a 1 s tick.
    let round = 0;
    let clockMs = 1_700_000_000_000;
    const ports = createFakePorts();
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      targetCycleSeconds,
      now: () => clockMs,
      logger: silentLogger,
    });

    round += 1;
    await lane.refreshValuation();
    clockMs += 1_000;
    round += 1;
    // One tick between pass starts: the measured cycle equals the target.
    expect((await lane.refreshValuation()).measuredCycleSeconds).toBe(100);

    // The next tick found the previous pass still running and was skipped, so
    // the passes are two ticks apart: the derived value would still say 100.
    clockMs += 2_000;
    round += 1;
    expect((await lane.refreshValuation()).measuredCycleSeconds).toBe(200);

    // An unchanged price vector skips the pass; the rotation did not advance,
    // so the last measurement stands.
    clockMs += 1_000;
    expect(await lane.refreshValuation()).toMatchObject({
      skipped: true,
      measuredCycleSeconds: 200,
    });
  });

  it('does not inflate the cycle on the pass that wraps past a short table tail', async () => {
    // 31 rows at 10 rows per pass: the fourth pass covers the one-row tail and
    // wraps. A rotation is four passes however short its last pass is.
    await seedUniformRows(pool, 31);
    let round = 0;
    let clockMs = 1_700_000_000_000;
    const ports = createFakePorts();
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      // ceil(31 / 4) = 8 rows/s, floored to the 10 rows/s minimum: 10 per pass.
      targetCycleSeconds: 4,
      now: () => clockMs,
      logger: silentLogger,
    });
    const cycleOfNextPass = async (): Promise<number | null> => {
      round += 1;
      const result = await lane.refreshValuation();
      clockMs += 1_000;
      return result.measuredCycleSeconds;
    };

    expect(await cycleOfNextPass()).toBeNull();
    expect(await cycleOfNextPass()).toBe(4);
    expect(await cycleOfNextPass()).toBe(4);
    // The wrapping pass processes one row; the cycle is still four ticks.
    expect(await cycleOfNextPass()).toBe(4);
  });

  it('records the age of the price snapshot each pass valued with, for health', async () => {
    await seedUniformRows(pool, 3);
    let round = 0;
    let ageSeconds: number | null = null;
    const ports = createFakePorts();
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      targetCycleSeconds: 60,
      priceSnapshotAgeSeconds: () => ageSeconds,
      logger: silentLogger,
    });
    const snapshotAge = async (): Promise<number | null> =>
      (await health({ pool, config: { chains: [CHAIN_A, CHAIN_B, CHAIN_C] } })).treasury
        .priceSnapshotAgeSeconds;

    round += 1;
    await lane.refreshValuation();
    expect(await snapshotAge()).toBeNull();

    // The feed has been unreachable for ten minutes: the pass still valued with
    // the retained snapshot, and the note says how old that price is.
    ageSeconds = 600;
    round += 1;
    await lane.refreshValuation();
    expect(await snapshotAge()).toBe(600);
  });

  it("caps one statement's window and rotates in committed sub-batches", async () => {
    const rows = 30;
    await seedUniformRows(pool, rows);

    // A fresh price vector every round defeats the unchanged-price skip.
    let round = 0;
    const ports = createFakePorts();
    const updates: Array<{ cursor: string; win: string }> = [];
    const lane = createTreasuryLane({
      pool: instrumentedPool(pool, updates),
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      targetCycleSeconds: 3,
      maxWindowRows: 4,
      logger: silentLogger,
    });

    // budget = ceil(30 / 3) = 10 rows per round, capped at 4 per statement:
    // every round runs as 4 + 4 + 2 committed sub-batches.
    round += 1;
    const first = await lane.refreshValuation();
    expect(first).toMatchObject({
      candidates: 10,
      written: 10,
      cursor: '11',
      budgetPerSecond: 10,
      // The cycle is measured between real passes: nothing to report on the first.
      measuredCycleSeconds: null,
    });
    expect(updates).toEqual([
      { cursor: '0', win: '4' },
      { cursor: '5', win: '4' },
      { cursor: '9', win: '2' },
    ]);

    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 10, cursor: '21' });
    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 10, cursor: '0' });

    // The whole table was covered exactly once through the capped sub-batches.
    const { rows: nullRows } = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_totals WHERE treasury_usd IS NULL',
    );
    expect(nullRows[0]?.count).toBe('0');
  });

  it('persists the cursor at the last committed sub-batch when a later statement fails', async () => {
    const rows = 30;
    await seedUniformRows(pool, rows);

    let round = 0;
    const ports = createFakePorts();
    const updates: Array<{ cursor: string; win: string }> = [];
    const failAt = { current: 2 };
    const lane = createTreasuryLane({
      pool: instrumentedPool(pool, updates, failAt),
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      targetCycleSeconds: 3,
      maxWindowRows: 4,
      logger: silentLogger,
    });

    round += 1;
    // Sub-batch 1 (verses 1-4) commits; sub-batch 2's UPDATE dies, so the
    // round fails after — not before — the committed boundary.
    await expect(lane.refreshValuation()).rejects.toThrow('sub-batch statement boom');
    const { rows: noteRows } = await pool.query<{ note: string }>(
      'SELECT note FROM service_heartbeat WHERE id = $1',
      [TREASURY_LANE_ID],
    );
    expect(JSON.parse(noteRows[0]?.note ?? '{}').cursor).toBe('5');
    const { rows: writtenRows } = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_totals WHERE treasury_usd IS NOT NULL',
    );
    expect(writtenRows[0]?.count).toBe('4');

    // The next rounds resume exactly at the committed boundary and finish the
    // table exactly once (idempotent replay never re-values a committed verse).
    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 10, cursor: '15' });
    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 10, cursor: '25' });
    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 6, cursor: '0' });
    const { rows: nullRows } = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_totals WHERE treasury_usd IS NULL',
    );
    expect(nullRows[0]?.count).toBe('0');
  });

  it('re-runs instead of skipping after a failed round, then skips once complete', async () => {
    const rows = 30;
    await seedUniformRows(pool, rows);

    let round = 0;
    const ports = createFakePorts();
    const updates: Array<{ cursor: string; win: string }> = [];
    const failAt = { current: 2 };
    const lane = createTreasuryLane({
      pool: instrumentedPool(pool, updates, failAt),
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      targetCycleSeconds: 3,
      maxWindowRows: 4,
      logger: silentLogger,
    });

    // Round 1 dies on sub-batch 2; verses 5+ still carry no value at all.
    round += 1;
    await expect(lane.refreshValuation()).rejects.toThrow('sub-batch statement boom');

    // Round 2 runs at the SAME price vector: the interrupted round must not
    // have armed the whole-pass skip, or the unvalued tail would keep stale
    // (here: missing) values for as long as the feed stands still.
    const second = await lane.refreshValuation();
    expect(second).toMatchObject({
      skippedUnchangedPrices: false,
      written: 10,
      cursor: '15',
    });

    // A round that DOES complete records the price vector, so the identical
    // next tick skips — the rotation's designed steady state is preserved.
    const third = await lane.refreshValuation();
    expect(third).toMatchObject({
      skippedUnchangedPrices: true,
      skipped: true,
      cursor: '15',
    });

    // Fresh prices finish the cycle from the committed boundary.
    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 10, cursor: '25' });
    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 6, cursor: '0' });
    const { rows: nullRows } = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_totals WHERE treasury_usd IS NULL',
    );
    expect(nullRows[0]?.count).toBe('0');
  });

  it('polls the governance feed from the head, upserts dirty rows and persists per-feed seq cursors', async () => {
    const head = { block: 1_000n, deployment: 'QmTestDeployment' };
    const calls: Array<{ chainId: number; cursors: TreasuryEventCursors }> = [];
    const enqueued: DirtyRef[] = [];
    const next: TreasuryEventCursors = {
      deployments: 1_000_000_000n,
      activities: 1_000_000_001n,
      claims: 1_000_000_002n,
    };
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: createFakePorts().reader,
      governors: createFakePorts().governors,
      prices: () => ({}),
      events: {
        reader: {
          async fetchTreasuryHead() {
            return head;
          },
          async fetchTreasuryEvents(chainId, cursors) {
            calls.push({ chainId, cursors });
            return { verseIds: [7n, 8n], cursors: next, events: 3 };
          },
        },
        chains: [CHAIN_B],
      },
      dirty: {
        async enqueueOrReviveDirty(refs) {
          enqueued.push(...refs);
        },
        async enqueueDirty(chainId, verseId, laneName) {
          enqueued.push({ chainId, verseId, lane: laneName });
        },
      },
      logger: silentLogger,
    });

    expect(await lane.pollEvents()).toEqual({
      queued: 2,
      chains: 1,
      errors: 0,
      errorChains: [],
    });
    const expected: DirtyRef[] = [
      { chainId: CHAIN_B, verseId: 7n, lane: 'treasury' },
      { chainId: CHAIN_B, verseId: 8n, lane: 'treasury' },
    ];
    expect(enqueued).toEqual(expected);

    const { rows } = await pool.query<{ note: string | null }>(
      'SELECT note FROM service_heartbeat WHERE id = $1',
      [TREASURY_EVENTS_LANE_ID],
    );
    expect(JSON.parse(rows[0]?.note ?? '{}')).toMatchObject({
      epoch: TREASURY_EVENT_EPOCH,
      errorChains: [],
      cursor: {
        [CHAIN_B]: {
          deployment: 'QmTestDeployment',
          deployments: '1000000000',
          activities: '1000000001',
          claims: '1000000002',
        },
      },
    });

    // First tick starts at the head block (seq = block × 1e6 - 1); the next
    // tick resumes from the per-feed cursors just persisted.
    await lane.pollEvents();
    expect(calls[0]?.cursors).toEqual({
      deployments: 999_999_999n,
      activities: 999_999_999n,
      claims: 999_999_999n,
    });
    expect(calls[1]?.cursors).toEqual(next);
  });

  it('ignores a cursor row from an older feed epoch or another deployment', async () => {
    await pool.query(
      `INSERT INTO service_heartbeat (id, beat_at, note)
       VALUES ($1, now(), $2)
       ON CONFLICT (id) DO UPDATE SET note = EXCLUDED.note`,
      [
        TREASURY_EVENTS_LANE_ID,
        JSON.stringify({
          epoch: TREASURY_EVENT_EPOCH - 1,
          cursor: {
            [CHAIN_B]: {
              deployment: 'QmOld',
              deployments: '5',
              activities: '5',
              claims: '5',
            },
          },
        }),
      ],
    );
    const calls: TreasuryEventCursors[] = [];
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: createFakePorts().reader,
      governors: createFakePorts().governors,
      prices: () => ({}),
      events: {
        reader: {
          async fetchTreasuryHead() {
            return { block: 1_000n, deployment: 'QmTestDeployment' };
          },
          async fetchTreasuryEvents(_chainId, prior) {
            calls.push(prior);
            return { verseIds: [], cursors: prior, events: 0 };
          },
        },
        chains: [CHAIN_B],
      },
      dirty: {
        async enqueueOrReviveDirty() {},
        async enqueueDirty() {},
      },
      logger: silentLogger,
    });

    await lane.pollEvents();
    // A newer epoch means a new/changed feed handler: its older events need a
    // backfill, and the stale cursor must not be trusted; start at the head.
    expect(calls[0]).toEqual({
      deployments: 999_999_999n,
      activities: 999_999_999n,
      claims: 999_999_999n,
    });
  });

  it('resets the cursor when the subgraph deployment id changes', async () => {
    await pool.query(
      `INSERT INTO service_heartbeat (id, beat_at, note)
       VALUES ($1, now(), $2)
       ON CONFLICT (id) DO UPDATE SET note = EXCLUDED.note`,
      [
        TREASURY_EVENTS_LANE_ID,
        JSON.stringify({
          epoch: TREASURY_EVENT_EPOCH,
          cursor: {
            [CHAIN_B]: {
              deployment: 'QmOldDeployment',
              deployments: '7000',
              activities: '7000',
              claims: '7000',
            },
          },
        }),
      ],
    );
    const calls: TreasuryEventCursors[] = [];
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: createFakePorts().reader,
      governors: createFakePorts().governors,
      prices: () => ({}),
      events: {
        reader: {
          async fetchTreasuryHead() {
            return { block: 2_000n, deployment: 'QmNewDeployment' };
          },
          async fetchTreasuryEvents(_chainId, prior) {
            calls.push(prior);
            return { verseIds: [], cursors: prior, events: 0 };
          },
        },
        chains: [CHAIN_B],
      },
      dirty: {
        async enqueueOrReviveDirty() {},
        async enqueueDirty() {},
      },
      logger: silentLogger,
    });

    await lane.pollEvents();
    // A reindex/graft changes the deployment id; the old seq belongs to rows
    // that may have a different ordering, so start from the new head.
    expect(calls[0]).toEqual({
      deployments: 1_999_999_999n,
      activities: 1_999_999_999n,
      claims: 1_999_999_999n,
    });
  });

  it('keeps the cursor when the feed read fails and never enqueues', async () => {
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: createFakePorts().reader,
      governors: createFakePorts().governors,
      prices: () => ({}),
      events: {
        reader: {
          async fetchTreasuryHead() {
            throw new Error('subgraph down');
          },
          async fetchTreasuryEvents() {
            throw new Error('must not read');
          },
        },
        chains: [CHAIN_B],
      },
      dirty: {
        async enqueueOrReviveDirty() {
          throw new Error('must not upsert');
        },
        async enqueueDirty() {
          throw new Error('must not enqueue');
        },
      },
      logger: silentLogger,
    });

    expect(await lane.pollEvents()).toEqual({
      queued: 0,
      chains: 1,
      errors: 1,
      errorChains: [CHAIN_B],
    });
    const { rows } = await pool.query<{ note: string | null }>(
      'SELECT note FROM service_heartbeat WHERE id = $1',
      [TREASURY_EVENTS_LANE_ID],
    );
    // A failed chain's cursor stays absent: the next poll re-fetches from head.
    expect(JSON.parse(rows[0]?.note ?? '{}')).toMatchObject({
      cursor: {},
      errorChains: [CHAIN_B],
    });
  });

  it('keeps a sealed verse retryable while the governor is not indexed yet', async () => {
    await seedRow(pool, { verseId: 31n, chainId: CHAIN_A, landed: [CHAIN_A], stage: 'locked' });
    const world = setupWorld({});
    try {
      // Dirty-drain path: no governor yet on a sealed verse -> retry, no write.
      expect(
        (await world.lane.syncBalances(31n, { retrySealedWithoutGovernor: true })).written,
      ).toBe(false);
      expect(world.ports.multicalls).toBe(0);
      expect(await treasuryRow(pool, 31n)).toEqual({ treasury_assets: {}, treasury_usd: null });

      // Backfill path (option off) keeps its terminal empty/NULL placeholder.
      expect((await world.lane.syncBalances(31n)).written).toBe(true);
      expect(await treasuryRow(pool, 31n)).toEqual({ treasury_assets: {}, treasury_usd: null });
    } finally {
      await world.pool.end();
    }
  });
});

// Whitelist catalog validation needs no database either.
it('rejects a symbol whose decimals or price family disagree across chains', () => {
  expect(() =>
    createTreasuryLane({
      pool: new Pool({ connectionString: 'postgres://127.0.0.1:1/unused' }),
      whitelist: {
        421614: [
          { symbol: 'UUSD', address: UUSD, decimals: 18, priceFamily: 'uusd', chainId: 421614 },
        ],
        84532: [
          { symbol: 'UUSD', address: UUSD, decimals: 6, priceFamily: 'uusd', chainId: 84532 },
        ],
      },
      balances: { readBalances: async () => new Map() },
      governors: {
        resolveGovernor: async () => null,
        resolveGovernors: async () => ({ resolved: new Map(), failed: 0 }),
      },
      prices: () => ({}),
    }),
  ).toThrow(/disagrees across chains/);
});

// Budget arithmetic needs no database, so it stays outside the database-gated suite.
describe('treasury refresh budget', () => {
  it('derives the refresh budget from the row count and target cycle', () => {
    // ceil(rows / targetSeconds), with a floor of 10 for small tables.
    expect(treasuryBudgetPerSecond(10_000, 100)).toBe(100);
    expect(treasuryBudgetPerSecond(1_000_000, 3600)).toBe(278);
    expect(treasuryBudgetPerSecond(5, 3600)).toBe(10);
    expect(treasuryBudgetPerSecond(0, 3600)).toBe(10);
    // The statement ceiling is what keeps the round's statements inside the
    // fixed 120 s budget at the million-verse design scale; ~20 s measured.
    expect(TREASURY_MAX_WINDOW_ROWS).toBe(50_000);
  });
});

describe('treasury asset valuation', () => {
  const prices: TreasuryPriceSnapshot = {
    [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: 600n * USD_SCALE },
  };

  function value(entries: readonly TreasuryAssetEntry[], balances: Record<string, bigint>): string {
    const chainWhitelist = { [CHAIN_A]: buildWhitelist(CHAIN_A, entries) };
    const assets = chainWhitelist[CHAIN_A]!;
    const priceOf = createTreasuryPriceResolver([CHAIN_A], chainWhitelist, prices);
    const valuation = treasuryUsdMicros(assets, new Map(Object.entries(balances)), priceOf);
    expect(valuation.unpriced).toEqual([]);
    return formatUsdMicros(valuation.usdMicros);
  }

  it('prices the four families: uusd par, stable par, ETH feed, BNB feed', () => {
    expect(value([UUSD_ENTRY], { UUSD: 10n ** 18n })).toBe('1.000000');
    expect(value([USDC_ENTRY], { USDC: 2_000_000n })).toBe('2.000000');
    expect(value([UETH_ENTRY], { UETH: 500_000_000_000_000_000n })).toBe('1250.000000'); // 0.5 x 2500
    expect(value([UBNB_ENTRY], { UBNB: 10n ** 18n })).toBe('600.000000');
  });

  it('never prices a bnb-family asset with the ETH feed', () => {
    // ETH feed present, BNB feed absent: UBNB stays unpriced, balance untouched.
    const chainWhitelist = { [CHAIN_B]: buildWhitelist(CHAIN_B, [UBNB_ENTRY]) };
    const assets = chainWhitelist[CHAIN_B]!;
    const priceOf = createTreasuryPriceResolver([CHAIN_B], chainWhitelist, {
      [CHAIN_B]: { ETH: 2500n * USD_SCALE, BNB: null },
    });
    const valuation = treasuryUsdMicros(assets, new Map([['UBNB', 10n ** 18n]]), priceOf);
    expect(valuation.usdMicros).toBe(0n);
    expect(valuation.unpriced).toEqual(['UBNB']);
  });

  it('reports a native asset with no current price instead of counting it', () => {
    const chainWhitelist = { [CHAIN_C]: buildWhitelist(CHAIN_C, [UETH_ENTRY]) };
    const valuation = treasuryUsdMicros(
      chainWhitelist[CHAIN_C]!,
      new Map([['UETH', 10n ** 18n]]),
      createTreasuryPriceResolver([CHAIN_C], chainWhitelist, {}),
    );
    expect(valuation.usdMicros).toBe(0n);
    expect(valuation.unpriced).toEqual(['UETH']);
  });
});

describe('config/chains.json treasury whitelist validation', () => {
  function chainsDocument(whitelist: unknown[]): unknown {
    return {
      chains: {
        '421614': {
          chainId: 421614,
          name: 'Arbitrum Sepolia',
          environment: 'testnet',
          rpc: { public: ['https://rpc.example'] },
          subgraphUrl: '',
          contracts: {},
          treasuryWhitelist: whitelist,
        },
      },
    };
  }

  it('accepts a per-chain subset document', () => {
    const entries = parseChainsConfig(chainsDocument([UUSD_ENTRY, UETH_ENTRY, UBNB_ENTRY]));
    expect(entries).toHaveLength(1);
    expect(entries[0]?.treasuryWhitelist.map((entry) => entry.symbol)).toEqual([
      'UUSD',
      'UETH',
      'UBNB',
    ]);
    expect(entries[0]?.treasuryWhitelist.map((entry) => entry.priceFamily)).toEqual([
      'uusd',
      'native',
      'bnb',
    ]);
  });

  it('rejects a duplicate symbol on one chain', () => {
    expect(() => parseChainsConfig(chainsDocument([UUSD_ENTRY, UUSD_ENTRY]))).toThrow(ConfigError);
  });

  it('rejects a malformed address', () => {
    expect(() => parseChainsConfig(chainsDocument([{ ...UUSD_ENTRY, address: '0x1234' }]))).toThrow(
      ConfigError,
    );
  });

  it('rejects an unknown priceFamily', () => {
    expect(() =>
      parseChainsConfig(chainsDocument([{ ...UUSD_ENTRY, priceFamily: 'usd' }])),
    ).toThrow(ConfigError);
  });

  it('rejects a family that would substitute another asset feed', () => {
    expect(() =>
      parseChainsConfig(chainsDocument([{ ...UBNB_ENTRY, priceFamily: 'native' }])),
    ).toThrow(ConfigError);
  });

  it('rejects non-integer decimals', () => {
    expect(() => parseChainsConfig(chainsDocument([{ ...UUSD_ENTRY, decimals: 18.5 }]))).toThrow(
      ConfigError,
    );
  });
});

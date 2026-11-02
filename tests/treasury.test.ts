// Treasury lane contract: real Postgres rows behind fake RPC/governor ports.
// Two properties are load-bearing:
//   1. refreshValuation (the 20-minute pass) never touches RPC: it recomputes
//      treasury_usd from the balances already stored in treasury_assets and the
//      current price snapshot. The fake balances port asserts zero calls.
//   2. syncBalances (event / first row) is the only balance reader: exactly ONE
//      multicall per verse, covering only the chain's whitelist subset.
// Money-path numerics round-trip as strings -> BigInt; nothing here touches Number.
import { fileURLToPath } from 'node:url';

import { pino } from 'pino';
import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type { Address } from 'viem';

import {
  buildWhitelist,
  type TreasuryAsset,
  type TreasuryPriceSnapshot,
  USD_SCALE,
} from '../src/metrics/treasury-assets.ts';
import {
  createTreasuryLane,
  type TreasuryBalanceReader,
  type TreasuryGovernorReader,
} from '../src/lanes/treasury.ts';

const CHAIN_A = 421614;
const CHAIN_B = 84532;
const CHAIN_C = 11155111;

const UUSD = '0x2f5aEebaD7A7273d48fC1418bFDf61a3B0966D44';
const UETH = '0x111644088892a3475920f34197413DF4e5330571';
const UBNB = '0xb8dD7f57bfBd59BaBa3786b0CBA2344CC832347C';
const USDC = '0x00000000000000000000000000000000000000c1';
// Deliberately outside the whitelist: must never be read or counted.
const DOGE = '0x00000000000000000000000000000000000000d1';
const GOVERNOR = '0x00000000000000000000000000000000000000e0';

const silentLogger = pino({ enabled: false });
const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

// ---------------------------------------------------------------------------
// Fake ports: balances (the only RPC surface) + governor resolution (Graph)
// ---------------------------------------------------------------------------

type FakePorts = {
  multicalls: number;
  governorLookups: number;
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
    },
  };
  return ports;
}

const whitelist: Record<number, readonly TreasuryAsset[]> = {
  [CHAIN_A]: buildWhitelist({ UUSD, USDC }),
  [CHAIN_B]: buildWhitelist({ UUSD, USDC }),
  [CHAIN_C]: buildWhitelist({ UUSD, USDC }),
};

const pricedWhitelist: Record<number, readonly TreasuryAsset[]> = {
  [CHAIN_A]: buildWhitelist({ UUSD, USDC, UETH, UBNB }),
  [CHAIN_B]: buildWhitelist({ UUSD, USDC, UETH, UBNB }),
  [CHAIN_C]: buildWhitelist({ UUSD, USDC, UETH, UBNB }),
};

type World = {
  pool: Pool;
  ports: FakePorts;
  prices: TreasuryPriceSnapshot;
  lane: ReturnType<typeof createTreasuryLane>;
};

function setupWorld(prices: TreasuryPriceSnapshot, chainWhitelist = whitelist): World {
  const pool = new Pool({ connectionString: databaseUrl });
  const ports = createFakePorts();
  const lane = createTreasuryLane({
    pool,
    whitelist: chainWhitelist,
    balances: ports.reader,
    governors: ports.governors,
    prices: () => prices,
    logger: silentLogger,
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
    `INSERT INTO verse_metrics (verse_id, chain_id, stage, raise_asset, flash_genesis, landed_chain_ids, treasury_assets)
     VALUES ($1::numeric, $2, $3, 'UUSD', false, $4, $5::jsonb)`,
    [
      row.verseId.toString(),
      row.chainId,
      row.stage ?? 'locked',
      row.landed,
      JSON.stringify(row.assets ?? {}),
    ],
  );
}

type TreasuryRow = { treasury_assets: Record<string, string>; treasury_usd: string | null };

async function treasuryRow(pool: Pool, verseId: bigint, chainId: number): Promise<TreasuryRow | undefined> {
  const { rows } = await pool.query<TreasuryRow>(
    `SELECT treasury_assets, treasury_usd::text AS treasury_usd
     FROM verse_metrics WHERE verse_id = $1::numeric AND chain_id = $2`,
    [verseId.toString(), chainId],
  );
  return rows[0];
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('treasury lane', () => {
  let pool: Pool;

  beforeAll(async () => {
    if (!databaseUrl) return;
    pool = new Pool({ connectionString: databaseUrl });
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
    await pool.query('TRUNCATE verse_metrics, sync_state, threshold_state, dirty, service_heartbeat');
  });

  afterAll(async () => {
    if (!databaseUrl) return;
    await pool.end();
  });

  it('recomputes treasury_usd from stored balances at current prices without any RPC', async () => {
    const prices: TreasuryPriceSnapshot = { ETH: 2500n * USD_SCALE, BNB: null };
    const world = setupWorld(prices);
    try {
      // Verse 7: three landed rows holding 100 UUSD + 50 USDC + a non-whitelisted DOGE.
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
      // Verse 9: 2 ETH held; priced through the ETH/USD snapshot.
      await seedRow(pool, {
        verseId: 9n,
        chainId: CHAIN_A,
        landed: [CHAIN_A, CHAIN_B],
        assets: { UETH: (2n * 10n ** 18n).toString() },
      });
      await seedRow(pool, {
        verseId: 9n,
        chainId: CHAIN_B,
        landed: [CHAIN_A, CHAIN_B],
        assets: { UETH: (2n * 10n ** 18n).toString() },
      });
      // Verse 11: UBNB has no feed in this chain set -> unpriced, excluded from the sum.
      await seedRow(pool, {
        verseId: 11n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UBNB: (1n * 10n ** 18n).toString() },
      });
      // Verse 13: no treasury snapshot at all -> not a candidate, column stays null.
      await seedRow(pool, { verseId: 13n, chainId: CHAIN_A, landed: [CHAIN_A] });

      const first = await world.lane.refreshValuation();
      expect(first).toEqual({ scanned: 3, written: 3, unpricedAssets: ['UBNB'] });

      const expected150 = '150.000000'; // 100 UUSD + 50 USDC, DOGE ignored
      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        const row = await treasuryRow(pool, 7n, chainId);
        expect(row?.treasury_usd).toBe(expected150);
        expect(row?.treasury_assets).toEqual({
          UUSD: (100n * 10n ** 18n).toString(),
          USDC: '50000000',
          DOGE: '999999999', // stored snapshot untouched
        });
      }
      expect((await treasuryRow(pool, 9n, CHAIN_A))?.treasury_usd).toBe('5000.000000');
      expect((await treasuryRow(pool, 9n, CHAIN_B))?.treasury_usd).toBe('5000.000000');
      expect((await treasuryRow(pool, 11n, CHAIN_A))?.treasury_usd).toBe('0.000000');
      expect((await treasuryRow(pool, 13n, CHAIN_A))?.treasury_usd).toBeNull();

      // The 20-minute pass did not touch the RPC port or the governor reader.
      expect(world.ports.multicalls).toBe(0);
      expect(world.ports.governorLookups).toBe(0);

      // A new price snapshot is the only input needed to move the USD scalar.
      prices.ETH = 3000n * USD_SCALE;
      const second = await world.lane.refreshValuation();
      expect(second).toEqual({ scanned: 3, written: 3, unpricedAssets: ['UBNB'] });
      expect((await treasuryRow(pool, 9n, CHAIN_A))?.treasury_usd).toBe('6000.000000');
      expect((await treasuryRow(pool, 7n, CHAIN_A))?.treasury_usd).toBe(expected150);
      expect(world.ports.multicalls).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('issues exactly one multicall for the target verse and writes base-unit balances to every landed row', async () => {
    const prices: TreasuryPriceSnapshot = { ETH: 2500n * USD_SCALE, BNB: null };
    const world = setupWorld(prices, pricedWhitelist);
    try {
      world.ports.governor = { chainId: CHAIN_A, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 100n * 10n ** 18n);
      world.ports.balances.set(USDC.toLowerCase(), 50_000_000n);
      world.ports.balances.set(DOGE.toLowerCase(), 1_000_000_000_000n);

      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        await seedRow(pool, { verseId: 7n, chainId, landed: [CHAIN_A, CHAIN_B, CHAIN_C] });
      }
      // A bystander verse must not be read or written.
      await seedRow(pool, { verseId: 8n, chainId: CHAIN_A, landed: [CHAIN_A] });

      const result = await world.lane.syncBalances(7n);
      expect(result).toEqual({
        verseId: '7',
        treasuryChainId: CHAIN_A,
        written: true,
        failedTokens: [],
      });
      expect(world.ports.multicalls).toBe(1);
      expect(world.ports.requested).toHaveLength(1);
      // Whitelist display order; the non-whitelisted DOGE address is never asked for.
      expect(world.ports.requested[0]).toEqual(['UUSD', 'UETH', 'UBNB', 'USDC']);

      const expectedAssets = {
        UUSD: (100n * 10n ** 18n).toString(),
        USDC: '50000000',
      };
      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        const row = await treasuryRow(pool, 7n, chainId);
        expect(row?.treasury_assets).toEqual(expectedAssets);
        expect(row?.treasury_usd).toBe('150.000000');
      }
      const bystander = await treasuryRow(pool, 8n, CHAIN_A);
      expect(bystander).toEqual({ treasury_assets: {}, treasury_usd: null });
    } finally {
      await world.pool.end();
    }
  });

  it('writes zero for a verse without a governor and never reads balances', async () => {
    const prices: TreasuryPriceSnapshot = { ETH: null, BNB: null };
    const world = setupWorld(prices);
    try {
      await seedRow(pool, { verseId: 21n, chainId: CHAIN_A, landed: [CHAIN_A, CHAIN_B] });
      await seedRow(pool, { verseId: 21n, chainId: CHAIN_B, landed: [CHAIN_A, CHAIN_B] });

      const result = await world.lane.syncBalances(21n);
      expect(result).toEqual({
        verseId: '21',
        treasuryChainId: null,
        written: true,
        failedTokens: [],
      });
      expect(world.ports.multicalls).toBe(0);
      expect((await treasuryRow(pool, 21n, CHAIN_A))?.treasury_usd).toBe('0.000000');
      expect((await treasuryRow(pool, 21n, CHAIN_B))?.treasury_assets).toEqual({});
    } finally {
      await world.pool.end();
    }
  });

  it('preserves the stored snapshot when a whitelisted balance read fails', async () => {
    const prices: TreasuryPriceSnapshot = { ETH: null, BNB: null };
    const world = setupWorld(prices);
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
        failedTokens: ['USDC'],
      });
      expect(world.ports.multicalls).toBe(1);
      const row = await treasuryRow(pool, 31n, CHAIN_A);
      expect(row?.treasury_assets).toEqual({ UUSD: (7n * 10n ** 18n).toString() });
      expect(row?.treasury_usd).toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('never counts assets outside the whitelist even when they sit in treasury_assets', async () => {
    const prices: TreasuryPriceSnapshot = { ETH: 2500n * USD_SCALE, BNB: null };
    const world = setupWorld(prices);
    try {
      await seedRow(pool, {
        verseId: 41n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { DOGE: (1_000_000n * 10n ** 18n).toString() },
      });
      const result = await world.lane.refreshValuation();
      expect(result).toEqual({ scanned: 1, written: 1, unpricedAssets: [] });
      expect((await treasuryRow(pool, 41n, CHAIN_A))?.treasury_usd).toBe('0.000000');
      expect(world.ports.multicalls).toBe(0);
    } finally {
      await world.pool.end();
    }
  });
});

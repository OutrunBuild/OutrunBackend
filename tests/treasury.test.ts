// Treasury lane contract: real Postgres rows behind fake RPC/governor ports.
// Two properties are load-bearing:
//   1. refreshValuation (the 20-minute pass) never touches RPC: it recomputes
//      treasury_usd from the balances already stored in treasury_assets and the
//      current per-chain native price snapshot. The fake balances port asserts
//      zero calls.
//   2. syncBalances (event / first row) is the only balance reader: exactly ONE
//      multicall per verse, covering only that chain's whitelist subset.
// The whitelist is the 7-asset universe with a per-chain subset (spec §3.2):
// an asset absent from a chain is not a zero-balance pseudo-entry.
// Money-path numerics round-trip as strings -> BigInt; nothing here touches Number.
import { fileURLToPath } from 'node:url';

import { pino } from 'pino';
import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type { Address } from 'viem';

import { ConfigError, parseChainsConfig } from '../src/config.ts';
import {
  buildWhitelist,
  formatUsdMicros,
  treasuryUsdMicros,
  USD_SCALE,
  type TreasuryAsset,
  type TreasuryAssetEntry,
  type TreasuryPriceSnapshot,
} from '../src/metrics/treasury-assets.ts';
import {
  createTreasuryLane,
  type TreasuryBalanceReader,
  type TreasuryGovernorReader,
} from '../src/lanes/treasury.ts';

// Ascending order matters: the refresh pass prefers the lowest whitelisted
// landed chain as the interpreter of the stored snapshot.
const CHAIN_A = 84532;
const CHAIN_B = 421614;
const CHAIN_C = 11155111;

// UAsset addresses copied verbatim from OutrunDapp deployments/*.json.
const UUSD = '0x2f5aEebaD7A7273d48fC1418bFDf61a3B0966D44';
const UETH = '0x111644088892a3475920f34197413DF4e5330571';
const UBNB = '0xb8dD7f57bfBd59BaBa3786b0CBA2344CC832347C';
// Synthetic entries for the families this testnet chain set does not carry.
const USDC = '0x00000000000000000000000000000000000000c1';
// Deliberately outside the whitelist universe: must never be read or counted.
const DOGE = '0x00000000000000000000000000000000000000d1';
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
  priceFamily: 'native',
};
const USDC_ENTRY: TreasuryAssetEntry = {
  symbol: 'USDC',
  address: USDC,
  decimals: 6,
  priceFamily: 'stable',
};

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

// Per-chain subsets differ on purpose: A has the stablecoin, B does not, C
// carries no USDC either (only UUSD/UETH).
const subsetWhitelist: Record<number, readonly TreasuryAsset[]> = {
  [CHAIN_A]: buildWhitelist(CHAIN_A, [UUSD_ENTRY, USDC_ENTRY, UETH_ENTRY, UBNB_ENTRY]),
  [CHAIN_B]: buildWhitelist(CHAIN_B, [UUSD_ENTRY, UETH_ENTRY]),
  [CHAIN_C]: buildWhitelist(CHAIN_C, [UUSD_ENTRY, UETH_ENTRY]),
};

type World = {
  pool: Pool;
  ports: FakePorts;
  prices: TreasuryPriceSnapshot;
  lane: ReturnType<typeof createTreasuryLane>;
};

function setupWorld(prices: TreasuryPriceSnapshot, chainWhitelist = subsetWhitelist): World {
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
    const priceTable: Record<number, bigint | null> = {
      [CHAIN_A]: 2500n * USD_SCALE,
      [CHAIN_B]: 2000n * USD_SCALE,
      [CHAIN_C]: null, // no feed on C this pass
    };
    const world = setupWorld(priceTable);
    try {
      // Verse 7: three landed rows holding 100 UUSD + 50 USDC + a non-whitelisted
      // DOGE. The lowest whitelisted chain (A) carries USDC, so it counts.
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
      // Verse 11: UETH on C, where the native feed has no price -> reported, not counted.
      await seedRow(pool, {
        verseId: 11n,
        chainId: CHAIN_C,
        landed: [CHAIN_C],
        assets: { UETH: (1n * 10n ** 18n).toString() },
      });
      // Verse 15: same USDC holding as verse 7, but C's subset has only UUSD.
      await seedRow(pool, {
        verseId: 15n,
        chainId: CHAIN_C,
        landed: [CHAIN_C],
        assets: { UUSD: (10n * 10n ** 18n).toString(), USDC: '50000000' },
      });
      // Verse 13: no treasury snapshot at all -> not a candidate, column stays null.
      await seedRow(pool, { verseId: 13n, chainId: CHAIN_A, landed: [CHAIN_A] });

      const first = await world.lane.refreshValuation();
      expect(first).toEqual({ scanned: 4, written: 4, unpricedAssets: { UETH: 1 } });

      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        const row = await treasuryRow(pool, 7n, chainId);
        expect(row?.treasury_usd).toBe('150.000000'); // 100 UUSD + 50 USDC, DOGE ignored
        expect(row?.treasury_assets).toEqual({
          UUSD: (100n * 10n ** 18n).toString(),
          USDC: '50000000',
          DOGE: '999999999', // stored snapshot untouched
        });
      }
      expect((await treasuryRow(pool, 9n, CHAIN_B))?.treasury_usd).toBe('4000.000000');
      expect((await treasuryRow(pool, 9n, CHAIN_C))?.treasury_usd).toBe('4000.000000');
      expect((await treasuryRow(pool, 11n, CHAIN_C))?.treasury_usd).toBe('0.000000');
      // C's subset excludes USDC: only the 10 UUSD count here.
      expect((await treasuryRow(pool, 15n, CHAIN_C))?.treasury_usd).toBe('10.000000');
      expect((await treasuryRow(pool, 13n, CHAIN_A))?.treasury_usd).toBeNull();

      // The 20-minute pass did not touch the RPC port or the governor reader.
      expect(world.ports.multicalls).toBe(0);
      expect(world.ports.governorLookups).toBe(0);

      // A new native price snapshot is the only input needed to move the USD scalar.
      priceTable[CHAIN_B] = 3000n * USD_SCALE;
      const second = await world.lane.refreshValuation();
      expect(second).toEqual({ scanned: 4, written: 4, unpricedAssets: { UETH: 1 } });
      expect((await treasuryRow(pool, 9n, CHAIN_B))?.treasury_usd).toBe('6000.000000');
      expect((await treasuryRow(pool, 7n, CHAIN_A))?.treasury_usd).toBe('150.000000');
      expect(world.ports.multicalls).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('issues exactly one multicall for the target verse and reads only that chain subset', async () => {
    const priceTable: Record<number, bigint | null> = {
      [CHAIN_A]: 2500n * USD_SCALE,
      [CHAIN_B]: 2000n * USD_SCALE,
      [CHAIN_C]: null,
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
        failedTokens: [],
      });
      expect(world.ports.multicalls).toBe(1);
      expect(world.ports.requested).toHaveLength(1);
      expect(world.ports.requested[0]).toEqual(['UUSD', 'UETH']);

      const expectedAssets = {
        UUSD: (100n * 10n ** 18n).toString(),
        UETH: (2n * 10n ** 18n).toString(),
      };
      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        const row = await treasuryRow(pool, 7n, chainId);
        expect(row?.treasury_assets).toEqual(expectedAssets);
        expect(row?.treasury_usd).toBe('4100.000000'); // 100 + 2 x 2000
      }
      const bystander = await treasuryRow(pool, 8n, CHAIN_A);
      expect(bystander).toEqual({ treasury_assets: {}, treasury_usd: null });
    } finally {
      await world.pool.end();
    }
  });

  it('writes zero for a verse without a governor and never reads balances', async () => {
    const world = setupWorld({});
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
    const world = setupWorld({ [CHAIN_A]: 2500n * USD_SCALE });
    try {
      await seedRow(pool, {
        verseId: 41n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { DOGE: (1_000_000n * 10n ** 18n).toString() },
      });
      const result = await world.lane.refreshValuation();
      expect(result).toEqual({ scanned: 1, written: 1, unpricedAssets: {} });
      expect((await treasuryRow(pool, 41n, CHAIN_A))?.treasury_usd).toBe('0.000000');
      expect(world.ports.multicalls).toBe(0);
    } finally {
      await world.pool.end();
    }
  });
});

describe('treasury asset valuation', () => {
  const prices: TreasuryPriceSnapshot = { [CHAIN_A]: 2500n * USD_SCALE };

  function value(entries: readonly TreasuryAssetEntry[], balances: Record<string, bigint>): string {
    const valuation = treasuryUsdMicros(buildWhitelist(CHAIN_A, entries), new Map(Object.entries(balances)), prices);
    expect(valuation.unpriced).toEqual([]);
    return formatUsdMicros(valuation.usdMicros);
  }

  it('prices the three families: uusd par, stable par, native feed at the current price', () => {
    expect(value([UUSD_ENTRY], { UUSD: 10n ** 18n })).toBe('1.000000');
    expect(value([USDC_ENTRY], { USDC: 2_000_000n })).toBe('2.000000');
    expect(value([UETH_ENTRY], { UETH: 500_000_000_000_000_000n })).toBe('1250.000000'); // 0.5 x 2500
  });

  it('reports a native asset with no current price instead of counting it', () => {
    const assets = buildWhitelist(CHAIN_B, [UBNB_ENTRY]);
    const valuation = treasuryUsdMicros(assets, new Map([['UBNB', 10n ** 18n]]), {});
    expect(valuation.usdMicros).toBe(0n);
    expect(valuation.unpriced).toEqual(['UBNB']);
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
    const entries = parseChainsConfig(chainsDocument([UUSD_ENTRY, UETH_ENTRY]));
    expect(entries).toHaveLength(1);
    expect(entries[0]?.treasuryWhitelist.map((entry) => entry.symbol)).toEqual(['UUSD', 'UETH']);
  });

  it('rejects a duplicate symbol on one chain', () => {
    expect(() => parseChainsConfig(chainsDocument([UUSD_ENTRY, UUSD_ENTRY]))).toThrow(ConfigError);
  });

  it('rejects a malformed address', () => {
    expect(() =>
      parseChainsConfig(chainsDocument([{ ...UUSD_ENTRY, address: '0x1234' }])),
    ).toThrow(ConfigError);
  });

  it('rejects an unknown priceFamily', () => {
    expect(() =>
      parseChainsConfig(chainsDocument([{ ...UUSD_ENTRY, priceFamily: 'usd' }])),
    ).toThrow(ConfigError);
  });

  it('rejects non-integer decimals', () => {
    expect(() =>
      parseChainsConfig(chainsDocument([{ ...UUSD_ENTRY, decimals: 18.5 }])),
    ).toThrow(ConfigError);
  });
});

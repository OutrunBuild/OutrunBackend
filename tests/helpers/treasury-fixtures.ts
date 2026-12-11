import { pino } from 'pino';
import { Pool } from 'pg';
import type { Address } from 'viem';

import {
  buildWhitelist,
  type TreasuryAsset,
  type TreasuryAssetEntry,
  type TreasuryPriceSnapshot,
} from '../../src/metrics/treasury-assets.ts';
import {
  createTreasuryLane,
  type TreasuryBalanceReader,
  type TreasuryGovernorReader,
} from '../../src/lanes/treasury.ts';

// Ascending order matters: the refresh pass prefers the lowest whitelisted
// landed chain as the interpreter of the stored snapshot.
export const CHAIN_A = 84532;
export const CHAIN_B = 421614;
export const CHAIN_C = 11155111;

// UAsset addresses match the testnet deployment.
export const UUSD = '0x2f5aEebaD7A7273d48fC1418bFDf61a3B0966D44';
export const UETH = '0x111644088892a3475920f34197413DF4e5330571';
export const UBNB = '0xb8dD7f57bfBd59BaBa3786b0CBA2344CC832347C';
// Synthetic entries for the families this testnet chain set does not carry.
export const USDC = '0x00000000000000000000000000000000000000c1';
export const GOVERNOR = '0x00000000000000000000000000000000000000e0';

export const UUSD_ENTRY: TreasuryAssetEntry = {
  symbol: 'UUSD',
  address: UUSD,
  decimals: 18,
  priceFamily: 'uusd',
};
export const UETH_ENTRY: TreasuryAssetEntry = {
  symbol: 'UETH',
  address: UETH,
  decimals: 18,
  priceFamily: 'native',
};
export const UBNB_ENTRY: TreasuryAssetEntry = {
  symbol: 'UBNB',
  address: UBNB,
  decimals: 18,
  priceFamily: 'bnb',
};
export const USDC_ENTRY: TreasuryAssetEntry = {
  symbol: 'USDC',
  address: USDC,
  decimals: 6,
  priceFamily: 'stable',
};

export const silentLogger = pino({ enabled: false });
export const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
// JIT is left at the server default on purpose: the long statements turn it off
// themselves inside queryLong, and the suite must exercise that path instead of
// hiding it behind a pool-wide override.
export const poolConfig = { connectionString: databaseUrl };

// ---------------------------------------------------------------------------
// Fake ports: balances (the only RPC surface) + governor resolution (Graph)
// ---------------------------------------------------------------------------

export type FakePorts = {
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

export function createFakePorts(): FakePorts {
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
export const subsetWhitelist: Record<number, readonly TreasuryAsset[]> = {
  [CHAIN_A]: buildWhitelist(CHAIN_A, [UUSD_ENTRY, USDC_ENTRY, UETH_ENTRY, UBNB_ENTRY]),
  [CHAIN_B]: buildWhitelist(CHAIN_B, [UUSD_ENTRY, UETH_ENTRY]),
  [CHAIN_C]: buildWhitelist(CHAIN_C, [UUSD_ENTRY, UETH_ENTRY, UBNB_ENTRY]),
};

export type World = {
  pool: Pool;
  ports: FakePorts;
  prices: TreasuryPriceSnapshot;
  lane: ReturnType<typeof createTreasuryLane>;
};

export function setupWorld(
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

export async function seedRow(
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

export type TreasuryRow = { treasury_assets: Record<string, string>; treasury_usd: string | null };

export async function treasuryRow(pool: Pool, verseId: bigint): Promise<TreasuryRow | undefined> {
  const { rows } = await pool.query<TreasuryRow>(
    `SELECT treasury_assets, treasury_usd::text AS treasury_usd
     FROM verse_totals WHERE verse_id = $1::numeric`,
    [verseId.toString()],
  );
  return rows[0];
}

/** Microsecond-precise rendering so "untouched" is an exact comparison. */
export async function rowUpdatedAt(pool: Pool, verseId: bigint): Promise<string> {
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
export function instrumentedPool(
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
export async function seedUniformRows(db: Pool, rows: number): Promise<void> {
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

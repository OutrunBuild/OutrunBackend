// Synthetic seed: one set-based INSERT fills verse_metrics with deterministic
// rows for EXPLAIN/index work and concurrency probes
// (`seed --synthetic=100000`). Every metric derives from the row index, so the
// same seed always produces the same metric values (only the time columns take
// now()); replaying it inserts nothing.
// Every 20th verse leaves market_cap / volume / treasury null (a 5% null share,
// enough to exercise "rows without a value do not appear", below health's
// strict >5% alarm). Sort-key values are numeric columns only.
// Lifecycle stages are skewed 70% genesis / 20% locked / 8% unlocked / 2%
// refund — a DECLARED SAMPLE SKEW rather than a measured onchain
// distribution; re-check it against a seeded/backfilled table. The bucket index
// scatters the verse id by a multiplier coprime to both 100 and the
// raise_asset rotation below, so every (stage, raise_asset)
// combination appears (lcm(100, 3) = 300 verses) — a plain % 3 rotation would
// keep stage and asset perfectly correlated (only 3 of 9 combos).
import { readFileSync } from 'node:fs';
import { isIP } from 'node:net';
import { pathToFileURL } from 'node:url';

import { Client, type Pool } from 'pg';

import { parseChainsConfig } from './config.ts';
import { createDatabasePool, DB_LONG_STATEMENT_TIMEOUT_MS } from './db.ts';
import { logger } from './logger.ts';

export type SeedOptions = {
  /** Number of rows to insert (verse × chain rows, not distinct verses). */
  synthetic: number;
  /** Chains to spread the rows over; defaults to config/chains.json's set. */
  chains?: readonly number[];
};

export type SeedResult = { inserted: number; totalsInserted: number };

/** Per-verse values are derived from this index inside the single statement. */
const SEED_SQL = `
WITH params AS (
  SELECT $1::int[] AS chains, $2::int AS n
), src AS (
  SELECT
    g,
    ((g - 1) / cardinality(p.chains)) + 1 AS verse_id,
    p.chains[((g - 1) % cardinality(p.chains)) + 1] AS chain_id,
    -- Scatter (verse_id - 1) over 0..99 (37 is coprime to 100) so the bucket
    -- cut points below stay independent of the verse_totals raise_asset
    -- rotation ((verse_id - 1) % 3): stage is a per-verse constant either way.
    (((g - 1) / cardinality(p.chains)) * 37) % 100 AS scatter
  FROM params p, generate_series(1, p.n) AS g
), calc AS (
  SELECT
    s.*,
    (1000 + (s.verse_id % 1000))::numeric * 1000000000000000000 AS raised,
    (s.verse_id * 7 % 5000)::int AS holders,
    now() - (s.verse_id % 86400) * interval '1 second' AS created_at,
    CASE
      WHEN s.scatter < 70 THEN 'genesis'
      WHEN s.scatter < 90 THEN 'locked'
      WHEN s.scatter < 98 THEN 'unlocked'
      ELSE 'refund'
    END AS stage
  FROM src s
), fresh AS (
  SELECT c.*
  FROM calc c
  WHERE NOT EXISTS (
    SELECT 1 FROM verse_metrics m WHERE m.verse_id = c.verse_id::numeric
  )
), inserted AS (
  INSERT INTO verse_metrics (
    verse_id, chain_id, stage, created_at, genesis_raised, leverage_interest, leverage_debt,
    preorder_raised, local_supply, local_holders, local_market_value_uasset,
    chain_market_cap_uasset, progress_sort, ends_at, unlocks_at, updated_at)
  SELECT
    c.verse_id::numeric,
    c.chain_id,
    c.stage,
    c.created_at,
    c.raised,
    c.raised / 2,
    c.raised / 2 * 10, -- the borrowed principal at a 10% interest rate
    c.raised / 10,
    CASE WHEN c.stage = 'genesis' THEN 0 ELSE c.raised * 10 END, -- supply: 0 until the chain locks
    c.holders,
    c.raised * 2,
    c.raised * 2,
    (c.verse_id % 150)::numeric,
    c.created_at + interval '1 day',
    c.created_at + interval '2 days',
    now()
  FROM fresh c
  ON CONFLICT (verse_id, chain_id) DO NOTHING
  RETURNING verse_id, stage, created_at
), verses AS (
  SELECT DISTINCT verse_id, stage, created_at FROM inserted
), totals AS (
  INSERT INTO verse_totals (
    verse_id, raise_asset, flash_genesis, landed_chain_ids,
    market_cap_uasset, size_uasset, omni_raised, omni_holders, omni_supply,
    volume_uasset_24h, staking_apr, treasury_assets, treasury_usd,
    omni_complete, omni_as_of, updated_at)
  SELECT
    v.verse_id,
    (ARRAY['UUSD', 'UETH', 'UBNB'])[((v.verse_id - 1) % 3) + 1],
    (v.verse_id % 2 = 0),
    $1::int[],
    CASE WHEN v.verse_id % 20 = 0 THEN NULL ELSE (1000 + (v.verse_id % 1000))::numeric * 1000000000000000000 * 3 END,
    (1000 + (v.verse_id % 1000))::numeric * 1000000000000000000 + (1000 + (v.verse_id % 1000))::numeric * 1000000000000000000 / 2,
    (1000 + (v.verse_id % 1000))::numeric * 1000000000000000000 + (1000 + (v.verse_id % 1000))::numeric * 1000000000000000000 / 2,
    (v.verse_id * 7 % 5000)::int,
    CASE WHEN v.stage = 'genesis' THEN 0 ELSE (1000 + (v.verse_id % 1000))::numeric * 1000000000000000000 * 10 END,
    CASE WHEN v.verse_id % 20 = 0 THEN NULL ELSE (v.verse_id % 10000)::numeric END,
    (v.verse_id % 200)::numeric / 1000,
    '{}'::jsonb,
    CASE WHEN v.verse_id % 20 = 0 THEN NULL ELSE (v.verse_id % 500)::numeric END,
    true,
    v.created_at,
    now()
  FROM verses v
  ON CONFLICT (verse_id) DO NOTHING
  RETURNING verse_id
)
SELECT (SELECT count(*)::int FROM inserted) AS inserted,
       (SELECT count(*)::int FROM totals) AS totals_inserted`;

/** Chain ids from config/chains.json, without requiring the runtime env. */
export function configuredChainIds(): number[] {
  const raw = readFileSync(new URL('../config/chains.json', import.meta.url), 'utf8');
  return parseChainsConfig(JSON.parse(raw))
    .map((entry) => entry.chainId)
    .sort((a, b) => a - b);
}

export async function seed(pool: Pool, options: SeedOptions): Promise<SeedResult> {
  const chains = [...new Set(options.chains ?? configuredChainIds())];
  if (chains.length === 0) throw new Error('seed needs at least one chain');
  if (!Number.isSafeInteger(options.synthetic) || options.synthetic <= 0) {
    throw new Error('seed needs a positive integer row count');
  }
  const result = await pool.query<{ inserted: number; totals_inserted: number }>(SEED_SQL, [
    chains,
    options.synthetic,
  ]);
  return {
    inserted: result.rows[0]?.inserted ?? 0,
    totalsInserted: result.rows[0]?.totals_inserted ?? 0,
  };
}

/** `--synthetic=<rows>` plus the explicit remote override; anything else is a typo. */
export function parseSeedArgs(argv: readonly string[]): {
  synthetic: number;
  allowRemote: boolean;
} {
  let synthetic: number | null = null;
  let allowRemote = false;
  for (const arg of argv) {
    if (arg.startsWith('--synthetic=')) {
      const raw = arg.slice('--synthetic='.length);
      if (!/^[1-9][0-9]*$/.test(raw)) {
        throw new Error(`--synthetic must be a positive integer, got ${raw}`);
      }
      synthetic = Number(raw);
      if (!Number.isSafeInteger(synthetic)) {
        throw new Error(`--synthetic is too large: ${raw}`);
      }
      continue;
    }
    if (arg === '--allow-remote') {
      allowRemote = true;
      continue;
    }
    throw new Error(`unknown argument ${arg}`);
  }
  if (synthetic === null) throw new Error('--synthetic=<rows> is required');
  return { synthetic, allowRemote };
}

/** localhost, loopback IPv4/IPv6 and unix sockets; everything else needs the override. */
function isLocalHost(host: string): boolean {
  const candidate = host
    .trim()
    .toLowerCase()
    .replace(/^\[(.*)\]$/, '$1');
  if (candidate === '' || candidate === 'localhost') return true;
  if (candidate.startsWith('/')) return true; // unix socket path
  if (candidate === '::1') return true;
  return isIP(candidate) === 4 && candidate.startsWith('127.');
}

/**
 * Refuse to seed a database that is not on this machine. The host is the one pg
 * itself will dial (Client parses the same connection string, PGHOST fallback
 * included, without connecting); the synthetic rows are indistinguishable from
 * real ones, so the default is local-only; --allow-remote / SEED_ALLOW_REMOTE=1
 * is the explicit opt-in.
 */
export function assertLocalDatabaseTarget(connectionString: string, allowRemote: boolean): void {
  if (allowRemote) return;
  const host = new Client({ connectionString }).host;
  if (!isLocalHost(host)) {
    throw new Error(
      `DATABASE_URL targets ${host}, not a local database; refusing to seed (pass --allow-remote or set SEED_ALLOW_REMOTE=1 to override)`,
    );
  }
}

async function main(): Promise<void> {
  const { synthetic, allowRemote: allowRemoteArg } = parseSeedArgs(process.argv.slice(2));
  const allowRemote = allowRemoteArg || process.env.SEED_ALLOW_REMOTE === '1';
  const databaseUrl = process.env.DATABASE_URL;
  if (databaseUrl === undefined || databaseUrl.length === 0) {
    throw new Error('DATABASE_URL is required');
  }
  assertLocalDatabaseTarget(databaseUrl, allowRemote);
  // The single set-based seed statement is a known long scan, so the CLI opts
  // into the elevated statement timeout while keeping the 1 s connect deadline.
  const pool = createDatabasePool(databaseUrl, undefined, undefined, {
    statementTimeoutMs: DB_LONG_STATEMENT_TIMEOUT_MS,
  });
  try {
    const result = await seed(pool, { synthetic });
    logger.info(result, 'synthetic rows seeded');
  } finally {
    await pool.end();
  }
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error: unknown) => {
    logger.error({ error: error instanceof Error ? error.message : String(error) }, 'seed failed');
    process.exitCode = 1;
  });
}

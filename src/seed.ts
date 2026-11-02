// Synthetic seed: one set-based INSERT fills verse_metrics with deterministic
// rows for EXPLAIN/index work and concurrency probes (spec §10/§14:
// `seed --synthetic=100000`). Every value derives from the row index, so the
// same seed always produces the same table; replaying it inserts nothing.
// Every 20th verse leaves market_cap / volume / treasury null (a 5% null share,
// enough to exercise "rows without a value do not appear", below health's
// strict >5% alarm). Sort-key values are numeric columns only.
import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

import { Pool } from 'pg';

import { parseChainsConfig } from './config.ts';
import { logger } from './logger.ts';

export type SeedOptions = {
  /** Number of rows to insert (verse × chain rows, not distinct verses). */
  synthetic: number;
  /** Chains to spread the rows over; defaults to config/chains.json's set. */
  chains?: readonly number[];
};

export type SeedResult = { inserted: number };

/** Per-verse values are derived from this index inside the single statement. */
const SEED_SQL = `
WITH params AS (
  SELECT $1::int[] AS chains, $2::int AS n
), src AS (
  SELECT
    g,
    ((g - 1) / cardinality(p.chains)) + 1 AS verse_id,
    p.chains[((g - 1) % cardinality(p.chains)) + 1] AS chain_id,
    (ARRAY['genesis', 'locked', 'unlocked'])[(((g - 1) / cardinality(p.chains)) % 3) + 1] AS stage
  FROM params p, generate_series(1, p.n) AS g
), calc AS (
  SELECT
    s.*,
    (1000 + (s.verse_id % 1000))::numeric * 1000000000000000000 AS raised,
    (s.verse_id * 7 % 5000)::int AS holders,
    now() - (s.verse_id % 86400) * interval '1 second' AS created_at
  FROM src s
)
INSERT INTO verse_metrics (
  verse_id, chain_id, stage, created_at, genesis_raised, leverage_interest,
  preorder_raised, local_supply, local_holders, local_market_value_uasset,
  chain_market_cap_uasset, progress_sort, ends_at, unlocks_at, updated_at)
SELECT
  c.verse_id::numeric,
  c.chain_id,
  c.stage,
  c.created_at,
  c.raised,
  c.raised / 2,
  c.raised / 10,
  CASE WHEN c.stage = 'locked' THEN c.raised * 10 ELSE NULL END,
  c.holders,
  c.raised * 2,
  c.raised * 2,
  (c.verse_id % 150)::numeric,
  c.created_at + interval '1 day',
  c.created_at + interval '2 days',
  now()
FROM calc c
ON CONFLICT (verse_id, chain_id) DO NOTHING`;

// Verse-level scalars: exactly one row per verse, with the same deterministic
// null share the old verse_metrics columns carried for EXPLAIN work.
const SEED_TOTALS_SQL = `
WITH verses AS (
  SELECT DISTINCT verse_id, stage, created_at FROM verse_metrics
), calc AS (
  SELECT v.*,
         (1000 + (v.verse_id % 1000))::numeric * 1000000000000000000 AS raised,
         (v.verse_id * 7 % 5000)::int AS holders
  FROM verses v
)
INSERT INTO verse_totals (
  verse_id, raise_asset, flash_genesis, landed_chain_ids,
  market_cap_uasset, size_uasset, omni_raised, omni_holders, omni_supply,
  volume_uasset_24h, staking_apr, treasury_assets, treasury_usd,
  omni_complete, omni_as_of, updated_at)
SELECT
  c.verse_id,
  (ARRAY['UUSD', 'UETH', 'UBNB'])[((c.verse_id - 1) % 3) + 1],
  (c.verse_id % 2 = 0),
  $1::int[],
  CASE WHEN c.verse_id % 20 = 0 THEN NULL ELSE c.raised * 3 END,
  c.raised + c.raised / 2,
  c.raised + c.raised / 2,
  c.holders,
  CASE WHEN c.stage = 'locked' THEN c.raised * 10 ELSE NULL END,
  CASE WHEN c.verse_id % 20 = 0 THEN NULL ELSE (c.verse_id % 10000)::numeric END,
  (c.verse_id % 200)::numeric / 1000,
  '{}'::jsonb,
  CASE WHEN c.verse_id % 20 = 0 THEN NULL ELSE (c.verse_id % 500)::numeric END,
  true,
  c.created_at,
  now()
FROM calc c
ON CONFLICT (verse_id) DO NOTHING`;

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
  const result = await pool.query(SEED_SQL, [chains, options.synthetic]);
  await pool.query(SEED_TOTALS_SQL, [chains]);
  return { inserted: result.rowCount ?? 0 };
}

/** `--synthetic=<rows>` is the only flag; anything else is a typo. */
export function parseSeedArgs(argv: readonly string[]): { synthetic: number } {
  let synthetic: number | null = null;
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
    throw new Error(`unknown argument ${arg}`);
  }
  if (synthetic === null) throw new Error('--synthetic=<rows> is required');
  return { synthetic };
}

async function main(): Promise<void> {
  const { synthetic } = parseSeedArgs(process.argv.slice(2));
  const databaseUrl = process.env.DATABASE_URL;
  if (databaseUrl === undefined || databaseUrl.length === 0) {
    throw new Error('DATABASE_URL is required');
  }
  const pool = new Pool({ connectionString: databaseUrl });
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

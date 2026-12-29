// Schema contract for migrations/001_init.sql.
// Catalog reads are exact-string comparisons: pg hands back numeric-typed
// catalog values as strings and they never pass through JS Number.
import { fileURLToPath } from 'node:url';

import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const itDb = it.skipIf(!databaseUrl);

const migrationsDir = fileURLToPath(new URL('../migrations', import.meta.url));

const SPEC_TABLES = [
  'verse_metrics',
  'verse_totals',
  'verse_volume_hour',
  'sync_state',
  'threshold_state',
  'dirty',
  'service_heartbeat',
  'rollup_apr_state',
  'hour_bucket_state',
] as const;

const ROLLUP_APR_STATE_COLUMNS: readonly ExpectedColumn[] = [
  ['chain_id', 'integer', true, ''],
  ['changed_through', 'bigint', false, ''],
  ['sweep_cursor', 'text', false, ''],
  ['swept_at', 'bigint', false, ''],
  ['failures', 'integer', true, '0'],
  ['bootstrapped', 'boolean', true, 'false'],
  ['swept_head', 'bigint', false, ''],
];

// [column_name, format_type output, attnotnull, pg_get_expr default ('' when none)]
type ExpectedColumn = readonly [string, string, boolean, string];

const VERSE_METRICS_COLUMNS: readonly ExpectedColumn[] = [
  ['verse_id', 'numeric(78,0)', true, ''],
  ['chain_id', 'integer', true, ''],
  ['stage', 'text', true, ''],
  ['created_at', 'timestamp with time zone', false, ''],
  ['genesis_raised', 'numeric(78,0)', true, '0'],
  ['leverage_interest', 'numeric(78,0)', true, '0'],
  ['preorder_raised', 'numeric(78,0)', true, '0'],
  ['local_supply', 'numeric(78,0)', false, ''],
  ['local_holders', 'integer', false, ''],
  ['local_market_value_uasset', 'numeric(78,0)', false, ''],
  ['progress_sort', 'numeric(18,6)', false, ''],
  ['chain_market_cap_uasset', 'numeric(78,0)', false, ''],
  ['ends_at', 'timestamp with time zone', false, ''],
  ['unlocks_at', 'timestamp with time zone', false, ''],
  ['updated_at', 'timestamp with time zone', true, 'now()'],
  // The borrowed principal behind the leveraged leg; NULL means the principal is
  // unknown (no default — unknown is never a fabricated 0).
  ['leverage_debt', 'numeric(78,0)', false, ''],
  // GenesisCredit-funded slice of leverage interest; excluded from the launch
  // threshold and 0 until the indexer exposes a credit-funded slice.
  ['credit_interest', 'numeric(78,0)', true, '0'],
];

const VERSE_VOLUME_HOUR_COLUMNS: readonly ExpectedColumn[] = [
  ['verse_id', 'numeric(78,0)', true, ''],
  ['chain_id', 'integer', true, ''],
  ['hour_start', 'timestamp with time zone', true, ''],
  ['volume_uasset', 'numeric(78,0)', true, ''],
];

const VERSE_TOTALS_COLUMNS: readonly ExpectedColumn[] = [
  ['verse_id', 'numeric(78,0)', true, ''],
  ['raise_asset', 'text', true, ''],
  ['flash_genesis', 'boolean', true, 'false'],
  ['landed_chain_ids', 'integer[]', true, `'{}'::integer[]`],
  ['market_cap_uasset', 'numeric(78,0)', false, ''],
  ['size_uasset', 'numeric(78,0)', false, ''],
  ['omni_raised', 'numeric(78,0)', false, ''],
  ['omni_holders', 'integer', false, ''],
  ['omni_supply', 'numeric(78,0)', false, ''],
  ['volume_uasset_24h', 'numeric(78,0)', false, '0'],
  ['staking_apr', 'numeric(20,6)', false, ''],
  ['treasury_assets', 'jsonb', true, `'{}'::jsonb`],
  ['treasury_usd', 'numeric(38,6)', false, ''],
  ['omni_complete', 'boolean', true, 'false'],
  ['omni_as_of', 'timestamp with time zone', false, ''],
  ['updated_at', 'timestamp with time zone', true, 'now()'],
  // The accrual behind the stored APR; the quiet-window decay
  // reads it locally instead of re-reading every vault from the Graph.
  ['last_rate_at', 'bigint', false, ''],
  ['apr_chain_id', 'integer', false, ''],
  // The write-side version of the treasury columns — the DB
  // clock captured before the balance read produced the stored snapshot.
  ['treasury_as_of', 'timestamp with time zone', false, ''],
];

const SYNC_STATE_COLUMNS: readonly ExpectedColumn[] = [
  ['chain_id', 'integer', true, ''],
  ['backfill_done', 'boolean', true, 'false'],
  ['last_activity_ts', 'bigint', true, ''],
  ['last_activity_verse', 'numeric(78,0)', false, ''],
  ['scanned_through_ts', 'bigint', true, ''],
  ['scanned_through_block', 'bigint', true, ''],
  ['updated_at', 'timestamp with time zone', true, ''],
  // The backfill's own cursor, decoupled from the live bookmark.
  ['backfill_cursor', 'jsonb', false, ''],
];

const THRESHOLD_STATE_COLUMNS: readonly ExpectedColumn[] = [
  ['chain_id', 'integer', true, ''],
  ['u_asset', 'text', true, ''],
  ['min_total_fund', 'numeric(78,0)', false, ''],
  ['observed_at', 'timestamp with time zone', true, ''],
];

const DIRTY_COLUMNS: readonly ExpectedColumn[] = [
  ['chain_id', 'integer', true, ''],
  ['verse_id', 'numeric(78,0)', true, ''],
  ['lane', 'text', true, ''],
  ['attempts', 'integer', true, '0'],
  ['next_attempt_at', 'timestamp with time zone', true, ''],
  ['last_error', 'text', false, ''],
  ['invalidated_at', 'timestamp with time zone', true, 'now()'],
];

const SERVICE_HEARTBEAT_COLUMNS: readonly ExpectedColumn[] = [
  ['id', 'text', true, ''],
  ['beat_at', 'timestamp with time zone', true, ''],
  ['note', 'text', false, ''],
];

// verse_metrics keeps only per-chain ranking indexes. The cross-asset
// keys (size/marketcap/volume/holders/apr/treasury) live in verse_totals.
const VERSE_METRICS_INDEXES: ReadonlyMap<string, string> = new Map([
  ['verse_rank_prog', 'chain_id, stage, progress_sort DESC, verse_id DESC'],
  ['verse_rank_created', 'chain_id, stage, created_at DESC, verse_id DESC'],
  ['verse_rank_end', 'chain_id, stage, ends_at DESC, verse_id DESC'],
  ['verse_rank_unlock', 'chain_id, stage, unlocks_at DESC, verse_id DESC'],
]);

// A vitest timeout leaves its runner in flight; node-pg-migrate's advisory
// lock fails fast by default (v9), so the next test would fail with "Another
// migration is already running" instead of waiting. Chain the runs: at most
// one is in flight and the down/up order the tests asked for is kept.
let pendingMigration: Promise<unknown> = Promise.resolve();

async function migrate(direction: 'up' | 'down', count?: number) {
  const run = pendingMigration.then(() =>
    runner({
      databaseUrl,
      dir: migrationsDir,
      direction,
      count,
      migrationsTable: 'pgmigrations',
      advisoryLockMode: 'wait',
      log: () => {},
    }),
  );
  pendingMigration = run.then(
    () => undefined,
    () => undefined,
  );
  return run;
}

async function publicTables(pool: Pool): Promise<string[]> {
  const { rows } = await pool.query<{ table_name: string }>(
    `SELECT table_name FROM information_schema.tables
     WHERE table_schema = 'public' AND table_type = 'BASE TABLE'`,
  );
  return rows.map((row) => row.table_name);
}

type ColumnRow = {
  column_name: string;
  data_type: string;
  not_null: boolean;
  column_default: string;
};

async function columnsOf(pool: Pool, table: string): Promise<ExpectedColumn[]> {
  const { rows } = await pool.query<ColumnRow>(
    `SELECT a.attname AS column_name,
            format_type(a.atttypid, a.atttypmod) AS data_type,
            a.attnotnull AS not_null,
            COALESCE(pg_get_expr(d.adbin, d.adrelid), '') AS column_default
     FROM pg_catalog.pg_attribute a
     LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
     WHERE a.attrelid = $1::regclass AND a.attnum > 0 AND NOT a.attisdropped
     ORDER BY a.attnum`,
    [`public.${table}`],
  );
  return rows.map((row) => [row.column_name, row.data_type, row.not_null, row.column_default]);
}

async function primaryKeyOf(pool: Pool, table: string): Promise<string[]> {
  const { rows } = await pool.query<{ definition: string }>(
    `SELECT pg_get_constraintdef(c.oid) AS definition
     FROM pg_catalog.pg_constraint c
     WHERE c.conrelid = $1::regclass AND c.contype = 'p'`,
    [`public.${table}`],
  );
  return rows.map((row) => row.definition);
}

type ExplainNode = {
  'Node Type': string;
  'Index Name'?: string;
  Plans?: ExplainNode[];
};

function flattenPlan(node: ExplainNode): ExplainNode[] {
  return [node, ...(node.Plans ?? []).flatMap((child) => flattenPlan(child))];
}

// The home page's deployed-economy count; pinned here so the plan test follows
// the production SQL text rather than a paraphrase.
const HOME_AGGREGATE_SQL = `SELECT count(DISTINCT verse_id) FROM verse_metrics WHERE stage IN ('locked', 'unlocked')`;

/** EXPLAIN (FORMAT JSON) with seq scans disabled, matching the reconcile plan tests. */
async function explainPlan(pool: Pool, sql: string): Promise<ExplainNode> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query('SET LOCAL enable_seqscan = off');
    const { rows } = await client.query<{ 'QUERY PLAN': unknown }>(`EXPLAIN (FORMAT JSON) ${sql}`);
    const raw = rows[0]?.['QUERY PLAN'];
    const parsed: unknown = typeof raw === 'string' ? JSON.parse(raw) : raw;
    if (!Array.isArray(parsed) || parsed.length === 0) {
      throw new Error('EXPLAIN returned an unexpected payload');
    }
    const first = parsed[0] as { Plan?: unknown };
    if (typeof first.Plan !== 'object' || first.Plan === null) {
      throw new Error('EXPLAIN payload has no Plan');
    }
    return first.Plan as ExplainNode;
  } finally {
    await client.query('ROLLBACK').catch(() => {});
    client.release();
  }
}

type AnalyzedNode = ExplainNode & { 'Actual Rows'?: number };

/**
 * EXPLAIN ANALYZE over a read-only query. Sort and parallel workers are off so
 * the ordered index path is the only legal one: that is what proves the site's
 * `(chain_id, stage)` filter can ride verse_totals' ranking index instead of
 * building a full sort.
 */
async function explainAnalyze(pool: Pool, sql: string): Promise<AnalyzedNode[]> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query('SET LOCAL enable_seqscan = off');
    await client.query('SET LOCAL enable_sort = off');
    await client.query('SET LOCAL max_parallel_workers_per_gather = 0');
    const { rows } = await client.query<{ 'QUERY PLAN': unknown }>(
      `EXPLAIN (ANALYZE, FORMAT JSON) ${sql}`,
    );
    const raw = rows[0]?.['QUERY PLAN'];
    const parsed: unknown = typeof raw === 'string' ? JSON.parse(raw) : raw;
    if (!Array.isArray(parsed) || parsed.length === 0) {
      throw new Error('EXPLAIN returned an unexpected payload');
    }
    const first = parsed[0] as { Plan?: unknown };
    if (typeof first.Plan !== 'object' || first.Plan === null) {
      throw new Error('EXPLAIN payload has no Plan');
    }
    return flattenPlan(first.Plan as AnalyzedNode) as AnalyzedNode[];
  } finally {
    await client.query('ROLLBACK').catch(() => {});
    client.release();
  }
}

// indexname -> ordered column list exactly as pg reports the definition tail
async function indexesOn(pool: Pool, table: string): Promise<Map<string, string>> {
  const { rows } = await pool.query<{ indexname: string; indexdef: string }>(
    `SELECT indexname, indexdef FROM pg_indexes
     WHERE schemaname = 'public' AND tablename = $1`,
    [table],
  );
  const result = new Map<string, string>();
  for (const row of rows) {
    const columns = /\(([^()]*)\)$/.exec(row.indexdef)?.[1] ?? '';
    result.set(row.indexname, columns);
  }
  return result;
}

describe('migrations/001_init schema', () => {
  let pool: Pool;

  beforeAll(() => {
    pool = new Pool({ connectionString: databaseUrl });
  });

  afterAll(async () => {
    await pool.end();
  });

  itDb('creates the schema tables with exact columns, primary keys, and indexes', async () => {
    // Canonical reset: DROP SCHEMA clears the tables and the pgmigrations
    // ledger with them (both live in public), so migrate up rebuilds from any
    // reachable state.
    // Single simple-query statement: pg runs it as one implicit transaction,
    // so an interrupted run cannot strand the database between the two.
    await pool.query('DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public');
    await migrate('up');

    const tables = await publicTables(pool);
    for (const table of SPEC_TABLES) {
      expect(tables, `table ${table} should exist`).toContain(table);
    }

    expect(await columnsOf(pool, 'verse_metrics')).toEqual(VERSE_METRICS_COLUMNS);
    expect(await primaryKeyOf(pool, 'verse_metrics')).toEqual(['PRIMARY KEY (verse_id, chain_id)']);

    const verseIndexes = await indexesOn(pool, 'verse_metrics');
    for (const [name, columns] of VERSE_METRICS_INDEXES) {
      expect(verseIndexes.get(name), `index ${name}`).toBe(columns);
    }
    // The home aggregate counts DISTINCT verse_id inside the stage filter,
    // so the index is keyed on verse_id and scoped by the exact predicate.
    // (indexesOn cannot read a partial index: its definition ends in WHERE.)
    const { rows: stageVerseDef } = await pool.query<{ indexdef: string }>(
      `SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' AND indexname = 'verse_metrics_stage_verse'`,
    );
    expect(stageVerseDef[0]?.indexdef).toContain('USING btree (verse_id)');
    expect(stageVerseDef[0]?.indexdef).toContain(
      `WHERE (stage = ANY (ARRAY['locked'::text, 'unlocked'::text]))`,
    );

    expect(await columnsOf(pool, 'verse_volume_hour')).toEqual(VERSE_VOLUME_HOUR_COLUMNS);
    expect(await primaryKeyOf(pool, 'verse_volume_hour')).toEqual([
      'PRIMARY KEY (verse_id, chain_id, hour_start)',
    ]);
    expect((await indexesOn(pool, 'verse_volume_hour')).get('verse_volume_hour_ts')).toBe(
      'hour_start',
    );

    // verse_totals holds the verse-level scalars, one row per verse.
    expect(await columnsOf(pool, 'verse_totals')).toEqual(VERSE_TOTALS_COLUMNS);
    expect(await primaryKeyOf(pool, 'verse_totals')).toEqual(['PRIMARY KEY (verse_id)']);
    // The rollup lane's per-chain watermark/sweep cursor.
    expect(await columnsOf(pool, 'rollup_apr_state')).toEqual(ROLLUP_APR_STATE_COLUMNS);
    expect(await primaryKeyOf(pool, 'rollup_apr_state')).toEqual(['PRIMARY KEY (chain_id)']);
    const { rows: decayIndex } = await pool.query<{ count: string }>(
      `SELECT count(*)::text AS count FROM pg_indexes
       WHERE schemaname = 'public' AND indexname = 'verse_totals_decay_due'`,
    );
    expect(decayIndex[0]?.count).toBe('1');
    const { rows: totalsIndexRows } = await pool.query<{
      indexname: string;
      indexdef: string;
    }>(
      `SELECT indexname, indexdef FROM pg_indexes
       WHERE schemaname = 'public' AND tablename = 'verse_totals'`,
    );
    const totalsIndexes = new Map(totalsIndexRows.map((row) => [row.indexname, row.indexdef]));
    expect(totalsIndexes.get('verse_totals_market_cap')).toContain(
      'USING btree (raise_asset, market_cap_uasset DESC, verse_id DESC)',
    );
    expect(totalsIndexes.get('verse_totals_market_cap')).toContain(
      'WHERE (market_cap_uasset IS NOT NULL)',
    );
    expect(totalsIndexes.get('verse_totals_size')).toContain(
      'USING btree (raise_asset, size_uasset DESC, verse_id DESC)',
    );
    expect(totalsIndexes.get('verse_totals_volume')).toContain(
      'WHERE (volume_uasset_24h IS NOT NULL)',
    );
    expect(totalsIndexes.get('verse_totals_holders')).toContain(
      'USING btree (omni_holders DESC, verse_id DESC)',
    );
    expect(totalsIndexes.get('verse_totals_apr')).toContain(
      'USING btree (staking_apr DESC, verse_id DESC)',
    );
    expect(totalsIndexes.get('verse_totals_treasury')).toContain(
      'WHERE (treasury_usd IS NOT NULL)',
    );

    expect(await columnsOf(pool, 'sync_state')).toEqual(SYNC_STATE_COLUMNS);
    expect(await primaryKeyOf(pool, 'sync_state')).toEqual(['PRIMARY KEY (chain_id)']);

    expect(await columnsOf(pool, 'threshold_state')).toEqual(THRESHOLD_STATE_COLUMNS);
    expect(await primaryKeyOf(pool, 'threshold_state')).toEqual([
      'PRIMARY KEY (chain_id, u_asset)',
    ]);

    expect(await columnsOf(pool, 'dirty')).toEqual(DIRTY_COLUMNS);
    expect(await primaryKeyOf(pool, 'dirty')).toEqual(['PRIMARY KEY (chain_id, verse_id, lane)']);
    // takeDirty orders due rows by (lane, next_attempt_at); the partial index
    // matches that predicate and excludes rows at the retry cap.
    const { rows: dirtyIndexDef } = await pool.query<{ indexdef: string }>(
      `SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' AND indexname = 'dirty_due'`,
    );
    expect(dirtyIndexDef[0]?.indexdef).toContain('(lane, next_attempt_at)');
    expect(dirtyIndexDef[0]?.indexdef).toContain('WHERE (attempts < 5)');

    expect(await columnsOf(pool, 'service_heartbeat')).toEqual(SERVICE_HEARTBEAT_COLUMNS);
    expect(await primaryKeyOf(pool, 'service_heartbeat')).toEqual(['PRIMARY KEY (id)']);
  });

  itDb('plans the home aggregate as an index-only scan with no Sort', async () => {
    // A few hundred rows across three chains, with the stage cycling per verse,
    // so the planner sees the same shape as production.
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       SELECT ((g - 1) / 3) + 1,
              (ARRAY[421614, 84532, 11155111])[((g - 1) % 3) + 1],
              (ARRAY['genesis', 'locked', 'unlocked'])[(((g - 1) / 3) % 3) + 1]
       FROM generate_series(1, 600) AS g`,
    );
    await pool.query('ANALYZE verse_metrics');

    const nodes = flattenPlan(await explainPlan(pool, HOME_AGGREGATE_SQL));
    expect(
      nodes.some(
        (node) =>
          node['Node Type'] === 'Index Only Scan' &&
          node['Index Name'] === 'verse_metrics_stage_verse',
      ),
      'home aggregate must use verse_metrics_stage_verse as an index-only scan',
    ).toBe(true);
    expect(
      nodes.some((node) => node['Node Type'] === 'Seq Scan'),
      'home aggregate must not scan the whole table',
    ).toBe(false);
    expect(
      nodes.some((node) => node['Node Type'] === 'Sort'),
      'home aggregate must not sort',
    ).toBe(false);
  });

  itDb(
    'plans the site (chain, stage) filter on the totals ranking index at 1% and 30%',
    async () => {
      // 100k verses on one chain. Two stage bands match the (chain, stage) filter
      // at ~1% and ~30%, which is the site's candidate-query shape: per-chain
      // filter in verse_metrics, verse-level ORDER BY + LIMIT 24 in verse_totals.
      await pool.query('TRUNCATE verse_metrics, verse_totals');
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       SELECT g, 421614,
              CASE WHEN g % 100 = 0 THEN 'locked'
                   WHEN g % 100 BETWEEN 1 AND 30 THEN 'unlocked'
                   ELSE 'genesis' END
       FROM generate_series(1, 100000) AS g`,
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, size_uasset, market_cap_uasset)
       SELECT g, 'UUSD', g, g FROM generate_series(1, 100000) AS g`,
      );
      await pool.query('ANALYZE verse_metrics');
      await pool.query('ANALYZE verse_totals');

      const siteQuery = (stage: string): string => `
      SELECT t.verse_id, t.market_cap_uasset
      FROM verse_metrics m
      JOIN verse_totals t ON t.verse_id = m.verse_id
      WHERE m.chain_id = 421614 AND m.stage = '${stage}'
        AND t.raise_asset = 'UUSD' AND t.market_cap_uasset IS NOT NULL
      ORDER BY t.market_cap_uasset DESC, t.verse_id DESC
      LIMIT 24`;

      const examined = async (stage: string): Promise<number> => {
        const nodes = await explainAnalyze(pool, siteQuery(stage));
        const totalsScan = nodes.find(
          (node) =>
            (node['Node Type'] === 'Index Scan' || node['Node Type'] === 'Index Only Scan') &&
            node['Index Name'] === 'verse_totals_market_cap',
        );
        expect(totalsScan, `${stage} must use verse_totals_market_cap`).toBeDefined();
        expect(
          nodes.some((node) => node['Node Type'] === 'Seq Scan'),
          'no sequential scan on the candidate query',
        ).toBe(false);
        const limit = nodes.find((node) => node['Node Type'] === 'Limit');
        expect(limit?.['Actual Rows']).toBe(24);
        return totalsScan?.['Actual Rows'] ?? Number.POSITIVE_INFINITY;
      };

      // 1% selectivity: ~24k verses match, so finding 24 ordered rows examines
      // ~2.3k index entries. The gate is 5,000.
      const onePercent = await examined('locked');
      expect(onePercent).toBeLessThanOrEqual(5_000);
      // 30% selectivity: the ordered index yields the page almost immediately.
      const thirtyPercent = await examined('unlocked');
      expect(thirtyPercent).toBeLessThanOrEqual(500);
      // The 100k-row fixture + ANALYZE + two EXPLAIN ANALYZE passes exceed the
      // 5s default on slow disks; a timeout here would strand the advisory lock.
    },
    20000,
  );

  // The twelve-step down/up round trip can exceed 20s on a loaded disk; 60s
  // covers the observed slow run. If it still times out, migrate() queues the
  // next run behind the abandoned one instead of racing it for the advisory
  // lock.
  itDb(
    'steps down the twenty-three most recent migrations and restores them on up',
    async () => {
      // The twenty-three most recent steps: reorg checkpoints, authorization
      // reuse indexes, binding proof/snapshot guards, claim_hardening,
      // claim_query_indexes, claim_voucher_id, claim_api, credit_interest,
      // bucket autovacuum, hour-bucket cursor, autovacuum settings, volume
      // default, rollup sweep head, treasury snapshot, dirty invalidation,
      // rollup APR state, threshold repair, leverage_debt, nullable size,
      // omni_supply backfill, landed rebuild, verse_totals and the stage index.
      await migrate('down', 23);
      expect(await publicTables(pool)).toContain('verse_metrics');
      // The rollup-APR down step must remove the lane-state table and its decay index.
      expect(await publicTables(pool)).not.toContain('rollup_apr_state');
      const { rows: decayIndex } = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM pg_indexes
       WHERE schemaname = 'public' AND indexname = 'verse_totals_decay_due'`,
      );
      expect(decayIndex[0]?.count).toBe('0');
      const { rows: gone } = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM pg_indexes
       WHERE schemaname = 'public' AND indexname = 'verse_metrics_stage_verse'`,
      );
      expect(gone[0]?.count).toBe('0');

      await migrate('up');
      const { rows: restored } = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM pg_indexes
       WHERE schemaname = 'public' AND indexname = 'verse_metrics_stage_verse'`,
      );
      expect(restored[0]?.count).toBe('1');
    },
    20000,
  );

  // The schema backfill hugs the 5s default on slow runs; a timeout would
  // strand the runner's advisory lock.
  itDb(
    'backfills verse-level values into one totals row per verse',
    async () => {
      await migrate('down', 0);
      await migrate('up', 4);
      // Two landed chains of one verse carry the same verse-level values; the
      // per-chain size is the row's own legs and must be summed.
      await pool.query(
        `INSERT INTO verse_metrics
         (verse_id, chain_id, stage, raise_asset, flash_genesis, landed_chain_ids,
          genesis_raised, leverage_interest, size_uasset, market_cap_uasset,
          omni_raised, omni_holders, omni_complete, treasury_assets, treasury_usd)
       VALUES
         ('1', 421614, 'locked', 'UUSD', false, ARRAY[421614, 84532],
          10, 5, 15, 100, 15, 7, true, '{"UUSD":"1"}'::jsonb, 1),
         ('1', 84532, 'locked', 'UUSD', false, ARRAY[84532],
          4, 1, 5, 100, 15, 7, true, '{"UUSD":"1"}'::jsonb, 1)`,
      );
      // Inconsistent verse-level value: the backfill reports it (RAISE WARNING)
      // and stores the deterministic max, never whichever chain came first.
      await pool.query(
        `INSERT INTO verse_metrics
         (verse_id, chain_id, stage, raise_asset, flash_genesis, landed_chain_ids,
          size_uasset, market_cap_uasset)
       VALUES
         ('2', 421614, 'locked', 'UETH', false, ARRAY[421614], 1, 100),
         ('2', 84532, 'locked', 'UETH', false, ARRAY[84532], 1, 200)`,
      );

      await migrate('up', 1);

      const { rows: totals } = await pool.query<{
        verse_id: string;
        raise_asset: string;
        landed_chain_ids: number[];
        size_uasset: string;
        market_cap_uasset: string | null;
        omni_raised: string | null;
        omni_complete: boolean;
      }>(
        `SELECT verse_id::text AS verse_id, raise_asset, landed_chain_ids,
              size_uasset::text AS size_uasset, market_cap_uasset::text AS market_cap_uasset,
              omni_raised::text AS omni_raised, omni_complete
       FROM verse_totals ORDER BY verse_id`,
      );
      for (const row of totals) row.landed_chain_ids.sort((a, b) => a - b);
      expect(totals).toEqual([
        {
          verse_id: '1',
          raise_asset: 'UUSD',
          landed_chain_ids: [84532, 421614],
          size_uasset: '20',
          market_cap_uasset: '100',
          omni_raised: '15',
          omni_complete: true,
        },
        {
          verse_id: '2',
          raise_asset: 'UETH',
          landed_chain_ids: [84532, 421614],
          size_uasset: '2',
          market_cap_uasset: '200',
          omni_raised: null,
          omni_complete: false,
        },
      ]);
      // The verse-level columns are absent from the per-chain table.
      expect((await columnsOf(pool, 'verse_metrics')).map((column) => column[0])).not.toContain(
        'market_cap_uasset',
      );

      // Down restores the per-chain shapes: size returns to this row's legs.
      await migrate('down', 1);
      const { rows: restored } = await pool.query<{
        verse_id: string;
        chain_id: number;
        size_uasset: string;
        market_cap_uasset: string | null;
      }>(
        `SELECT verse_id::text AS verse_id, chain_id, size_uasset::text AS size_uasset,
              market_cap_uasset::text AS market_cap_uasset
       FROM verse_metrics ORDER BY verse_id, chain_id`,
      );
      expect(restored).toEqual([
        { verse_id: '1', chain_id: 84532, size_uasset: '5', market_cap_uasset: '100' },
        { verse_id: '1', chain_id: 421614, size_uasset: '15', market_cap_uasset: '100' },
        { verse_id: '2', chain_id: 84532, size_uasset: '0', market_cap_uasset: '200' },
        { verse_id: '2', chain_id: 421614, size_uasset: '0', market_cap_uasset: '200' },
      ]);
      expect(await publicTables(pool)).not.toContain('verse_totals');
    },
    60_000,
  );

  itDb('rebuilds landed_chain_ids from stored rows without touching omni values', async () => {
    await migrate('down', 0);
    await migrate('up', 5);
    // Verse 3: two stored rows, but the stored set still carries a
    // request-only chain id (11155111 never landed). Verse 4: an orphan
    // totals row with no metrics rows at all.
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('3', 421614, 'genesis'), ('3', 84532, 'genesis')`,
    );
    await pool.query(
      `INSERT INTO verse_totals (
         verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset,
         omni_raised, omni_holders, omni_complete)
       VALUES ('3', 'UUSD', false, ARRAY[421614, 84532, 11155111], 20, '15', 7, false),
              ('4', 'UUSD', false, ARRAY[421614], 5, NULL, NULL, false)`,
    );

    await migrate('up', 1);

    const { rows } = await pool.query<{
      verse_id: string;
      landed_chain_ids: number[];
      omni_raised: string | null;
      omni_holders: number | null;
      omni_complete: boolean;
    }>(
      `SELECT verse_id::text AS verse_id, landed_chain_ids,
              omni_raised::text AS omni_raised, omni_holders, omni_complete
       FROM verse_totals ORDER BY verse_id`,
    );
    for (const row of rows) row.landed_chain_ids.sort((a, b) => a - b);
    expect(rows).toEqual([
      {
        verse_id: '3',
        // Bidirectional equality with the stored-row set: the request-only
        // id is gone and both landed chains remain.
        landed_chain_ids: [84532, 421614],
        // omni columns are the heal chain's job (reconcile + structure), not
        // the migration's — keep-last and NULL semantics must survive it.
        omni_raised: '15',
        omni_holders: 7,
        omni_complete: false,
      },
      {
        verse_id: '4',
        landed_chain_ids: [], // orphan: no rows, no landed chains
        omni_raised: null,
        omni_holders: null,
        omni_complete: false,
      },
    ]);
  });

  // The omni_supply backfill's bulk UPDATE on slow disks can exceed the 5s
  // default; a timeout would strand the runner's advisory lock.
  itDb(
    'backfills omni_supply from stored supplies, guarded against partials',
    async () => {
      await migrate('down', 0);
      await migrate('up', 6); // schema before the omni_supply backfill; the column is still unwritten
      // 10: complete family, both rows past genesis with supplies -> summed.
      // 11: one supply missing -> stays NULL (SUM ignores NULLs; the guard
      //     must not let the other chain's value publish as a partial sum).
      // 12: a genesis row -> stays NULL (supply is a post-lock quantity).
      // 13: complete inputs, stale stored value -> overwritten with the sum.
      // 14: landed set names a chain with no row (ghost) -> untouched.
      // 15: landed set lost a chain that holds a row (clobber) -> untouched.
      // 16: inputs complete but omni_complete=false -> stays NULL (the lane
      //     only writes omni_supply alongside a complete omni family).
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, local_supply) VALUES
         ('10', 421614, 'locked', 5), ('10', 84532, 'locked', 7),
         ('11', 421614, 'locked', 5), ('11', 84532, 'locked', NULL),
         ('12', 421614, 'genesis', 5),
         ('13', 421614, 'locked', 5),
         ('14', 421614, 'locked', 5),
         ('15', 421614, 'locked', 5), ('15', 84532, 'locked', 7),
         ('16', 421614, 'locked', 5)`,
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids, omni_complete, omni_supply) VALUES
         ('10', 'UUSD', ARRAY[84532, 421614], true, NULL),
         ('11', 'UUSD', ARRAY[84532, 421614], true, NULL),
         ('12', 'UUSD', ARRAY[421614], true, NULL),
         ('13', 'UUSD', ARRAY[421614], true, 3),
         ('14', 'UUSD', ARRAY[421614, 84532], true, 999),
         ('15', 'UUSD', ARRAY[421614], true, 888),
         ('16', 'UUSD', ARRAY[421614], false, NULL)`,
      );

      await migrate('up', 1);

      const { rows: after } = await pool.query<{ verse_id: string; omni_supply: string | null }>(
        `SELECT verse_id::text AS verse_id, omni_supply::text AS omni_supply
       FROM verse_totals ORDER BY verse_id`,
      );
      expect(after).toEqual([
        { verse_id: '10', omni_supply: '12' },
        { verse_id: '11', omni_supply: null },
        { verse_id: '12', omni_supply: null },
        { verse_id: '13', omni_supply: '5' },
        { verse_id: '14', omni_supply: '999' }, // untouched: landed != row set
        { verse_id: '15', omni_supply: '888' }, // untouched: landed != row set
        { verse_id: '16', omni_supply: null },
      ]);

      // Down/up round trip: backfillable verses reproduce their values, but
      // the guarded verses' stale fixtures are legitimately gone — down wipes
      // every non-null value, and re-up cannot restore values the guards
      // refuse to write (that is the guards working).
      await migrate('down', 1);
      await migrate('up', 1);
      const { rows: rerun } = await pool.query<{ verse_id: string; omni_supply: string | null }>(
        `SELECT verse_id::text AS verse_id, omni_supply::text AS omni_supply
       FROM verse_totals ORDER BY verse_id`,
      );
      expect(rerun).toEqual([
        { verse_id: '10', omni_supply: '12' },
        { verse_id: '11', omni_supply: null },
        { verse_id: '12', omni_supply: null },
        { verse_id: '13', omni_supply: '5' },
        { verse_id: '14', omni_supply: null },
        { verse_id: '15', omni_supply: null },
        { verse_id: '16', omni_supply: null },
      ]);

      // Down undoes the backfill: no real values left in the column.
      await migrate('down', 1);
      const { rows: down } = await pool.query<{ verse_id: string; omni_supply: string | null }>(
        `SELECT verse_id::text AS verse_id, omni_supply::text AS omni_supply
       FROM verse_totals ORDER BY verse_id`,
      );
      for (const row of down) expect(row.omni_supply).toBeNull();
    },
    20000,
  );

  itDb(
    'makes size_uasset nullable and recomputes never-computed zeros',
    async () => {
      await migrate('down', 0);
      await migrate('up', 7); // schema before nullable size; size_uasset still NOT NULL DEFAULT 0
      // 20: totals row the price lane created first (DEFAULT 0) while the stored
      //     chain rows already sum to 3e18 — the default masked the real value.
      // 21: computed size that is a true zero (verse raised nothing) -> stays 0.
      // 22: computed non-zero size -> recompute writes the same value.
      // 23: orphan totals row with no metrics rows -> NULL (never computed).
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest) VALUES
         ('20', 421614, 'genesis', 2000000000000000000, 1000000000000000000),
         ('21', 421614, 'genesis', 0, 0),
         ('22', 421614, 'genesis', 5000000000000000000, 0)`,
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, size_uasset) VALUES
         ('20', 'UUSD', DEFAULT),
         ('21', 'UUSD', 0),
         ('22', 'UUSD', 5000000000000000000),
         ('23', 'UETH', DEFAULT)`,
      );

      await migrate('up', 1);

      const sizeRows = () =>
        pool
          .query<{ verse_id: string; size_uasset: string | null }>(
            `SELECT verse_id::text AS verse_id, size_uasset::text AS size_uasset
           FROM verse_totals ORDER BY verse_id`,
          )
          .then(({ rows }) => rows);
      expect(await sizeRows()).toEqual([
        { verse_id: '20', size_uasset: '3000000000000000000' }, // DEFAULT 0 -> recomputed sum
        { verse_id: '21', size_uasset: '0' }, // true zero stays zero
        { verse_id: '22', size_uasset: '5000000000000000000' }, // computed value unchanged
        { verse_id: '23', size_uasset: null }, // orphan row: never computed
      ]);

      // First inserts from the price lane leave the column NULL instead
      // of fabricating a 0 — the site's fallback then renders a null slot.
      await pool.query(`INSERT INTO verse_totals (verse_id, raise_asset) VALUES ('24', 'UBNB')`);
      const { rows: fresh } = await pool.query<{ size_uasset: string | null }>(
        `SELECT size_uasset::text AS size_uasset FROM verse_totals WHERE verse_id = '24'`,
      );
      expect(fresh[0]?.size_uasset).toBeNull();

      // Down/up round trip: Down zeroes the legal NULLs to restore the constraint,
      // and re-Up recomputes every row back to the same values.
      await migrate('down', 1);
      await migrate('up', 1);
      expect(await sizeRows()).toEqual([
        { verse_id: '20', size_uasset: '3000000000000000000' },
        { verse_id: '21', size_uasset: '0' },
        { verse_id: '22', size_uasset: '5000000000000000000' },
        { verse_id: '23', size_uasset: null },
        { verse_id: '24', size_uasset: null },
      ]);
    },
    20000,
  );

  itDb(
    'adds a nullable leverage_debt and queues every leveraged row for a re-read',
    async () => {
      await migrate('down', 0);
      await migrate('up', 8); // schema before leverage_debt; the column does not exist yet
      // 30: leveraged genesis row -> queued. 31: nothing leveraged -> not queued (the
      // reader resolves its unknown debt to 0). 32: leveraged, already past genesis ->
      // queued too (the column must hold the principal on every row).
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest) VALUES
         ('30', 421614, 'genesis', 20000000000000000000, 2000000000000000000),
         ('31', 421614, 'genesis', 1000000000000000000, 0),
         ('32', 84532, 'locked', 5000000000000000000, 1000000000000000000)`,
      );
      // An organic structure retry of verse 32 keeps its attempt counter.
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at, last_error)
       VALUES (84532, '32', 'structure', 3, now(), 'transient')`,
      );

      await migrate('up', 1);

      const debtRows = () =>
        pool
          .query<{ verse_id: string; leverage_debt: string | null }>(
            `SELECT verse_id::text AS verse_id, leverage_debt::text AS leverage_debt
           FROM verse_metrics ORDER BY verse_id`,
          )
          .then(({ rows }) => rows);
      // No row can be recomputed here (the debt needs the on-chain interest rate).
      expect(await debtRows()).toEqual([
        { verse_id: '30', leverage_debt: null },
        { verse_id: '31', leverage_debt: null },
        { verse_id: '32', leverage_debt: null },
      ]);
      const { rows: queued } = await pool.query<{
        chain_id: number;
        verse_id: string;
        attempts: number;
        last_error: string | null;
      }>(
        `SELECT chain_id, verse_id::text AS verse_id, attempts, last_error
       FROM dirty WHERE lane = 'structure' ORDER BY verse_id`,
      );
      expect(queued).toEqual([
        { chain_id: 421614, verse_id: '30', attempts: 0, last_error: null },
        { chain_id: 84532, verse_id: '32', attempts: 3, last_error: 'transient' }, // DO NOTHING
      ]);

      // Apply the remaining migrations and verify a second up is a no-op.
      await migrate('up');
      await migrate('up');
      expect((await pool.query('SELECT count(*)::int AS n FROM dirty')).rows[0]?.n).toBe(2);

      // Down removes the eighteen later steps — including reorg checkpoints,
      // authorization reuse indexes, binding proof/snapshot guards,
      // claim_hardening, claim_query_indexes, claim_voucher_id, claim_api,
      // credit_interest and the leverage_debt column — leaving the queued
      // re-reads.
      await migrate('down', 18);
      const downColumns = (await columnsOf(pool, 'verse_metrics')).map((column) => column[0]);
      expect(downColumns).not.toContain('credit_interest');
      expect(downColumns).not.toContain('leverage_debt');
      // The snapshot version column goes with its own down step; the verse_totals
      // row itself survives (the earlier steps stay applied).
      expect((await columnsOf(pool, 'verse_totals')).map((column) => column[0])).not.toContain(
        'treasury_as_of',
      );
      expect((await pool.query('SELECT count(*)::int AS n FROM dirty')).rows[0]?.n).toBe(2);
    },
    20000,
  );

  itDb(
    'adds credit_interest and queues every leveraged row for a re-read',
    async () => {
      await migrate('down', 0);
      await migrate('up', 18); // schema before credit_interest; the column does not exist yet
      // 50: leveraged genesis row -> queued under the real-funds progress rule.
      // 51: no leveraged interest -> no Credit slice; keeps the 0 default unqueued.
      // 52: leveraged and already past genesis -> queued too, preserving an organic retry.
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, progress_sort) VALUES
         ('50', 421614, 'genesis', 20000000000000000000, 2000000000000000000, 100),
         ('51', 421614, 'genesis', 1000000000000000000, 0, 5),
         ('52', 84532, 'locked', 5000000000000000000, 1000000000000000000, 50)`,
      );
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at, last_error)
       VALUES (84532, '52', 'structure', 3, now(), 'transient')`,
      );

      await migrate('up', 1);

      const creditRows = await pool.query<{ verse_id: string; credit_interest: string }>(
        `SELECT verse_id::text AS verse_id, credit_interest::text AS credit_interest
       FROM verse_metrics ORDER BY verse_id`,
      );
      expect(creditRows.rows).toEqual([
        { verse_id: '50', credit_interest: '0' },
        { verse_id: '51', credit_interest: '0' },
        { verse_id: '52', credit_interest: '0' },
      ]);
      const queued = await pool.query<{
        chain_id: number;
        verse_id: string;
        attempts: number;
        last_error: string | null;
      }>(
        `SELECT chain_id, verse_id::text AS verse_id, attempts, last_error
       FROM dirty WHERE lane = 'structure' ORDER BY verse_id`,
      );
      expect(queued.rows).toEqual([
        { chain_id: 421614, verse_id: '50', attempts: 0, last_error: null },
        { chain_id: 84532, verse_id: '52', attempts: 3, last_error: 'transient' }, // DO NOTHING
      ]);

      // Down removes the column and leaves the queued re-reads in place.
      await migrate('down', 1);
      expect((await columnsOf(pool, 'verse_metrics')).map((column) => column[0])).not.toContain(
        'credit_interest',
      );
      expect((await pool.query('SELECT count(*)::int AS n FROM dirty')).rows[0]?.n).toBe(2);
    },
    20000,
  );

  itDb(
    'drops a zero-threshold marker while keeping consistent combos',
    async () => {
      await migrate('down', 0);
      await migrate('up', 9); // schema before the zero-threshold repair
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, progress_sort) VALUES
         ('40', 421614, 'genesis', 10, 0, 50),
         ('41', 421614, 'genesis', 10, 0, NULL),
         ('42', 84532, 'genesis', 10, 0, NULL)`,
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset) VALUES
         ('40', 'UUSD', false, ARRAY[421614], 10),
         ('41', 'UUSD', false, ARRAY[421614], 10),
         ('42', 'UUSD', false, ARRAY[84532], 10)`,
      );
      await pool.query(
        `INSERT INTO threshold_state (chain_id, u_asset, min_total_fund, observed_at) VALUES
         (421614, 'UUSD', 0, now()),
         (421614, 'UETH', 20, now()),
         (84532, 'UUSD', 0, now())`,
      );

      await migrate('up', 1); // the zero-threshold repair

      const { rows } = await pool.query<{
        chain_id: number;
        u_asset: string;
        min_total_fund: string;
      }>(
        `SELECT chain_id, u_asset, min_total_fund::text AS min_total_fund
       FROM threshold_state ORDER BY chain_id, u_asset`,
      );
      expect(rows).toEqual([
        { chain_id: 84532, u_asset: 'UUSD', min_total_fund: '0' },
        { chain_id: 421614, u_asset: 'UETH', min_total_fund: '20' },
      ]);
    },
    20000,
  );

  itDb(
    'keeps the ledger order when the wall clock steps back between two migrations',
    async () => {
      // node-pg-migrate stamps run_on with NOW() at each migration's transaction
      // start and reads the ledger in run_on order. A clock that steps backwards
      // (an NTP correction on a VM) then makes a later migration look older than
      // an earlier one: every later runner call fails its order check, and with
      // --no-check-order a `down` picks the wrong migration. The ledger is
      // therefore read in insertion order (patches/node-pg-migrate@9.0.1.patch);
      // this test guards that patch.
      await migrate('up'); // a complete ledger, whatever the previous test left
      // The rewrite below must not outlive this test: the suite runs against the
      // shared DATABASE_URL_TEST, and a ledger left in the stepped shape would
      // make an unpatched runner fail on the next use of that database. A run
      // filtered with -t never reaches the later tests that reset the schema.
      const before = await pool.query<{ id: number; run_on: Date }>(
        'SELECT id, run_on FROM pgmigrations ORDER BY id',
      );
      try {
        // Every migration after the first now looks older than it, as a step back
        // right after the first migration would have made it.
        await pool.query(
          `UPDATE pgmigrations SET run_on = run_on - interval '1 hour' WHERE name <> '001_init'`,
        );

        await expect(migrate('up')).resolves.toEqual([]);
        const reverted = await migrate('down', 1);
        expect(reverted.map((migration) => migration.name)).toEqual([
          '026_claim_reorg_checkpoints',
        ]);
        // The step-shaped ledger does not block anything: the newest migration
        // goes first and comes straight back.
        const reapplied = await migrate('up');
        expect(reapplied.map((migration) => migration.name)).toEqual([
          '026_claim_reorg_checkpoints',
        ]);
      } finally {
        for (const row of before.rows) {
          await pool.query('UPDATE pgmigrations SET run_on = $2 WHERE id = $1', [
            row.id,
            row.run_on,
          ]);
        }
      }
    },
    20000,
  );

  itDb('removes all schema tables on down', async () => {
    await migrate('down', 0);

    const tables = await publicTables(pool);
    for (const table of SPEC_TABLES) {
      expect(tables, `table ${table} should be gone`).not.toContain(table);
    }
  });

  itDb('is repeatable in both directions', async () => {
    const applied = await migrate('up');
    expect(applied.map((migration) => migration.name)).toEqual([
      '001_init',
      '002_backfill_cursor',
      '003_dirty_due_index',
      '004_stage_verse_index',
      '005_verse_totals',
      '006_landed_from_rows',
      '007_omni_supply_backfill',
      '008_size_uasset_nullable',
      '009_leverage_debt',
      '010_threshold_state_zero_repair',
      '011_rollup_apr_state',
      '012_dirty_invalidated_at',
      '013_treasury_as_of',
      '014_rollup_swept_head',
      '015_volume_default_zero',
      '016_autovacuum_write_tables',
      '017_hour_bucket_state',
      '018_volume_bucket_autovacuum',
      '019_credit_interest',
      '020_claim_api',
      '021_claim_voucher_id',
      '022_claim_query_indexes',
      '023_claim_hardening',
      '024_claim_binding_proof_and_snapshot_guards',
      '025_claim_authorization_reuse_indexes',
      '026_claim_reorg_checkpoints',
    ]);

    const secondUp = await migrate('up');
    expect(secondUp).toEqual([]);
    const tables = await publicTables(pool);
    for (const table of SPEC_TABLES) {
      expect(tables, `table ${table} should exist after re-up`).toContain(table);
    }

    await migrate('down', 0);
    await migrate('down', 0); // second down must be a clean no-op, not an error
    const tablesAfterDown = await publicTables(pool);
    for (const table of SPEC_TABLES) {
      expect(tablesAfterDown, `table ${table} should be gone after down`).not.toContain(table);
    }
  });
});

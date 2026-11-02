// Schema contract for migrations/001_init.sql, transcribed from spec §6
// (OutrunDapp docs/superpowers/specs/2026-11-01-million-verse-metrics-design.md).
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
  'verse_volume_hour',
  'sync_state',
  'threshold_state',
  'dirty',
  'service_heartbeat',
] as const;

// [column_name, format_type output, attnotnull, pg_get_expr default ('' when none)]
type ExpectedColumn = readonly [string, string, boolean, string];

const VERSE_METRICS_COLUMNS: readonly ExpectedColumn[] = [
  ['verse_id', 'numeric(78,0)', true, ''],
  ['chain_id', 'integer', true, ''],
  ['stage', 'text', true, ''],
  ['raise_asset', 'text', true, ''],
  ['flash_genesis', 'boolean', true, ''],
  ['landed_chain_ids', 'integer[]', true, ''],
  ['created_at', 'timestamp with time zone', false, ''],
  ['genesis_raised', 'numeric(78,0)', true, '0'],
  ['leverage_interest', 'numeric(78,0)', true, '0'],
  ['preorder_raised', 'numeric(78,0)', true, '0'],
  ['local_supply', 'numeric(78,0)', false, ''],
  ['local_holders', 'integer', false, ''],
  ['local_market_value_uasset', 'numeric(78,0)', false, ''],
  ['size_uasset', 'numeric(78,0)', true, '0'],
  ['progress_sort', 'numeric(18,6)', false, ''],
  ['chain_market_cap_uasset', 'numeric(78,0)', false, ''],
  ['market_cap_uasset', 'numeric(78,0)', false, ''],
  ['omni_raised', 'numeric(78,0)', false, ''],
  ['omni_holders', 'integer', false, ''],
  ['omni_supply', 'numeric(78,0)', false, ''],
  ['volume_uasset_24h', 'numeric(78,0)', false, ''],
  ['ends_at', 'timestamp with time zone', false, ''],
  ['unlocks_at', 'timestamp with time zone', false, ''],
  ['staking_apr', 'numeric(20,6)', false, ''],
  ['treasury_assets', 'jsonb', true, `'{}'::jsonb`],
  ['treasury_usd', 'numeric(38,6)', false, ''],
  ['omni_complete', 'boolean', true, 'false'],
  ['omni_as_of', 'timestamp with time zone', false, ''],
  ['updated_at', 'timestamp with time zone', true, 'now()'],
];

const VERSE_VOLUME_HOUR_COLUMNS: readonly ExpectedColumn[] = [
  ['verse_id', 'numeric(78,0)', true, ''],
  ['chain_id', 'integer', true, ''],
  ['hour_start', 'timestamp with time zone', true, ''],
  ['volume_uasset', 'numeric(78,0)', true, ''],
];

const SYNC_STATE_COLUMNS: readonly ExpectedColumn[] = [
  ['chain_id', 'integer', true, ''],
  ['backfill_done', 'boolean', true, 'false'],
  ['last_activity_ts', 'bigint', true, ''],
  ['last_activity_verse', 'numeric(78,0)', false, ''],
  ['scanned_through_ts', 'bigint', true, ''],
  ['scanned_through_block', 'bigint', true, ''],
  ['updated_at', 'timestamp with time zone', true, ''],
  // migration 002: the backfill's own cursor, decoupled from the live bookmark.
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
];

const SERVICE_HEARTBEAT_COLUMNS: readonly ExpectedColumn[] = [
  ['id', 'text', true, ''],
  ['beat_at', 'timestamp with time zone', true, ''],
  ['note', 'text', false, ''],
];

// verse_metrics indexes: the 10 verse_rank_* sort keys plus verse_chain_asset.
// size/marketcap/volume carry the raise_asset prefix for cross-asset ranking.
const VERSE_METRICS_INDEXES: ReadonlyMap<string, string> = new Map([
  ['verse_rank_size', 'chain_id, stage, raise_asset, size_uasset DESC, verse_id DESC'],
  ['verse_rank_mc', 'chain_id, stage, raise_asset, market_cap_uasset DESC, verse_id DESC'],
  ['verse_rank_vol', 'chain_id, stage, raise_asset, volume_uasset_24h DESC, verse_id DESC'],
  ['verse_rank_prog', 'chain_id, stage, progress_sort DESC, verse_id DESC'],
  ['verse_rank_hold', 'chain_id, stage, omni_holders DESC, verse_id DESC'],
  ['verse_rank_treas', 'chain_id, stage, treasury_usd DESC, verse_id DESC'],
  ['verse_rank_apr', 'chain_id, stage, staking_apr DESC, verse_id DESC'],
  ['verse_rank_created', 'chain_id, stage, created_at DESC, verse_id DESC'],
  ['verse_rank_end', 'chain_id, stage, ends_at DESC, verse_id DESC'],
  ['verse_rank_unlock', 'chain_id, stage, unlocks_at DESC, verse_id DESC'],
  ['verse_chain_asset', 'chain_id, raise_asset, stage'],
]);

async function migrate(direction: 'up' | 'down', count?: number) {
  return runner({
    databaseUrl,
    dir: migrationsDir,
    direction,
    count,
    migrationsTable: 'pgmigrations',
    log: () => {},
  });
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
  return rows.map((row) => [
    row.column_name,
    row.data_type,
    row.not_null,
    row.column_default,
  ]);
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
const HOME_AGGREGATE_SQL =
  `SELECT count(DISTINCT verse_id) FROM verse_metrics WHERE stage IN ('locked', 'unlocked')`;

/** EXPLAIN (FORMAT JSON) with seq scans disabled, matching the reconcile plan tests. */
async function explainPlan(pool: Pool, sql: string): Promise<ExplainNode> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query('SET LOCAL enable_seqscan = off');
    const { rows } = await client.query<{ 'QUERY PLAN': unknown }>(
      `EXPLAIN (FORMAT JSON) ${sql}`,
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
    return first.Plan as ExplainNode;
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

describe('migrations/001_init (spec §6 schema)', () => {
  let pool: Pool;

  beforeAll(() => {
    pool = new Pool({ connectionString: databaseUrl });
  });

  afterAll(async () => {
    await pool.end();
  });

  itDb('creates the six spec tables with exact columns, primary keys, and indexes', async () => {
    await migrate('down', 0); // normalize leftovers from earlier runs
    await migrate('up');

    const tables = await publicTables(pool);
    for (const table of SPEC_TABLES) {
      expect(tables, `table ${table} should exist`).toContain(table);
    }

    expect(await columnsOf(pool, 'verse_metrics')).toEqual(VERSE_METRICS_COLUMNS);
    expect(await primaryKeyOf(pool, 'verse_metrics')).toEqual([
      'PRIMARY KEY (verse_id, chain_id)',
    ]);

    const verseIndexes = await indexesOn(pool, 'verse_metrics');
    for (const [name, columns] of VERSE_METRICS_INDEXES) {
      expect(verseIndexes.get(name), `index ${name}`).toBe(columns);
    }
    // 004: the home aggregate counts DISTINCT verse_id inside the stage filter,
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

    expect(await columnsOf(pool, 'sync_state')).toEqual(SYNC_STATE_COLUMNS);
    expect(await primaryKeyOf(pool, 'sync_state')).toEqual(['PRIMARY KEY (chain_id)']);

    expect(await columnsOf(pool, 'threshold_state')).toEqual(THRESHOLD_STATE_COLUMNS);
    expect(await primaryKeyOf(pool, 'threshold_state')).toEqual([
      'PRIMARY KEY (chain_id, u_asset)',
    ]);

    expect(await columnsOf(pool, 'dirty')).toEqual(DIRTY_COLUMNS);
    expect(await primaryKeyOf(pool, 'dirty')).toEqual([
      'PRIMARY KEY (chain_id, verse_id, lane)',
    ]);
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
      `INSERT INTO verse_metrics
         (verse_id, chain_id, stage, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
       SELECT ((g - 1) / 3) + 1,
              (ARRAY[421614, 84532, 11155111])[((g - 1) % 3) + 1],
              (ARRAY['genesis', 'locked', 'unlocked'])[(((g - 1) / 3) % 3) + 1],
              'UUSD', false, ARRAY[421614], 1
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

  itDb('drops just the index on a single down step and restores it on up', async () => {
    await migrate('down', 1);
    expect(await publicTables(pool)).toContain('verse_metrics');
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
  });

  itDb('removes all spec tables on down', async () => {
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

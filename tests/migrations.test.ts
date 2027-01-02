// Schema contract for the complete baseline in migrations/001_init.sql.
import { mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const itDb = it.skipIf(!databaseUrl);
const migrationsDir = fileURLToPath(new URL('../migrations', import.meta.url));
const migrationNames = readdirSync(migrationsDir)
  .filter((name) => name.endsWith('.sql'))
  .sort()
  .map((name) => name.replace(/\.sql$/, ''));

const EXPECTED_TABLES = [
  'verse_metrics',
  'verse_totals',
  'verse_volume_hour',
  'sync_state',
  'threshold_state',
  'dirty',
  'service_heartbeat',
  'rollup_apr_state',
  'hour_bucket_state',
  'verse_candle_1m',
  'verse_candle_1h',
  'airdrop_snapshot',
  'airdrop_evm_allocation',
  'airdrop_solana_allocation',
  'airdrop_chain_lock',
  'airdrop_chain_lease',
  'airdrop_intent',
  'airdrop_authorization',
  'airdrop_record',
  'solana_binding',
  'voucher_record',
  'airdrop_sync_state',
  'airdrop_finalized_checkpoint',
  'airdrop_reorg_audit',
  'referral_codes',
  'tg_subscriptions',
  'tg_bind_tokens',
  'tg_consumed_nonces',
  'tg_notify_deliveries',
  'tg_notify_cursors',
  'candle_pool',
  'candle_stream_state',
  'candle_backfill_checkpoint',
] as const;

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
  ['leverage_debt', 'numeric(78,0)', false, ''],
  ['credit_interest', 'numeric(78,0)', true, '0'],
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
  ['last_rate_at', 'bigint', false, ''],
  ['apr_chain_id', 'integer', false, ''],
  ['treasury_as_of', 'timestamp with time zone', false, ''],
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

const ROLLUP_APR_STATE_COLUMNS: readonly ExpectedColumn[] = [
  ['chain_id', 'integer', true, ''],
  ['changed_through', 'bigint', false, ''],
  ['sweep_cursor', 'text', false, ''],
  ['swept_at', 'bigint', false, ''],
  ['failures', 'integer', true, '0'],
  ['bootstrapped', 'boolean', true, 'false'],
  ['swept_head', 'bigint', false, ''],
];

const HOUR_BUCKET_STATE_COLUMNS: readonly ExpectedColumn[] = [
  ['chain_id', 'integer', true, ''],
  ['through_hour', 'bigint', true, ''],
  ['updated_at', 'timestamp with time zone', true, 'now()'],
];

const AIRDROP_RECORD_COLUMNS = [
  'environment',
  'campaign_id',
  'account',
  'chain_id',
  'amount_wei',
  'tx_hash',
  'block_number',
  'claimed_at',
  'block_hash',
  'log_index',
  'orphaned_at',
];

const AIRDROP_TRIGGERS = [
  'airdrop_authorization_append_only',
  'airdrop_chain_lock_append_only',
  'airdrop_evm_allocation_active_immutable',
  'airdrop_record_append_only',
  'airdrop_reorg_audit_append_only',
  'airdrop_snapshot_active_immutable',
  'airdrop_solana_allocation_active_immutable',
  'solana_binding_append_only',
  'voucher_record_append_only',
];

const HOME_AGGREGATE_SQL =
  "SELECT count(DISTINCT verse_id) FROM verse_metrics WHERE stage IN ('locked', 'unlocked')";

let pendingMigration: Promise<unknown> = Promise.resolve();

async function migrateFrom(dir: string, direction: 'up' | 'down', count?: number) {
  const run = pendingMigration.then(() =>
    runner({
      databaseUrl,
      dir,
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

function migrate(direction: 'up' | 'down', count?: number) {
  return migrateFrom(migrationsDir, direction, count);
}

async function publicTables(pool: Pool): Promise<string[]> {
  const { rows } = await pool.query<{ table_name: string }>(
    `SELECT table_name FROM information_schema.tables
     WHERE table_schema = 'public' AND table_type = 'BASE TABLE'`,
  );
  return rows.map((row) => row.table_name);
}

async function columnsOf(pool: Pool, table: string): Promise<ExpectedColumn[]> {
  const { rows } = await pool.query<{
    column_name: string;
    data_type: string;
    not_null: boolean;
    column_default: string;
  }>(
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

async function columnNamesOf(pool: Pool, table: string): Promise<string[]> {
  return (await columnsOf(pool, table)).map(([name]) => name);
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

async function indexDefinition(pool: Pool, indexName: string): Promise<string> {
  const { rows } = await pool.query<{ indexdef: string }>(
    `SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' AND indexname = $1`,
    [indexName],
  );
  return rows[0]?.indexdef ?? '';
}

type ExplainNode = {
  'Node Type': string;
  'Index Name'?: string;
  'Actual Rows'?: number;
  Plans?: ExplainNode[];
};

function flattenPlan(node: ExplainNode): ExplainNode[] {
  return [node, ...(node.Plans ?? []).flatMap((child) => flattenPlan(child))];
}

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

async function explainAnalyze(pool: Pool, sql: string): Promise<ExplainNode[]> {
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
    return flattenPlan(first.Plan as ExplainNode);
  } finally {
    await client.query('ROLLBACK').catch(() => {});
    client.release();
  }
}

describe('migrations/001_init baseline', () => {
  let pool: Pool;

  beforeAll(async () => {
    pool = new Pool({ connectionString: databaseUrl });
    if (!databaseUrl) return;
    // Every test here owns the schema: start from the fully migrated baseline
    // so a single-test run (`-t`) does not depend on the first test's reset.
    await pool.query('DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public');
    await migrate('up');
  });

  afterAll(async () => {
    await pool.end();
  });

  itDb('creates the complete schema with exact columns, keys, indexes, and guards', async () => {
    await pool.query('DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public');
    const applied = await migrate('up');
    expect(applied.map((migration) => migration.name)).toEqual(migrationNames);

    const tables = await publicTables(pool);
    for (const table of EXPECTED_TABLES) {
      expect(tables, `table ${table} should exist`).toContain(table);
    }

    expect(await columnsOf(pool, 'verse_metrics')).toEqual(VERSE_METRICS_COLUMNS);
    expect(await primaryKeyOf(pool, 'verse_metrics')).toEqual(['PRIMARY KEY (verse_id, chain_id)']);
    expect(await columnsOf(pool, 'verse_totals')).toEqual(VERSE_TOTALS_COLUMNS);
    expect(await primaryKeyOf(pool, 'verse_totals')).toEqual(['PRIMARY KEY (verse_id)']);
    expect(await columnsOf(pool, 'verse_volume_hour')).toEqual(VERSE_VOLUME_HOUR_COLUMNS);
    expect(await columnsOf(pool, 'sync_state')).toEqual(SYNC_STATE_COLUMNS);
    expect(await columnsOf(pool, 'threshold_state')).toEqual(THRESHOLD_STATE_COLUMNS);
    expect(await columnsOf(pool, 'dirty')).toEqual(DIRTY_COLUMNS);
    expect(await columnsOf(pool, 'service_heartbeat')).toEqual(SERVICE_HEARTBEAT_COLUMNS);
    expect(await columnsOf(pool, 'rollup_apr_state')).toEqual(ROLLUP_APR_STATE_COLUMNS);
    expect(await columnsOf(pool, 'hour_bucket_state')).toEqual(HOUR_BUCKET_STATE_COLUMNS);

    expect(await primaryKeyOf(pool, 'verse_volume_hour')).toEqual([
      'PRIMARY KEY (verse_id, chain_id, hour_start)',
    ]);
    expect(await primaryKeyOf(pool, 'sync_state')).toEqual(['PRIMARY KEY (chain_id)']);
    expect(await primaryKeyOf(pool, 'threshold_state')).toEqual([
      'PRIMARY KEY (chain_id, u_asset)',
    ]);
    expect(await primaryKeyOf(pool, 'dirty')).toEqual(['PRIMARY KEY (chain_id, verse_id, lane)']);
    expect(await primaryKeyOf(pool, 'service_heartbeat')).toEqual(['PRIMARY KEY (id)']);
    expect(await primaryKeyOf(pool, 'rollup_apr_state')).toEqual(['PRIMARY KEY (chain_id)']);
    expect(await primaryKeyOf(pool, 'hour_bucket_state')).toEqual(['PRIMARY KEY (chain_id)']);

    expect(await columnNamesOf(pool, 'airdrop_record')).toEqual(AIRDROP_RECORD_COLUMNS);
    expect(await columnNamesOf(pool, 'airdrop_solana_allocation')).toContain('voucher_id');
    expect(await columnNamesOf(pool, 'solana_binding')).toEqual([
      'environment',
      'pool_id',
      'solana_pubkey',
      'evm_address',
      'base58_address',
      'created_at',
      'app_domain',
      'target_chain_id',
      'nonce',
      'deadline',
      'evm_signature',
      'solana_signature',
    ]);
    expect(await columnNamesOf(pool, 'airdrop_sync_state')).toEqual([
      'environment',
      'chain_id',
      'finalized_block',
      'updated_at',
      'finalized_block_hash',
    ]);
    expect(await columnNamesOf(pool, 'airdrop_finalized_checkpoint')).toEqual([
      'environment',
      'chain_id',
      'block_number',
      'block_hash',
      'created_at',
    ]);
    expect(await columnNamesOf(pool, 'airdrop_reorg_audit')).toEqual([
      'id',
      'table_name',
      'action',
      'row_before',
      'row_after',
      'recorded_at',
    ]);

    expect(await primaryKeyOf(pool, 'airdrop_snapshot')).toEqual(['PRIMARY KEY (id)']);
    expect(await primaryKeyOf(pool, 'airdrop_intent')).toEqual(['PRIMARY KEY (id)']);
    expect(await primaryKeyOf(pool, 'airdrop_evm_allocation')).toEqual([
      'PRIMARY KEY (environment, campaign_id, account)',
    ]);
    expect(await primaryKeyOf(pool, 'airdrop_solana_allocation')).toEqual([
      'PRIMARY KEY (environment, pool_id, solana_pubkey)',
    ]);
    expect(await primaryKeyOf(pool, 'airdrop_chain_lock')).toEqual([
      'PRIMARY KEY (environment, campaign_id, account)',
    ]);
    expect(await primaryKeyOf(pool, 'airdrop_chain_lease')).toEqual([
      'PRIMARY KEY (environment, campaign_id, account)',
    ]);
    expect(await primaryKeyOf(pool, 'airdrop_authorization')).toEqual(['PRIMARY KEY (id)']);
    expect(await primaryKeyOf(pool, 'airdrop_record')).toEqual([
      'PRIMARY KEY (environment, campaign_id, account)',
    ]);
    expect(await primaryKeyOf(pool, 'solana_binding')).toEqual([
      'PRIMARY KEY (environment, pool_id, solana_pubkey)',
    ]);
    expect(await primaryKeyOf(pool, 'voucher_record')).toEqual([
      'PRIMARY KEY (environment, pool_id, voucher_id)',
    ]);
    expect(await primaryKeyOf(pool, 'airdrop_sync_state')).toEqual([
      'PRIMARY KEY (environment, chain_id)',
    ]);
    expect(await primaryKeyOf(pool, 'airdrop_finalized_checkpoint')).toEqual([
      'PRIMARY KEY (environment, chain_id, block_number)',
    ]);
    expect(await primaryKeyOf(pool, 'airdrop_reorg_audit')).toEqual(['PRIMARY KEY (id)']);
    expect(await columnNamesOf(pool, 'referral_codes')).toEqual([
      'code',
      'address',
      'app_domain',
      'chain_id',
      'nonce',
      'deadline',
      'signature',
      'sig_version',
      'created_at',
    ]);
    expect(await primaryKeyOf(pool, 'referral_codes')).toEqual(['PRIMARY KEY (code)']);
    expect(await columnsOf(pool, 'candle_stream_state')).toEqual([
      ['chain_id', 'integer', true, ''],
      ['finalized_block_number', 'bigint', true, ''],
      ['finalized_block_hash', 'text', true, ''],
      ['finalized_block_timestamp', 'bigint', true, ''],
      ['promoted_through_ts', 'bigint', true, ''],
      ['overlay_start_block', 'bigint', true, ''],
      ['overlay_start_hash', 'text', true, ''],
      ['registry_through_block', 'bigint', true, ''],
      ['registry_through_hash', 'text', true, ''],
      ['updated_at', 'timestamp with time zone', true, 'now()'],
    ]);
    expect(await primaryKeyOf(pool, 'candle_pool')).toEqual(['PRIMARY KEY (chain_id, pool_id)']);
    expect(await primaryKeyOf(pool, 'candle_stream_state')).toEqual(['PRIMARY KEY (chain_id)']);
    expect(await primaryKeyOf(pool, 'candle_backfill_checkpoint')).toEqual([
      'PRIMARY KEY (chain_id)',
    ]);
    expect(await indexDefinition(pool, 'candle_pool_verse_idx')).toContain('(chain_id, verse_id)');
    expect(await indexDefinition(pool, 'referral_codes_created_at_idx')).toContain(
      '(created_at, code)',
    );
    expect(await primaryKeyOf(pool, 'tg_subscriptions')).toEqual(['PRIMARY KEY (address)']);
    expect(await primaryKeyOf(pool, 'tg_bind_tokens')).toEqual(['PRIMARY KEY (token_hash)']);
    expect(await primaryKeyOf(pool, 'tg_consumed_nonces')).toEqual(['PRIMARY KEY (nonce)']);
    expect(await primaryKeyOf(pool, 'tg_notify_deliveries')).toEqual(['PRIMARY KEY (dedupe_key)']);
    expect(await columnNamesOf(pool, 'tg_notify_deliveries')).toContain('addresses');
    expect(await primaryKeyOf(pool, 'tg_notify_cursors')).toEqual(['PRIMARY KEY (cursor_key)']);
    expect(await indexDefinition(pool, 'tg_subscriptions_chat_id_idx')).toContain(
      '(chat_id, address)',
    );
    expect(await indexDefinition(pool, 'tg_notify_deliveries_pending_idx')).toContain(
      '(priority, next_attempt_at, created_at)',
    );

    expect(await indexDefinition(pool, 'verse_metrics_stage_verse')).toContain(
      'WHERE (stage = ANY',
    );
    expect(await indexDefinition(pool, 'verse_rank_prog')).toContain(
      '(chain_id, stage, progress_sort DESC, verse_id DESC)',
    );
    expect(await indexDefinition(pool, 'verse_rank_created')).toContain(
      '(chain_id, stage, created_at DESC, verse_id DESC)',
    );
    expect(await indexDefinition(pool, 'verse_rank_end')).toContain(
      '(chain_id, stage, ends_at DESC, verse_id DESC)',
    );
    expect(await indexDefinition(pool, 'verse_rank_unlock')).toContain(
      '(chain_id, stage, unlocks_at DESC, verse_id DESC)',
    );
    expect(await indexDefinition(pool, 'verse_totals_market_cap')).toContain(
      'WHERE (market_cap_uasset IS NOT NULL)',
    );
    expect(await indexDefinition(pool, 'verse_totals_size')).toContain(
      'WHERE (size_uasset IS NOT NULL)',
    );
    expect(await indexDefinition(pool, 'verse_totals_volume')).toContain(
      'WHERE (volume_uasset_24h IS NOT NULL)',
    );
    expect(await indexDefinition(pool, 'verse_totals_holders')).toContain(
      '(omni_holders DESC, verse_id DESC)',
    );
    expect(await indexDefinition(pool, 'verse_totals_apr')).toContain(
      '(staking_apr DESC, verse_id DESC)',
    );
    expect(await indexDefinition(pool, 'verse_totals_treasury')).toContain(
      'WHERE (treasury_usd IS NOT NULL)',
    );
    expect(await indexDefinition(pool, 'verse_totals_decay_due')).toContain(
      'last_rate_at IS NOT NULL',
    );
    expect(await indexDefinition(pool, 'verse_volume_hour_ts')).toContain('(hour_start)');
    expect(await indexDefinition(pool, 'dirty_due')).toContain('WHERE (attempts < 5)');
    expect(await indexDefinition(pool, 'solana_binding_env_evm_idx')).toContain(
      '(environment, evm_address)',
    );
    expect(await indexDefinition(pool, 'airdrop_record_chain_block_idx')).toContain(
      'WHERE (orphaned_at IS NULL)',
    );
    expect(await indexDefinition(pool, 'voucher_record_pool_block_idx')).toContain(
      'WHERE (orphaned_at IS NULL)',
    );
    expect(await indexDefinition(pool, 'airdrop_solana_allocation_voucher_id_key')).toContain(
      'CREATE UNIQUE INDEX',
    );
    expect(await indexDefinition(pool, 'airdrop_intent_merkle_auth_reuse_idx')).toContain(
      "action = 'merkle_authorize'::text",
    );
    expect(await indexDefinition(pool, 'airdrop_intent_voucher_auth_reuse_idx')).toContain(
      "action = 'voucher_authorize'::text",
    );

    const { rows: reloptions } = await pool.query<{
      relname: string;
      reloptions: string[] | null;
    }>(
      `SELECT relname, reloptions
       FROM pg_class
       WHERE relnamespace = 'public'::regnamespace
         AND relname IN ('verse_metrics', 'verse_totals', 'verse_volume_hour')
       ORDER BY relname`,
    );
    expect(reloptions.map((row) => row.relname)).toEqual([
      'verse_metrics',
      'verse_totals',
      'verse_volume_hour',
    ]);
    for (const row of reloptions) {
      expect(row.reloptions).toEqual(
        expect.arrayContaining([
          'autovacuum_vacuum_scale_factor=0.02',
          'autovacuum_vacuum_threshold=1000',
          'autovacuum_analyze_scale_factor=0.01',
        ]),
      );
    }

    const { rows: triggers } = await pool.query<{ tgname: string }>(
      `SELECT t.tgname
       FROM pg_trigger t
       JOIN pg_class c ON c.oid = t.tgrelid
       WHERE NOT t.tgisinternal AND c.relnamespace = 'public'::regnamespace
       ORDER BY t.tgname`,
    );
    expect(triggers.map((row) => row.tgname)).toEqual(AIRDROP_TRIGGERS);

    const { rows: fk } = await pool.query<{ count: string }>(
      `SELECT count(*)::text AS count
       FROM pg_constraint
       WHERE conname = 'airdrop_intent_snapshot_id_fkey' AND contype = 'f'`,
    );
    expect(fk[0]?.count).toBe('1');
  });

  itDb('plans the home aggregate as an index-only scan with no Sort', async () => {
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
    ).toBe(true);
    expect(nodes.some((node) => node['Node Type'] === 'Seq Scan')).toBe(false);
    expect(nodes.some((node) => node['Node Type'] === 'Sort')).toBe(false);
  });

  itDb(
    'plans the site (chain, stage) filter on the totals ranking index at 1% and 30%',
    async () => {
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
        expect(nodes.some((node) => node['Node Type'] === 'Seq Scan')).toBe(false);
        const limit = nodes.find((node) => node['Node Type'] === 'Limit');
        expect(limit?.['Actual Rows']).toBe(24);
        return totalsScan?.['Actual Rows'] ?? Number.POSITIVE_INFINITY;
      };

      expect(await examined('locked')).toBeLessThanOrEqual(5_000);
      expect(await examined('unlocked')).toBeLessThanOrEqual(500);
    },
    20000,
  );

  itDb(
    'keeps ledger order when the wall clock steps back between migrations',
    async () => {
      await pool.query('DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public');
      const tempDir = mkdtempSync(join(tmpdir(), 'outrun-ledger-order-'));
      try {
        for (const name of ['001_first.sql', '002_second.sql']) {
          writeFileSync(
            join(tempDir, name),
            '-- Up migration\nSELECT 1;\n\n-- Down migration\nSELECT 1;\n',
          );
        }
        await migrateFrom(tempDir, 'up');
        await pool.query(
          `UPDATE pgmigrations SET run_on = run_on - interval '1 hour' WHERE name <> '001_first'`,
        );

        await expect(migrateFrom(tempDir, 'up')).resolves.toEqual([]);
        const reverted = await migrateFrom(tempDir, 'down', 1);
        expect(reverted.map((migration) => migration.name)).toEqual(['002_second']);
        const reapplied = await migrateFrom(tempDir, 'up');
        expect(reapplied.map((migration) => migration.name)).toEqual(['002_second']);
      } finally {
        rmSync(tempDir, { recursive: true, force: true });
        await pool.query('DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public');
        await migrate('up');
      }
    },
    20000,
  );

  itDb('removes every schema table on down', async () => {
    await migrate('down', 0);

    const tables = await publicTables(pool);
    for (const table of EXPECTED_TABLES) {
      expect(tables, `table ${table} should be gone`).not.toContain(table);
    }
  });

  itDb('is repeatable in both directions', async () => {
    await pool.query('DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public');
    const applied = await migrate('up');
    expect(applied.map((migration) => migration.name)).toEqual(migrationNames);
    expect(await migrate('up')).toEqual([]);

    const tables = await publicTables(pool);
    for (const table of EXPECTED_TABLES) {
      expect(tables, `table ${table} should exist after re-up`).toContain(table);
    }

    await migrate('down', 0);
    await migrate('down', 0);
    const tablesAfterDown = await publicTables(pool);
    for (const table of EXPECTED_TABLES) {
      expect(tablesAfterDown, `table ${table} should be gone after down`).not.toContain(table);
    }

    const restored = await migrate('up');
    expect(restored.map((migration) => migration.name)).toEqual(migrationNames);
  });
});

// health contract (spec §8, §14, §15): one machine-readable JSON snapshot ops
// and the site read. It reports the per-chain watermark, heartbeat age, the
// chains that are lagging, sort keys whose null ratio exceeds 5%, the tally of
// unpriced treasury assets the treasury lane counted, and the worker's
// "indexer not ready" state. Everything is read-only: health never writes.
import { fileURLToPath } from 'node:url';

import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import {
  INDEXER_READINESS_ID,
  WORKER_HEARTBEAT_ID,
  health,
  recordIndexerReadiness,
  recordTreasurySummary,
} from '../src/health.ts';
import { beatHeartbeat } from '../src/ingest/watermark.ts';

const CHAIN_A = 421614;
const CHAIN_B = 84532;
const CHAIN_C = 11155111;
const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const config = { chains: [CHAIN_A, CHAIN_B, CHAIN_C] };

async function insertMarketRows(
  pool: Pool,
  chainId: number,
  count: number,
  nullMarketCap: number,
): Promise<void> {
  await pool.query(
    `INSERT INTO verse_metrics (verse_id, chain_id, stage)
     SELECT (g + $1::int)::numeric, $2, 'genesis'
     FROM generate_series(1, $3::int) AS g`,
    [chainId * 1000, chainId, count],
  );
  // market_cap is verse-level now: one totals row per verse.
  await pool.query(
    `INSERT INTO verse_totals (verse_id, raise_asset, market_cap_uasset)
     SELECT (g + $1::int)::numeric, 'UUSD',
            CASE WHEN g <= $2::int THEN NULL ELSE 100 END
     FROM generate_series(1, $3::int) AS g`,
    [chainId * 1000, nullMarketCap, count],
  );
}

async function insertWatermark(pool: Pool, chainId: number, lastActivityTs: bigint): Promise<void> {
  await pool.query(
    `INSERT INTO sync_state
       (chain_id, backfill_done, last_activity_ts, last_activity_verse, scanned_through_ts, scanned_through_block, updated_at)
     VALUES ($1, true, $2, 1, $2, 777, now())`,
    [chainId, lastActivityTs.toString()],
  );
}

describe('health report', () => {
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
    await pool.query('TRUNCATE verse_metrics, verse_totals, sync_state, threshold_state, dirty, service_heartbeat');
  });

  afterAll(async () => {
    if (!databaseUrl) return;
    await pool.end();
  });

  it('reports a configured chain with no watermark as lagging', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });

    const report = await health({ pool, config });

    expect(report.laggingChains).toEqual([CHAIN_C]);
    const missing = report.chains.find((chain) => chain.chainId === CHAIN_C);
    expect(missing).toMatchObject({
      lastActivityTs: null,
      updatedAt: null,
      watermarkAgeSeconds: null,
      lagging: true,
    });
    expect(report.chains.find((chain) => chain.chainId === CHAIN_A)).toMatchObject({
      lastActivityTs: '1700000000',
      lastActivityVerse: '1',
      backfillDone: true,
      lagging: false,
    });
    expect(report.ok).toBe(false);
  });

  it('reports a chain whose watermark trails the others beyond the lag window', async () => {
    const head = 1_700_100_000n;
    await insertWatermark(pool, CHAIN_A, head);
    await insertWatermark(pool, CHAIN_B, head - 60n);
    // Two hours behind the newest chain: past the default one-hour window.
    await insertWatermark(pool, CHAIN_C, head - 7_200n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });

    const report = await health({ pool, config });
    expect(report.laggingChains).toEqual([CHAIN_C]);
    expect(report.chains.find((chain) => chain.chainId === CHAIN_B)?.lagging).toBe(false);
  });

  it('reports verse-level sort keys whose null ratio exceeds 5%', async () => {
    // A: 2/20 = 10% null market caps. B: 1/20 = exactly 5%, not above threshold.
    await insertMarketRows(pool, CHAIN_A, 20, 2);
    await insertMarketRows(pool, CHAIN_B, 20, 1);
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });

    const report = await health({ pool, config });

    // verse_totals has 40 rows and 3 null market caps: 7.5% across the table.
    const over = report.verseSortKeyNullRatios.filter(
      (row) => row.column === 'market_cap_uasset',
    );
    expect(over).toHaveLength(1);
    expect(over[0]).toMatchObject({
      column: 'market_cap_uasset',
      rows: 40,
      nulls: 3,
    });
    expect(over[0]?.nullRatio).toBeCloseTo(0.075, 10);
    // Since 008 size_uasset is nullable (never-computed = NULL per the F-007
    // fallback 口径): rows without a computed size report like any other gap.
    const size = report.verseSortKeyNullRatios.find((row) => row.column === 'size_uasset');
    expect(size).toMatchObject({ column: 'size_uasset', rows: 40, nulls: 40 });
    expect(size?.nullRatio).toBeCloseTo(1, 10);
  });

  it('reports heartbeat age and staleness', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await pool.query(
      `UPDATE service_heartbeat SET beat_at = now() - interval '2 hours' WHERE id = $1`,
      [WORKER_HEARTBEAT_ID],
    );
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });

    const stale = await health({ pool, config });
    expect(stale.heartbeat.id).toBe(WORKER_HEARTBEAT_ID);
    expect(stale.heartbeat.stale).toBe(true);
    expect(stale.heartbeat.ageSeconds).toBeGreaterThan(7_000);
    expect(stale.ok).toBe(false);

    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    const fresh = await health({ pool, config });
    expect(fresh.heartbeat.stale).toBe(false);
    expect(fresh.heartbeat.ageSeconds).toBeLessThan(60);
    expect(fresh.ok).toBe(true);
  });

  it('reports the indexer not-ready state recorded by the worker', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, {
      ready: false,
      reason: 'indexer lacks lastActivityAt',
      chainId: CHAIN_A,
    });

    const report = await health({ pool, config });
    expect(report.indexer).toMatchObject({
      ready: false,
      reason: 'indexer lacks lastActivityAt',
      chainId: CHAIN_A,
    });
    expect(report.ok).toBe(false);

    const stored = await pool.query<{ note: string | null }>(
      'SELECT note FROM service_heartbeat WHERE id = $1',
      [INDEXER_READINESS_ID],
    );
    expect(stored.rows[0]?.note).toContain('lastActivityAt');
  });

  it('reports the unpriced treasury assets the treasury lane counted', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    await recordTreasurySummary(pool, { unpricedAssets: { UETH: 2, UBNB: 1 } });

    const report = await health({ pool, config });
    expect(report.unpricedTreasuryAssets).toEqual({ UETH: 2, UBNB: 1 });
    expect(report.unpricedTreasuryAssetTotal).toBe(3);
    // A data-quality warning does not flip the liveness verdict by itself.
    expect(report.ok).toBe(true);
  });

  it('reports the treasury lane effective interval, duration, and freshness', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    await recordTreasurySummary(pool, {
      unpricedAssets: {},
      intervalMs: 50 * 60_000,
      lastDurationMs: 25 * 60_000,
    });

    const report = await health({ pool, config });
    expect(report.treasury).toEqual({
      intervalMs: 50 * 60_000,
      lastDurationMs: 25 * 60_000,
      freshnessSeconds: expect.any(Number),
      targetCycleSeconds: null,
      measuredCycleSeconds: null,
      budgetPerSecond: null,
      cursor: null,
    });
    expect(report.treasury.freshnessSeconds).toBeLessThan(60);
  });

  it('reports the treasury rolling cycle, budget, and cursor', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    await recordTreasurySummary(pool, {
      unpricedAssets: {},
      targetCycleSeconds: 3600,
      budgetPerSecond: 278,
      measuredCycleSeconds: 3598,
      cursor: '1001',
    });

    const report = await health({ pool, config });
    expect(report.treasury).toMatchObject({
      targetCycleSeconds: 3600,
      budgetPerSecond: 278,
      measuredCycleSeconds: 3598,
      cursor: '1001',
    });
  });

  it('reports an unknown readiness when no worker ever recorded one', async () => {
    const report = await health({ pool, config });
    expect(report.indexer).toMatchObject({ ready: null, reason: null });
    expect(report.treasury).toEqual({
      intervalMs: null,
      lastDurationMs: null,
      freshnessSeconds: null,
      targetCycleSeconds: null,
      measuredCycleSeconds: null,
      budgetPerSecond: null,
      cursor: null,
    });
    expect(report.heartbeat.stale).toBe(true);
    expect(report.ok).toBe(false);
    // health is read-only: it created no heartbeat/readiness row.
    const rows = await pool.query<{ rows: string }>(
      'SELECT count(*)::text AS rows FROM service_heartbeat',
    );
    expect(rows.rows[0]?.rows).toBe('0');
  });
});

// health contract: one machine-readable JSON snapshot ops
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
  LANE_HEARTBEATS,
  PRICE_LANE_ID,
  RECONCILE_LANE_ID,
  STRUCTURE_LANE_ID,
  TREASURY_EVENTS_LANE_ID,
  TREASURY_LANE_ID,
  WORKER_HEARTBEAT_ID,
  WORKER_START_ID,
  health,
  recordIndexerReadiness,
  recordTreasurySummary,
} from '../src/health.ts';
import { RECONCILE_LANE_MS } from '../src/lanes/reconcile.ts';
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
  // market_cap is verse-level: one totals row per verse.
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

describe.skipIf(!databaseUrl)('health report', () => {
  let pool: Pool;

  beforeAll(async () => {
    pool = new Pool({ connectionString: databaseUrl });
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

  afterAll(async () => {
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
    const over = report.verseSortKeyNullRatios.filter((row) => row.column === 'market_cap_uasset');
    expect(over).toHaveLength(1);
    expect(over[0]).toMatchObject({
      column: 'market_cap_uasset',
      rows: 40,
      nulls: 3,
    });
    expect(over[0]?.nullRatio).toBeCloseTo(0.075, 10);
    // size_uasset is nullable (never-computed = NULL): rows without a computed
    // size report like any other gap.
    const size = report.verseSortKeyNullRatios.find((row) => row.column === 'size_uasset');
    expect(size).toMatchObject({ column: 'size_uasset', rows: 40, nulls: 40 });
    expect(size?.nullRatio).toBeCloseTo(1, 10);
  });

  it('reports per-chain sort keys whose null ratio exceeds 5%, chain by chain', async () => {
    // A: 2/20 = 10% null progress_sort, above the threshold. B: 1/20 = exactly 5%, not above.
    // Every other per-chain key is set on every row, so progress_sort is the only candidate.
    await insertMarketRows(pool, CHAIN_A, 20, 0);
    await insertMarketRows(pool, CHAIN_B, 20, 0);
    await pool.query(
      `UPDATE verse_metrics
       SET created_at = now(), ends_at = now() + interval '1 day',
           unlocks_at = now() + interval '2 days', progress_sort = 0.5`,
    );
    await pool.query(
      `UPDATE verse_metrics SET progress_sort = NULL
       WHERE chain_id = $1 AND verse_id % 20 IN (1, 2)`,
      [CHAIN_A],
    );
    await pool.query(
      `UPDATE verse_metrics SET progress_sort = NULL
       WHERE chain_id = $1 AND verse_id % 20 = 1`,
      [CHAIN_B],
    );

    const report = await health({ pool, config });

    expect(report.sortKeyNullRatios).toEqual([
      { chainId: CHAIN_A, column: 'progress_sort', rows: 20, nulls: 2, nullRatio: 0.1 },
    ]);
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

  it('counts dirty rows per lane, split at the retry cap', async () => {
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, 1, 'price', 0, now()),
              ($1, 2, 'price', 5, now()),
              ($1, 3, 'structure', 2, now()),
              ($1, 4, 'treasury', 5, now())`,
      [CHAIN_A],
    );

    const report = await health({ pool, config });

    expect(report.dirty).toEqual([
      { lane: 'price', pending: 1, exhausted: 1 },
      { lane: 'structure', pending: 1, exhausted: 0 },
      { lane: 'treasury', pending: 0, exhausted: 1 },
    ]);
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
      priceSnapshotAgeSeconds: null,
    });
    expect(report.treasury.freshnessSeconds).toBeLessThan(60);
  });

  it('reports the age of the price snapshot the treasury pass valued with', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    await recordTreasurySummary(pool, { unpricedAssets: {}, priceSnapshotAgeSeconds: 600 });

    const report = await health({ pool, config });

    expect(report.treasury.priceSnapshotAgeSeconds).toBe(600);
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

  it('reports the treasury event feed error chains from its note', async () => {
    await beatHeartbeat(pool, {
      id: TREASURY_EVENTS_LANE_ID,
      note: JSON.stringify({
        epoch: 1,
        cursor: {},
        errorChains: [CHAIN_B, CHAIN_B, CHAIN_C],
        checkedAt: '2026-01-01T00:00:00.000Z',
      }),
    });

    const report = await health({ pool, config });

    // The lane already de-duplicates, but health must not duplicate either.
    expect(report.treasuryEvents).toMatchObject({
      errorChains: [CHAIN_B, CHAIN_C],
      checkedAt: '2026-01-01T00:00:00.000Z',
    });
    expect(report.treasuryEvents.ageSeconds).toBeLessThan(60);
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
      priceSnapshotAgeSeconds: null,
    });
    expect(report.heartbeat.stale).toBe(true);
    expect(report.ok).toBe(false);
    // health is read-only: it created no heartbeat/readiness row.
    const rows = await pool.query<{ rows: string }>(
      'SELECT count(*)::text AS rows FROM service_heartbeat',
    );
    expect(rows.rows[0]?.rows).toBe('0');
  });

  it('reports per-lane heartbeats and flips ok when a lane reports a last round error', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    // Structure is fresh, so only its lastError can flip ok in this case.
    await pool.query(`INSERT INTO service_heartbeat (id, beat_at, note) VALUES ($1, now(), $2)`, [
      STRUCTURE_LANE_ID,
      JSON.stringify({ intervalMs: 300_000, runs: 4, skipped: 1, lastError: 'graph down' }),
    ]);

    const report = await health({ pool, config });

    expect(report.lanes.map((lane) => lane.lane)).toEqual([
      'structure',
      'price',
      'rollup',
      'treasury',
      'reconcile',
      'candle',
    ]);
    expect(report.lanes.find((lane) => lane.lane === 'structure')).toMatchObject({
      stale: false,
      lastError: 'graph down',
      intervalMs: 300_000,
      runs: 4,
      skipped: 1,
    });
    // No other lane is stale or failed: the lastError alone flips the verdict.
    expect(report.lanes.find((lane) => lane.lane === 'price')).toMatchObject({
      beatAt: null,
      stale: false,
      lastError: null,
    });
    expect(report.ok).toBe(false);
  });

  it('flips ok when a lane stops beating', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    // Price's last round succeeded, but its beat is older than 2x its cadence.
    await pool.query(
      `INSERT INTO service_heartbeat (id, beat_at, note) VALUES ($1, now() - interval '30 minutes', $2)`,
      [
        PRICE_LANE_ID,
        JSON.stringify({ intervalMs: 600_000, runs: 1, skipped: 0, lastError: null }),
      ],
    );

    const report = await health({ pool, config });

    expect(report.lanes.find((lane) => lane.lane === 'structure')).toMatchObject({
      beatAt: null,
      stale: false,
    });
    expect(report.lanes.find((lane) => lane.lane === 'price')).toMatchObject({
      stale: true,
      lastError: null,
      intervalMs: 600_000,
    });
    expect(report.ok).toBe(false);
  });

  it('flips ok when the treasury event feed reports failed chains', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    await beatHeartbeat(pool, {
      id: TREASURY_EVENTS_LANE_ID,
      note: JSON.stringify({ errorChains: [CHAIN_B], checkedAt: '2026-01-01T00:00:00.000Z' }),
    });

    const report = await health({ pool, config });

    expect(report.lanes.find((lane) => lane.lane === 'treasury')?.lastError).toContain(
      'treasury event feed failed',
    );
    expect(report.ok).toBe(false);
  });

  it('flips ok when the treasury event feed stops polling', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    // The note is readable but two hours old: the poll stopped without writing
    // an error (the early-exit paths in the treasury lane).
    await pool.query(
      `INSERT INTO service_heartbeat (id, beat_at, note) VALUES ($1, now() - interval '2 hours', $2)`,
      [
        TREASURY_EVENTS_LANE_ID,
        JSON.stringify({ errorChains: [], checkedAt: '2026-01-01T00:00:00.000Z' }),
      ],
    );

    const report = await health({ pool, config });

    expect(report.lanes.find((lane) => lane.lane === 'treasury')?.lastError).toContain(
      'has not polled',
    );
    expect(report.ok).toBe(false);
  });

  it('flips ok when the reconcile round is partial', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    await beatHeartbeat(pool, {
      id: RECONCILE_LANE_ID,
      note: JSON.stringify({ generatedAt: new Date().toISOString(), partial: true, errors: 2 }),
    });

    const report = await health({ pool, config });

    expect(report.lanes.find((lane) => lane.lane === 'reconcile')?.lastError).toContain(
      'reconcile partial',
    );
    expect(report.ok).toBe(false);
  });

  it('flips ok when a generic lane heartbeat note is corrupt', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    // A beat that cannot be read is not a clean round: corruption must not read
    // as "no error" just because the default note has lastError null.
    await beatHeartbeat(pool, { id: PRICE_LANE_ID, note: 'not json' });

    const report = await health({ pool, config });

    expect(report.lanes.find((lane) => lane.lane === 'price')).toMatchObject({
      stale: false,
      lastError: 'lane heartbeat note is corrupt',
    });
    expect(report.ok).toBe(false);
  });

  it('surfaces a worker-note lane error when the lane has no own error', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, {
      id: WORKER_HEARTBEAT_ID,
      note: JSON.stringify({ ok: false, lanes: { treasury: 'valuation pass failed' } }),
    });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });

    const report = await health({ pool, config });

    expect(report.lanes.find((lane) => lane.lane === 'treasury')?.lastError).toBe(
      'valuation pass failed',
    );
    expect(report.ok).toBe(false);
  });

  it('flips ok when the treasury summary note is corrupt', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    // Valid JSON of the wrong shape is corruption too (same rule as the
    // reconcile note): the unpriced tally must not read as a clean zero.
    await beatHeartbeat(pool, { id: TREASURY_LANE_ID, note: '[]' });

    const report = await health({ pool, config });

    expect(report.lanes.find((lane) => lane.lane === 'treasury')?.lastError).toBe(
      'treasury summary note is corrupt',
    );
    expect(report.ok).toBe(false);
  });

  it('flips ok when the treasury event feed note is corrupt', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    // Unreadable JSON: the feed's error chains are unknown, not "none failed".
    await beatHeartbeat(pool, { id: TREASURY_EVENTS_LANE_ID, note: '{' });

    const report = await health({ pool, config });

    expect(report.lanes.find((lane) => lane.lane === 'treasury')?.lastError).toBe(
      'treasury event feed note is corrupt',
    );
    expect(report.ok).toBe(false);
  });

  it('uses the reconcile lane’s 24h cadence for staleness', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    // 60h is past 2x the 24h cadence: a real reconcile stall must flip ok.
    await pool.query(
      `INSERT INTO service_heartbeat (id, beat_at, note) VALUES ($1, now() - interval '60 hours', '{}')`,
      [RECONCILE_LANE_ID],
    );

    const report = await health({ pool, config });

    expect(report.lanes.find((lane) => lane.lane === 'reconcile')).toMatchObject({
      intervalMs: 24 * 60 * 60_000,
      stale: true,
    });
    expect(report.ok).toBe(false);
  });

  it('does not treat a lane that never ran as stale', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });

    const report = await health({ pool, config });

    expect(report.lanes.every((lane) => lane.beatAt === null && !lane.stale)).toBe(true);
    expect(report.ok).toBe(true);
  });

  it('marks a never-beaten lane stale once the process is past 2x its cadence', async () => {
    await insertWatermark(pool, CHAIN_A, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_B, 1_700_000_000n);
    await insertWatermark(pool, CHAIN_C, 1_700_000_000n);
    await beatHeartbeat(pool, { id: WORKER_HEARTBEAT_ID });
    await recordIndexerReadiness(pool, { ready: true, reason: null, chainId: null });
    await beatHeartbeat(pool, { id: WORKER_START_ID });
    // Older than 2x the 5-minute structure cadence, so a structure lane that
    // never wrote a beat is now a real liveness failure, not "not yet run".
    await pool.query(
      `UPDATE service_heartbeat SET beat_at = now() - interval '20 minutes' WHERE id = $1`,
      [WORKER_START_ID],
    );

    const report = await health({ pool, config });

    expect(report.lanes.find((lane) => lane.lane === 'structure')?.stale).toBe(true);
    expect(report.ok).toBe(false);
  });
});

// A constants-only check needs no database, so it stays outside the database-gated suite.
describe('health fallback cadence', () => {
  it('keeps the health fallback in sync with the reconcile cadence', () => {
    expect(LANE_HEARTBEATS.find((lane) => lane.lane === 'reconcile')?.fallbackMs).toBe(
      RECONCILE_LANE_MS,
    );
  });
});

// Liveness mode skips the full-table data-quality scans.
describe('health liveness mode', () => {
  function fakePool(queries: string[]): Pool {
    return {
      query: async (text: string) => {
        queries.push(text);
        return { rows: [] };
      },
    } as unknown as Pool;
  }

  it('skips the null-ratio scans when includeDataQuality is false', async () => {
    const queries: string[] = [];
    await health({
      pool: fakePool(queries),
      config: { chains: [CHAIN_A] },
      includeDataQuality: false,
    });
    expect(queries.some((query) => query.includes('FROM verse_metrics GROUP BY'))).toBe(false);
    expect(queries.some((query) => query.includes('FROM verse_totals'))).toBe(false);
  });

  it('runs the null-ratio scans by default', async () => {
    const queries: string[] = [];
    await health({ pool: fakePool(queries), config: { chains: [CHAIN_A] } });
    expect(queries.some((query) => query.includes('FROM verse_metrics GROUP BY'))).toBe(true);
    expect(queries.some((query) => query.includes('FROM verse_totals'))).toBe(true);
  });

  function wavePool(): {
    pool: Pool;
    stats: () => { total: number; waves: number; maxConcurrent: number };
  } {
    let active = 0;
    let maxConcurrent = 0;
    let waves = 0;
    let total = 0;
    const pool = {
      query: async () => {
        total += 1;
        if (active === 0) waves += 1;
        active += 1;
        if (active > maxConcurrent) maxConcurrent = active;
        await new Promise((resolve) => setTimeout(resolve, 10));
        active -= 1;
        return { rows: [] };
      },
    } as unknown as Pool;
    return { pool, stats: () => ({ total, waves, maxConcurrent }) };
  }

  it('dispatches all independent queries in a single wave', async () => {
    const live = wavePool();
    await health({ pool: live.pool, config: { chains: [CHAIN_A] }, includeDataQuality: false });
    expect(live.stats()).toEqual({ total: 3, waves: 1, maxConcurrent: 3 });

    const full = wavePool();
    await health({ pool: full.pool, config: { chains: [CHAIN_A] } });
    expect(full.stats()).toEqual({ total: 5, waves: 1, maxConcurrent: 5 });
  });

  it('propagates query rejection without hanging', async () => {
    const pool = {
      query: async (text: string) => {
        if (text.includes('FROM sync_state')) {
          throw new Error('sync_state unavailable');
        }
        await new Promise((resolve) => setTimeout(resolve, 5));
        return { rows: [] };
      },
    } as unknown as Pool;
    await expect(health({ pool, config: { chains: [CHAIN_A] } })).rejects.toThrow(
      'sync_state unavailable',
    );
  });
});

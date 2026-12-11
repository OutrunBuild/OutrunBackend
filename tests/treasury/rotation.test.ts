import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { health, TREASURY_LANE_ID } from '../../src/health.ts';
import { USD_SCALE, type TreasuryFeedPrices } from '../../src/metrics/treasury-assets.ts';
import {
  createTreasuryLane,
  treasuryBudgetPerSecond,
  TREASURY_MAX_WINDOW_ROWS,
} from '../../src/lanes/treasury.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
  silentLogger,
  databaseUrl,
  createFakePorts,
  subsetWhitelist,
  setupWorld,
  seedRow,
  instrumentedPool,
  seedUniformRows,
} from '../helpers/treasury-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('treasury lane: rotation', () => {
  let pool: Pool;
  const getPool = useDbSuite([
    'verse_metrics',
    'verse_totals',
    'sync_state',
    'threshold_state',
    'dirty',
    'service_heartbeat',
  ]);
  beforeAll(() => {
    pool = getPool();
  });
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('doubles the effective interval when a pass runs longer than its window', async () => {
    const priceTable: Record<number, TreasuryFeedPrices> = {
      [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null },
    };
    // Fake clock: the pass starts at 0 and ends 25 minutes later.
    let clock = 0;
    const world = setupWorld(priceTable, subsetWhitelist, {
      intervalMs: 20 * 60_000,
      now: () => {
        const value = clock;
        clock += 25 * 60_000;
        return value;
      },
    });
    try {
      await seedRow(pool, {
        verseId: 65n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UETH: (10n ** 18n).toString() },
      });
      const result = await world.lane.refreshValuation();
      expect(result.lastDurationMs).toBe(25 * 60_000);
      // max(20 min configured, 2 × 25 min measured)
      expect(result.intervalMs).toBe(50 * 60_000);

      const report = await health({
        pool: world.pool,
        config: { chains: [CHAIN_A, CHAIN_B, CHAIN_C] },
      });
      expect(report.treasury).toMatchObject({
        intervalMs: 50 * 60_000,
        lastDurationMs: 25 * 60_000,
      });
      expect(report.treasury.freshnessSeconds).not.toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('rolls a 10k-row table exactly once per cycle at a constant rate', async () => {
    const rows = 10_000;
    const targetCycleSeconds = 100;
    const budget = 100;
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       SELECT g, $1, 'locked' FROM generate_series(1, $2::int) AS g`,
      [CHAIN_A, rows],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids, treasury_assets)
       SELECT g, 'UUSD', ARRAY[$1::int], '{"UETH":"1000000000000000000"}'::jsonb
       FROM generate_series(1, $2::int) AS g`,
      [CHAIN_A, rows],
    );

    // A fresh price vector every round defeats the unchanged-price skip; the
    // stored usd is NULL, so every processed verse is written exactly once.
    let round = 0;
    // The cycle is measured from the spacing of real passes, so the clock is
    // ours: one tick interval between pass starts.
    let clockMs = 1_700_000_000_000;
    const ports = createFakePorts();
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      targetCycleSeconds,
      now: () => clockMs,
      logger: silentLogger,
    });
    let writtenTotal = 0;
    for (let index = 0; index < rows / budget; index += 1) {
      round += 1;
      const result = await lane.refreshValuation();
      expect(result.budgetPerSecond).toBe(budget);
      // Nothing to measure before the second pass; at nominal cadence the
      // measured cycle lands on the target.
      expect(result.measuredCycleSeconds).toBe(index === 0 ? null : rows / budget);
      expect(result.targetCycleSeconds).toBe(targetCycleSeconds);
      expect(result.written).toBe(budget);
      writtenTotal += result.written;
      const expectedCursor = index === rows / budget - 1 ? '0' : String((index + 1) * budget + 1);
      expect(result.cursor).toBe(expectedCursor);
      clockMs += 1_000;
    }
    expect(writtenTotal).toBe(rows);
    const { rows: nullRows } = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_totals WHERE treasury_usd IS NULL',
    );
    expect(nullRows[0]?.count).toBe('0');

    const report = await health({
      pool,
      config: { chains: [CHAIN_A, CHAIN_B, CHAIN_C] },
    });
    expect(report.treasury).toMatchObject({
      targetCycleSeconds,
      budgetPerSecond: budget,
      measuredCycleSeconds: rows / budget,
      cursor: '0',
    });
    // Ten 100-row passes over a 10k-row table: ~3 s on an idle database and well
    // past the 5 s default once the rest of the suite runs beside it.
  }, 30_000);

  it('measures the cycle from real pass spacing, so a skipped tick doubles it', async () => {
    const rows = 1_000;
    const targetCycleSeconds = 100;
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       SELECT g, $1, 'locked' FROM generate_series(1, $2::int) AS g`,
      [CHAIN_A, rows],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids, treasury_assets)
       SELECT g, 'UUSD', ARRAY[$1::int], '{"UETH":"1000000000000000000"}'::jsonb
       FROM generate_series(1, $2::int) AS g`,
      [CHAIN_A, rows],
    );

    // budget = ceil(1000 / 100) = 10 rows per pass at a 1 s tick.
    let round = 0;
    let clockMs = 1_700_000_000_000;
    const ports = createFakePorts();
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      targetCycleSeconds,
      now: () => clockMs,
      logger: silentLogger,
    });

    round += 1;
    await lane.refreshValuation();
    clockMs += 1_000;
    round += 1;
    // One tick between pass starts: the measured cycle equals the target.
    expect((await lane.refreshValuation()).measuredCycleSeconds).toBe(100);

    // The next tick found the previous pass still running and was skipped, so
    // the passes are two ticks apart: the derived value would still say 100.
    clockMs += 2_000;
    round += 1;
    expect((await lane.refreshValuation()).measuredCycleSeconds).toBe(200);

    // An unchanged price vector skips the pass; the rotation did not advance,
    // so the last measurement stands.
    clockMs += 1_000;
    expect(await lane.refreshValuation()).toMatchObject({
      skipped: true,
      measuredCycleSeconds: 200,
    });
  });

  it('does not inflate the cycle on the pass that wraps past a short table tail', async () => {
    // 31 rows at 10 rows per pass: the fourth pass covers the one-row tail and
    // wraps. A rotation is four passes however short its last pass is.
    await seedUniformRows(pool, 31);
    let round = 0;
    let clockMs = 1_700_000_000_000;
    const ports = createFakePorts();
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      // ceil(31 / 4) = 8 rows/s, floored to the 10 rows/s minimum: 10 per pass.
      targetCycleSeconds: 4,
      now: () => clockMs,
      logger: silentLogger,
    });
    const cycleOfNextPass = async (): Promise<number | null> => {
      round += 1;
      const result = await lane.refreshValuation();
      clockMs += 1_000;
      return result.measuredCycleSeconds;
    };

    expect(await cycleOfNextPass()).toBeNull();
    expect(await cycleOfNextPass()).toBe(4);
    expect(await cycleOfNextPass()).toBe(4);
    // The wrapping pass processes one row; the cycle is still four ticks.
    expect(await cycleOfNextPass()).toBe(4);
  });

  it('records the age of the price snapshot each pass valued with, for health', async () => {
    await seedUniformRows(pool, 3);
    let round = 0;
    let ageSeconds: number | null = null;
    const ports = createFakePorts();
    const lane = createTreasuryLane({
      pool,
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      targetCycleSeconds: 60,
      priceSnapshotAgeSeconds: () => ageSeconds,
      logger: silentLogger,
    });
    const snapshotAge = async (): Promise<number | null> =>
      (await health({ pool, config: { chains: [CHAIN_A, CHAIN_B, CHAIN_C] } })).treasury
        .priceSnapshotAgeSeconds;

    round += 1;
    await lane.refreshValuation();
    expect(await snapshotAge()).toBeNull();

    // The feed has been unreachable for ten minutes: the pass still valued with
    // the retained snapshot, and the note says how old that price is.
    ageSeconds = 600;
    round += 1;
    await lane.refreshValuation();
    expect(await snapshotAge()).toBe(600);
  });

  it("caps one statement's window and rotates in committed sub-batches", async () => {
    const rows = 30;
    await seedUniformRows(pool, rows);

    // A fresh price vector every round defeats the unchanged-price skip.
    let round = 0;
    const ports = createFakePorts();
    const updates: Array<{ cursor: string; win: string }> = [];
    const lane = createTreasuryLane({
      pool: instrumentedPool(pool, updates),
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      targetCycleSeconds: 3,
      maxWindowRows: 4,
      logger: silentLogger,
    });

    // budget = ceil(30 / 3) = 10 rows per round, capped at 4 per statement:
    // every round runs as 4 + 4 + 2 committed sub-batches.
    round += 1;
    const first = await lane.refreshValuation();
    expect(first).toMatchObject({
      candidates: 10,
      written: 10,
      cursor: '11',
      budgetPerSecond: 10,
      // The cycle is measured between real passes: nothing to report on the first.
      measuredCycleSeconds: null,
    });
    expect(updates).toEqual([
      { cursor: '0', win: '4' },
      { cursor: '5', win: '4' },
      { cursor: '9', win: '2' },
    ]);

    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 10, cursor: '21' });
    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 10, cursor: '0' });

    // The whole table was covered exactly once through the capped sub-batches.
    const { rows: nullRows } = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_totals WHERE treasury_usd IS NULL',
    );
    expect(nullRows[0]?.count).toBe('0');
  });

  it('persists the cursor at the last committed sub-batch when a later statement fails', async () => {
    const rows = 30;
    await seedUniformRows(pool, rows);

    let round = 0;
    const ports = createFakePorts();
    const updates: Array<{ cursor: string; win: string }> = [];
    const failAt = { current: 2 };
    const lane = createTreasuryLane({
      pool: instrumentedPool(pool, updates, failAt),
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      targetCycleSeconds: 3,
      maxWindowRows: 4,
      logger: silentLogger,
    });

    round += 1;
    // Sub-batch 1 (verses 1-4) commits; sub-batch 2's UPDATE dies, so the
    // round fails after — not before — the committed boundary.
    await expect(lane.refreshValuation()).rejects.toThrow('sub-batch statement boom');
    const { rows: noteRows } = await pool.query<{ note: string }>(
      'SELECT note FROM service_heartbeat WHERE id = $1',
      [TREASURY_LANE_ID],
    );
    expect(JSON.parse(noteRows[0]?.note ?? '{}').cursor).toBe('5');
    const { rows: writtenRows } = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_totals WHERE treasury_usd IS NOT NULL',
    );
    expect(writtenRows[0]?.count).toBe('4');

    // The next rounds resume exactly at the committed boundary and finish the
    // table exactly once (idempotent replay never re-values a committed verse).
    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 10, cursor: '15' });
    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 10, cursor: '25' });
    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 6, cursor: '0' });
    const { rows: nullRows } = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_totals WHERE treasury_usd IS NULL',
    );
    expect(nullRows[0]?.count).toBe('0');
  });

  it('re-runs instead of skipping after a failed round, then skips once complete', async () => {
    const rows = 30;
    await seedUniformRows(pool, rows);

    let round = 0;
    const ports = createFakePorts();
    const updates: Array<{ cursor: string; win: string }> = [];
    const failAt = { current: 2 };
    const lane = createTreasuryLane({
      pool: instrumentedPool(pool, updates, failAt),
      whitelist: subsetWhitelist,
      balances: ports.reader,
      governors: ports.governors,
      prices: () => ({ [CHAIN_A]: { ETH: (2_500n + BigInt(round)) * USD_SCALE, BNB: null } }),
      intervalMs: 1000,
      targetCycleSeconds: 3,
      maxWindowRows: 4,
      logger: silentLogger,
    });

    // Round 1 dies on sub-batch 2; verses 5+ still carry no value at all.
    round += 1;
    await expect(lane.refreshValuation()).rejects.toThrow('sub-batch statement boom');

    // Round 2 runs at the SAME price vector: the interrupted round must not
    // have armed the whole-pass skip, or the unvalued tail would keep stale
    // (here: missing) values for as long as the feed stands still.
    const second = await lane.refreshValuation();
    expect(second).toMatchObject({
      skippedUnchangedPrices: false,
      written: 10,
      cursor: '15',
    });

    // A round that DOES complete records the price vector, so the identical
    // next tick skips — the rotation's designed steady state is preserved.
    const third = await lane.refreshValuation();
    expect(third).toMatchObject({
      skippedUnchangedPrices: true,
      skipped: true,
      cursor: '15',
    });

    // Fresh prices finish the cycle from the committed boundary.
    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 10, cursor: '25' });
    round += 1;
    expect(await lane.refreshValuation()).toMatchObject({ written: 6, cursor: '0' });
    const { rows: nullRows } = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_totals WHERE treasury_usd IS NULL',
    );
    expect(nullRows[0]?.count).toBe('0');
  });
});

describe('treasury refresh budget', () => {
  it('derives the refresh budget from the row count and target cycle', () => {
    // ceil(rows / targetSeconds), with a floor of 10 for small tables.
    expect(treasuryBudgetPerSecond(10_000, 100)).toBe(100);
    expect(treasuryBudgetPerSecond(1_000_000, 3600)).toBe(278);
    expect(treasuryBudgetPerSecond(5, 3600)).toBe(10);
    expect(treasuryBudgetPerSecond(0, 3600)).toBe(10);
    // The statement ceiling is what keeps the round's statements inside the
    // fixed 120 s budget at the million-verse design scale; ~20 s measured.
    expect(TREASURY_MAX_WINDOW_ROWS).toBe(50_000);
  });
});

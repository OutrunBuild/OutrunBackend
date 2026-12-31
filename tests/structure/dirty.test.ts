import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createDirtyStore } from '../../src/ingest/dirty.ts';
import { runStructureLane } from '../../src/lanes/structure.ts';
import {
  CHAIN_A,
  UUSD,
  LAUNCHER_A,
  MEMECOIN_V9,
  E18,
  FakeVerse,
  fakeVerse,
  databaseUrl,
  openServers,
  setupWorld,
  metricsRow,
  dirtyRows,
  setThreshold,
} from '../helpers/structure-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('structure lane: dirty queues', () => {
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

  it('revives an exhausted dirty(price) row when a changed verse is written', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 31n, ts: 1_700_000_100n, normal: 10n * E18 }),
    ]);
    try {
      await world.pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, 31, 'price', 5, now() + interval '1 hour')`,
        [CHAIN_A],
      );

      const result = await world.run();
      expect(result).toMatchObject({ scanned: 1, written: 1 });

      const row = await world.pool.query<{ attempts: number; due: boolean }>(
        `SELECT attempts, next_attempt_at <= now() AS due FROM dirty
         WHERE chain_id = $1 AND verse_id = '31' AND lane = 'price'`,
        [CHAIN_A],
      );
      expect(row.rows[0]).toEqual({ attempts: 0, due: true });
    } finally {
      await world.pool.end();
    }
  });

  it('requests a treasury read when a verse enters the settled stages', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 21n,
        ts: 1_700_000_100n,
        stage: 'genesis',
        normal: 10n * E18,
        holders: 2,
      }),
    ]);
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    world.rpc.memecoinOf.set('21', MEMECOIN_V9);
    world.rpc.supplyOf.set(MEMECOIN_V9, 10n * E18);
    try {
      await world.run();
      // First sight already requested the snapshot (governor is still absent).
      expect((await dirtyRows(pool)).filter((row) => row.lane === 'treasury')).toEqual([
        { chain_id: CHAIN_A, verse_id: '21', lane: 'treasury', attempts: 0, last_error: null },
      ]);

      // Settle: the same row comes back at locked with a later activity stamp.
      // ChangeStage bumps lastActivityAt, so this is the rescan the rule uses.
      await world.pool.query("DELETE FROM dirty WHERE lane = 'treasury'");
      world.graphA.rows = [
        fakeVerse({
          chainId: CHAIN_A,
          verseId: 21n,
          ts: 1_700_000_200n,
          stage: 'locked',
          normal: 10n * E18,
          holders: 2,
        }),
      ];
      await world.run();

      expect((await dirtyRows(pool)).filter((row) => row.lane === 'treasury')).toEqual([
        { chain_id: CHAIN_A, verse_id: '21', lane: 'treasury', attempts: 0, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('does not request a treasury read on a refund transition', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 22n,
        ts: 1_700_000_100n,
        stage: 'genesis',
        normal: 1n * E18,
        holders: 1,
      }),
    ]);
    setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
    try {
      await world.run();
      await world.pool.query("DELETE FROM dirty WHERE lane = 'treasury'");
      world.graphA.rows = [
        fakeVerse({
          chainId: CHAIN_A,
          verseId: 22n,
          ts: 1_700_000_200n,
          stage: 'refund',
          normal: 1n * E18,
          holders: 1,
        }),
      ];
      await world.run();
      expect((await dirtyRows(pool)).filter((row) => row.lane === 'treasury')).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('a poison verse fails into dirty(structure) without blocking others or the watermark', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 20n, ts: 1_700_000_100n, normal: 3n * E18 }),
      // participantCount overflows integer on insert -> deterministic row failure
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 21n,
        ts: 1_700_000_200n,
        normal: 4n * E18,
        holders: 5_000_000_000,
      }),
    ]);
    try {
      const result = await world.run();
      expect(result).toEqual({ scanned: 2, written: 1 });
      expect(await metricsRow(pool, 20n, CHAIN_A)).toMatchObject({
        size_uasset: (3n * E18).toString(),
      });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '20', lane: 'price', attempts: 0, last_error: null },
        // the poison verse only queues for structure retry: nothing was written,
        // so the price lane has nothing new to recompute
        { chain_id: CHAIN_A, verse_id: '21', lane: 'structure', attempts: 0, last_error: null },
        { chain_id: CHAIN_A, verse_id: '20', lane: 'treasury', attempts: 0, last_error: null },
      ]);
      // watermark advanced past the poison row (single-row failure must not block it)
      const { rows } = await pool.query<{
        last_activity_ts: string;
        last_activity_verse: string | null;
      }>('SELECT last_activity_ts, last_activity_verse FROM sync_state WHERE chain_id = $1', [
        CHAIN_A,
      ]);
      expect(rows[0]).toEqual({ last_activity_ts: '1700000200', last_activity_verse: '21' });

      // Next round the dirty row is retried via fetchVersesByIds and fails again:
      // the lane reports the failure, ingest bumps attempts — the lane never counts.
      await world.run();
      expect(await dirtyRows(pool)).toContainEqual({
        chain_id: CHAIN_A,
        verse_id: '21',
        lane: 'structure',
        attempts: 1,
        last_error: expect.stringContaining('out of range for type integer'),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('drains dirty(structure) rows: reprocesses, clears on success, marks failure on missing verses', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 40n,
        ts: 1_700_000_500n,
        normal: 6n * E18,
        holders: 2,
      }),
    ]);
    try {
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, $2, 'structure', 0, now()), ($1, $3, 'structure', 0, now())`,
        [CHAIN_A, '40', '41'],
      );

      const result = await world.run();
      // verse 40 processed twice (dirty drain + first scan), verse 41 not found
      expect(result).toEqual({ scanned: 1, written: 2 });
      expect(await metricsRow(pool, 40n, CHAIN_A)).toMatchObject({
        size_uasset: (6n * E18).toString(),
      });
      // the fetchVersesByIds re-read is a Graph by-id read, not a keyset scan
      expect(world.graphA.requests.some((request) => request.query.includes('verseId_in'))).toBe(
        true,
      );

      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '40', lane: 'price', attempts: 0, last_error: null },
        {
          chain_id: CHAIN_A,
          verse_id: '41',
          lane: 'structure',
          attempts: 1,
          last_error: expect.stringContaining('missing'),
        },
        { chain_id: CHAIN_A, verse_id: '40', lane: 'treasury', attempts: 0, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('drains dirty(structure) past one batch inside a round when a drain budget is given', async () => {
    const rows: FakeVerse[] = [];
    for (let id = 1n; id <= 600n; id += 1n) {
      rows.push(
        fakeVerse({
          chainId: CHAIN_A,
          verseId: id,
          ts: 1_700_000_000n + id,
          normal: 1n * E18,
          holders: 1,
        }),
      );
    }
    const world = await setupWorld(rows);
    try {
      // A watermark past every fake verse keeps the change scan (and its per-row
      // writes) out of this test: only the dirty drain is exercised.
      await pool.query(
        `INSERT INTO sync_state (chain_id, last_activity_ts, last_activity_verse,
                                 scanned_through_ts, scanned_through_block, updated_at)
         VALUES ($1::int, 9999999999, 999999, 9999999999, 0, now())`,
        [CHAIN_A],
      );
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         SELECT $1::int, g, 'structure', 0, now() FROM generate_series(1, 600) AS g`,
        [CHAIN_A],
      );

      // No budget (the /recompute path): one batch leaves the rest queued.
      await world.run();
      expect((await dirtyRows(pool)).filter((row) => row.lane === 'structure')).toHaveLength(100);

      // With a budget (the timed lane): the same round keeps taking batches
      // until a short batch ends the drain.
      await runStructureLane({ ...world.deps, drainBudgetMs: 60_000 });
      expect((await dirtyRows(pool)).filter((row) => row.lane === 'structure')).toEqual([]);
    } finally {
      await world.pool.end();
    }
  }, 30_000);

  it('does not re-attempt a row it already failed inside one drain round', async () => {
    // The reader knows no verse ids, so every taken row fails. With a zero
    // backoff a failed row is immediately due again: without the attempted
    // filter the drain would keep re-taking (and re-counting attempts on) the
    // same rows until the budget expired. The filter must leave them queued.
    const world = await setupWorld();
    try {
      await pool.query(
        `INSERT INTO sync_state (chain_id, last_activity_ts, last_activity_verse,
                                 scanned_through_ts, scanned_through_block, updated_at)
         VALUES ($1::int, 9999999999, 999999, 9999999999, 0, now())`,
        [CHAIN_A],
      );
      world.deps.dirty = createDirtyStore(pool, { backoffMsAt: () => 0 });
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         SELECT $1::int, g, 'structure', 0, now() FROM generate_series(1, 600) AS g`,
        [CHAIN_A],
      );

      await runStructureLane({ ...world.deps, drainBudgetMs: 60_000 });
      const structureRows = (await dirtyRows(pool)).filter((row) => row.lane === 'structure');
      expect(structureRows).toHaveLength(600);
      expect(structureRows.every((row) => row.attempts === 1)).toBe(true);
      expect(structureRows.every((row) => row.last_error !== null)).toBe(true);
    } finally {
      await world.pool.end();
    }
  }, 30_000);

  it('a queued re-read fills the leveraged principal of a row without leverage_debt', async () => {
    // The row carries no leverage_debt and is queued in dirty(structure); the
    // indexer reports the principal (10x the interest at a 10% rate).
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 44n,
        ts: 1_700_000_400n,
        normal: 100n * E18,
        leverage: 40n * E18,
        holders: 11,
      }),
    ]);
    try {
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest)
         VALUES ('44', $1, 'genesis', $2::numeric, $3::numeric)`,
        [CHAIN_A, (100n * E18).toString(), (40n * E18).toString()],
      );
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, '44', 'structure', 0, now())`,
        [CHAIN_A],
      );

      // verse 44 processed twice (dirty drain + first scan)
      expect(await world.run()).toEqual({ scanned: 1, written: 2 });
      expect(await metricsRow(pool, 44n, CHAIN_A)).toMatchObject({
        leverage_interest: (40n * E18).toString(),
        leverage_debt: (400n * E18).toString(),
      });
      // The re-read is done and the price lane is told to recompute the market cap.
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '44', lane: 'price', attempts: 0, last_error: null },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('scanChanges: false drains dirty without reading watermark or scanning changes', async () => {
    const world = await setupWorld([
      fakeVerse({ chainId: CHAIN_A, verseId: 44n, ts: 1_700_000_100n, normal: 100n * E18 }),
      fakeVerse({ chainId: CHAIN_A, verseId: 45n, ts: 1_700_000_200n, normal: 50n * E18 }),
    ]);
    try {
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, '44', 'structure', 0, now())`,
        [CHAIN_A],
      );
      let readWatermarkCalls = 0;
      let fetchChangedCalls = 0;
      const baseWatermark = world.deps.watermark;
      const baseReader = world.deps.reader;

      const result = await runStructureLane({
        ...world.deps,
        scanChanges: false,
        watermark: {
          ...baseWatermark,
          async readWatermark(chainId) {
            readWatermarkCalls += 1;
            return baseWatermark.readWatermark(chainId);
          },
        },
        reader: {
          ...baseReader,
          async *fetchChangedVerses(...args) {
            fetchChangedCalls += 1;
            yield* baseReader.fetchChangedVerses(...args);
          },
        },
      });

      expect(result).toEqual({ scanned: 0, written: 1 });
      expect(readWatermarkCalls).toBe(0);
      expect(fetchChangedCalls).toBe(0);
      expect(await metricsRow(pool, 44n, CHAIN_A)).toMatchObject({
        genesis_raised: (100n * E18).toString(),
      });
      expect(await metricsRow(pool, 45n, CHAIN_A)).toBeUndefined();
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

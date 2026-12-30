import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { runStructureLane } from '../../src/lanes/structure.ts';
import {
  CHAIN_A,
  CHAIN_B,
  UUSD,
  LAUNCHER_A,
  LAUNCHER_B,
  E18,
  fakeVerse,
  databaseUrl,
  openServers,
  setupWorld,
  thresholdRows,
  metricsCount,
  setThreshold,
} from '../helpers/structure-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('structure lane: thresholds', () => {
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

  it('a threshold change batch-updates progress_sort for that (chain, asset) only', async () => {
    const world = await setupWorld();
    try {
      // Seed rows directly: the threshold path must not need any verse activity.
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, credit_interest, preorder_raised, progress_sort)
         VALUES
           (1, $1::int, 'genesis', 10, 4, 1, 0, 1),
           (2, $1::int, 'genesis', 1, 0, 0, 0, 2),
           (3, $1::int, 'genesis', 2, 2, 0, 0, 3),
           (5, $2::int, 'genesis', 5, 5, 0, 0, 4),
           (6, $1::int, 'genesis', 0, 5, 5, 0, 5)`,
        [CHAIN_A, CHAIN_B],
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
         VALUES
           (1, 'UUSD', false, ARRAY[$1::int], 14),
           (2, 'UUSD', false, ARRAY[$1::int], 1),
           (3, 'UETH', false, ARRAY[$1::int], 4),
           (5, 'UUSD', false, ARRAY[$2::int], 10),
           (6, 'UUSD', false, ARRAY[$1::int], 5)`,
        [CHAIN_A, CHAIN_B],
      );
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n);
      setThreshold(world.rpc, LAUNCHER_B, UUSD, 20n);

      // Round 1: first observation stores the state and normalizes progress.
      let result = await world.run();
      expect(result).toEqual({ scanned: 0, written: 0 });
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_B, u_asset: 'UUSD', min_total_fund: '20' },
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '20' },
      ]);
      const progressOf1 = async (verseId: string): Promise<string | null> => {
        const { rows } = await pool.query<{ progress_sort: string | null }>(
          'SELECT progress_sort::text FROM verse_metrics WHERE verse_id = $1 AND chain_id = $2',
          [verseId, CHAIN_A],
        );
        return rows[0]?.progress_sort ?? null;
      };
      const markerAt = async (chainId: number): Promise<number> => {
        const { rows } = await pool.query<{ observed_at: Date | null }>(
          "SELECT observed_at FROM threshold_state WHERE chain_id = $1 AND u_asset = 'UUSD'",
          [chainId],
        );
        return rows[0]?.observed_at?.getTime() ?? Number.NaN;
      };
      expect(await progressOf1('1')).toBe('65.000000'); // (10 + 4 - 1) / 20 × 100
      expect(await progressOf1('2')).toBe('5.000000');
      expect(await progressOf1('3')).toBe('3.000000'); // (A, UETH) untouched: threshold not configured
      expect(await progressOf1('6')).toBe('0.000000'); // pure GenesisCredit leverage: excluded
      // Park both markers on one fixed instant: round 2 is judged against that constant,
      // never against an earlier wall-clock reading (this host's clock steps backwards).
      const parkedAt = Date.UTC(2000, 0, 1);
      await pool.query("UPDATE threshold_state SET observed_at = '2000-01-01T00:00:00Z'");

      // Round 2: only chain A's threshold changes.
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 25n);
      await world.run();
      expect(await progressOf1('1')).toBe('52.000000'); // 13 / 25 × 100
      expect(await progressOf1('2')).toBe('4.000000');
      // The changed chain's marker is rewritten; the unchanged chain's is left alone —
      // an already-synced threshold skips its batch instead of recomputing the same values.
      expect(await markerAt(CHAIN_A)).toBeGreaterThan(parkedAt);
      expect(await markerAt(CHAIN_B)).toBe(parkedAt);
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_B, u_asset: 'UUSD', min_total_fund: '20' },
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '25' },
      ]);
      const { rows: chainB } = await pool.query<{ progress_sort: string | null }>(
        'SELECT progress_sort::text FROM verse_metrics WHERE chain_id = $1 AND verse_id = 5',
        [CHAIN_B],
      );
      expect(chainB[0]?.progress_sort).toBe('50.000000'); // (5 + 5) / 20 × 100, set in round 1, untouched in round 2

      // Round 3: a threshold of 3 exercises the truncation at 6 decimals.
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 3n);
      await world.run();
      expect(await progressOf1('1')).toBe('433.333333'); // 13 / 3 × 100 truncated
      expect(await progressOf1('2')).toBe('33.333333');
    } finally {
      await world.pool.end();
    }
  });

  it('a threshold batch saturates progress at numeric(18,6) bounds instead of failing', async () => {
    const world = await setupWorld();
    try {
      // threshold 1 raw unit: 1e10 raised is 1e12% — one past the column max.
      // The second row's credit-only leverage is -1e10 real funds, one past the
      // symmetric negative bound.
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, credit_interest, preorder_raised, progress_sort)
         VALUES
           (7, $1::int, 'genesis', 10000000000, 0, 0, 0, NULL),
           (8, $1::int, 'genesis', 0, 0, 10000000000, 0, NULL)`,
        [CHAIN_A],
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
         VALUES
           (7, 'UUSD', false, ARRAY[$1::int], 10000000000),
           (8, 'UUSD', false, ARRAY[$1::int], 0)`,
        [CHAIN_A],
      );
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 1n);
      await world.run();
      const { rows } = await pool.query<{ verse_id: string; progress_sort: string | null }>(
        `SELECT verse_id::text, progress_sort::text
         FROM verse_metrics WHERE verse_id IN ('7', '8') AND chain_id = $1 ORDER BY verse_id`,
        [CHAIN_A],
      );
      expect(rows).toEqual([
        { verse_id: '7', progress_sort: '999999999999.999999' },
        { verse_id: '8', progress_sort: '-999999999999.999999' },
      ]);
      // The page succeeded, so the marker is synced and the next round does not retry it.
      const markers = await pool.query(
        "SELECT 1 FROM threshold_state WHERE chain_id = $1 AND u_asset = 'UUSD'",
        [CHAIN_A],
      );
      expect(markers.rowCount).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('a failed threshold batch stays unsynced and the next round retries even after a revert', async () => {
    // One Graph verse proves the per-combo catch does not skip the scan. Its
    // legs stay in base units to match the seeded rows and the base threshold.
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 2000n,
        ts: 1_700_000_200n,
        normal: 10n,
        holders: 3,
        landed: [CHAIN_A],
      }),
    ]);
    try {
      // Two pages at the production 1,000-row bound: verse 1001 is the first
      // row of the second page.
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, preorder_raised, progress_sort)
         SELECT g, $1::int, 'genesis', 10, 0, 0, 0 FROM generate_series(1, 1001) AS g`,
        [CHAIN_A],
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
         SELECT g, 'UUSD', false, ARRAY[$1::int], 10 FROM generate_series(1, 1001) AS g`,
        [CHAIN_A],
      );
      const progressOf = async (verseId: number): Promise<string | null> => {
        const { rows } = await pool.query<{ progress_sort: string | null }>(
          'SELECT progress_sort::text FROM verse_metrics WHERE verse_id = $1 AND chain_id = $2',
          [verseId, CHAIN_A],
        );
        return rows[0]?.progress_sort ?? null;
      };
      // Keep the 1,001-row page from waiting on the shared 2,000 rows/s limiter.
      world.deps.writeRate = 1_000_000;

      // Establish the pre-change marker and values.
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n);
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '20' },
      ]);
      expect(await progressOf(1)).toBe('50.000000');
      expect(await progressOf(1001)).toBe('50.000000');

      // Fail the second page: the first page commits, the marker stays pending.
      await pool.query('DROP TRIGGER IF EXISTS fail_f025_threshold_batch ON verse_metrics');
      await pool.query('DROP FUNCTION IF EXISTS fail_f025_threshold_batch()');
      await pool.query(`
        CREATE FUNCTION fail_f025_threshold_batch() RETURNS trigger AS $$
        BEGIN
          IF NEW.verse_id = 1001 THEN
            RAISE EXCEPTION 'injected threshold batch failure';
          END IF;
          RETURN NEW;
        END;
        $$ LANGUAGE plpgsql`);
      await pool.query(
        'CREATE TRIGGER fail_f025_threshold_batch BEFORE UPDATE ON verse_metrics FOR EACH ROW EXECUTE FUNCTION fail_f025_threshold_batch()',
      );
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 30n);
      const failed = await world.run();
      // The failed combo did not skip the scan of the Graph verse.
      expect(failed).toEqual({ scanned: 1, written: 1 });
      expect(await thresholdRows(pool)).toEqual([]);
      expect(await progressOf(1)).toBe('33.333333'); // first page applied
      expect(await progressOf(1001)).toBe('50.000000'); // second page failed

      // Revert to the pre-failure value after removing the fault. The marker
      // was deleted before the batch, so the rerun still happens; a kept old
      // marker would match the reverted observation and skip the stale page.
      await pool.query('DROP TRIGGER fail_f025_threshold_batch ON verse_metrics');
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n);
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '20' },
      ]);
      expect(await progressOf(1)).toBe('50.000000');
      expect(await progressOf(1001)).toBe('50.000000');
    } finally {
      await pool.query('DROP TRIGGER IF EXISTS fail_f025_threshold_batch ON verse_metrics');
      await pool.query('DROP FUNCTION IF EXISTS fail_f025_threshold_batch()');
      await world.pool.end();
    }
  });

  it('a zero threshold writes NULL progress for the whole combo', async () => {
    const world = await setupWorld();
    try {
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, preorder_raised, progress_sort)
         VALUES (1, $1::int, 'genesis', 10, 0, 0, 50), (2, $1::int, 'genesis', 4, 0, 0, 20)`,
        [CHAIN_A],
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
         VALUES (1, 'UUSD', false, ARRAY[$1::int], 10), (2, 'UUSD', false, ARRAY[$1::int], 4)`,
        [CHAIN_A],
      );
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 0n);
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '0' },
      ]);
      const { rows } = await pool.query<{ progress_sort: string | null }>(
        'SELECT progress_sort::text FROM verse_metrics WHERE chain_id = $1 ORDER BY verse_id',
        [CHAIN_A],
      );
      expect(rows.map((row) => row.progress_sort)).toEqual([null, null]);

      // Stored '0' matches the observation, so the next round skips the batch.
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '0' },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('applyThresholdChanges=false defers the combo to the timed lane', async () => {
    const world = await setupWorld();
    try {
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage, genesis_raised, leverage_interest, preorder_raised, progress_sort)
         VALUES (1, $1::int, 'genesis', 10, 0, 0, 0)`,
        [CHAIN_A],
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset)
         VALUES (1, 'UUSD', false, ARRAY[$1::int], 10)`,
        [CHAIN_A],
      );
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n);

      const deferred = await runStructureLane({ ...world.deps, applyThresholdChanges: false });
      expect(deferred).toEqual({ scanned: 0, written: 0 });
      expect(await thresholdRows(pool)).toEqual([]);
      const readProgress = async (): Promise<string | null> => {
        const { rows } = await pool.query<{ progress_sort: string | null }>(
          'SELECT progress_sort::text FROM verse_metrics WHERE verse_id = 1 AND chain_id = $1',
          [CHAIN_A],
        );
        return rows[0]?.progress_sort ?? null;
      };
      expect(await readProgress()).toBe('0.000000');

      // The timed lane applies it with the default flag.
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: '20' },
      ]);
      expect(await readProgress()).toBe('50.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('a deferred request keeps the applied threshold when the live value moves and reverts', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 1n,
        ts: 1_700_000_100n,
        normal: 10n * E18,
        holders: 3,
        landed: [CHAIN_A],
      }),
    ]);
    try {
      const readProgress = async (): Promise<string | null> => {
        const { rows } = await pool.query<{ progress_sort: string | null }>(
          'SELECT progress_sort::text FROM verse_metrics WHERE verse_id = 1 AND chain_id = $1',
          [CHAIN_A],
        );
        return rows[0]?.progress_sort ?? null;
      };
      // Establish the applied marker (20e18) and the row.
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: (20n * E18).toString() },
      ]);
      expect(await readProgress()).toBe('50.000000');

      // A request does not publish threshold-derived progress: the applied
      // 20e18 stays until the timed lane sweeps the combo, so a request write
      // can never land after that batch with an older value.
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 30n * E18);
      await runStructureLane({ ...world.deps, applyThresholdChanges: false });
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: (20n * E18).toString() },
      ]);
      expect(await readProgress()).toBe('50.000000'); // not 33.333333

      // Revert before the timed lane sweeps: the row is still consistent.
      world.graphA.rows = [];
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
      await world.run();
      expect(await readProgress()).toBe('50.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('skips the round when threshold_state cannot be read', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 1n,
        ts: 1_700_000_100n,
        normal: 10n * E18,
        holders: 3,
        landed: [CHAIN_A],
      }),
    ]);
    try {
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
      const worldPool = world.deps.pool;
      const originalQuery = worldPool.query.bind(worldPool);
      let failed = false;
      worldPool.query = (async (text: string, params?: unknown[]) => {
        if (!failed && text.includes('FROM threshold_state')) {
          failed = true;
          throw new Error('injected threshold_state read failure');
        }
        return originalQuery(text as never, params as never);
      }) as typeof worldPool.query;

      // The round aborts before drain/scan, so no writes use an unknown
      // threshold; the worker records the lane error for this round.
      await expect(world.run()).rejects.toThrow('injected threshold_state read failure');
      expect(await metricsCount(pool)).toBe(0);
      expect(await thresholdRows(pool)).toEqual([]);

      // The next round with a healthy read catches up.
      worldPool.query = originalQuery as typeof worldPool.query;
      await world.run();
      expect(await metricsCount(pool)).toBe(1);
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: (20n * E18).toString() },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('falls back to the applied marker when the threshold multicall fails', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 2000n,
        ts: 1_700_000_200n,
        normal: 10n * E18,
        holders: 3,
        landed: [CHAIN_A],
      }),
    ]);
    try {
      const readProgress = async (): Promise<string | null> => {
        const { rows } = await pool.query<{ progress_sort: string | null }>(
          'SELECT progress_sort::text FROM verse_metrics WHERE verse_id = 2000 AND chain_id = $1',
          [CHAIN_A],
        );
        return rows[0]?.progress_sort ?? null;
      };
      setThreshold(world.rpc, LAUNCHER_A, UUSD, 20n * E18);
      await world.run();
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: (20n * E18).toString() },
      ]);
      expect(await readProgress()).toBe('50.000000');

      // The legs move while the chain-level threshold read is down: the applied
      // marker value (20e18) keeps the row consistent instead of nulling it.
      world.graphA.rows = [
        fakeVerse({
          chainId: CHAIN_A,
          verseId: 2000n,
          ts: 1_700_000_200n,
          normal: 20n * E18,
          holders: 3,
          landed: [CHAIN_A],
        }),
      ];
      const originalRead = world.deps.ports.readThresholds.bind(world.deps.ports);
      let failed = false;
      world.deps.ports.readThresholds = async (chainId: number) => {
        if (!failed && chainId === CHAIN_A) {
          failed = true;
          throw new Error('injected multicall failure');
        }
        return originalRead(chainId);
      };
      await world.run();
      expect(await readProgress()).toBe('100.000000'); // 20e18 / applied 20e18 × 100
      expect(await thresholdRows(pool)).toEqual([
        { chain_id: CHAIN_A, u_asset: 'UUSD', min_total_fund: (20n * E18).toString() },
      ]);
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

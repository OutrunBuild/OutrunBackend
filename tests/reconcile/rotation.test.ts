import { Pool } from 'pg';
import { beforeAll, describe, expect, it } from 'vitest';
import {
  DEFAULT_RECONCILE_COVERAGE_DAYS,
  DEFAULT_RECONCILE_SAMPLE_SIZE,
  RECONCILE_LANE_ID,
  RECONCILE_LANE_MS,
  RECONCILE_SAMPLE_HOLD_ROUNDS,
  RECONCILE_STALE_MS,
  RECONCILE_START_ID,
  ROTATION_SQL,
  SUPPLY_PAGE_SQL,
  reconcileSampleSize,
} from '../../src/lanes/reconcile.ts';
import {
  CHAIN_A,
  E18,
  DAY_MS,
  databaseUrl,
  setSupply,
  flattenPlan,
  explainPlan,
  verse,
  insertRow,
  insertFromVerse,
  dirtyRows,
  reconcileNote,
  setupWorld,
} from '../helpers/reconcile-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('reconcile lane: rotation', () => {
  let pool: Pool;
  const getPool = useDbSuite([
    'verse_metrics',
    'verse_totals',
    'verse_volume_hour',
    'hour_bucket_state',
    'sync_state',
    'threshold_state',
    'dirty',
    'service_heartbeat',
    'rollup_apr_state',
  ]);
  beforeAll(() => {
    pool = getPool();
  });

  it('rotates windows in numeric order and covers the table over N rounds', async () => {
    // Multi-digit ids: a lexicographic ORDER BY (the text output alias) would
    // pick 10/100 first; the qualified numeric order picks 2/10.
    const graphRows = [2n, 10n, 100n, 1000n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, normal: 10n * E18 }),
    );
    const world = await setupWorld(graphRows, {
      sampleSize: 2,
      omniLimit: 0,
      runIntervalMs: 0,
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, {
          treasuryAssets: { UUSD: '1' },
          treasuryUsd: '1.000000',
        });
      }

      const windows: string[][] = [];
      for (let round = 0; round < 3; round += 1) {
        world.fake.batches.length = 0;
        await world.run();
        const batch = world.fake.batches.find((entry) => entry.chainId === CHAIN_A);
        windows.push(batch?.verseIds ?? []);
      }

      // Two consecutive rounds never select the same window; the third wraps.
      expect(windows[0]).toEqual(['2', '10']);
      expect(windows[1]).toEqual(['100', '1000']);
      expect(windows[2]).toEqual(['2', '10']);
      // Coverage proof on the small table: ceil(4 / 2) = 2 rounds cover it all.
      expect(new Set([...windows[0]!, ...windows[1]!])).toEqual(
        new Set(['2', '10', '100', '1000']),
      );

      const note = await reconcileNote(pool);
      expect(note?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('11');
      // 4 rows / 2 per round = a 2-day full-table cycle.
      expect(note?.coverageDays).toBe(2);
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the 100-row floor and the target coverage on a small table', async () => {
    const world = await setupWorld([], { omniLimit: 0 });
    try {
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage)
         SELECT g, $1, 'genesis'
         FROM generate_series(1, $2) AS g`,
        [CHAIN_A, 3_000],
      );

      await world.run();

      const note = await reconcileNote(pool);
      const chain = note?.chains.find((entry) => entry.chainId === CHAIN_A);
      expect(chain?.rows).toBe(3_000);
      expect(chain?.sampled).toBe(100); // max(100, ceil(3000/30)) = 100
      expect(chain?.coverageDays).toBe(30);
      expect(note?.coverageDays).toBe(30);
    } finally {
      await world.pool.end();
    }
  });

  it('grows the sample to ceil(rows / coverageDays) on a large table', async () => {
    const world = await setupWorld([], { omniLimit: 0 });
    try {
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage)
         SELECT g, $1, 'genesis'
         FROM generate_series(1, $2) AS g`,
        [CHAIN_A, 300_000],
      );

      await world.run();

      const note = await reconcileNote(pool);
      const chain = note?.chains.find((entry) => entry.chainId === CHAIN_A);
      expect(chain?.rows).toBe(300_000);
      // max(100, ceil(300000/30)) = 10000: a full cycle in 30 rounds, not 3000.
      expect(chain?.sampled).toBe(10_000);
      expect(chain?.coverageDays).toBe(30);
    } finally {
      await world.pool.end();
    }
  }, 120_000);

  it('skips a round whose previous heartbeat is younger than the daily interval', async () => {
    const graphRow = verse({ chainId: CHAIN_A, verseId: 15n, normal: 2n * E18 });
    // No runIntervalMs override: the lane's default 24h gate applies.
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, {
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      const first = await world.run();
      expect(first).toMatchObject({ fixed: 0, mismatched: 0 });
      const firstNote = await reconcileNote(pool);
      const walksAfterFirst = world.fake.walks.length;
      const batchesAfterFirst = world.fake.batches.length;
      expect(walksAfterFirst).toBeGreaterThan(0);

      const second = await world.run();
      expect(second).toMatchObject({ fixed: 0, mismatched: 0, skipped: true, partial: false });
      // A skipped round must not touch the Graph or the stored report.
      expect(world.fake.walks.length).toBe(walksAfterFirst);
      expect(world.fake.batches.length).toBe(batchesAfterFirst);
      expect(await reconcileNote(pool)).toEqual(firstNote);
      expect(RECONCILE_LANE_MS).toBe(DAY_MS);
    } finally {
      await world.pool.end();
    }
  });

  it('gates from the round start, so the next daily tick still runs', async () => {
    const graphRow = verse({ chainId: CHAIN_A, verseId: 17n, normal: 2n * E18 });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, {
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      const first = await world.run();
      expect(first.skipped).not.toBe(true);

      // A round can start 24h+ ago and finish only minutes ago. The gate must
      // read the start stamp; reading the report beat instead would skip this tick.
      await pool.query(
        `UPDATE service_heartbeat SET beat_at = now() - interval '24 hours 5 minutes' WHERE id = $1`,
        [RECONCILE_START_ID],
      );
      await pool.query(
        `UPDATE service_heartbeat SET beat_at = now() - interval '5 minutes' WHERE id = $1`,
        [RECONCILE_LANE_ID],
      );

      const walksBefore = world.fake.walks.length;
      const second = await world.run();

      expect(second.skipped).not.toBe(true);
      expect(world.fake.walks.length).toBeGreaterThan(walksBefore);
    } finally {
      await world.pool.end();
    }
  });

  it('marks a threshold read failure partial and does not advance the window', async () => {
    const graphRows = [1n, 2n, 3n, 4n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, normal: 10n * E18 }),
    );
    const world = await setupWorld(graphRows, {
      sampleSize: 2,
      omniLimit: 0,
      runIntervalMs: 0,
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, {
          treasuryAssets: { UUSD: '1' },
          treasuryUsd: '1.000000',
        });
      }
      const first = await world.run();
      expect(first.partial).toBe(false);
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');

      world.ports.failThresholds.add(CHAIN_A);
      const second = await world.run();
      expect(second.partial).toBe(true);
      expect(second.errors).toBeGreaterThan(0);
      const note = await reconcileNote(pool);
      expect(note?.partialChains).toContain(CHAIN_A);
      expect(note?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');
      expect(note?.chains.find((chain) => chain.chainId === CHAIN_A)?.sampled).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('holds the sample window when a governor page fails', async () => {
    const graphRows = [1n, 2n, 3n, 4n, 5n, 6n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, stage: 'locked', normal: 10n * E18, holders: 1 }),
    );
    const failGovernorChains = new Set<number>();
    const world = await setupWorld(graphRows, {
      sampleSize: 2,
      omniLimit: 0,
      runIntervalMs: 0,
      failGovernorChains,
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, { localSupply: 5n, treasuryUsd: null });
        setSupply(world.ports, CHAIN_A, graphRow.verseId, 5n);
      }

      const first = await world.run();
      expect(first.partial).toBe(false);
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');

      failGovernorChains.add(CHAIN_A);
      const second = await world.run();
      expect(second.partial).toBe(true);
      expect(second.errors).toBeGreaterThan(0);
      // The failed page leaves rows unexamined; the cursor must not skip them.
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');

      failGovernorChains.delete(CHAIN_A);
      const third = await world.run();
      expect(third.partial).toBe(false);
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('5');
    } finally {
      await world.pool.end();
    }
  });

  it('marks rows missing from the Graph partial, holds, then advances after the cap', async () => {
    const graphRows = [1n, 2n, 5n, 6n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, stage: 'genesis', normal: 3n * E18, holders: 4 }),
    );
    const world = await setupWorld(graphRows, {
      sampleSize: 2,
      omniLimit: 0,
      runIntervalMs: 0,
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, {
          treasuryAssets: { UUSD: '2' },
          treasuryUsd: '2.000000',
        });
      }
      // Stored rows 3 and 4 have no Graph counterpart: the by-id read cannot
      // verify them, so the window must be retried instead of skipped.
      await insertRow(pool, CHAIN_A, 3n);
      await insertRow(pool, CHAIN_A, 4n);

      const first = await world.run();
      expect(first).toMatchObject({ partial: false, errors: 0 });
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');

      // Retried up to the cap: partial every round, one aggregated error, no
      // structural enqueue, and the cursor stays on the same window.
      for (let held = 1; held < RECONCILE_SAMPLE_HOLD_ROUNDS; held += 1) {
        const round = await world.run();
        expect(round.partial).toBe(true);
        expect(round.errors).toBe(1);
        const note = await reconcileNote(pool);
        const chain = note?.chains.find((entry) => entry.chainId === CHAIN_A);
        expect(chain?.graphMissing).toBe(2);
        // sampled is the window size; graphMissing is its unverified subset.
        expect(chain?.sampled).toBe(2);
        expect(chain?.nextSampleHoldRounds).toBe(held);
        expect(note?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');
        expect(await dirtyRows(pool)).toEqual([]);
      }

      // The cap round reports the anomaly and moves past the window instead of
      // stalling the rotation forever.
      const capped = await world.run();
      expect(capped.partial).toBe(true);
      expect(capped.errors).toBe(1);
      const cappedNote = await reconcileNote(pool);
      const cappedChain = cappedNote?.chains.find((entry) => entry.chainId === CHAIN_A);
      expect(cappedChain?.graphMissing).toBe(2);
      expect(cappedChain?.nextSampleHoldRounds).toBe(0);
      expect(cappedNote?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('5');

      // The next window verifies cleanly and keeps the counter reset.
      const next = await world.run();
      expect(next).toMatchObject({ partial: false, errors: 0 });
      const nextNote = await reconcileNote(pool);
      expect(nextNote?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('0');
      expect(
        nextNote?.chains.find((entry) => entry.chainId === CHAIN_A)?.nextSampleHoldRounds,
      ).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('resumes the held window when the Graph returns the missing rows again', async () => {
    const graphRows = [1n, 2n, 5n, 6n].map((verseId) =>
      verse({ chainId: CHAIN_A, verseId, stage: 'genesis', normal: 3n * E18, holders: 4 }),
    );
    const world = await setupWorld(graphRows, {
      sampleSize: 2,
      omniLimit: 0,
      runIntervalMs: 0,
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, {
          treasuryAssets: { UUSD: '2' },
          treasuryUsd: '2.000000',
        });
      }
      await insertRow(pool, CHAIN_A, 3n);
      await insertRow(pool, CHAIN_A, 4n);

      await world.run();
      const held = await world.run();
      expect(held.partial).toBe(true);
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('3');

      // The subgraph catches up: the same window now resolves in full.
      const underlying = world.fake.reader.fetchVersesByIds.bind(world.fake.reader);
      world.fake.reader.fetchVersesByIds = async (chainId, verseIds) => {
        const page = await underlying(chainId, verseIds);
        const wanted = new Set(verseIds.map((id) => id.toString()));
        const late = [3n, 4n]
          .filter((verseId) => wanted.has(verseId.toString()))
          .map((verseId) => verse({ chainId: CHAIN_A, verseId }));
        return { verses: [...page.verses, ...late], headBlock: page.headBlock };
      };

      const resumed = await world.run();
      expect(resumed).toMatchObject({ partial: false, errors: 0 });
      const note = await reconcileNote(pool);
      const chain = note?.chains.find((entry) => entry.chainId === CHAIN_A);
      expect(chain?.graphMissing).toBe(0);
      expect(chain?.nextSampleHoldRounds).toBe(0);
      expect(note?.cursors[String(CHAIN_A)]?.sampleVerseId).toBe('5');
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the rotation and supply scans on an index with no Sort', async () => {
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       SELECT g, $1, 'locked'
       FROM generate_series(1, 5000) AS g`,
      [CHAIN_A],
    );
    await pool.query('ANALYZE verse_metrics');

    const rotation = await explainPlan(pool, ROTATION_SQL, [
      CHAIN_A,
      '2500',
      101,
      RECONCILE_STALE_MS.toString(),
    ]);
    const supply = await explainPlan(pool, SUPPLY_PAGE_SQL, [CHAIN_A, '2500', 500]);

    for (const [name, plan] of [
      ['rotation', rotation],
      ['supply', supply],
    ] as const) {
      const nodes = flattenPlan(plan);
      // The stage-scoped verse_id index is a valid (and smaller) path for the
      // supply page, whose predicate matches that index exactly.
      const allowedIndexes =
        name === 'rotation'
          ? ['verse_metrics_pkey']
          : ['verse_metrics_pkey', 'verse_metrics_stage_verse'];
      expect(
        nodes.some(
          (node) =>
            (node['Node Type'] === 'Index Scan' || node['Node Type'] === 'Index Only Scan') &&
            allowedIndexes.includes(node['Index Name'] ?? ''),
        ),
        `${name} must use ${allowedIndexes.join(' or ')}`,
      ).toBe(true);
      expect(
        nodes.some((node) => node['Node Type'] === 'Sort'),
        `${name} must not sort`,
      ).toBe(false);
    }
  });
});

describe('reconcile sampling parameters', () => {
  it('scales the sample with table size instead of a constant 100', () => {
    expect(reconcileSampleSize(3_000, 100, 30)).toBe(100);
    expect(reconcileSampleSize(300_000, 100, 30)).toBe(10_000);
    // A non-positive floor still disables sampling (omni-only rounds).
    expect(reconcileSampleSize(300_000, 0, 30)).toBe(0);
  });

  it('keeps the pinned defaults', () => {
    expect(DEFAULT_RECONCILE_SAMPLE_SIZE).toBe(100);
    expect(DEFAULT_RECONCILE_COVERAGE_DAYS).toBe(30);
    expect(RECONCILE_STALE_MS).toBe(7 * DAY_MS);
  });
});

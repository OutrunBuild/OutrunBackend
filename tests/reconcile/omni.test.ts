import { Pool } from 'pg';
import { beforeAll, describe, expect, it } from 'vitest';
import { type DirtyRef } from '../../src/ingest/dirty.ts';
import { LANDED_DIVERGENT_SQL } from '../../src/lanes/reconcile/sql.ts';
import {
  CHAIN_A,
  CHAIN_B,
  E18,
  databaseUrl,
  explainPlan,
  flattenPlan,
  insertRow,
  dirtyRows,
  reconcileNote,
  setupWorld,
} from '../helpers/reconcile-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('reconcile lane: omni', () => {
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

  it('queues omni-incomplete rows whose landed siblings all exist', async () => {
    // 30: all landed sibling rows exist -> repair requested.
    // 31: landed on B but no B row -> structure would keep it incomplete; skip.
    const world = await setupWorld([], { sampleSize: 0, omniLimit: 10 });
    try {
      await insertRow(pool, CHAIN_A, 30n, {
        landed: [CHAIN_A],
        normal: 5n * E18,
        size: 5n * E18,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      await insertRow(pool, CHAIN_A, 31n, {
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        size: 5n * E18,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0, partial: false });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '30', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.omniQueued).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('scales the omni batch with the chain row count instead of the fixed floor', async () => {
    // Two pending rows on one chain, a floor of 1 and a one-day coverage
    // target: the effective batch is ceil(rows / coverageDays) = 2, not the
    // fixed floor of 1.
    const batches: DirtyRef[][] = [];
    const world = await setupWorld([], {
      sampleSize: 0,
      omniLimit: 1,
      coverageDays: 1,
      wrapDirty: (dirty) => ({
        ...dirty,
        enqueueOrReviveDirty: async (refs: readonly DirtyRef[]) => {
          batches.push([...refs]);
          await dirty.enqueueOrReviveDirty?.(refs);
        },
      }),
    });
    try {
      await insertRow(pool, CHAIN_A, 50n, {
        landed: [CHAIN_A],
        normal: 5n * E18,
        size: 5n * E18,
      });
      await insertRow(pool, CHAIN_A, 51n, {
        landed: [CHAIN_A],
        normal: 5n * E18,
        size: 5n * E18,
      });

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0, partial: false });
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_A, verse_id: '50', lane: 'structure' },
        { chain_id: CHAIN_A, verse_id: '51', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.omniQueued).toBe(2);
      // The whole page goes through the store's batch upsert: one call, not
      // one round trip per row.
      expect(batches).toEqual([
        [
          { chainId: CHAIN_A, verseId: 50n, lane: 'structure' },
          { chainId: CHAIN_A, verseId: 51n, lane: 'structure' },
        ],
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('queues omni_supply repair whenever the stored sum differs from the readable-chain sum', async () => {
    const world = await setupWorld([], { sampleSize: 0, omniLimit: 10 });
    // Complete omni family on every fixture so the other omni_pending arms
    // stay silent and only the omni_supply arm decides.
    const complete = async (verseId: string, supply: string | null): Promise<void> => {
      await pool.query(
        `UPDATE verse_totals SET omni_raised = $2, omni_holders = $3,
                omni_supply = $4, omni_complete = true
         WHERE verse_id = $1::numeric`,
        [verseId, (1n * E18).toString(), 1, supply],
      );
    };
    try {
      // 40: sealed with a stored supply, supply sum never written -> repair.
      await insertRow(pool, CHAIN_A, 40n, {
        landed: [CHAIN_A],
        stage: 'locked',
        localSupply: 5n * E18,
        normal: 5n * E18,
        size: 5n * E18,
      });
      await complete('40', null);
      // 41: genesis row whose read answered 0 (nothing minted yet). The readable
      // sum is 0 and the stored sum agrees -> silent.
      await insertRow(pool, CHAIN_A, 41n, { landed: [CHAIN_A], stage: 'genesis' });
      await complete('41', '0');
      // 42: sealed but the supply read never landed, and no other row holds a
      // supply: the readable sum is empty like the stored null -> silent here
      // (the comparison rotation queues the row itself for the read).
      await insertRow(pool, CHAIN_A, 42n, {
        landed: [CHAIN_A],
        stage: 'locked',
        localSupply: null,
        normal: 5n * E18,
        size: 5n * E18,
      });
      await complete('42', null);
      // 43: sealed with every supply known but a stale sum -> repair.
      await insertRow(pool, CHAIN_A, 43n, {
        landed: [CHAIN_A],
        stage: 'locked',
        localSupply: 5n * E18,
        normal: 5n * E18,
        size: 5n * E18,
      });
      await complete('43', (9n * E18).toString());
      // 46: mixed stages across two chains — A locked with a supply, B still in
      // genesis with 0 — and the stored sum was never written. The arm does not
      // wait for every landed row to be past genesis: the readable sum is 5.
      await insertRow(pool, CHAIN_A, 46n, {
        landed: [CHAIN_A, CHAIN_B],
        stage: 'locked',
        localSupply: 5n * E18,
        normal: 5n * E18,
        size: 5n * E18,
      });
      await insertRow(pool, CHAIN_B, 46n, {
        landed: [CHAIN_A, CHAIN_B],
        stage: 'genesis',
        normal: 5n * E18,
        size: 5n * E18,
      });
      await complete('46', null);

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0, partial: false });
      expect(await dirtyRows(pool)).toEqual([
        // the helper orders by chain id (84532 < 421614), then verse id
        { chain_id: CHAIN_B, verse_id: '46', lane: 'structure' },
        { chain_id: CHAIN_A, verse_id: '40', lane: 'structure' },
        { chain_id: CHAIN_A, verse_id: '43', lane: 'structure' },
        // one queue entry per chain the verse holds a row on
        { chain_id: CHAIN_A, verse_id: '46', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.omniQueued).toBe(4);
    } finally {
      await world.pool.end();
    }
  });

  it('the omni_supply arm sums across chains and stays silent on ghost landed ids', async () => {
    const world = await setupWorld([], { sampleSize: 0, omniLimit: 10 });
    const complete = async (verseId: string, supply: string | null): Promise<void> => {
      await pool.query(
        `UPDATE verse_totals SET omni_raised = $2, omni_holders = $3,
                omni_supply = $4, omni_complete = true
         WHERE verse_id = $1::numeric`,
        [verseId, (1n * E18).toString(), 1, supply],
      );
    };
    try {
      // 44: rows on A and B, both past genesis with supplies. The sum spans
      // the sibling chain's row — a stale A-only value must trip the arm.
      await insertRow(pool, CHAIN_A, 44n, {
        landed: [CHAIN_A, CHAIN_B],
        stage: 'locked',
        localSupply: 5n * E18,
        normal: 5n * E18,
        size: 5n * E18,
      });
      await insertRow(pool, CHAIN_B, 44n, {
        landed: [CHAIN_A, CHAIN_B],
        stage: 'locked',
        localSupply: 7n * E18,
        normal: 7n * E18,
        size: 7n * E18,
      });
      await complete('44', (5n * E18).toString()); // stale: Σ = 12n, stored = 5n
      // 45: the stored landed set names a chain with no row (ghost). The
      // outer guard excludes the verse from the queue entirely — the arm
      // must not enqueue it no matter how stale the sum looks.
      await insertRow(pool, CHAIN_A, 45n, {
        landed: [CHAIN_A, CHAIN_B],
        stage: 'locked',
        localSupply: 5n * E18,
        normal: 5n * E18,
        size: 5n * E18,
      });
      await complete('45', (5n * E18).toString());

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0, partial: false });
      // The queue scans per chain, so a two-chain verse enqueues once per
      // chain it holds a row on (idempotent re-aggregation, keyed by chain).
      expect(await dirtyRows(pool)).toEqual([
        { chain_id: CHAIN_B, verse_id: '44', lane: 'structure' },
        { chain_id: CHAIN_A, verse_id: '44', lane: 'structure' },
      ]);
      const note = await reconcileNote(pool);
      expect(note?.omniQueued).toBe(2);
    } finally {
      await world.pool.end();
    }
  });

  it('probes landed-set divergence against the stored-row set in both directions', async () => {
    const world = await setupWorld([], { sampleSize: 0, omniLimit: 10, runIntervalMs: 0 });
    try {
      // Verse 30 is clean. Verse 31's stored set names CHAIN_B, which holds
      // no row — the request-set shape (superset). Verse 32 holds rows on A
      // and B but its stored set only names A — the clobber shape (subset).
      await insertRow(pool, CHAIN_A, 30n, {
        landed: [CHAIN_A],
        normal: 5n * E18,
        size: 5n * E18,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      await insertRow(pool, CHAIN_A, 31n, {
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        size: 5n * E18,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      await insertRow(pool, CHAIN_A, 32n, {
        landed: [CHAIN_A],
        normal: 5n * E18,
        size: 5n * E18,
        treasuryAssets: { UUSD: '1' },
        treasuryUsd: '1.000000',
      });
      await pool.query(
        `INSERT INTO verse_metrics (
           verse_id, chain_id, stage, genesis_raised, leverage_interest, local_holders)
         VALUES ('32', $1, 'genesis', 0, 0, 1)`,
        [CHAIN_B],
      );

      const result = await world.run();
      expect(result.landedDivergent).toBe(2);
      const note = await reconcileNote(pool);
      expect(note?.landedDivergent).toBe(2);

      // Healing both sets to the row-derived shape clears the probe.
      await pool.query(
        `UPDATE verse_totals SET landed_chain_ids = ARRAY[$1::int] WHERE verse_id = '31'`,
        [CHAIN_A],
      );
      await pool.query(
        `UPDATE verse_totals SET landed_chain_ids = ARRAY[$1::int, $2::int] WHERE verse_id = '32'`,
        // ascending, as every lane writer emits (array equality is ordered)
        [CHAIN_B, CHAIN_A],
      );
      expect(await world.run()).toMatchObject({ landedDivergent: 0 });
    } finally {
      await world.pool.end();
    }
  });

  it('handles landed-set divergence edge cases without a correlated subplan', async () => {
    const queryDivergent = async (client: { query: Pool['query'] } = pool): Promise<number> => {
      const { rows } = await client.query<{ divergent: number }>(LANDED_DIVERGENT_SQL);
      return rows[0]?.divergent ?? -1;
    };

    // Empty tables
    expect(await queryDivergent()).toBe(0);

    // verse_totals exists with '{}' and no verse_metrics rows -> clean
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids)
       VALUES ('40', 'UUSD', '{}'::int[])`,
    );
    expect(await queryDivergent()).toBe(0);

    // verse_totals exists with non-empty set and no verse_metrics rows -> divergent
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids)
       VALUES ('41', 'UUSD', ARRAY[$1::int])`,
      [CHAIN_A],
    );
    expect(await queryDivergent()).toBe(1);

    // Unsorted landed_chain_ids (CHAIN_A > CHAIN_B) -> divergent
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids)
       VALUES ('42', 'UUSD', ARRAY[$1::int, $2::int])`,
      [CHAIN_A, CHAIN_B],
    );
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('42', $1, 'genesis'), ('42', $2, 'genesis')`,
      [CHAIN_B, CHAIN_A],
    );
    expect(await queryDivergent()).toBe(2);

    // Duplicate landed_chain_ids -> divergent
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids)
       VALUES ('43', 'UUSD', ARRAY[$1::int, $1::int])`,
      [CHAIN_B],
    );
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('43', $1, 'genesis')`,
      [CHAIN_B],
    );
    expect(await queryDivergent()).toBe(3);

    // Sorted unique landed_chain_ids -> clean
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids)
       VALUES ('44', 'UUSD', ARRAY[$1::int, $2::int])`,
      [CHAIN_B, CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('44', $1, 'genesis'), ('44', $2, 'genesis')`,
      [CHAIN_B, CHAIN_A],
    );
    expect(await queryDivergent()).toBe(3);

    // Orphan verse_metrics without verse_totals row -> ignored
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('45', $1, 'genesis')`,
      [CHAIN_A],
    );
    expect(await queryDivergent()).toBe(3);

    // Nullable landed_chain_ids set to NULL (with and without metrics) -> divergent
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query('ALTER TABLE verse_totals ALTER COLUMN landed_chain_ids DROP NOT NULL');
      await client.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids)
         VALUES ('46', 'UUSD', NULL), ('47', 'UUSD', NULL)`,
      );
      await client.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage)
         VALUES ('47', $1, 'genesis')`,
        [CHAIN_A],
      );
      expect(await queryDivergent(client)).toBe(5);
    } finally {
      await client.query('ROLLBACK').catch(() => {});
      client.release();
    }

    const plan = await explainPlan(pool, LANDED_DIVERGENT_SQL, []);
    const serializedPlan = JSON.stringify(plan);
    expect(serializedPlan).not.toContain('Subplan Name');
    expect(serializedPlan).not.toContain('SubPlan');
    expect(serializedPlan).not.toContain('InitPlan');
    const nodes = flattenPlan(plan);
    expect(
      nodes.some((node) => node['Node Type'] === 'Hash Join' || node['Node Type'] === 'Merge Join'),
    ).toBe(true);
    expect(nodes.filter((node) => node['Node Type'] === 'Aggregate').length).toBeGreaterThanOrEqual(
      2,
    );
  });

  it('advances the omni cursor through a short window and wraps only on an empty one', async () => {
    const world = await setupWorld([], {
      sampleSize: 0,
      omniLimit: 1,
      runIntervalMs: 0,
    });
    try {
      for (const verseId of [30n, 31n]) {
        await insertRow(pool, CHAIN_A, verseId, {
          landed: [CHAIN_A],
          normal: 5n * E18,
          size: 5n * E18,
          treasuryAssets: { UUSD: '1' },
          treasuryUsd: '1.000000',
        });
      }

      await world.run();
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.omniVerseId).toBe('31');
      await world.run();
      // A one-row window (== limit) must still advance, not wrap.
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.omniVerseId).toBe('32');
      await world.run();
      // Only an empty window wraps to the start.
      expect((await reconcileNote(pool))?.cursors[String(CHAIN_A)]?.omniVerseId).toBe('0');
    } finally {
      await world.pool.end();
    }
  });

  it('uses requeueDirtyBatch fallback and holds omni cursor without inflating omniQueued on failure', async () => {
    let invalidateCalls = 0;
    let enqueueCalls = 0;
    const world = await setupWorld([], {
      sampleSize: 0,
      omniLimit: 10,
      runIntervalMs: 0,
      wrapDirty: (dirty) => ({
        enqueueOrReviveDirty: undefined,
        invalidateDirty: async (refs: readonly DirtyRef[]) => {
          invalidateCalls += 1;
          return dirty.invalidateDirty(refs);
        },
        enqueueDirty: async (chainId, verseId, lane) => {
          enqueueCalls += 1;
          if (enqueueCalls === 2) throw new Error('synthetic omni enqueue failure');
          await dirty.enqueueDirty(chainId, verseId, lane);
        },
      }),
    });
    try {
      for (const verseId of [60n, 61n]) {
        await insertRow(pool, CHAIN_A, verseId, {
          landed: [CHAIN_A],
          normal: 5n * E18,
          size: 5n * E18,
        });
      }

      const result = await world.run();
      expect(result).toMatchObject({ partial: true, errors: 1 });
      expect(invalidateCalls).toBe(1);
      const note = await reconcileNote(pool);
      expect(note?.omniQueued).toBe(0);
      expect(note?.cursors[String(CHAIN_A)]?.omniVerseId).toBe('0');
    } finally {
      await world.pool.end();
    }
  });
});

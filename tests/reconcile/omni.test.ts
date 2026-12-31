import { Pool } from 'pg';
import { beforeAll, describe, expect, it } from 'vitest';
import { type DirtyRef } from '../../src/ingest/dirty.ts';
import { LANDED_DIVERGENT_SQL, OMNI_PENDING_SQL } from '../../src/lanes/reconcile/sql.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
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

  it('handles omni-pending edge cases and skips sibling scans for single-chain rows', async () => {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query('ALTER TABLE verse_totals ALTER COLUMN landed_chain_ids DROP NOT NULL');

      const addMetric = (id: string, chainId: number, supply: string | null) =>
        client.query(
          `INSERT INTO verse_metrics (verse_id, chain_id, stage, local_supply)
           VALUES ($1::numeric, $2, 'locked', $3::numeric)`,
          [id, chainId, supply],
        );
      const addTotal = (
        id: string,
        landed: (number | null)[] | null,
        complete: boolean,
        raised: string | null,
        supply: string | null,
      ) =>
        client.query(
          `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids, omni_complete, omni_raised, omni_supply)
           VALUES ($1::numeric, 'UUSD', $2::int[], $3, $4::numeric, $5::numeric)`,
          [id, landed, complete, raised, supply],
        );

      // 1: missing verse_totals row -> included
      await addMetric('1', CHAIN_A, '5');
      // 2-6: empty landed_chain_ids ('{}') -> expected sum is NULL, never m.local_supply
      await addMetric('2', CHAIN_A, '5');
      await addTotal('2', [], true, '1', null);
      await addMetric('3', CHAIN_A, '5');
      await addTotal('3', [], true, '1', '0');
      await addMetric('4', CHAIN_A, '5');
      await addTotal('4', [], true, '1', '5');
      await addMetric('5', CHAIN_A, '5');
      await addTotal('5', [], false, '1', null);
      await addMetric('6', CHAIN_A, '5');
      await addTotal('6', [], true, null, null);
      // 7-10: NULL landed_chain_ids -> expected sum is NULL
      await addMetric('7', CHAIN_A, '5');
      await addTotal('7', null, true, '1', null);
      await addMetric('8', CHAIN_A, '5');
      await addTotal('8', null, true, '1', '5');
      await addMetric('9', CHAIN_A, '5');
      await addTotal('9', null, false, '1', null);
      await addMetric('10', CHAIN_A, '5');
      await addTotal('10', null, true, null, null);
      // 11-16: duplicate and unsorted landed_chain_ids
      await addMetric('11', CHAIN_A, '5');
      await addTotal('11', [CHAIN_A, CHAIN_A], true, '1', '5');
      await addMetric('12', CHAIN_A, '5');
      await addTotal('12', [CHAIN_A, CHAIN_A], true, '1', '10');
      await addMetric('13', CHAIN_A, '5');
      await addMetric('13', CHAIN_B, '7');
      await addTotal('13', [CHAIN_B, CHAIN_A], true, '1', '12');
      await addMetric('14', CHAIN_A, '5');
      await addMetric('14', CHAIN_B, '7');
      await addTotal('14', [CHAIN_B, CHAIN_A], true, '1', '5');
      await addMetric('15', CHAIN_A, '5');
      await addMetric('15', CHAIN_B, '7');
      await addTotal('15', [CHAIN_A, CHAIN_B, CHAIN_A], true, '1', '12');
      await addMetric('16', CHAIN_A, '5');
      await addMetric('16', CHAIN_B, '7');
      await addTotal('16', [CHAIN_A, CHAIN_B, CHAIN_A], true, '1', '17');
      // 17-20: landed_chain_ids excludes m.chain_id
      await addMetric('17', CHAIN_A, '5');
      await addMetric('17', CHAIN_B, '7');
      await addTotal('17', [CHAIN_B], true, '1', '7');
      await addMetric('18', CHAIN_A, '5');
      await addMetric('18', CHAIN_B, '7');
      await addTotal('18', [CHAIN_B], true, '1', '5');
      await addMetric('19', CHAIN_A, '5');
      await addTotal('19', [CHAIN_B], true, '1', '0');
      await addMetric('20', CHAIN_A, '5');
      await addTotal('20', [CHAIN_B], false, null, null);
      // 21-24: multi-chain with all sibling local_supply NULL
      await addMetric('21', CHAIN_A, null);
      await addMetric('21', CHAIN_B, null);
      await addTotal('21', [CHAIN_A, CHAIN_B], true, '1', null);
      await addMetric('22', CHAIN_A, null);
      await addMetric('22', CHAIN_B, null);
      await addTotal('22', [CHAIN_A, CHAIN_B], true, '1', '0');
      await addMetric('23', CHAIN_A, null);
      await addMetric('23', CHAIN_B, null);
      await addTotal('23', [CHAIN_A, CHAIN_B], false, '1', null);
      await addMetric('24', CHAIN_A, null);
      await addMetric('24', CHAIN_B, null);
      await addTotal('24', [CHAIN_A, CHAIN_B], true, null, null);
      // 25-27: multi-chain with partial sibling local_supply NULL
      await addMetric('25', CHAIN_A, null);
      await addMetric('25', CHAIN_B, '7');
      await addTotal('25', [CHAIN_A, CHAIN_B], true, '1', '7');
      await addMetric('26', CHAIN_A, null);
      await addMetric('26', CHAIN_B, '7');
      await addTotal('26', [CHAIN_A, CHAIN_B], true, '1', null);
      await addMetric('27', CHAIN_A, '5');
      await addMetric('27', CHAIN_B, null);
      await addTotal('27', [CHAIN_A, CHAIN_B], true, '1', '0');
      // 28-30: missing sibling row -> excluded regardless of omni flags
      await addMetric('28', CHAIN_A, '5');
      await addTotal('28', [CHAIN_A, CHAIN_B], true, '1', '999');
      await addMetric('29', CHAIN_A, '5');
      await addTotal('29', [CHAIN_A, CHAIN_B], false, null, null);
      await addMetric('30', CHAIN_A, '5');
      await addMetric('30', CHAIN_B, '7');
      await addTotal('30', [CHAIN_A, CHAIN_B, CHAIN_C], false, null, null);
      // 31-33: NULL elements inside landed_chain_ids -> excluded
      await addMetric('31', CHAIN_A, '5');
      await addTotal('31', [CHAIN_A, null], false, null, null);
      await addMetric('32', CHAIN_A, '5');
      await addTotal('32', [null], false, null, null);
      await addMetric('33', CHAIN_A, '5');
      await addTotal('33', [CHAIN_A, null, null], true, '1', '99');
      // 34-41, 100: single-chain fast path + numeric ordering beyond lexicographic
      await addMetric('34', CHAIN_A, '5');
      await addTotal('34', [CHAIN_A], true, '1', '5');
      await addMetric('35', CHAIN_A, '5');
      await addTotal('35', [CHAIN_A], true, '1', '6');
      await addMetric('36', CHAIN_A, null);
      await addTotal('36', [CHAIN_A], true, '1', null);
      await addMetric('37', CHAIN_A, null);
      await addTotal('37', [CHAIN_A], true, '1', '0');
      await addMetric('38', CHAIN_A, '5');
      await addTotal('38', [CHAIN_A], false, '1', '5');
      await addMetric('39', CHAIN_A, '5');
      await addTotal('39', [CHAIN_A], true, null, '5');
      await addMetric('40', CHAIN_A, '0');
      await addTotal('40', [CHAIN_A], true, '1', '0');
      await addMetric('41', CHAIN_A, '0');
      await addTotal('41', [CHAIN_A], true, '1', null);
      await addMetric('100', CHAIN_A, '5');
      await addTotal('100', [CHAIN_A], true, '1', '6');

      const { rows } = await client.query<{ verse_id: string }>(OMNI_PENDING_SQL, [
        CHAIN_A,
        '0',
        1000,
      ]);
      expect(rows.map((row) => row.verse_id)).toEqual([
        '1',
        '3',
        '4',
        '5',
        '6',
        '8',
        '9',
        '10',
        '12',
        '14',
        '16',
        '18',
        '22',
        '23',
        '24',
        '26',
        '27',
        '35',
        '37',
        '38',
        '39',
        '41',
        '100',
      ]);
      const paged = await client.query<{ verse_id: string }>(OMNI_PENDING_SQL, [CHAIN_A, '10', 3]);
      expect(paged.rows.map((row) => row.verse_id)).toEqual(['10', '12', '14']);
    } finally {
      await client.query('ROLLBACK').catch(() => {});
      client.release();
    }

    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage, local_supply)
       SELECT g::numeric, $1, 'locked', (g * 10)::numeric FROM generate_series(1001, 1025) g`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage, local_supply)
       SELECT g::numeric, $1, 'locked', (g * 20)::numeric FROM generate_series(1021, 1025) g`,
      [CHAIN_B],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids, omni_complete, omni_raised, omni_supply)
       SELECT
         g::numeric,
         'UUSD',
         CASE WHEN g <= 1020 THEN ARRAY[$1::int] ELSE ARRAY[$2::int, $1::int] END,
         true,
         1::numeric,
         CASE WHEN g <= 1020 THEN (g * 10)::numeric ELSE (g * 30)::numeric END
       FROM generate_series(1001, 1025) g`,
      [CHAIN_A, CHAIN_B],
    );
    await pool.query('ANALYZE verse_metrics, verse_totals');

    type AnalyzedNode = {
      'Node Type': string;
      Alias?: string;
      'Actual Loops'?: number;
      'One-Time Filter'?: string;
      Plans?: AnalyzedNode[];
    };
    const collectNodes = (node: AnalyzedNode): AnalyzedNode[] => [
      node,
      ...(node.Plans ?? []).flatMap((child) => collectNodes(child)),
    ];
    const explainClient = await pool.connect();
    try {
      await explainClient.query('BEGIN');
      await explainClient.query('SET LOCAL enable_seqscan = off');
      await explainClient.query('SET LOCAL jit = off');
      const { rows: planRows } = await explainClient.query<{
        'QUERY PLAN': [{ Plan: AnalyzedNode }];
      }>(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${OMNI_PENDING_SQL}`, [CHAIN_A, '1000', 1000]);
      const root = planRows[0]?.['QUERY PLAN'][0]?.Plan;
      expect(root).toBeDefined();
      const serializedPlan = JSON.stringify(root);
      expect(serializedPlan).not.toContain('Subplan Name');
      expect(serializedPlan).not.toContain('SubPlan');
      expect(serializedPlan).not.toContain('InitPlan');
      const nodes = collectNodes(root!);
      expect(nodes.some((node) => typeof node['One-Time Filter'] === 'string')).toBe(true);
      const siblingNode = nodes.find((node) => node.Alias === 'sibling');
      expect(siblingNode?.['Actual Loops']).toBe(5);
    } finally {
      await explainClient.query('ROLLBACK').catch(() => {});
      explainClient.release();
    }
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

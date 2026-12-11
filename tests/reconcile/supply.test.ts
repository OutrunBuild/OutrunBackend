import { Pool } from 'pg';
import { beforeAll, describe, expect, it } from 'vitest';
import { RECONCILE_STALE_MS } from '../../src/lanes/reconcile.ts';
import {
  CHAIN_A,
  E18,
  DAY_MS,
  databaseUrl,
  setSupply,
  verse,
  insertFromVerse,
  markUpdated,
  storedRow,
  dirtyRows,
  reconcileNote,
  setupWorld,
} from '../helpers/reconcile-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('reconcile lane: supply', () => {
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

  it('re-reads totalSupply daily and updates local_supply for a dormant sealed verse', async () => {
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 10n,
      stage: 'locked',
      normal: 10n * E18,
      holders: 2,
    });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, { localSupply: 1_000n, treasuryUsd: '0.000000' });
      await markUpdated(pool, CHAIN_A, 10n, RECONCILE_STALE_MS + DAY_MS);
      // Cross-chain transfer moved supply after the locked-time read.
      setSupply(world.ports, CHAIN_A, 10n, 900n);
      // A dead price row: a fresh supply change is new evidence and must
      // revive it, not collide with ON CONFLICT DO NOTHING.
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, 10, 'price', 5, now() + interval '1 hour')`,
        [CHAIN_A],
      );

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 1, mismatched: 0 });
      expect((await storedRow(pool, CHAIN_A, 10n))?.local_supply).toBe('900');
      // The price lane owns the market-value columns: the corrected supply must
      // nudge it, or this dormant verse keeps its stale market cap.
      expect(await dirtyRows(pool)).toContainEqual({
        chain_id: CHAIN_A,
        verse_id: '10',
        lane: 'price',
      });
      const revived = await pool.query<{ attempts: number; due: boolean }>(
        `SELECT attempts, next_attempt_at <= now() AS due
         FROM dirty WHERE chain_id = $1 AND verse_id = '10' AND lane = 'price'`,
        [CHAIN_A],
      );
      expect(revived.rows).toEqual([{ attempts: 0, due: true }]);

      const note = await reconcileNote(pool);
      expect(note?.supplyUpdated).toBe(1);
      expect(note?.fixed).toBe(1);
      expect(note?.chains.find((chain) => chain.chainId === CHAIN_A)?.supplyUpdated).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('rolls the supply write back when its price nudge cannot be recorded', async () => {
    const graphRow = verse({
      chainId: CHAIN_A,
      verseId: 10n,
      stage: 'locked',
      normal: 10n * E18,
      holders: 2,
    });
    const world = await setupWorld([graphRow], { omniLimit: 0 });
    try {
      await insertFromVerse(pool, graphRow, { localSupply: 1_000n, treasuryUsd: '0.000000' });
      await markUpdated(pool, CHAIN_A, 10n, RECONCILE_STALE_MS + DAY_MS);
      setSupply(world.ports, CHAIN_A, 10n, 900n);

      // One atomic statement: if the dirty insert cannot land, the supply
      // update must not commit either. A two-statement version leaves the
      // corrected supply behind with no nudge and fails this test.
      await pool.query(`
        CREATE OR REPLACE FUNCTION test_fail_price_nudge() RETURNS trigger AS $$
        BEGIN
          IF NEW.chain_id = ${CHAIN_A} AND NEW.verse_id = 10 AND NEW.lane = 'price' THEN
            RAISE EXCEPTION 'injected dirty(price) insert failure';
          END IF;
          RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        DROP TRIGGER IF EXISTS test_fail_price_nudge ON dirty;
        CREATE TRIGGER test_fail_price_nudge BEFORE INSERT ON dirty
        FOR EACH ROW EXECUTE FUNCTION test_fail_price_nudge();
      `);
      try {
        const result = await world.run();
        expect(result).toMatchObject({ partial: true, errors: 1, fixed: 0 });
        // The supply update rolled back with the failed nudge.
        expect((await storedRow(pool, CHAIN_A, 10n))?.local_supply).toBe('1000');
        expect(await dirtyRows(pool)).toEqual([]);
      } finally {
        await pool.query(`
          DROP TRIGGER IF EXISTS test_fail_price_nudge ON dirty;
          DROP FUNCTION IF EXISTS test_fail_price_nudge();
        `);
      }
    } finally {
      await world.pool.end();
    }
  });
});

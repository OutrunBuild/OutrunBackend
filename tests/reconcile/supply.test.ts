import { Pool } from 'pg';
import pino from 'pino';
import { beforeAll, describe, expect, it } from 'vitest';
import { DIRTY_MAX_ATTEMPTS } from '../../src/ingest/dirty.ts';
import { RECONCILE_STALE_MS } from '../../src/lanes/reconcile.ts';
import { refreshSupplies } from '../../src/lanes/reconcile/supply.ts';
import type { ChainReportState, ReconcileDeps } from '../../src/lanes/reconcile/types.ts';
import { createPacer } from '../../src/pacing.ts';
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

function emptyChainState(): ChainReportState {
  return {
    chainId: CHAIN_A,
    graphRows: 0,
    rows: null,
    coverageDays: null,
    missing: 0,
    sampled: 0,
    graphMissing: 0,
    dormantCandidates: 0,
    mismatched: 0,
    supplyUpdated: 0,
    treasuryQueued: 0,
    omniQueued: 0,
    bucketsRepaired: 0,
    errors: 0,
    partial: false,
    nextSampleVerseId: '0',
    nextSampleHoldRounds: 0,
    nextOmniVerseId: '0',
    mismatches: [],
  };
}

function isSupplyBatchWrite(sql: unknown): boolean {
  return typeof sql === 'string' && sql.includes('UPDATE verse_metrics m');
}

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

  it('batches changed supplies in one atomic statement and preserves healthy dirty backoff', async () => {
    const ids = [10n, 20n, 30n, 40n, 50n, 60n, 70n];
    const graphRows = ids.map((verseId) =>
      verse({
        chainId: CHAIN_A,
        verseId,
        stage: 'locked',
        normal: 10n * E18,
        holders: 2,
      }),
    );
    const batchCalls: unknown[][] = [];
    const world = await setupWorld(graphRows, {
      omniLimit: 0,
      wrapLanePool: (lanePool) =>
        new Proxy(lanePool, {
          get(target, prop) {
            if (prop === 'query') {
              return (sql: unknown, params?: unknown[]) => {
                if (isSupplyBatchWrite(sql) && Array.isArray(params)) batchCalls.push(params);
                return target.query(sql as string, params);
              };
            }
            const value = Reflect.get(target, prop, target);
            return typeof value === 'function' ? value.bind(target) : value;
          },
        }),
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, { localSupply: 1_000n, treasuryUsd: '0.000000' });
        await markUpdated(pool, CHAIN_A, graphRow.verseId, RECONCILE_STALE_MS + DAY_MS);
      }
      await pool.query(
        `UPDATE verse_metrics SET local_supply = NULL WHERE chain_id = $1 AND verse_id = 60`,
        [CHAIN_A],
      );
      setSupply(world.ports, CHAIN_A, 10n, 900n);
      setSupply(world.ports, CHAIN_A, 20n, 900n);
      setSupply(world.ports, CHAIN_A, 30n, 900n);
      setSupply(world.ports, CHAIN_A, 40n, 1_000n);
      world.ports.supplies.get(CHAIN_A)?.set('50', null);
      setSupply(world.ports, CHAIN_A, 60n, 0n);

      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at, invalidated_at)
         VALUES
           ($1, 10, 'price', 5, now() + interval '1 hour', now() - interval '10 minutes'),
           ($1, 20, 'price', 2, now() + interval '1 hour', now() - interval '10 minutes')`,
        [CHAIN_A],
      );

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 4, mismatched: 1 });
      expect(batchCalls).toHaveLength(1);
      expect(batchCalls[0]).toEqual([
        CHAIN_A,
        ['10', '20', '30', '60'],
        ['900', '900', '900', '0'],
        DIRTY_MAX_ATTEMPTS,
      ]);

      expect((await storedRow(pool, CHAIN_A, 10n))?.local_supply).toBe('900');
      expect((await storedRow(pool, CHAIN_A, 20n))?.local_supply).toBe('900');
      expect((await storedRow(pool, CHAIN_A, 30n))?.local_supply).toBe('900');
      expect((await storedRow(pool, CHAIN_A, 40n))?.local_supply).toBe('1000');
      expect((await storedRow(pool, CHAIN_A, 50n))?.local_supply).toBe('1000');
      expect((await storedRow(pool, CHAIN_A, 60n))?.local_supply).toBe('0');
      expect((await storedRow(pool, CHAIN_A, 70n))?.local_supply).toBe('1000');

      const dirtyState = await pool.query<{
        verse_id: string;
        attempts: number;
        due: boolean;
        refreshed: boolean;
      }>(
        `SELECT verse_id::text,
                attempts,
                next_attempt_at <= now() AS due,
                invalidated_at > now() - interval '5 minutes' AS refreshed
         FROM dirty
         WHERE chain_id = $1 AND lane = 'price'
         ORDER BY verse_id ASC`,
        [CHAIN_A],
      );
      expect(dirtyState.rows).toEqual([
        { verse_id: '10', attempts: 0, due: true, refreshed: true },
        { verse_id: '20', attempts: 2, due: false, refreshed: true },
        { verse_id: '30', attempts: 0, due: true, refreshed: true },
        { verse_id: '60', attempts: 0, due: true, refreshed: true },
      ]);

      const note = await reconcileNote(pool);
      expect(note?.supplyUpdated).toBe(4);
      expect(note?.fixed).toBe(4);
    } finally {
      await world.pool.end();
    }
  });

  it('issues zero write queries when every supply is unchanged or unreadable', async () => {
    const graphRows = [10n, 20n, 30n].map((verseId) =>
      verse({
        chainId: CHAIN_A,
        verseId,
        stage: 'locked',
        normal: 10n * E18,
        holders: 2,
      }),
    );
    let writeQueries = 0;
    const world = await setupWorld(graphRows, {
      omniLimit: 0,
      wrapLanePool: (lanePool) =>
        new Proxy(lanePool, {
          get(target, prop) {
            if (prop === 'query') {
              return (sql: unknown, params?: unknown[]) => {
                if (isSupplyBatchWrite(sql)) writeQueries += 1;
                return target.query(sql as string, params);
              };
            }
            const value = Reflect.get(target, prop, target);
            return typeof value === 'function' ? value.bind(target) : value;
          },
        }),
    });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, { localSupply: 1_000n, treasuryUsd: '0.000000' });
        await markUpdated(pool, CHAIN_A, graphRow.verseId, RECONCILE_STALE_MS + DAY_MS);
      }
      setSupply(world.ports, CHAIN_A, 10n, 1_000n);
      world.ports.supplies.get(CHAIN_A)?.set('20', null);

      const result = await world.run();
      expect(result).toMatchObject({ fixed: 0, mismatched: 0 });
      expect(writeQueries).toBe(0);
      expect(await dirtyRows(pool)).toEqual([]);
      expect((await reconcileNote(pool))?.supplyUpdated).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('rolls back the entire batch when a later row fails the dirty trigger', async () => {
    const ids = [10n, 20n, 30n];
    const graphRows = ids.map((verseId) =>
      verse({
        chainId: CHAIN_A,
        verseId,
        stage: 'locked',
        normal: 10n * E18,
        holders: 2,
      }),
    );
    const world = await setupWorld(graphRows, { omniLimit: 0 });
    try {
      for (const graphRow of graphRows) {
        await insertFromVerse(pool, graphRow, { localSupply: 1_000n, treasuryUsd: '0.000000' });
        await markUpdated(pool, CHAIN_A, graphRow.verseId, RECONCILE_STALE_MS + DAY_MS);
        setSupply(world.ports, CHAIN_A, graphRow.verseId, 900n);
      }

      await pool.query(`
        CREATE OR REPLACE FUNCTION test_fail_price_nudge_last() RETURNS trigger AS $$
        BEGIN
          IF NEW.chain_id = ${CHAIN_A} AND NEW.verse_id = 30 AND NEW.lane = 'price' THEN
            RAISE EXCEPTION 'injected dirty(price) insert failure on last row';
          END IF;
          RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        DROP TRIGGER IF EXISTS test_fail_price_nudge_last ON dirty;
        CREATE TRIGGER test_fail_price_nudge_last BEFORE INSERT ON dirty
        FOR EACH ROW EXECUTE FUNCTION test_fail_price_nudge_last();
      `);
      try {
        const result = await world.run();
        expect(result).toMatchObject({ partial: true, errors: 1, fixed: 0 });
        for (const id of ids) {
          expect((await storedRow(pool, CHAIN_A, id))?.local_supply).toBe('1000');
        }
        expect(await dirtyRows(pool)).toEqual([]);
        expect((await reconcileNote(pool))?.supplyUpdated).toBe(0);
      } finally {
        await pool.query(`
          DROP TRIGGER IF EXISTS test_fail_price_nudge_last ON dirty;
          DROP FUNCTION IF EXISTS test_fail_price_nudge_last();
        `);
      }
    } finally {
      await world.pool.end();
    }
  });

  it('sorts unsorted page rows numerically and counts only rows returned after a concurrent delete', async () => {
    const ids = [100n, 20n, 30n];
    for (const verseId of ids) {
      const graphRow = verse({
        chainId: CHAIN_A,
        verseId,
        stage: 'locked',
        normal: 10n * E18,
        holders: 2,
      });
      await insertFromVerse(pool, graphRow, { localSupply: 1_000n, treasuryUsd: '0.000000' });
    }

    const batchCalls: unknown[][] = [];
    const pacedCounts: number[] = [];
    const wrappedPool = new Proxy(pool, {
      get(target, prop) {
        if (prop === 'connect') {
          return async () => {
            const client = await target.connect();
            return new Proxy(client, {
              get(clientTarget, clientProp) {
                if (clientProp === 'query') {
                  return async (sql: unknown, params?: unknown[]) => {
                    const res = await clientTarget.query(sql as string, params);
                    if (typeof sql === 'string' && sql.includes('FROM verse_metrics')) {
                      return {
                        ...res,
                        rows: [...res.rows].reverse(),
                      };
                    }
                    return res;
                  };
                }
                const value = Reflect.get(clientTarget, clientProp, clientTarget);
                return typeof value === 'function' ? value.bind(clientTarget) : value;
              },
            });
          };
        }
        if (prop === 'query') {
          return async (sql: unknown, params?: unknown[]) => {
            if (isSupplyBatchWrite(sql) && Array.isArray(params)) {
              batchCalls.push(params);
              await target.query(
                `DELETE FROM verse_metrics WHERE chain_id = $1 AND verse_id = 30`,
                [CHAIN_A],
              );
            }
            return target.query(sql as string, params);
          };
        }
        const value = Reflect.get(target, prop, target);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });

    const supplies = new Map<string, bigint | null>([
      ['100', 111n],
      ['20', 222n],
      ['30', 333n],
    ]);
    const deps = {
      pool: wrappedPool,
      ports: {
        async readTotalSupplies() {
          return supplies;
        },
      },
    } as unknown as ReconcileDeps;
    const state = emptyChainState();

    await refreshSupplies(
      deps,
      pino({ level: 'silent' }),
      CHAIN_A,
      {
        async pace(count: number) {
          pacedCounts.push(count);
        },
      },
      createPacer(0),
      state,
    );

    expect(batchCalls).toHaveLength(1);
    expect(batchCalls[0]).toEqual([
      CHAIN_A,
      ['20', '30', '100'],
      ['222', '333', '111'],
      DIRTY_MAX_ATTEMPTS,
    ]);
    expect(state.supplyUpdated).toBe(2);
    expect(pacedCounts).toEqual([2]);
    expect((await storedRow(pool, CHAIN_A, 20n))?.local_supply).toBe('222');
    expect(await storedRow(pool, CHAIN_A, 30n)).toBeUndefined();
    expect((await storedRow(pool, CHAIN_A, 100n))?.local_supply).toBe('111');
    expect(await dirtyRows(pool)).toEqual([
      { chain_id: CHAIN_A, verse_id: '100', lane: 'price' },
      { chain_id: CHAIN_A, verse_id: '20', lane: 'price' },
    ]);
  });
});

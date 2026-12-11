import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';

import { runPriceLane } from '../../src/lanes/price.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
  E18,
  Q96,
  databaseUrl,
  openServers,
  setupWorld,
  seedVerse,
  hour,
  poolUAsset0,
} from '../helpers/price-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('price lane: batch writes', () => {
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
  ]);
  beforeAll(() => {
    pool = getPool();
  });

  it('writes a candidate batch as one UPDATE and one upsert, and bills their row versions', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 1 = 3 chain rows + 1 verse_totals upsert, verse 2 = 1 chain row + 1 upsert.
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_C,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 2n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      for (const [graph, chainId] of [
        [world.graphA, CHAIN_A],
        [world.graphB, CHAIN_B],
        [world.graphC, CHAIN_C],
      ] as const) {
        graph.pools.push(poolUAsset0(chainId, 1n, Q96));
      }
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n), hour(CHAIN_A, 2n, now - 60n));

      const charges: number[] = [];
      world.deps.pacer = {
        pace: async (rows: number) => {
          charges.push(rows);
        },
      };
      const spy = vi.spyOn(world.pool, 'query');

      const result = await world.run();

      expect(result).toEqual({ scanned: 2, written: 2, staleKept: 0 });
      const texts = spy.mock.calls.map((call) => String(call[0]));
      expect(texts.filter((text) => text.includes('UPDATE verse_metrics'))).toHaveLength(1);
      expect(texts.filter((text) => text.includes('INSERT INTO verse_totals'))).toHaveLength(1);
      // Two hour buckets are ingested first (one changed-row charge), then the
      // six price row versions are billed.
      expect(charges).toEqual([2, 6]);
      // The same read is the local volume write the rollup lane consumes.
      const { rows: buckets } = await pool.query<{ verse_id: string; volume_uasset: string }>(
        `SELECT verse_id::text AS verse_id, volume_uasset::text AS volume_uasset
         FROM verse_volume_hour ORDER BY verse_id`,
      );
      expect(buckets).toEqual([
        { verse_id: '1', volume_uasset: '0' },
        { verse_id: '2', volume_uasset: '0' },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('bills every row version of a large write batch', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // 20 single-chain genesis verses: 20 metrics rows + 20 totals rows.
      for (let verseId = 1n; verseId <= 20n; verseId += 1n) {
        await seedVerse(pool, {
          verseId,
          chainId: CHAIN_A,
          stage: 'genesis',
          landed: [CHAIN_A],
          normal: 1n * E18,
        });
        world.graphA.hours.push(hour(CHAIN_A, verseId, now - 60n));
      }

      const charges: number[] = [];
      world.deps.pacer = {
        pace: async (rows: number) => {
          charges.push(rows);
        },
      };

      const result = await world.run();

      expect(result).toEqual({ scanned: 20, written: 20, staleKept: 0 });
      // The 20 ingested hour buckets bill first; the batch then bills all 40
      // price row versions. The shared pacer reserves the bill in bounded
      // slices, so a concurrent lane waits at most one slice, not the batch.
      expect(charges).toEqual([20, 40]);
    } finally {
      await world.pool.end();
    }
  });

  it('retries a failed write batch verse by verse', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_C,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 2n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      for (const [graph, chainId] of [
        [world.graphA, CHAIN_A],
        [world.graphB, CHAIN_B],
        [world.graphC, CHAIN_C],
      ] as const) {
        graph.pools.push(poolUAsset0(chainId, 1n, Q96));
      }
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n), hour(CHAIN_A, 2n, now - 60n));

      const charges: number[] = [];
      world.deps.pacer = {
        pace: async (rows: number) => {
          charges.push(rows);
        },
      };
      const originalQuery = world.pool.query.bind(world.pool);
      let failedBatch = false;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        // The batched UPDATE carries 4 params per row version (16 for this
        // batch); the per-verse retry carries at most 10. Fail only the batch.
        if (!failedBatch && text.includes('UPDATE verse_metrics') && (params?.length ?? 0) > 10) {
          failedBatch = true;
          return Promise.reject(
            Object.assign(new Error('invalid input syntax for type numeric'), { code: '22P02' }),
          );
        }
        return originalQuery(text as never, params as never);
      }) as typeof world.pool.query);

      const result = await world.run();

      expect(failedBatch).toBe(true);
      expect(result).toEqual({ scanned: 2, written: 2, staleKept: 0 });
      expect(charges).toEqual([2, 4, 2]);
    } finally {
      await world.pool.end();
    }
  });

  it('aborts the round instead of per-verse retries when the pool is unreachable', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_C,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 2n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      for (const [graph, chainId] of [
        [world.graphA, CHAIN_A],
        [world.graphB, CHAIN_B],
        [world.graphC, CHAIN_C],
      ] as const) {
        graph.pools.push(poolUAsset0(chainId, 1n, Q96));
      }
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n), hour(CHAIN_A, 2n, now - 60n));

      const originalQuery = world.pool.query.bind(world.pool);
      let batchAttempts = 0;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        // The batched UPDATE carries 4 params per row version; a per-verse
        // retry carries 4.
        if (String(text).includes('UPDATE verse_metrics') && (params?.length ?? 0) > 10) {
          batchAttempts += 1;
          return Promise.reject(
            Object.assign(new Error('Connection terminated unexpectedly'), { code: 'ECONNRESET' }),
          );
        }
        return originalQuery(text as never, params as never);
      }) as typeof world.pool.query);

      await expect(world.run()).rejects.toThrow('Connection terminated unexpectedly');
      expect(batchAttempts).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('aborts the round when a mid-round flush fails instead of settling the batch', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      await seedVerse(pool, {
        verseId: 2n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n), hour(CHAIN_A, 2n, now - 60n));

      const originalQuery = world.pool.query.bind(world.pool);
      let batches = 0;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        if (String(text).includes('UPDATE verse_metrics')) {
          batches += 1;
          if (batches === 2) {
            return Promise.reject(
              Object.assign(new Error('canceling statement due to statement timeout'), {
                code: '57014',
              }),
            );
          }
        }
        return originalQuery(text as never, params as never);
      }) as typeof world.pool.query);

      // One verse per batch: the second flush fails after the loop has already
      // marked both verses' outcomes null. The throw must escape the per-verse
      // catch and abort before settlement can clear their dirty rows.
      await expect(runPriceLane({ ...world.deps, writeBatchSize: 1 })).rejects.toThrow(
        'statement timeout',
      );
      expect(batches).toBe(2);
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

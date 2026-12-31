import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';

import { buildBatchUpdate, buildVerseUpdate } from '../../src/lanes/price/compute.ts';
import { runPriceLane } from '../../src/lanes/price.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
  E18,
  Q96,
  OLD_UPDATED_AT,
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

  it('skips unchanged rows on replay, leaves updated_at untouched, and bills no pacer rows', async () => {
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
      for (const [graph, chainId] of [
        [world.graphA, CHAIN_A],
        [world.graphB, CHAIN_B],
        [world.graphC, CHAIN_C],
      ] as const) {
        graph.pools.push(poolUAsset0(chainId, 1n, Q96));
      }
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n));

      // Single-verse path (buildVerseUpdate): warm write, then backdate timestamps.
      await world.run();
      await pool.query(`UPDATE verse_metrics SET updated_at = $1::timestamptz`, [OLD_UPDATED_AT]);
      await pool.query(`UPDATE verse_totals SET updated_at = $1::timestamptz`, [OLD_UPDATED_AT]);

      const charges: number[] = [];
      world.deps.pacer = {
        pace: async (rows: number) => {
          charges.push(rows);
        },
      };
      const priceWrites = { metrics: 0, totals: 0 };
      const origQuery = world.pool.query.bind(world.pool);
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        const sql = String(text);
        if (sql.includes('UPDATE verse_metrics') && sql.includes('local_market_value_uasset')) {
          priceWrites.metrics += 1;
        }
        if (sql.includes('INSERT INTO verse_totals') && sql.includes('market_cap_uasset')) {
          priceWrites.totals += 1;
        }
        return origQuery(text as never, params as never);
      }) as typeof world.pool.query);
      const singleReplay = await world.run();
      expect(singleReplay).toEqual({ scanned: 1, written: 1, staleKept: 0 });
      expect(charges).toEqual([]);
      expect(priceWrites).toEqual({ metrics: 0, totals: 0 });

      const singleMetrics = await pool.query<{ updated_at: string }>(
        `SELECT updated_at::text AS updated_at FROM verse_metrics ORDER BY chain_id`,
      );
      const singleTotals = await pool.query<{ updated_at: string }>(
        `SELECT updated_at::text AS updated_at FROM verse_totals`,
      );
      const oldMs = new Date(OLD_UPDATED_AT).getTime();
      expect(singleMetrics.rows.every((row) => new Date(row.updated_at).getTime() === oldMs)).toBe(
        true,
      );
      expect(singleTotals.rows.every((row) => new Date(row.updated_at).getTime() === oldMs)).toBe(
        true,
      );

      // Multi-verse path (buildBatchUpdate): add verse 2, warm, backdate, replay.
      await seedVerse(pool, {
        verseId: 2n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      world.graphA.hours.push(hour(CHAIN_A, 2n, now - 60n));
      await world.run();
      await pool.query(`UPDATE verse_metrics SET updated_at = $1::timestamptz`, [OLD_UPDATED_AT]);
      await pool.query(`UPDATE verse_totals SET updated_at = $1::timestamptz`, [OLD_UPDATED_AT]);

      charges.length = 0;
      priceWrites.metrics = 0;
      priceWrites.totals = 0;
      const batchReplay = await world.run();
      expect(batchReplay).toEqual({ scanned: 2, written: 2, staleKept: 0 });
      expect(charges).toEqual([]);
      expect(priceWrites).toEqual({ metrics: 0, totals: 0 });

      const batchMetrics = await pool.query<{ updated_at: string }>(
        `SELECT updated_at::text AS updated_at FROM verse_metrics ORDER BY verse_id, chain_id`,
      );
      const batchTotals = await pool.query<{ updated_at: string }>(
        `SELECT updated_at::text AS updated_at FROM verse_totals ORDER BY verse_id`,
      );
      expect(batchMetrics.rows).toHaveLength(4);
      expect(batchTotals.rows).toHaveLength(2);
      expect(batchMetrics.rows.every((row) => new Date(row.updated_at).getTime() === oldMs)).toBe(
        true,
      );
      expect(batchTotals.rows.every((row) => new Date(row.updated_at).getTime() === oldMs)).toBe(
        true,
      );
    } finally {
      await world.pool.end();
    }
  });

  it('writes only changed metric or totals rows and still inserts missing totals rows', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const oldMs = new Date(OLD_UPDATED_AT).getTime();
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        supply: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        supply: 10n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 1n, Q96));
      world.graphB.pools.push(poolUAsset0(CHAIN_B, 1n, Q96));
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n));
      await world.run();
      await pool.query(`UPDATE verse_metrics SET updated_at = $1::timestamptz`, [OLD_UPDATED_AT]);
      await pool.query(`UPDATE verse_totals SET updated_at = $1::timestamptz`, [OLD_UPDATED_AT]);

      // Offset chain changes (10 -> 12 and 10 -> 8) leave market_cap_uasset at 20.
      await pool.query(
        `UPDATE verse_metrics SET local_supply = $2::numeric WHERE verse_id = '1' AND chain_id = $1`,
        [CHAIN_A, (12n * E18).toString()],
      );
      await pool.query(
        `UPDATE verse_metrics SET local_supply = $2::numeric WHERE verse_id = '1' AND chain_id = $1`,
        [CHAIN_B, (8n * E18).toString()],
      );
      const charges: number[] = [];
      world.deps.pacer = {
        pace: async (rows: number) => {
          charges.push(rows);
        },
      };
      await world.run();
      expect(charges).toEqual([2]);
      const offsetTotals = await pool.query<{ updated_at: string; market_cap_uasset: string }>(
        `SELECT updated_at::text AS updated_at, market_cap_uasset::text AS market_cap_uasset
         FROM verse_totals WHERE verse_id = '1'`,
      );
      expect(offsetTotals.rows[0]?.market_cap_uasset).toBe((20n * E18).toString());
      expect(new Date(offsetTotals.rows[0]!.updated_at).getTime()).toBe(oldMs);

      // Only chain B drops to unreadable (non-null -> null): chain A stays untouched.
      await pool.query(`UPDATE verse_metrics SET updated_at = $1::timestamptz`, [OLD_UPDATED_AT]);
      await pool.query(`UPDATE verse_totals SET updated_at = $1::timestamptz`, [OLD_UPDATED_AT]);
      world.graphB.failing = true;
      charges.length = 0;
      await world.run();
      expect(charges).toEqual([2]);
      const partialMetrics = await pool.query<{
        chain_id: number;
        local_market_value_uasset: string | null;
        updated_at: string;
      }>(
        `SELECT chain_id, local_market_value_uasset::text AS local_market_value_uasset,
                updated_at::text AS updated_at
         FROM verse_metrics WHERE verse_id = '1' ORDER BY chain_id`,
      );
      const metricA = partialMetrics.rows.find((row) => row.chain_id === CHAIN_A)!;
      const metricB = partialMetrics.rows.find((row) => row.chain_id === CHAIN_B)!;
      expect(new Date(metricA.updated_at).getTime()).toBe(oldMs);
      expect(metricB.local_market_value_uasset).toBeNull();
      expect(new Date(metricB.updated_at).getTime()).toBeGreaterThan(oldMs);
      const partialTotals = await pool.query<{ updated_at: string; market_cap_uasset: string }>(
        `SELECT updated_at::text AS updated_at, market_cap_uasset::text AS market_cap_uasset
         FROM verse_totals WHERE verse_id = '1'`,
      );
      expect(partialTotals.rows[0]?.market_cap_uasset).toBe((12n * E18).toString());
      expect(new Date(partialTotals.rows[0]!.updated_at).getTime()).toBeGreaterThan(oldMs);

      // ON CONFLICT DO UPDATE ... WHERE must not suppress INSERT for new verse_totals rows.
      const singleInsert = buildVerseUpdate({
        verseId: 90n,
        raiseAsset: 'UUSD',
        marketCap: (5n * E18).toString(),
        rows: [{ chainId: CHAIN_A, localValue: null, chainCap: (5n * E18).toString() }],
        unreadableChains: [],
        readableChains: 1,
        transient: false,
      });
      const batchInsert = buildBatchUpdate([
        {
          verseId: 91n,
          raiseAsset: 'UUSD',
          marketCap: (6n * E18).toString(),
          rows: [{ chainId: CHAIN_A, localValue: null, chainCap: (6n * E18).toString() }],
          unreadableChains: [],
          readableChains: 1,
          transient: false,
        },
        {
          verseId: 92n,
          raiseAsset: 'UUSD',
          marketCap: (7n * E18).toString(),
          rows: [{ chainId: CHAIN_A, localValue: null, chainCap: (7n * E18).toString() }],
          unreadableChains: [],
          readableChains: 1,
          transient: false,
        },
      ]);
      const singleRes = await pool.query(singleInsert.totals!.sql, singleInsert.totals!.params);
      const batchRes = await pool.query(batchInsert.totals!.sql, batchInsert.totals!.params);
      expect(singleRes.rowCount).toBe(1);
      expect(batchRes.rowCount).toBe(2);
      const inserted = await pool.query<{ verse_id: string; market_cap_uasset: string }>(
        `SELECT verse_id::text AS verse_id, market_cap_uasset::text AS market_cap_uasset
         FROM verse_totals WHERE verse_id IN ('90', '91', '92') ORDER BY verse_id`,
      );
      expect(inserted.rows).toEqual([
        { verse_id: '90', market_cap_uasset: (5n * E18).toString() },
        { verse_id: '91', market_cap_uasset: (6n * E18).toString() },
        { verse_id: '92', market_cap_uasset: (7n * E18).toString() },
      ]);
    } finally {
      await world.pool.end();
    }
  });

  it('writes only changed verses in a mixed batch', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const oldMs = new Date(OLD_UPDATED_AT).getTime();
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 10n * E18,
      });
      await seedVerse(pool, {
        verseId: 2n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 20n * E18,
      });
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n), hour(CHAIN_A, 2n, now - 60n));
      await world.run();
      await pool.query(`UPDATE verse_metrics SET updated_at = $1::timestamptz`, [OLD_UPDATED_AT]);
      await pool.query(`UPDATE verse_totals SET updated_at = $1::timestamptz`, [OLD_UPDATED_AT]);
      await pool.query(
        `UPDATE verse_metrics SET genesis_raised = $1::numeric WHERE verse_id = '2'`,
        [(30n * E18).toString()],
      );

      const charges: number[] = [];
      world.deps.pacer = {
        pace: async (rows: number) => {
          charges.push(rows);
        },
      };
      const writes = { metricParams: [] as number[], totalsParams: [] as number[] };
      const origQuery = world.pool.query.bind(world.pool);
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        const sql = String(text);
        if (sql.includes('UPDATE verse_metrics') && sql.includes('local_market_value_uasset')) {
          writes.metricParams.push(params?.length ?? 0);
        }
        if (sql.includes('INSERT INTO verse_totals') && sql.includes('market_cap_uasset')) {
          writes.totalsParams.push(params?.length ?? 0);
        }
        return origQuery(text as never, params as never);
      }) as typeof world.pool.query);

      const result = await world.run();
      expect(result).toEqual({ scanned: 2, written: 2, staleKept: 0 });
      expect(writes).toEqual({ metricParams: [4], totalsParams: [3] });
      expect(charges).toEqual([2]);

      const totals = await pool.query<{
        verse_id: string;
        market_cap_uasset: string;
        updated_at: string;
      }>(
        `SELECT verse_id::text AS verse_id, market_cap_uasset::text AS market_cap_uasset,
                updated_at::text AS updated_at
         FROM verse_totals ORDER BY verse_id`,
      );
      expect(totals.rows[0]?.market_cap_uasset).toBe((7n * E18).toString());
      expect(new Date(totals.rows[0]!.updated_at).getTime()).toBe(oldMs);
      expect(totals.rows[1]?.market_cap_uasset).toBe((21n * E18).toString());
      expect(new Date(totals.rows[1]!.updated_at).getTime()).toBeGreaterThan(oldMs);
    } finally {
      await world.pool.end();
    }
  });

  it('distinguishes null from zero and still writes when only market_cap_uasset differs', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 0n,
      });
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n));

      const charges: number[] = [];
      world.deps.pacer = {
        pace: async (rows: number) => {
          charges.push(rows);
        },
      };
      const priceWrites = { metrics: 0, totals: 0 };
      const origQuery = world.pool.query.bind(world.pool);
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        const sql = String(text);
        if (sql.includes('UPDATE verse_metrics') && sql.includes('local_market_value_uasset')) {
          priceWrites.metrics += 1;
        }
        if (sql.includes('INSERT INTO verse_totals') && sql.includes('market_cap_uasset')) {
          priceWrites.totals += 1;
        }
        return origQuery(text as never, params as never);
      }) as typeof world.pool.query);

      // null -> '0' must write both rows.
      expect(await world.run()).toEqual({ scanned: 1, written: 1, staleKept: 0 });
      expect(priceWrites).toEqual({ metrics: 1, totals: 1 });
      expect(charges).toEqual([1, 2]);

      // null === null and '0' === '0' skips both SQL writes.
      priceWrites.metrics = 0;
      priceWrites.totals = 0;
      charges.length = 0;
      expect(await world.run()).toEqual({ scanned: 1, written: 1, staleKept: 0 });
      expect(priceWrites).toEqual({ metrics: 0, totals: 0 });
      expect(charges).toEqual([]);

      // '0' -> null on local_market_value_uasset must write.
      await pool.query(
        `UPDATE verse_metrics SET local_market_value_uasset = 0 WHERE verse_id = '1'`,
      );
      priceWrites.metrics = 0;
      priceWrites.totals = 0;
      charges.length = 0;
      expect(await world.run()).toEqual({ scanned: 1, written: 1, staleKept: 0 });
      expect(priceWrites).toEqual({ metrics: 1, totals: 1 });
      expect(charges).toEqual([1]);
      const afterNull = await pool.query<{ local_market_value_uasset: string | null }>(
        `SELECT local_market_value_uasset::text AS local_market_value_uasset
         FROM verse_metrics WHERE verse_id = '1'`,
      );
      expect(afterNull.rows[0]?.local_market_value_uasset).toBeNull();

      // null -> '0' on verse_totals.market_cap_uasset alone must write.
      await pool.query(`UPDATE verse_totals SET market_cap_uasset = NULL WHERE verse_id = '1'`);
      priceWrites.metrics = 0;
      priceWrites.totals = 0;
      charges.length = 0;
      expect(await world.run()).toEqual({ scanned: 1, written: 1, staleKept: 0 });
      expect(priceWrites).toEqual({ metrics: 1, totals: 1 });
      expect(charges).toEqual([1]);
      const afterCap = await pool.query<{ market_cap_uasset: string | null }>(
        `SELECT market_cap_uasset::text AS market_cap_uasset FROM verse_totals WHERE verse_id = '1'`,
      );
      expect(afterCap.rows[0]?.market_cap_uasset).toBe('0');
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { runPriceLane } from '../../src/lanes/price.ts';
import {
  CHAIN_A,
  E18,
  Q96,
  databaseUrl,
  openServers,
  setupWorld,
  marketRow,
  seedVerse,
  hour,
  poolUAsset0,
  dirtyState,
  seedDirty,
} from '../helpers/price-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('price lane: dirty rows', () => {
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

  it('drains dirty past one batch inside a round when a drain budget is given', async () => {
    const world = await setupWorld();
    try {
      // 600 due rows with no verse_metrics row: each take is "vacuously done"
      // and cleared, so the test observes the drain itself, not the writes.
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         SELECT $1::int, g, 'price', 0, now() FROM generate_series(1000, 1599) AS g`,
        [CHAIN_A],
      );

      // No budget (the /recompute path): exactly one batch leaves the rest queued.
      expect(await world.run()).toEqual({ scanned: 500, written: 0, staleKept: 0 });
      expect(await dirtyState(pool)).toHaveLength(100);

      // With a budget (the timed lane): the round keeps taking batches until
      // the queue is empty (short batch) instead of stopping at 500 rows.
      const drained = await runPriceLane({ ...world.deps, drainBudgetMs: 60_000 });
      expect(drained).toEqual({ scanned: 100, written: 0, staleKept: 0 });
      expect(await dirtyState(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('treats sqrtPriceX96 = 0 as an unpriced verse instead of a poison row', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // sqrtPriceX96 = 0 is "no price yet", not "price zero": the reciprocal
      // branch would divide by zero every round until the retry cap. The verse
      // must price as missing and leave the queue.
      await seedVerse(pool, {
        verseId: 25n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 5n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 25n, 0n));
      await seedDirty(pool, CHAIN_A, 25n);
      // Verse 26 shares the round and must still be written.
      await seedVerse(pool, {
        verseId: 26n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 5n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 26n, Q96));
      world.graphA.hours.push(hour(CHAIN_A, 26n, now - 60n));

      const result = await world.run();
      // Verse 25 has no readable chain (sqrt 0 prices as missing): skipped.
      expect(result).toEqual({ scanned: 2, written: 1, staleKept: 1 });

      expect(await marketRow(pool, 26n, CHAIN_A)).toMatchObject({
        market_cap_uasset: (5n * E18).toString(),
      });
      expect(await marketRow(pool, 25n, CHAIN_A)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: null,
      });
      // The dirty row cleared: this is a conclusion, not a failure to retry.
      expect(await dirtyState(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('keeps a transiently unreadable dirty row for the next tick', async () => {
    const world = await setupWorld();
    try {
      // Locked, but the main pool has not been indexed yet: a retryable read,
      // so the one-shot dirty nudge must survive the round.
      await seedVerse(pool, {
        verseId: 29n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 5n * E18,
      });
      await seedDirty(pool, CHAIN_A, 29n);

      const result = await world.run();
      expect(result).toEqual({ scanned: 1, written: 0, staleKept: 1 });

      const rows = await dirtyState(pool);
      expect(rows).toHaveLength(1);
      expect(rows[0]?.attempts).toBe(1);
      expect(rows[0]?.last_error).toContain('transient');
      expect(await marketRow(pool, 29n, CHAIN_A)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: null,
      });
    } finally {
      await world.pool.end();
    }
  });

  it('keeps a dirty row invalidated after the settle snapshot', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 28n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 5n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 28n, Q96));
      world.graphA.hours.push(hour(CHAIN_A, 28n, now - 60n));
      await seedDirty(pool, CHAIN_A, 28n);

      const fetchMainPools = world.deps.reader.fetchMainPools.bind(world.deps.reader);
      world.deps.reader.fetchMainPools = async (chainId, verseIds) => {
        // A new upstream invalidation lands while the batch is reading.
        await world.deps.dirty.invalidateDirty([{ chainId: CHAIN_A, verseId: 28n, lane: 'price' }]);
        return fetchMainPools(chainId, verseIds);
      };

      const result = await world.run();
      expect(result).toEqual({ scanned: 1, written: 1, staleKept: 0 });
      expect(await marketRow(pool, 28n, CHAIN_A)).toMatchObject({
        market_cap_uasset: (5n * E18).toString(),
      });
      // The write is current, but the row was re-invalidated after the settle
      // stamp: a later tick must recompute, so the row survives the clear.
      expect(await dirtyState(pool)).toHaveLength(1);
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

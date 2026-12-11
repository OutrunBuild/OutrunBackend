import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';

import { runPriceLane } from '../../src/lanes/price.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
  OTHER_A,
  OTHER_B,
  E18,
  Q96,
  Q97,
  FakePriceGraph,
  databaseUrl,
  openServers,
  setupWorld,
  marketRow,
  StoredMarket,
  OLD_UPDATED_AT,
  seedStoredMarket,
  updatedAtOf,
  seedVerse,
  hour,
  poolUAsset0,
  poolMemecoin0,
  dirtyState,
  seedDirty,
} from '../helpers/price-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('price lane: market cap', () => {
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

  it('writes one verse-level market cap to every landed row and recomputes dirty verses without trades', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 7 landed on A+B+C: A and B locked with pools at price 4 (one on
      // each token-order branch), C still genesis contributing 0.7 × (6 + 40): the
      // 4 of interest borrows 40 of principal, and the principal funds the pool.
      await seedVerse(pool, {
        verseId: 7n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 7n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        leverage: 5n * E18,
        supply: 25n * E18,
      });
      await seedVerse(pool, {
        verseId: 7n,
        chainId: CHAIN_C,
        stage: 'genesis',
        landed: [CHAIN_A, CHAIN_B, CHAIN_C],
        normal: 6n * E18,
        leverage: 4n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 7n, Q97)); // 400 / 4 = 100
      world.graphB.pools.push(poolMemecoin0(CHAIN_B, 7n, Q97)); // 25 x 4 = 100
      // Two in-window buckets for verse 7 on A: one candidate, not two.
      world.graphA.hours.push(hour(CHAIN_A, 7n, now - 60n), hour(CHAIN_A, 7n, now - 3500n));
      // A stale bucket must not surface its verse this round.
      world.graphA.hours.push(hour(CHAIN_A, 33n, now - 7200n));
      await seedVerse(pool, {
        verseId: 33n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 1n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 33n, Q96));

      // Verse 9: dirty(price), no trades at all — still recomputed this round.
      await seedVerse(pool, {
        verseId: 9n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        normal: 3n * E18,
        supply: 10n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 9n, Q96)); // 10 x 1 = 10
      await seedDirty(pool, CHAIN_A, 9n);
      // Verse 99: dirty(price) but no verse_metrics rows yet — vacuously done.
      await seedDirty(pool, CHAIN_A, 99n);

      const result = await world.run();
      expect(result).toEqual({ scanned: 3, written: 2, staleKept: 0 }); // 7, 9, 99; 99 has no rows to write

      // The verse-level cap is identical on every landed row; per-chain columns differ.
      const expectedCap = ((2_322n * E18) / 10n).toString(); // 100 + 100 + (6+40) × 7/10 = 232.2
      expect(await marketRow(pool, 7n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: expectedCap,
      });
      expect(await marketRow(pool, 7n, CHAIN_B)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: expectedCap,
      });
      expect(await marketRow(pool, 7n, CHAIN_C)).toEqual({
        local_market_value_uasset: null, // genesis chain: no pool, no local price value
        chain_market_cap_uasset: ((322n * E18) / 10n).toString(),
        market_cap_uasset: expectedCap,
      });
      // Three landed rows, one verse-level write: market_cap has one version.
      const { rows: totalsRows } = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM verse_totals WHERE verse_id = '7'`,
      );
      expect(totalsRows[0]?.count).toBe('1');

      expect(await marketRow(pool, 9n, CHAIN_A)).toEqual({
        local_market_value_uasset: (10n * E18).toString(),
        chain_market_cap_uasset: (10n * E18).toString(),
        market_cap_uasset: (10n * E18).toString(),
      });

      // The stale-bucket verse was not a candidate: market columns untouched.
      expect(await marketRow(pool, 33n, CHAIN_A)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: null,
      });

      // Both dirty rows cleared (99 vacuously: no rows existed to recompute).
      expect(await dirtyState(pool)).toEqual([]);

      // Pool reads: one batched verseId_in query per chain that needs one;
      // chain C (genesis rows only) never gets a pools query.
      const poolsQueries = (graph: FakePriceGraph) =>
        graph.requests.filter((request) => request.query.includes('verseId_in'));
      expect(poolsQueries(world.graphA).length).toBe(1);
      expect(poolsQueries(world.graphA)[0]!.variables.ids).toEqual(['7', '9']); // 33 was not a candidate
      expect(poolsQueries(world.graphB).length).toBe(1);
      expect(poolsQueries(world.graphB)[0]!.variables.ids).toEqual(['7']);
      expect(poolsQueries(world.graphC)).toEqual([]);
      // Chain C saw the rolling-window query (its verses simply had no buckets).
      expect(
        world.graphC.requests.some((request) => request.query.includes('verseHourDatas')),
      ).toBe(true);
    } finally {
      await world.pool.end();
    }
  });

  it("publishes the readable chains' partial sum; a verse with no readable chain is skipped", async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 12 landed on A+B but B has no row yet: A's contribution stands as
      // the verse-level partial sum (never null for one missing chain).
      await seedVerse(pool, {
        verseId: 12n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        supply: 50n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 12n, Q96));
      world.graphA.hours.push(hour(CHAIN_A, 12n, now - 60n));

      // Verse 15: pool currencies match neither side of the raise asset.
      await seedVerse(pool, {
        verseId: 15n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 7n * E18,
      });
      world.graphA.pools.push({
        id: `${CHAIN_A}-pool-15`,
        chainId: CHAIN_A,
        verseId: '15',
        currency0: OTHER_A,
        currency1: OTHER_B,
        lastSqrtPriceX96: Q96.toString(),
      });
      world.graphA.hours.push(hour(CHAIN_A, 15n, now - 60n));

      // Verse 16: pool exists but never reported a price.
      await seedVerse(pool, {
        verseId: 16n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 7n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 16n, null));
      world.graphA.hours.push(hour(CHAIN_A, 16n, now - 60n));

      // Verse 17: locked but local_supply was never read.
      await seedVerse(pool, {
        verseId: 17n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: null,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 17n, Q96));
      world.graphA.hours.push(hour(CHAIN_A, 17n, now - 60n));

      const result = await world.run();
      // 12 is written from A alone; 15/16/17 have no readable chain and are
      // skipped (nothing published, nothing fabricated).
      expect(result).toEqual({ scanned: 4, written: 1, staleKept: 3 });

      expect(await marketRow(pool, 12n, CHAIN_A)).toEqual({
        local_market_value_uasset: (50n * E18).toString(),
        chain_market_cap_uasset: (50n * E18).toString(),
        market_cap_uasset: (50n * E18).toString(),
      });
      for (const verseId of [15n, 16n, 17n]) {
        expect(await marketRow(pool, verseId, CHAIN_A)).toEqual({
          local_market_value_uasset: null,
          chain_market_cap_uasset: null,
          market_cap_uasset: null,
        });
      }
    } finally {
      await world.pool.end();
    }
  });

  it('replaying a round is idempotent: recomputed values stay identical', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 7n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_C],
        normal: 2n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 7n,
        chainId: CHAIN_C,
        stage: 'genesis',
        landed: [CHAIN_A, CHAIN_C],
        normal: 6n * E18,
        leverage: 4n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 7n, Q97));
      world.graphA.hours.push(hour(CHAIN_A, 7n, now - 60n));

      await world.run();
      const firstA = await marketRow(pool, 7n, CHAIN_A);
      const firstC = await marketRow(pool, 7n, CHAIN_C);

      const second = await world.run();
      expect(second).toEqual({ scanned: 1, written: 1, staleKept: 0 });
      expect(await marketRow(pool, 7n, CHAIN_A)).toEqual(firstA);
      expect(await marketRow(pool, 7n, CHAIN_C)).toEqual(firstC);
      expect(await dirtyState(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('reads the uAsset decimal scale from config instead of assuming 18', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 30n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        supply: 5n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 30n, Q96));
      world.graphA.hours.push(hour(CHAIN_A, 30n, now - 60n));

      // A 6-decimal UUSD entry: raw price 1 and memecoin on currency1 gives
      // 5e18 uAsset base units (6 decimals), normalized to the E18 column as
      // 5e30. A formula assuming 18 decimals would report 5e18; a decU/decM
      // ratio would report 5e6 — both wrong for a 6-decimal raise asset.
      const sixDecimals = {
        ...world.deps.config,
        treasuryWhitelist: {
          ...world.deps.config.treasuryWhitelist,
          [CHAIN_A]: world.deps.config.treasuryWhitelist[CHAIN_A]!.map((entry) => ({
            ...entry,
            decimals: 6,
          })),
        },
      };
      const result = await runPriceLane({ ...world.deps, config: sixDecimals });
      expect(result).toEqual({ scanned: 1, written: 1, staleKept: 0 });
      expect(await marketRow(pool, 30n, CHAIN_A)).toEqual({
        local_market_value_uasset: (5n * 10n ** 30n).toString(),
        chain_market_cap_uasset: (5n * 10n ** 30n).toString(),
        market_cap_uasset: (5n * 10n ** 30n).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('shrinks the stored complete sum to the readable chains when a landed chain read fails', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 40 landed on A+B and already holds a complete sum (220) from an
      // earlier round. B's Graph is down: the round publishes A's readable
      // contribution (400 supply at Q97 → 100) as the partial sum — the verse
      // never leaves the ranking and never shows null.
      await seedVerse(pool, {
        verseId: 40n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 40n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        leverage: 5n * E18,
        supply: 25n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 40n, Q97));
      world.graphA.hours.push(hour(CHAIN_A, 40n, now - 60n));
      const stored: StoredMarket = {
        local: 110n * E18,
        chainCap: 110n * E18,
        marketCap: 220n * E18,
      };
      await seedStoredMarket(pool, 40n, CHAIN_A, stored);
      await seedStoredMarket(pool, 40n, CHAIN_B, stored);

      world.graphB.failing = true;
      const result = await world.run();
      expect(result).toEqual({ scanned: 1, written: 1, staleKept: 0 });

      expect(await marketRow(pool, 40n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: (100n * E18).toString(),
      });
      // B's own columns reflect this round's unreadable state (null, not a
      // stale copy), while the verse-level total is A's partial sum.
      expect(await marketRow(pool, 40n, CHAIN_B)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: (100n * E18).toString(),
      });
      expect(await dirtyState(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it("publishes the readable chain's sum on a first computation with one chain down", async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 41 landed on A+B and has never been computed: A is readable,
      // B's Graph is down. A's contribution (400 at Q97 → 100) is published —
      // a cold-start verse enters the ranking on its first readable round.
      await seedVerse(pool, {
        verseId: 41n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 41n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        leverage: 5n * E18,
        supply: 25n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 41n, Q97));
      world.graphA.hours.push(hour(CHAIN_A, 41n, now - 60n));

      world.graphB.failing = true;
      const result = await world.run();
      expect(result).toEqual({ scanned: 1, written: 1, staleKept: 0 });

      expect(await marketRow(pool, 41n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: (100n * E18).toString(),
      });
      expect(await marketRow(pool, 41n, CHAIN_B)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: (100n * E18).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('refreshes every landed row when all chains are readable', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 42 holds an outdated stored sum; with both chains readable the
      // round replaces it everywhere instead of keeping it.
      await seedVerse(pool, {
        verseId: 42n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 42n,
        chainId: CHAIN_B,
        stage: 'genesis',
        landed: [CHAIN_A, CHAIN_B],
        normal: 6n * E18,
        leverage: 4n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 42n, Q97));
      world.graphA.hours.push(hour(CHAIN_A, 42n, now - 60n));
      const staleStored: StoredMarket = {
        local: 999n * E18,
        chainCap: 999n * E18,
        marketCap: 999n * E18,
      };
      await seedStoredMarket(pool, 42n, CHAIN_A, staleStored);
      await seedStoredMarket(pool, 42n, CHAIN_B, staleStored);

      const result = await world.run();
      expect(result).toEqual({ scanned: 1, written: 1, staleKept: 0 });

      const expectedCap = ((1_322n * E18) / 10n).toString(); // A: 100, B: (6+40) × 7/10 = 32.2
      expect(await marketRow(pool, 42n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: expectedCap,
      });
      expect(await marketRow(pool, 42n, CHAIN_B)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: ((322n * E18) / 10n).toString(),
        market_cap_uasset: expectedCap,
      });
      expect(await updatedAtOf(pool, 42n, CHAIN_A)).not.toBe(OLD_UPDATED_AT);
    } finally {
      await world.pool.end();
    }
  });

  it('a genesis chain whose leveraged principal is still unknown contributes nothing — the interest never stands in', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 60: A locked and priced (100); B is genesis with leveraged interest but
      // no stored principal yet (the debt is unknown). B
      // contributes nothing and A's value is published alone.
      await seedVerse(pool, {
        verseId: 60n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 60n,
        chainId: CHAIN_B,
        stage: 'genesis',
        landed: [CHAIN_A, CHAIN_B],
        normal: 6n * E18,
        leverage: 4n * E18,
        debt: null,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 60n, Q97));
      world.graphA.hours.push(hour(CHAIN_A, 60n, now - 60n));

      // Verse 61: the same genesis row alone — no readable chain, nothing published
      // (the interest-based 7e18 is not written as a stand-in).
      await seedVerse(pool, {
        verseId: 61n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 6n * E18,
        leverage: 4n * E18,
        debt: null,
      });
      await seedDirty(pool, CHAIN_A, 61n);

      // Verse 62: no leveraged interest and no stored principal — nothing was
      // borrowed, so the unknown debt is exactly 0: 6 × 7/10 = 4.2.
      await seedVerse(pool, {
        verseId: 62n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 6n * E18,
        debt: null,
      });
      await seedDirty(pool, CHAIN_A, 62n);

      const result = await world.run();
      expect(result).toEqual({ scanned: 3, written: 2, staleKept: 1 });

      expect(await marketRow(pool, 60n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: (100n * E18).toString(),
      });
      expect(await marketRow(pool, 60n, CHAIN_B)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: (100n * E18).toString(),
      });
      expect(await marketRow(pool, 61n, CHAIN_A)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: null,
      });
      expect(await marketRow(pool, 62n, CHAIN_A)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: ((42n * E18) / 10n).toString(),
        market_cap_uasset: ((42n * E18) / 10n).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('a partially readable verse publishes its partial sum beside a fully readable verse', async () => {
    const now = BigInt(Math.floor(Date.now() / 1000));
    const world = await setupWorld();
    try {
      // Verse 50 lives only on A: readable, so it refreshes. Verse 51 also
      // landed on B, whose Graph is down: its total shrinks to A's readable
      // contribution — published, not kept stale, not nulled.
      await seedVerse(pool, {
        verseId: 50n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 51n,
        chainId: CHAIN_A,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        normal: 5n * E18,
        supply: 400n * E18,
      });
      await seedVerse(pool, {
        verseId: 51n,
        chainId: CHAIN_B,
        stage: 'locked',
        landed: [CHAIN_A, CHAIN_B],
        leverage: 5n * E18,
        supply: 25n * E18,
      });
      world.graphA.pools.push(poolUAsset0(CHAIN_A, 50n, Q97), poolUAsset0(CHAIN_A, 51n, Q97));
      world.graphA.hours.push(hour(CHAIN_A, 50n, now - 60n), hour(CHAIN_A, 51n, now - 60n));
      const stored50: StoredMarket = {
        local: 500n * E18,
        chainCap: 500n * E18,
        marketCap: 500n * E18,
      };
      const stored51: StoredMarket = {
        local: 600n * E18,
        chainCap: 600n * E18,
        marketCap: 700n * E18,
      };
      await seedStoredMarket(pool, 50n, CHAIN_A, stored50);
      await seedStoredMarket(pool, 51n, CHAIN_A, stored51);
      await seedStoredMarket(pool, 51n, CHAIN_B, stored51);

      world.graphB.failing = true;
      const result = await world.run();
      expect(result).toEqual({ scanned: 2, written: 2, staleKept: 0 });

      expect(await marketRow(pool, 50n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: (100n * E18).toString(),
      });
      expect(await marketRow(pool, 51n, CHAIN_A)).toEqual({
        local_market_value_uasset: (100n * E18).toString(),
        chain_market_cap_uasset: (100n * E18).toString(),
        market_cap_uasset: (100n * E18).toString(),
      });
      expect(await marketRow(pool, 51n, CHAIN_B)).toEqual({
        local_market_value_uasset: null,
        chain_market_cap_uasset: null,
        market_cap_uasset: (100n * E18).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

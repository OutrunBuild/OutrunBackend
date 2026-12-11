import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import {
  CHAIN_A,
  MEMECOIN_V7,
  MEMECOIN_V9,
  E18,
  fakeVerse,
  databaseUrl,
  openServers,
  setupWorld,
  metricsRow,
} from '../helpers/structure-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('structure lane: supply', () => {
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

  it('reads totalSupply at first sight of a genesis row: nothing minted yet is a real 0 leg', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 23n,
        ts: 1_700_000_400n,
        normal: 10n * E18,
        holders: 3,
        landed: [CHAIN_A],
      }),
    ]);
    world.rpc.memecoinOf.set('23', MEMECOIN_V9);
    world.rpc.supplyOf.set(MEMECOIN_V9, 0n); // registered, nothing minted before the lock
    try {
      await world.run();
      expect(world.rpc.supplyResolutionCalls()).toBe(1);
      expect(await metricsRow(pool, 23n, CHAIN_A)).toMatchObject({
        stage: 'genesis',
        local_supply: '0',
        omni_supply: '0',
      });
      // A quiet round re-walks the verse but the supply is stored and the stage
      // unchanged: no re-read.
      await world.run();
      expect(world.rpc.supplyResolutionCalls()).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the stored omni_supply when no landed chain has a readable supply', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 25n,
        ts: 1_700_000_400n,
        stage: 'locked',
        normal: 10n * E18,
        holders: 2,
        landed: [CHAIN_A],
      }),
    ]);
    // No memecoin scripted: the read answers nothing, so there is no sum to publish.
    try {
      await pool.query(
        `INSERT INTO verse_totals (
           verse_id, raise_asset, flash_genesis, landed_chain_ids, size_uasset, omni_supply)
         VALUES ('25', 'UUSD', false, ARRAY[$1::int], 0, $2::numeric)`,
        [CHAIN_A, (77n * E18).toString()],
      );
      await world.run();
      expect(await metricsRow(pool, 25n, CHAIN_A)).toMatchObject({
        local_supply: null,
        omni_supply: (77n * E18).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('reads totalSupply once per lock transition and never re-reads a stored supply', async () => {
    const verse = fakeVerse({
      chainId: CHAIN_A,
      verseId: 21n,
      ts: 1_700_000_300n,
      stage: 'locked',
      normal: 10n * E18,
      holders: 2,
      landed: [CHAIN_A],
    });
    const world = await setupWorld([verse]);
    world.rpc.memecoinOf.set('21', MEMECOIN_V9);
    world.rpc.supplyOf.set(MEMECOIN_V9, 'FAIL'); // first read fails
    try {
      await world.run();
      expect(await metricsRow(pool, 21n, CHAIN_A)).toMatchObject({ local_supply: null });
      expect(world.rpc.supplyResolutionCalls()).toBe(1);

      // The supply read recovers on the next change of the verse.
      world.rpc.supplyOf.set(MEMECOIN_V9, 777n * E18);
      verse.totalGenesisFunds = (12n * E18).toString();
      verse.lastActivityAt = '1700000400';
      await world.run();
      expect(await metricsRow(pool, 21n, CHAIN_A)).toMatchObject({
        local_supply: (777n * E18).toString(),
        genesis_raised: (12n * E18).toString(),
      });
      expect(world.rpc.supplyResolutionCalls()).toBe(2);

      // A quiet round re-walks the verse in the lookback window but must not re-read supply.
      await world.run();
      expect(world.rpc.supplyResolutionCalls()).toBe(2);
      expect(await metricsRow(pool, 21n, CHAIN_A)).toMatchObject({
        local_supply: (777n * E18).toString(),
      });
    } finally {
      await world.pool.end();
    }
  });

  it('reads totalSupply for a row first seen at unlocked (rebuild / outage across lock)', async () => {
    const world = await setupWorld([
      fakeVerse({
        chainId: CHAIN_A,
        verseId: 63n,
        ts: 1_700_000_350n,
        stage: 'unlocked',
        normal: 10n * E18,
        holders: 2,
        landed: [CHAIN_A],
      }),
    ]);
    world.rpc.memecoinOf.set('63', MEMECOIN_V7);
    world.rpc.supplyOf.set(MEMECOIN_V7, 42n * E18);
    try {
      await world.run();
      expect(await metricsRow(pool, 63n, CHAIN_A)).toMatchObject({
        local_supply: (42n * E18).toString(),
      });
      expect(world.rpc.supplyResolutionCalls()).toBe(1);
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

import { Pool } from 'pg';
import { beforeAll, describe, expect, it } from 'vitest';

import { ConfigError, parseChainsConfig } from '../../src/config.ts';
import { readDatabaseNowPrecise } from '../../src/db.ts';
import { USD_SCALE, type TreasuryPriceSnapshot } from '../../src/metrics/treasury-assets.ts';
import { createTreasuryLane } from '../../src/lanes/treasury.ts';
import { writeTreasuryBatch } from '../../src/lanes/treasury/valuation.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
  UUSD,
  UETH,
  USDC,
  GOVERNOR,
  UUSD_ENTRY,
  UETH_ENTRY,
  UBNB_ENTRY,
  databaseUrl,
  setupWorld,
  seedRow,
  subsetWhitelist,
  treasuryRow,
} from '../helpers/treasury-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('treasury lane: balance sync', () => {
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
  it('issues exactly one multicall for the target verse and reads only that chain subset', async () => {
    const priceTable: TreasuryPriceSnapshot = {
      [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null },
      [CHAIN_B]: { ETH: 2000n * USD_SCALE, BNB: null },
      [CHAIN_C]: { ETH: null, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      // Governor lives on B, which has no USDC entry: USDC is never requested.
      world.ports.governor = { chainId: CHAIN_B, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 100n * 10n ** 18n);
      world.ports.balances.set(UETH.toLowerCase(), 2n * 10n ** 18n);
      world.ports.balances.set(USDC.toLowerCase(), 50_000_000n);

      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        await seedRow(pool, { verseId: 7n, chainId, landed: [CHAIN_A, CHAIN_B, CHAIN_C] });
      }
      // A bystander verse must not be read or written.
      await seedRow(pool, { verseId: 8n, chainId: CHAIN_A, landed: [CHAIN_A] });

      const result = await world.lane.syncBalances(7n);
      expect(result).toEqual({
        verseId: '7',
        treasuryChainId: CHAIN_B,
        written: true,
        superseded: false,
        failedTokens: [],
      });
      expect(world.ports.multicalls).toBe(1);
      expect(world.ports.requested).toHaveLength(1);
      expect(world.ports.requested[0]).toEqual(['UUSD', 'UETH']);

      const expectedAssets = {
        UUSD: (100n * 10n ** 18n).toString(),
        UETH: (2n * 10n ** 18n).toString(),
      };
      const row = await treasuryRow(pool, 7n);
      expect(row?.treasury_assets).toEqual(expectedAssets);
      expect(row?.treasury_usd).toBe('4100.000000'); // 100 + 2 x 2000
      // The three landed chain rows share one verse-level row: no fan-out.
      const { rows: countRows } = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM verse_totals WHERE verse_id = '7'::numeric`,
      );
      expect(countRows[0]?.count).toBe('1');
      const bystander = await treasuryRow(pool, 8n);
      expect(bystander).toEqual({ treasury_assets: {}, treasury_usd: null });
    } finally {
      await world.pool.end();
    }
  });

  it('skips a stale balance write when a newer snapshot is already stored', async () => {
    const priceTable: TreasuryPriceSnapshot = {
      [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null },
      [CHAIN_B]: { ETH: 2000n * USD_SCALE, BNB: null },
      [CHAIN_C]: { ETH: null, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      world.ports.governor = { chainId: CHAIN_B, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 100n * 10n ** 18n);
      await seedRow(pool, { verseId: 41n, chainId: CHAIN_B, landed: [CHAIN_B] });
      // A live read newer than anything this read could see: the balance moved
      // to 7 UUSD after the stored snapshot was taken.
      await pool.query(
        `UPDATE verse_totals
         SET treasury_assets = '{"UUSD":"7000000000000000000"}'::jsonb,
             treasury_usd = 7,
             treasury_as_of = now() + interval '1 hour'
         WHERE verse_id = '41'::numeric`,
      );

      const result = await world.lane.syncBalances(41n);

      // The settle counts as done (the stored state is fresher than this read),
      // but the stale 100 must not land over the 7.
      expect(result).toEqual({
        verseId: '41',
        treasuryChainId: CHAIN_B,
        written: true,
        superseded: true,
        failedTokens: [],
      });
      const row = await treasuryRow(pool, 41n);
      expect(row?.treasury_assets).toEqual({ UUSD: (7n * 10n ** 18n).toString() });
      expect(row?.treasury_usd).toBe('7.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('lets a fresher balance read overwrite an older stored snapshot', async () => {
    const priceTable: TreasuryPriceSnapshot = {
      [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null },
      [CHAIN_B]: { ETH: 2000n * USD_SCALE, BNB: null },
      [CHAIN_C]: { ETH: null, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      world.ports.governor = { chainId: CHAIN_B, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 7n * 10n ** 18n);
      await seedRow(pool, { verseId: 42n, chainId: CHAIN_B, landed: [CHAIN_B] });
      await pool.query(
        `UPDATE verse_totals
         SET treasury_assets = '{"UUSD":"1000000000000000000"}'::jsonb,
             treasury_usd = 100,
             treasury_as_of = now() - interval '1 hour'
         WHERE verse_id = '42'::numeric`,
      );

      const result = await world.lane.syncBalances(42n);

      expect(result).toMatchObject({ written: true, superseded: false });
      const row = await treasuryRow(pool, 42n);
      expect(row?.treasury_assets).toEqual({ UUSD: (7n * 10n ** 18n).toString() });
      expect(row?.treasury_usd).toBe('7.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('leaves treasury_usd null for a verse without a governor and never reads balances', async () => {
    const world = setupWorld({});
    try {
      await seedRow(pool, { verseId: 21n, chainId: CHAIN_A, landed: [CHAIN_A, CHAIN_B] });
      await seedRow(pool, { verseId: 21n, chainId: CHAIN_B, landed: [CHAIN_A, CHAIN_B] });

      const result = await world.lane.syncBalances(21n);
      expect(result).toEqual({
        verseId: '21',
        treasuryChainId: null,
        written: true,
        superseded: false,
        failedTokens: [],
      });
      expect(world.ports.multicalls).toBe(0);
      // NULL keeps the row in reconcile's missing-treasury repair channel; a
      // zero here would look like a verified empty treasury forever.
      expect((await treasuryRow(pool, 21n))?.treasury_usd).toBeNull();
      expect((await treasuryRow(pool, 21n))?.treasury_assets).toEqual({});
    } finally {
      await world.pool.end();
    }
  });

  it('batch-syncs with one governor query per chain and one multicall per verse', async () => {
    const world = setupWorld({});
    try {
      world.ports.governor = { chainId: CHAIN_B, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 100n * 10n ** 18n);
      await seedRow(pool, { verseId: 7n, chainId: CHAIN_B, landed: [CHAIN_B] });
      await seedRow(pool, { verseId: 8n, chainId: CHAIN_B, landed: [CHAIN_B] });

      const results = await world.lane.syncBalancesBatch([7n, 8n], {
        retrySealedWithoutGovernor: true,
      });

      const expected = {
        treasuryChainId: CHAIN_B,
        written: true,
        superseded: false,
        failedTokens: [],
      };
      expect(results.get('7')).toEqual({ verseId: '7', ...expected });
      expect(results.get('8')).toEqual({ verseId: '8', ...expected });
      // One resolveGovernors call for the batch (only chain B has candidates),
      // not one per verse; balances are still one multicall each (the RPC floor).
      expect(world.ports.governorBatchCalls).toBe(1);
      expect(world.ports.multicalls).toBe(2);
      expect((await treasuryRow(pool, 7n))?.treasury_usd).toBe('100.000000');
      expect((await treasuryRow(pool, 8n))?.treasury_usd).toBe('100.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('scopes batch governor lookups to verses landed on each whitelisted chain', async () => {
    const world = setupWorld(
      {},
      {
        [CHAIN_A]: subsetWhitelist[CHAIN_A],
        [CHAIN_B]: subsetWhitelist[CHAIN_B],
        [CHAIN_C]: [],
      },
    );
    const recordedCalls: Array<{ chainId: number; verseIds: bigint[] }> = [];
    const baseResolveGovernors = world.ports.governors.resolveGovernors;
    world.ports.governors.resolveGovernors = async (chainId, verseIds, signal) => {
      recordedCalls.push({ chainId, verseIds: [...verseIds] });
      return baseResolveGovernors(chainId, verseIds, signal);
    };
    try {
      world.ports.governor = { chainId: CHAIN_B, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 50n * 10n ** 18n);
      await seedRow(pool, { verseId: 10n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedRow(pool, { verseId: 11n, chainId: CHAIN_B, landed: [CHAIN_B] });
      await seedRow(pool, { verseId: 12n, chainId: CHAIN_A, landed: [CHAIN_A, CHAIN_B] });
      await seedRow(pool, { verseId: 12n, chainId: CHAIN_B, landed: [CHAIN_A, CHAIN_B] });
      await seedRow(pool, { verseId: 14n, chainId: CHAIN_C, landed: [CHAIN_C, 999999] });

      // Verse 13 has no verse_metrics row; verse 14 only landed on empty/missing-whitelist chains.
      const results = await world.lane.syncBalancesBatch([12n, 10n, 12n, 13n, 11n, 14n], {
        retrySealedWithoutGovernor: true,
      });

      expect(recordedCalls).toEqual([
        { chainId: CHAIN_A, verseIds: [12n, 10n] },
        { chainId: CHAIN_B, verseIds: [12n, 11n] },
      ]);
      expect(results.get('10')).toMatchObject({ treasuryChainId: null, written: false });
      expect(results.get('11')).toMatchObject({ treasuryChainId: CHAIN_B, written: true });
      expect(results.get('12')).toMatchObject({ treasuryChainId: CHAIN_B, written: true });
      expect(results.get('13')).toMatchObject({ treasuryChainId: null, written: false });
      expect(results.get('14')).toMatchObject({ treasuryChainId: null, written: true });
      expect(world.ports.multicalls).toBe(2);
    } finally {
      await world.pool.end();
    }
  });

  it('preserves a stored snapshot when the governor briefly reads as absent', async () => {
    const world = setupWorld({});
    try {
      // Momentarily-null subgraph governor: the verse already has balances.
      await seedRow(pool, {
        verseId: 23n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UUSD: (7n * 10n ** 18n).toString() },
      });
      await pool.query(`UPDATE verse_totals SET treasury_usd = 7 WHERE verse_id = '23'::numeric`);

      const result = await world.lane.syncBalances(23n);
      expect(result).toEqual({
        verseId: '23',
        treasuryChainId: null,
        written: false,
        superseded: false,
        failedTokens: [],
      });
      expect((await treasuryRow(pool, 23n))?.treasury_assets).toEqual({
        UUSD: (7n * 10n ** 18n).toString(),
      });
      expect((await treasuryRow(pool, 23n))?.treasury_usd).toBe('7.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('preserves the stored snapshot when a whitelisted balance read fails', async () => {
    const world = setupWorld({});
    try {
      world.ports.governor = { chainId: CHAIN_A, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 7n * 10n ** 18n);
      world.ports.failures.add(USDC.toLowerCase());
      await seedRow(pool, {
        verseId: 31n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UUSD: (7n * 10n ** 18n).toString() },
      });

      const result = await world.lane.syncBalances(31n);
      expect(result).toEqual({
        verseId: '31',
        treasuryChainId: CHAIN_A,
        written: false,
        superseded: false,
        failedTokens: ['USDC'],
      });
      expect(world.ports.multicalls).toBe(1);
      const row = await treasuryRow(pool, 31n);
      expect(row?.treasury_assets).toEqual({ UUSD: (7n * 10n ** 18n).toString() });
      expect(row?.treasury_usd).toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('keeps a sealed verse retryable while the governor is not indexed yet', async () => {
    await seedRow(pool, { verseId: 31n, chainId: CHAIN_A, landed: [CHAIN_A], stage: 'locked' });
    const world = setupWorld({});
    try {
      // Dirty-drain path: no governor yet on a sealed verse -> retry, no write.
      expect(
        (await world.lane.syncBalances(31n, { retrySealedWithoutGovernor: true })).written,
      ).toBe(false);
      expect(world.ports.multicalls).toBe(0);
      expect(await treasuryRow(pool, 31n)).toEqual({ treasury_assets: {}, treasury_usd: null });

      // Backfill path (option off) keeps its terminal empty/NULL placeholder.
      expect((await world.lane.syncBalances(31n)).written).toBe(true);
      expect(await treasuryRow(pool, 31n)).toEqual({ treasury_assets: {}, treasury_usd: null });
    } finally {
      await world.pool.end();
    }
  });

  it('isolates a poison row in writeTreasuryBatch without aborting valid siblings', async () => {
    await seedRow(pool, { verseId: 41n, chainId: CHAIN_A, landed: [CHAIN_A] });
    await seedRow(pool, { verseId: 42n, chainId: CHAIN_A, landed: [CHAIN_A] });
    await seedRow(pool, { verseId: 43n, chainId: CHAIN_A, landed: [CHAIN_A] });
    const readAt = await readDatabaseNowPrecise(pool);

    const outcomes = await writeTreasuryBatch(pool, [
      { verseId: 41n, assets: { UUSD: '100' }, usd: '100', readAt },
      { verseId: 42n, assets: { UUSD: '200' }, usd: 'not-a-number', readAt },
      { verseId: 43n, assets: { UUSD: '300' }, usd: '300', readAt },
    ]);

    expect(outcomes.get('41')).toEqual({ written: true, superseded: false });
    expect(outcomes.get('42')).toEqual({ written: false, superseded: false });
    expect(outcomes.get('43')).toEqual({ written: true, superseded: false });
    expect(await treasuryRow(pool, 41n)).toEqual({
      treasury_assets: { UUSD: '100' },
      treasury_usd: '100.000000',
    });
    expect(await treasuryRow(pool, 42n)).toEqual({
      treasury_assets: {},
      treasury_usd: null,
    });
    expect(await treasuryRow(pool, 43n)).toEqual({
      treasury_assets: { UUSD: '300' },
      treasury_usd: '300.000000',
    });
  });
});

it('rejects a symbol whose decimals or price family disagree across chains', () => {
  expect(() =>
    createTreasuryLane({
      pool: new Pool({ connectionString: 'postgres://127.0.0.1:1/unused' }),
      whitelist: {
        421614: [
          { symbol: 'UUSD', address: UUSD, decimals: 18, priceFamily: 'uusd', chainId: 421614 },
        ],
        84532: [
          { symbol: 'UUSD', address: UUSD, decimals: 6, priceFamily: 'uusd', chainId: 84532 },
        ],
      },
      balances: { readBalances: async () => new Map() },
      governors: {
        resolveGovernor: async () => null,
        resolveGovernors: async () => ({ resolved: new Map(), failed: 0 }),
      },
      prices: () => ({}),
    }),
  ).toThrow(/disagrees across chains/);
});

describe('config/chains.json treasury whitelist validation', () => {
  function chainsDocument(whitelist: unknown[]): unknown {
    return {
      chains: {
        '421614': {
          chainId: 421614,
          name: 'Arbitrum Sepolia',
          environment: 'testnet',
          rpc: { public: ['https://rpc.example'] },
          subgraphUrl: '',
          contracts: {},
          treasuryWhitelist: whitelist,
        },
      },
    };
  }

  it('accepts a per-chain subset document', () => {
    const entries = parseChainsConfig(chainsDocument([UUSD_ENTRY, UETH_ENTRY, UBNB_ENTRY]));
    expect(entries).toHaveLength(1);
    expect(entries[0]?.treasuryWhitelist.map((entry) => entry.symbol)).toEqual([
      'UUSD',
      'UETH',
      'UBNB',
    ]);
    expect(entries[0]?.treasuryWhitelist.map((entry) => entry.priceFamily)).toEqual([
      'uusd',
      'native',
      'bnb',
    ]);
  });

  it('rejects a duplicate symbol on one chain', () => {
    expect(() => parseChainsConfig(chainsDocument([UUSD_ENTRY, UUSD_ENTRY]))).toThrow(ConfigError);
  });

  it('rejects a malformed address', () => {
    expect(() => parseChainsConfig(chainsDocument([{ ...UUSD_ENTRY, address: '0x1234' }]))).toThrow(
      ConfigError,
    );
  });

  it('rejects an unknown priceFamily', () => {
    expect(() =>
      parseChainsConfig(chainsDocument([{ ...UUSD_ENTRY, priceFamily: 'usd' }])),
    ).toThrow(ConfigError);
  });

  it('rejects a family that would substitute another asset feed', () => {
    expect(() =>
      parseChainsConfig(chainsDocument([{ ...UBNB_ENTRY, priceFamily: 'native' }])),
    ).toThrow(ConfigError);
  });

  it('rejects non-integer decimals', () => {
    expect(() => parseChainsConfig(chainsDocument([{ ...UUSD_ENTRY, decimals: 18.5 }]))).toThrow(
      ConfigError,
    );
  });
});

import type { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';

import { createViemChainReader } from '../../src/airdrop/chain.ts';
import {
  AirdropConfigError,
  loadAirdropConfig,
  loadAirdropPolicyConfig,
} from '../../src/airdrop/config.ts';
import { loadConfig } from '../../src/config.ts';
import type { DirtyRow, DirtyStore } from '../../src/ingest/dirty.ts';
import { fillHourGap } from '../../src/lanes/rollup/fill.ts';
import type { RollupRoundContext } from '../../src/lanes/rollup/types.ts';
import { syncBalancesBatch } from '../../src/lanes/treasury/sync.ts';
import type { TreasuryLaneConfig, TreasuryLaneDeps } from '../../src/lanes/treasury/types.ts';
import { writeTreasuryBatch, type TreasuryWriteItem } from '../../src/lanes/treasury/valuation.ts';
import type { UsdSnapshotReader } from '../../src/prices/usd-snapshot.ts';
import { createGraphGovernorReader } from '../../src/runtime.ts';
import { seed } from '../../src/seed.ts';
import { startWorker } from '../../src/worker.ts';
import { drainTreasuryDirty } from '../../src/worker/runtime.ts';
import {
  API_TOKEN,
  BASE_CREDIT,
  BASE_DISTRIBUTOR,
  ETH_CREDIT,
  ETH_DISTRIBUTOR,
} from '../helpers/airdrop-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';
import { FakeIndexer, createGate, makeBaseDeps, silentLogger } from '../helpers/worker-fixtures.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

afterEach(() => {
  vi.unstubAllGlobals();
});

function claimEnv(
  extra: Record<string, string | undefined> = {},
): Record<string, string | undefined> {
  return {
    AIRDROP_ENVIRONMENT: 'testnet',
    AIRDROP_API_TOKEN: API_TOKEN,
    AIRDROP_APP_DOMAIN: 'airdrop-testnet.outrun.local',
    AIRDROP_ETHEREUM_DISTRIBUTOR: ETH_DISTRIBUTOR,
    AIRDROP_ETHEREUM_CREDIT: ETH_CREDIT,
    AIRDROP_BASE_DISTRIBUTOR: BASE_DISTRIBUTOR,
    AIRDROP_BASE_CREDIT: BASE_CREDIT,
    AIRDROP_ETHEREUM_START_BLOCK: '100',
    AIRDROP_BASE_START_BLOCK: '200',
    ...extra,
  };
}

describe('finding repro: D06 blank signer address env', () => {
  it('does not turn a whitespace AIRDROP_SIGNER_EVM_ADDRESS into the invalid expected address 0x', () => {
    const config = loadAirdropConfig(claimEnv({ AIRDROP_SIGNER_EVM_ADDRESS: '   ' }));
    expect(config.expectedEvmSignerAddress).toBeUndefined();
  });
});

describe('finding repro: D09 airdrop-reconcile skips chain RPC URL validation', () => {
  it('rejects an http chain RPC URL in production when building the claim policy config', () => {
    const env = claimEnv({
      NODE_ENV: 'production',
      AIRDROP_ETHEREUM_RPC: 'http://rpc.internal',
    });
    expect(() => loadAirdropPolicyConfig(env)).toThrow(AirdropConfigError);
  });
});

describe('finding repro: D14 non-array eth_getLogs result is treated as empty logs', () => {
  it('rejects a malformed non-array eth_getLogs result instead of returning []', async () => {
    vi.stubGlobal('fetch', async (_input: unknown, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body)) as { id: number };
      return new Response(JSON.stringify({ jsonrpc: '2.0', id: body.id, result: null }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    });
    const reader = createViemChainReader({
      chainId: 11155111,
      rpcUrl: 'https://rpc.example',
      distributor: ETH_DISTRIBUTOR,
      credit: ETH_CREDIT,
      finalityConfirmations: 12,
      rpcRetryCount: 0,
    });
    await expect(
      reader.getLogs({
        fromBlock: 1n,
        toBlock: 2n,
        address: ETH_DISTRIBUTOR,
        topics: [],
      }),
    ).rejects.toThrow();
  });
});

describe('finding repro: D30 fillHourGap swallows a database cursor read error', () => {
  it('aborts the round when the hour-bucket cursor read fails with a database error', async () => {
    const pool = {
      query: vi.fn(async (text: string) => {
        if (text.includes('FROM hour_bucket_state')) {
          throw Object.assign(new Error('canceling statement due to statement timeout'), {
            code: '57014',
          });
        }
        throw new Error(`unexpected query: ${text}`);
      }),
    } as unknown as Pool;
    const ctx = {
      deps: {
        config: { chains: [1] },
        pool,
        reader: { fetchHourBuckets: async () => [] },
      },
      log: { error: () => {}, warn: () => {} },
      pacer: { pace: async () => {} },
    } as unknown as RollupRoundContext;

    await expect(fillHourGap(ctx, 10n, 0n)).rejects.toThrow('statement timeout');
  });
});

describe('finding repro: D39 writeTreasuryBatch swallows a connection error in per-row fallback', () => {
  it('rethrows a non-row error hit while falling back to one-row writes', async () => {
    const items: TreasuryWriteItem[] = [
      { verseId: 1n, assets: {}, usd: null, readAt: '2026-01-01T00:00:00Z' },
      { verseId: 2n, assets: {}, usd: null, readAt: '2026-01-01T00:00:00Z' },
    ];
    const pool = {
      query: vi.fn(async (text: string) => {
        if (text.includes('WITH input AS')) {
          throw Object.assign(new Error('invalid input syntax'), { code: '22P02' });
        }
        if (text.includes('WITH settle AS')) {
          throw Object.assign(new Error('connection terminated unexpectedly'), {
            code: 'ECONNRESET',
          });
        }
        throw new Error(`unexpected query: ${text}`);
      }),
    } as unknown as Pool;

    await expect(writeTreasuryBatch(pool, items)).rejects.toThrow('connection terminated');
  });
});

describe('finding repro: D02 solana voucher rows are not filtered by poolId', () => {
  it('filters the binding query by the configured pool id', async () => {
    const queries: { text: string; params: unknown[] }[] = [];
    const db = {
      query: async (text: string, params: unknown[]) => {
        queries.push({ text, params });
        return { rows: [] };
      },
    };
    const store = await import('../../src/airdrop/store.ts');
    await store.listSolanaVoucherRowsForEvm(
      db as never,
      'testnet',
      '0x0000000000000000000000000000000000000001' as never,
      7n,
    );
    const query = queries[0]!;
    const where = query.text.split('WHERE')[1] ?? '';
    expect(where).toMatch(/pool_id\s*=\s*\$3/);
    expect(query.params[2]).toBe('7');
  });
});

describe('finding repro: D24 malformed governor Graph response is treated as null', () => {
  function stubGovernorResponse(payload: unknown): void {
    vi.stubGlobal(
      'fetch',
      async () =>
        new Response(JSON.stringify(payload), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        }),
    );
  }
  function reader() {
    return createGraphGovernorReader({
      subgraphUrls: { 421614: 'https://graph.example' },
      graphRequestTimeoutMs: 1000,
    });
  }

  it('rejects missing data and missing governor keys but keeps an absent verse as null', async () => {
    stubGovernorResponse({ data: {} });
    await expect(reader().resolveGovernor(421614, 7n)).rejects.toThrow();

    stubGovernorResponse({ data: { verse: {} } });
    await expect(reader().resolveGovernor(421614, 7n)).rejects.toThrow();

    stubGovernorResponse({ data: { verse: { governor: 7 } } });
    await expect(reader().resolveGovernor(421614, 7n)).rejects.toThrow();

    stubGovernorResponse({ data: { verse: null } });
    await expect(reader().resolveGovernor(421614, 7n)).resolves.toBeNull();
  });

  it('counts malformed batch shapes and rows as failed', async () => {
    stubGovernorResponse({ data: {} });
    expect((await reader().resolveGovernors(421614, [7n])).failed).toBe(1);

    stubGovernorResponse({ data: null });
    expect((await reader().resolveGovernors(421614, [7n])).failed).toBe(1);

    stubGovernorResponse({ data: { verses: 'nope' } });
    expect((await reader().resolveGovernors(421614, [7n])).failed).toBe(1);

    stubGovernorResponse({ data: { verses: [{ verseId: '7' }] } });
    expect((await reader().resolveGovernors(421614, [7n])).failed).toBe(1);

    stubGovernorResponse({ data: { verses: [{ verseId: 7, governor: null }] } });
    expect((await reader().resolveGovernors(421614, [7n])).failed).toBe(1);
  });
});

describe('finding repro: D38 syncBalancesBatch does not pass the shutdown signal to resolveGovernors', () => {
  it('passes deps.signal to governors.resolveGovernors', async () => {
    const controller = new AbortController();
    let seen: AbortSignal | undefined;
    const deps = {
      pool: {
        query: async () => ({
          rows: [
            {
              verse_id: '7',
              chain_id: 421614,
              stage: 'locked',
              landed_chain_ids: [421614],
              treasury_assets: null,
            },
          ],
        }),
      },
      whitelist: { 421614: [{ address: '0x0000000000000000000000000000000000000001' }] },
      balances: { readBalances: async () => new Map() },
      governors: {
        resolveGovernor: async () => null,
        resolveGovernors: async (
          _chainId: number,
          _ids: readonly bigint[],
          signal?: AbortSignal,
        ) => {
          seen = signal;
          return { resolved: new Map(), failed: 1, failure: 'test' };
        },
      },
      prices: () => ({}),
      signal: controller.signal,
    } as unknown as TreasuryLaneDeps;
    const config = { log: { warn: () => {}, error: () => {} } } as unknown as TreasuryLaneConfig;

    await expect(syncBalancesBatch(deps, config, [7n])).rejects.toThrow();
    expect(seen).toBe(controller.signal);
  });
});

describe('finding repro: D44 seed totals scans real verses', () => {
  const getPool = useDbSuite(['verse_metrics', 'verse_totals']);

  it('does not write synthetic totals for an existing real verse inside the seed range', async () => {
    if (!databaseUrl) return;
    const pool = getPool();
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage) VALUES ('1', 421614, 'genesis')`,
    );
    const result = await seed(pool, { synthetic: 1, chains: [421614] });
    expect(result.inserted).toBe(0);
    expect(result.totalsInserted).toBe(0);
    const totals = await pool.query(`SELECT 1 FROM verse_totals WHERE verse_id = '1'`);
    expect(totals.rowCount).toBe(0);
  });

  it('does not inject synthetic rows for other chains of an existing real verse', async () => {
    if (!databaseUrl) return;
    const pool = getPool();
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage) VALUES ('1', 421614, 'genesis')`,
    );
    await seed(pool, { synthetic: 3, chains: [421614, 84532, 11155111] });
    const rows = await pool.query<{ chain_id: number }>(
      `SELECT chain_id FROM verse_metrics WHERE verse_id = '1' ORDER BY chain_id`,
    );
    expect(rows.rows.map((row) => row.chain_id)).toEqual([421614]);
    const totals = await pool.query(`SELECT 1 FROM verse_totals WHERE verse_id = '1'`);
    expect(totals.rowCount).toBe(0);
  });
});

describe('finding repro: D25 drainTreasuryDirty treats an abort as a batch failure', () => {
  function dirtyStore(row: DirtyRow) {
    return {
      takeDirty: vi.fn(async (_lane: string, _limit: number) => [row]),
      markDirtyFailed: vi.fn(async () => {}),
      clearDirty: vi.fn(async () => {}),
    };
  }
  const row: DirtyRow = {
    chainId: 421614,
    verseId: 1n,
    lane: 'treasury',
    attempts: 0,
    nextAttemptAt: new Date(0),
    lastError: null,
  };
  const pool = {
    query: vi.fn(async () => ({ rows: [{ now: '2026-01-01T00:00:00.000000Z' }] })),
  } as unknown as Pool;

  it('leaves the rows untouched when the shutdown aborts a rejecting sync', async () => {
    const controller = new AbortController();
    const dirty = dirtyStore(row);
    const lane = {
      syncBalancesBatch: vi.fn(async () => {
        controller.abort();
        throw controller.signal.reason;
      }),
    };
    await expect(
      drainTreasuryDirty(
        pool,
        lane,
        dirty as unknown as DirtyStore,
        silentLogger,
        1000,
        controller.signal,
      ),
    ).rejects.toMatchObject({ name: 'AbortError' });
    expect(dirty.markDirtyFailed).not.toHaveBeenCalled();
  });

  it('leaves the rows untouched when the shutdown aborts a resolving sync', async () => {
    const controller = new AbortController();
    const dirty = dirtyStore(row);
    const lane = {
      syncBalancesBatch: vi.fn(async () => {
        controller.abort();
        return new Map();
      }),
    };
    await expect(
      drainTreasuryDirty(
        pool,
        lane,
        dirty as unknown as DirtyStore,
        silentLogger,
        1000,
        controller.signal,
      ),
    ).rejects.toMatchObject({ name: 'AbortError' });
    expect(dirty.markDirtyFailed).not.toHaveBeenCalled();
  });
});

describe.skipIf(!databaseUrl)(
  'finding repro: D27 stop during startReadyLanes does not start lanes',
  () => {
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
    let pool: Pool;
    let indexer: FakeIndexer;
    let config: ReturnType<typeof loadConfig>;

    beforeAll(async () => {
      pool = getPool();
      indexer = await FakeIndexer.start();
      config = loadConfig({
        DATABASE_URL: databaseUrl,
        RECOMPUTE_TOKEN: 'worker-test-token',
        SUBGRAPH_URL_421614: indexer.url,
        SUBGRAPH_URL_84532: indexer.url,
        SUBGRAPH_URL_11155111: indexer.url,
      });
    });

    it('starts no lanes when stop lands while the USD snapshot is priming', async () => {
      const gate = createGate();
      let entered: () => void = () => {};
      const enteredPromise = new Promise<void>((resolve) => {
        entered = resolve;
      });
      const snapshot = {
        async read() {
          entered();
          await gate.promise;
        },
        ageSeconds: () => null,
      } as unknown as UsdSnapshotReader;
      const worker = startWorker(makeBaseDeps({ config, pool }, { usdSnapshot: snapshot }));
      try {
        const starting = worker.start();
        await enteredPromise;
        await worker.stop();
        gate.release();
        const status = await starting;
        expect(status.started).toBe(false);
        expect(Object.values(status.lanes).map((lane) => lane.runs)).toEqual([0, 0, 0, 0, 0, 0]);
      } finally {
        gate.release();
        await worker.stop();
        await indexer.close();
      }
    }, 15_000);
  },
);

import { readFileSync } from 'node:fs';

import type { Pool } from 'pg';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { createViemChainReader } from '../../src/claim/chain.ts';
import {
  ClaimConfigError,
  loadClaimConfig,
  loadClaimPolicyConfig,
} from '../../src/claim/config.ts';
import { fillHourGap } from '../../src/lanes/rollup/fill.ts';
import type { RollupRoundContext } from '../../src/lanes/rollup/types.ts';
import { syncBalancesBatch } from '../../src/lanes/treasury/sync.ts';
import type { TreasuryLaneConfig, TreasuryLaneDeps } from '../../src/lanes/treasury/types.ts';
import { writeTreasuryBatch, type TreasuryWriteItem } from '../../src/lanes/treasury/valuation.ts';
import { createGraphGovernorReader } from '../../src/runtime.ts';
import { seed } from '../../src/seed.ts';
import {
  API_TOKEN,
  BASE_CREDIT,
  BASE_DISTRIBUTOR,
  ETH_CREDIT,
  ETH_DISTRIBUTOR,
} from '../helpers/claim-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const workerRuntimeSource = readFileSync(
  new URL('../../src/worker/runtime.ts', import.meta.url),
  'utf8',
);

afterEach(() => {
  vi.unstubAllGlobals();
});

function claimEnv(
  extra: Record<string, string | undefined> = {},
): Record<string, string | undefined> {
  return {
    CLAIM_ENVIRONMENT: 'testnet',
    CLAIM_API_TOKEN: API_TOKEN,
    CLAIM_APP_DOMAIN: 'airdrop-testnet.outrun.local',
    CLAIM_ETHEREUM_DISTRIBUTOR: ETH_DISTRIBUTOR,
    CLAIM_ETHEREUM_CREDIT: ETH_CREDIT,
    CLAIM_BASE_DISTRIBUTOR: BASE_DISTRIBUTOR,
    CLAIM_BASE_CREDIT: BASE_CREDIT,
    CLAIM_ETHEREUM_START_BLOCK: '100',
    CLAIM_BASE_START_BLOCK: '200',
    ...extra,
  };
}

describe('finding repro: D06 blank signer address env', () => {
  it('does not turn a whitespace CLAIM_SIGNER_EVM_ADDRESS into the invalid expected address 0x', () => {
    const config = loadClaimConfig(claimEnv({ CLAIM_SIGNER_EVM_ADDRESS: '   ' }));
    expect(config.expectedEvmSignerAddress).toBeUndefined();
  });
});

describe('finding repro: D09 claim-reconcile skips chain RPC URL validation', () => {
  it('rejects an http chain RPC URL in production when building the claim policy config', () => {
    const env = claimEnv({
      NODE_ENV: 'production',
      CLAIM_ETHEREUM_RPC: 'http://rpc.internal',
    });
    expect(() => loadClaimPolicyConfig(env)).toThrow(ClaimConfigError);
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
    const sql: string[] = [];
    const db = {
      query: async (text: string) => {
        sql.push(text);
        return { rows: [] };
      },
    };
    const store = await import('../../src/claim/store.ts');
    await store.listSolanaVoucherRowsForEvm(
      db as never,
      'testnet',
      '0x0000000000000000000000000000000000000001' as never,
    );
    const where = (sql[0] ?? '').split('WHERE')[1] ?? '';
    expect(where).toMatch(/pool_id\s*=/);
  });
});

describe('finding repro: D24 malformed governor Graph response is treated as null', () => {
  it('rejects a governor response without data instead of silently resolving null', async () => {
    vi.stubGlobal(
      'fetch',
      async () =>
        new Response(JSON.stringify({ data: {} }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        }),
    );
    const reader = createGraphGovernorReader({
      subgraphUrls: { 421614: 'https://graph.example' },
      graphRequestTimeoutMs: 1000,
    });
    await expect(reader.resolveGovernor(421614, 7n)).rejects.toThrow();
  });

  it('counts a page without verses as failed', async () => {
    vi.stubGlobal(
      'fetch',
      async () =>
        new Response(JSON.stringify({ data: {} }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        }),
    );
    const reader = createGraphGovernorReader({
      subgraphUrls: { 421614: 'https://graph.example' },
      graphRequestTimeoutMs: 1000,
    });
    const result = await reader.resolveGovernors(421614, [7n]);
    expect(result.failed).toBe(1);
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
  it('does not write synthetic verse_totals for an existing verse outside the seeded set', async () => {
    if (!databaseUrl) return;
    const pool = getPool();
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage) VALUES ('999999', 421614, 'genesis')`,
    );
    await seed(pool, { synthetic: 1, chains: [421614] });
    const rows = await pool.query(`SELECT 1 FROM verse_totals WHERE verse_id = '999999'`);
    expect(rows.rowCount).toBe(0);
  });
});

describe('finding repro: D25 drainTreasuryDirty treats an abort as a batch failure', () => {
  it('checks signal.aborted before marking rows failed in the drain catch', () => {
    const start = workerRuntimeSource.indexOf('async function drainTreasuryDirty');
    const end = workerRuntimeSource.indexOf('\n}', start);
    const drain = workerRuntimeSource.slice(start, end);
    expect(drain).toMatch(/catch \(error\) \{\s*if \(signal\?\.aborted\) throw error;/);
  });
});

describe('finding repro: D27 startReadyLanes has no post-await started check', () => {
  it('re-checks runtime.started after await server.start before mounting the server', () => {
    const start = workerRuntimeSource.indexOf('async function startReadyLanes');
    const end = workerRuntimeSource.indexOf('function scheduleReadinessRetry', start);
    const block = workerRuntimeSource.slice(start, end);
    expect(block).toMatch(/await server\.start\([\s\S]{0,600}runtime\.started/);
  });
});

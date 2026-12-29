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
import { writeTreasuryBatch, type TreasuryWriteItem } from '../../src/lanes/treasury/valuation.ts';
import {
  API_TOKEN,
  BASE_CREDIT,
  BASE_DISTRIBUTOR,
  ETH_CREDIT,
  ETH_DISTRIBUTOR,
} from '../helpers/claim-fixtures.ts';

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

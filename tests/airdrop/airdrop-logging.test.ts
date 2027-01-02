import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

import type { Pool } from 'pg';
import type { Logger } from 'pino';
import type { Hex } from 'viem';
import { describe, expect, it } from 'vitest';

import { createAirdropService } from '../../src/airdrop/service.ts';
import { createUnavailableSigner } from '../../src/airdrop/signer.ts';
import {
  ETH_CREDIT,
  ETH_DISTRIBUTOR,
  FIXTURE_EVM_0,
  buildChains,
  buildConfig,
  merkleClaimedLog,
} from '../helpers/airdrop-fixtures.ts';

const ETHER = 10n ** 18n;

function fakeLog(): Logger & {
  warnings: Array<Record<string, unknown>>;
  errors: Array<Record<string, unknown>>;
} {
  const warnings: Array<Record<string, unknown>> = [];
  const errors: Array<Record<string, unknown>> = [];
  return {
    warnings,
    errors,
    warn: (object: Record<string, unknown>) => {
      warnings.push(object);
    },
    info: () => {},
    error: (object: Record<string, unknown>) => {
      errors.push(object);
    },
  } as unknown as Logger & {
    warnings: Array<Record<string, unknown>>;
    errors: Array<Record<string, unknown>>;
  };
}

function fakeReconcilePool(options: { insertError?: Error } = {}): Pool {
  const snapshotRow = {
    id: 1,
    environment: 'testnet',
    campaign_id: '1',
    solana_pool_id: '1',
    snapshot_utc: '2026-01-01T00:00:00.000Z',
    manifest_sha256: 'a'.repeat(64),
    review_sha256: null,
    merkle_root: `0x${'00'.repeat(32)}`,
    evm_leaf_count: 1,
    evm_total_wei: '160000000000000000000',
    solana_count: 1,
    solana_total_wei: '25000000000000000000',
    source_dir: '/tmp/snapshot',
    allocation_sha256: null,
    active: true,
    approved_by: null,
    approval_ref: null,
    approved_at: null,
    created_at: '2026-01-01T00:00:00.000Z',
  };
  const allocationRow = {
    environment: 'testnet',
    campaign_id: '1',
    account: FIXTURE_EVM_0,
    amount_usd: '10',
    amount_wei: (10n * ETHER).toString(),
    tier: 'T1',
    primary_chain: 'ethereum',
    protocols: [],
    proof: [],
    leaf_hash: `0x${'11'.repeat(32)}`,
  };
  const query = async (sql: string) => {
    if (sql.includes('FROM airdrop_snapshot') && sql.includes('active = true')) {
      return { rows: [snapshotRow], rowCount: 1 };
    }
    if (sql.includes('FROM airdrop_sync_state')) return { rows: [], rowCount: 0 };
    if (sql.includes('FROM airdrop_evm_allocation')) return { rows: [allocationRow], rowCount: 1 };
    if (sql.includes('FROM airdrop_record')) return { rows: [], rowCount: 0 };
    if (sql.includes('FROM voucher_record')) return { rows: [], rowCount: 0 };
    if (sql.includes('INSERT INTO airdrop_record')) {
      if (options.insertError !== undefined) throw options.insertError;
      return {
        rows: [
          {
            environment: 'testnet',
            campaign_id: '1',
            account: FIXTURE_EVM_0,
            chain_id: 11155111,
            amount_wei: (10n * ETHER).toString(),
            tx_hash: `0x${'aa'.repeat(32)}`,
            block_number: '80',
            block_hash: `0x${'bb'.repeat(32)}`,
            log_index: 0,
            claimed_at: '2026-01-01T00:00:00.000Z',
            orphaned_at: null,
          },
        ],
        rowCount: 1,
      };
    }
    if (sql.includes('INSERT INTO airdrop_finalized_checkpoint')) {
      return { rows: [{ block_number: '100' }], rowCount: 1 };
    }
    if (sql.includes('INSERT INTO airdrop_sync_state')) return { rows: [], rowCount: 0 };
    if (
      sql === 'BEGIN' ||
      sql === 'COMMIT' ||
      sql === 'ROLLBACK' ||
      sql.includes('pg_advisory_xact_lock')
    ) {
      return { rows: [], rowCount: 0 };
    }
    throw new Error(`unexpected query: ${sql}`);
  };
  const client = {
    query,
    release() {},
  };
  const pool = {
    query,
    async connect() {
      return client;
    },
  };
  return pool as unknown as Pool;
}

function serviceFor(pool: Pool, reader: ReturnType<typeof buildChains>['ethereum'], log: Logger) {
  const config = buildConfig(
    ETH_DISTRIBUTOR,
    ETH_CREDIT,
    {},
    { base: { enabled: false, tracked: false } },
  );
  return createAirdropService({
    config,
    pool,
    evmSigner: createUnavailableSigner('x'),
    voucherSigner: createUnavailableSigner('x'),
    readers: new Map([[11155111, reader]]),
    nowSeconds: () => 1_800_000_000,
    logger: log,
  });
}

function addMerkleLog(
  reader: ReturnType<typeof buildChains>['ethereum'],
  txHash: Hex = `0x${'aa'.repeat(32)}` as Hex,
): void {
  reader.addLog(
    merkleClaimedLog({
      campaignId: 1n,
      credit: ETH_CREDIT,
      account: FIXTURE_EVM_0,
      amountWei: 10n * ETHER,
      blockNumber: 80n,
      txHash,
    }),
  );
  reader.setClaimed(1n, FIXTURE_EVM_0, 10n * ETHER);
  reader.finalizedBlock = 100n;
}

describe('claim reconciliation logging', () => {
  it('redacts RPC errors from getLogs', async () => {
    const log = fakeLog();
    const chains = buildChains(ETH_DISTRIBUTOR, ETH_CREDIT);
    const reader = chains.ethereum;
    reader.setError(
      'getLogs',
      new Error('rpc down https://rpc.example/secretkey1234567890?apikey=topsecret'),
    );
    const service = serviceFor(fakeReconcilePool(), reader, log);
    await expect(service.reconcile()).rejects.toMatchObject({
      code: 'RPC_UNAVAILABLE',
      message: 'reconcile RPC read failed',
    });
    expect(log.warnings).toHaveLength(1);
    const logged = String(log.warnings[0]?.error);
    expect(logged).toBe('reconcile RPC read failed');
    expect(logged).not.toContain('secretkey1234567890');
    expect(logged).not.toContain('topsecret');
    expect(JSON.stringify(log.warnings)).not.toContain('rpc.example');
    expect(JSON.stringify(log)).not.toContain('rpc.example');
  });

  it('redacts RPC errors from readClaimed through callRpc', async () => {
    const log = fakeLog();
    const chains = buildChains(ETH_DISTRIBUTOR, ETH_CREDIT);
    const reader = chains.ethereum;
    addMerkleLog(reader);
    reader.setError(
      'readClaimed',
      new Error('read failed https://rpc.example/secretkey1234567890?apikey=topsecret'),
    );
    const service = serviceFor(fakeReconcilePool(), reader, log);
    await expect(service.reconcile()).rejects.toMatchObject({
      code: 'RPC_UNAVAILABLE',
      message: 'reconcile RPC read failed',
    });
    expect(String(log.warnings[0]?.error)).toBe('reconcile RPC read failed');
  });

  it('distinguishes database failures from RPC failures while redacting logs', async () => {
    const log = fakeLog();
    const chains = buildChains(ETH_DISTRIBUTOR, ETH_CREDIT);
    const reader = chains.ethereum;
    addMerkleLog(reader);
    const dbError = new Error(
      'insert failed https://db.example/secretkey1234567890?apikey=topsecret',
    );
    const service = serviceFor(fakeReconcilePool({ insertError: dbError }), reader, log);
    await expect(service.reconcile()).rejects.toBe(dbError);
    expect(log.warnings).toHaveLength(1);
    expect(String(log.warnings[0]?.error)).toContain('insert failed');
    expect(String(log.warnings[0]?.error)).not.toContain('secretkey1234567890');
    expect(String(log.warnings[0]?.error)).not.toContain('topsecret');
    expect(String(log.warnings[0]?.error)).toContain('https://db.example');
  });

  it('keeps airdrop source logging free of raw error.message access', () => {
    const sourceRoot = fileURLToPath(new URL('../../src', import.meta.url));
    const files = [
      ...readdirSync(join(sourceRoot, 'airdrop')).map((name) => join(sourceRoot, 'airdrop', name)),
      join(sourceRoot, 'airdrop-api.ts'),
      join(sourceRoot, 'airdrop-reconcile.ts'),
    ].filter((path) => path.endsWith('.ts'));
    for (const file of files) {
      const text = readFileSync(file, 'utf8');
      expect(text, file).not.toMatch(/error:\s*error\.message/);
      expect(text, file).not.toMatch(/error:\s*String\(error\)/);
      expect(text, file).not.toMatch(/error:\s*error instanceof Error \? error\.message/);
    }
    const serviceSource = readFileSync(join(sourceRoot, 'airdrop', 'service.ts'), 'utf8');
    expect(serviceSource).toContain('errorMessageOf(error)');
    const serverSource = readFileSync(join(sourceRoot, 'airdrop', 'server.ts'), 'utf8');
    expect(serverSource).toContain('errorMessageOf(error)');
    const apiSource = readFileSync(join(sourceRoot, 'airdrop-api.ts'), 'utf8');
    expect(apiSource).toContain('errorMessageOf(error)');
  });
});

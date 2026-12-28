import type { Hex } from 'viem';
import { describe, expect, it } from 'vitest';

import { buildBindingMessage } from '../../src/claim/auth.ts';
import { ClaimError } from '../../src/claim/errors.ts';
import { voucherIdFor } from '../../src/claim/merkle.ts';
import { acquireChainLease, activateSnapshot } from '../../src/claim/store.ts';
import { useDbSuite } from '../helpers/db-suite.ts';
import {
  CLAIM_TABLES,
  ETHER,
  FIXTURE_EVM_0,
  FIXTURE_SOLANA,
  NOW,
  cleanupDir,
  createHarness,
  createProductionSnapshotDir,
  deferred,
  fixtureAccount,
  randomNonce,
  signBindingMessage,
  signChainIntent,
  signVoucherIntent,
  solanaSigningKey,
  type Harness,
} from '../helpers/claim-fixtures.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitFor(predicate: () => boolean, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('timed out waiting for condition');
    await sleep(5);
  }
}

describe.skipIf(!databaseUrl)('claim concurrency barriers', () => {
  const getPool = useDbSuite(CLAIM_TABLES);

  function merkleRequest(
    harness: Harness,
    input: { nonce?: Hex; deadline?: number; targetChainId?: number } = {},
  ) {
    const account = fixtureAccount(0);
    const nonce = input.nonce ?? randomNonce();
    const deadline = input.deadline ?? NOW + 300;
    const targetChainId = input.targetChainId ?? 11155111;
    return {
      nonce,
      deadline,
      build: async () => ({
        campaignId: '1',
        account: FIXTURE_EVM_0,
        targetChainId,
        appDomain: harness.config.appDomain,
        environment: 'testnet',
        nonce,
        deadline,
        signature: await signChainIntent(account, {
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          campaignId: 1n,
          targetChainId,
          nonce,
          deadline,
        }),
      }),
    };
  }

  async function bindRequest(harness: Harness) {
    const evmAccount = fixtureAccount(0);
    const evmAddress = evmAccount.address.toLowerCase() as `0x${string}`;
    const key = solanaSigningKey();
    const nonce = randomNonce();
    const deadline = NOW + 300;
    const message = buildBindingMessage({
      appDomain: harness.config.appDomain,
      environment: 'testnet',
      poolId: 1n,
      solanaAddress: FIXTURE_SOLANA,
      evmAddress,
      targetChainId: 11155111,
      nonce,
      deadline,
    });
    const sigs = await signBindingMessage(evmAccount, key.privateKey, message);
    return {
      body: {
        poolId: '1',
        solanaAddress: FIXTURE_SOLANA,
        evmAddress,
        targetChainId: 11155111,
        appDomain: harness.config.appDomain,
        environment: 'testnet',
        nonce,
        deadline,
        ...sigs,
      },
    };
  }

  async function voucherRequest(harness: Harness, voucherId: Hex) {
    const account = fixtureAccount(0);
    const nonce = randomNonce();
    const deadline = NOW + 300;
    return {
      body: {
        poolId: '1',
        voucherId,
        account: FIXTURE_EVM_0,
        targetChainId: 11155111,
        appDomain: harness.config.appDomain,
        environment: 'testnet',
        nonce,
        deadline,
        signature: await signVoucherIntent(account, {
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          poolId: 1n,
          voucherId,
          targetChainId: 11155111,
          nonce,
          deadline,
        }),
      },
    };
  }

  it('returns SNAPSHOT_NOT_ACTIVE for all authorization writes while activation holds the row lock', async () => {
    const pool = getPool();
    const harness = await createHarness(pool, { seed: false });
    const dir = createProductionSnapshotDir();
    try {
      const imported = await harness.service.importSnapshot(dir, 'production');
      expect(imported.active).toBe(false);
      const client = await pool.connect();
      try {
        await client.query('BEGIN');
        await client.query(
          `SELECT * FROM claim_snapshot
           WHERE environment = 'testnet' AND campaign_id = 1
           FOR UPDATE`,
        );
        const merkle = await merkleRequest(harness);
        await expect(harness.service.authorizeMerkle(await merkle.build())).rejects.toMatchObject({
          code: 'SNAPSHOT_NOT_ACTIVE',
          status: 503,
        });
        const bind = await bindRequest(harness);
        await expect(harness.service.bindSolana(bind.body)).rejects.toMatchObject({
          code: 'SNAPSHOT_NOT_ACTIVE',
          status: 503,
        });
        const voucherId = voucherIdFor(
          1n,
          `0x${solanaSigningKey().rawPublic.toString('hex')}` as Hex,
        );
        const voucher = await voucherRequest(harness, voucherId);
        await expect(harness.service.authorizeVoucher(voucher.body)).rejects.toMatchObject({
          code: 'SNAPSHOT_NOT_ACTIVE',
          status: 503,
        });
        const counts = await pool.query<{
          locks: string;
          intents: string;
          bindings: string;
          vouchers: string;
        }>(
          `SELECT
             (SELECT count(*)::text FROM claim_chain_lock) AS locks,
             (SELECT count(*)::text FROM claim_intent) AS intents,
             (SELECT count(*)::text FROM solana_binding) AS bindings,
             (SELECT count(*)::text FROM voucher_record) AS vouchers`,
        );
        expect(counts.rows[0]).toEqual({ locks: '0', intents: '0', bindings: '0', vouchers: '0' });
      } finally {
        await client.query('ROLLBACK').catch(() => {});
        client.release();
      }
      const activated = await activateSnapshot(pool, {
        environment: 'testnet',
        campaignId: 1n,
        snapshotId: imported.snapshotId,
        approvedBy: 'ops',
        approvalRef: 'ref',
      });
      expect(activated.active).toBe(true);
    } finally {
      cleanupDir(dir);
    }
  });

  it('allows activation while a merkle authorization waits on RPC and commits once', async () => {
    const pool = getPool();
    const harness = await createHarness(pool, { startupCacheMs: 60_000 });
    await harness.service.validateStartup();
    const gate = deferred<void>();
    harness.chains.ethereum.setGate('readClaimed', gate.promise);
    const merkle = await merkleRequest(harness);
    const body = await merkle.build();
    const authorization = harness.service.authorizeMerkle(body);
    await waitFor(() => harness.chains.ethereum.count('readClaimed') >= 1);
    const acted = await activateSnapshot(pool, {
      environment: 'testnet',
      campaignId: 1n,
      approvedBy: 'ops',
      approvalRef: 'ref',
    });
    expect(acted.approvedBy).toBe('fixture-seed');
    gate.resolve();
    const authorized = await authorization;
    expect(authorized.authorization.mode).toBe('merkle_signer');
    const lockCount = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM claim_chain_lock',
    );
    expect(lockCount.rows[0]?.count).toBe('1');
    const snapshot = await pool.query<{ active: boolean; approved_by: string }>(
      'SELECT active, approved_by FROM claim_snapshot WHERE environment = $1',
      ['testnet'],
    );
    expect(snapshot.rows[0]).toEqual({ active: true, approved_by: 'fixture-seed' });
  });

  it('allows activation while a Solana binding waits on RPC and keeps the binding after commit', async () => {
    const pool = getPool();
    const harness = await createHarness(pool, { startupCacheMs: 60_000 });
    await harness.service.validateStartup();
    harness.chains.ethereum.resetCounts();
    const gate = deferred<void>();
    harness.chains.ethereum.setGate('readVoucherPool', gate.promise);
    const bind = await bindRequest(harness);
    const binding = harness.service.bindSolana(bind.body);
    await waitFor(() => harness.chains.ethereum.count('readVoucherPool') >= 1);
    const acted = await activateSnapshot(pool, {
      environment: 'testnet',
      campaignId: 1n,
      approvedBy: 'ops',
      approvalRef: 'ref',
    });
    expect(acted.approvedBy).toBe('fixture-seed');
    gate.resolve();
    const bound = await binding;
    expect(bound.binding.evmAddress).toBe(FIXTURE_EVM_0);
    const bindings = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM solana_binding',
    );
    expect(bindings.rows[0]?.count).toBe('1');
    const intents = await pool.query<{ count: string }>(
      `SELECT count(*)::text AS count FROM claim_intent WHERE action = 'solana_bind'`,
    );
    expect(intents.rows[0]?.count).toBe('1');
  });

  it('allows activation while a voucher authorization waits on RPC and commits once', async () => {
    const pool = getPool();
    const harness = await createHarness(pool, { startupCacheMs: 60_000 });
    await harness.service.validateStartup();
    const bind = await bindRequest(harness);
    const bound = await harness.service.bindSolana(bind.body);
    harness.chains.ethereum.resetCounts();
    const gate = deferred<void>();
    harness.chains.ethereum.setGate('readUsedVoucher', gate.promise);
    const voucher = await voucherRequest(harness, bound.binding.voucherId);
    const authorization = harness.service.authorizeVoucher(voucher.body);
    await waitFor(() => harness.chains.ethereum.count('readUsedVoucher') >= 1);
    const acted = await activateSnapshot(pool, {
      environment: 'testnet',
      campaignId: 1n,
      approvedBy: 'ops',
      approvalRef: 'ref',
    });
    expect(acted.approvedBy).toBe('fixture-seed');
    gate.resolve();
    const authorized = await authorization;
    expect(authorized.authorization.mode).toBe('voucher');
    const authCount = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM claim_authorization',
    );
    expect(authCount.rows[0]?.count).toBe('1');
    const voucherIntents = await pool.query<{ count: string }>(
      `SELECT count(*)::text AS count FROM claim_intent WHERE action = 'voucher_authorize'`,
    );
    expect(voucherIntents.rows[0]?.count).toBe('1');
  });

  it('rejects activation after waiting behind an inactive-snapshot writer that records claim state', async () => {
    const pool = getPool();
    const harness = await createHarness(pool, { seed: false });
    const dir = createProductionSnapshotDir();
    try {
      await harness.service.importSnapshot(dir, 'production');
      const inserts = [
        `INSERT INTO claim_chain_lock (environment, campaign_id, account, target_chain_id)
         VALUES ('testnet', '1', '0x00000000000000000000000000000000000000aa', 11155111)`,
        `INSERT INTO solana_binding (environment, pool_id, solana_pubkey, evm_address, base58_address)
         VALUES ('testnet', '1', decode('${'00'.repeat(32)}', 'hex'), '0x00000000000000000000000000000000000000aa', 'addr')`,
        `INSERT INTO voucher_record (environment, pool_id, voucher_id, evm_address, solana_pubkey, amount_wei, tx_hash, block_number)
         VALUES ('testnet', '1', '0x01', '0x00000000000000000000000000000000000000aa', decode('${'00'.repeat(32)}', 'hex'), 1, '0xtx', 1)`,
      ];
      for (const insert of inserts) {
        await pool.query(`TRUNCATE ${CLAIM_TABLES.join(', ')}`);
        await harness.service.importSnapshot(dir, 'production');
        const client = await pool.connect();
        try {
          await client.query('BEGIN');
          await client.query(
            `SELECT * FROM claim_snapshot
             WHERE environment = 'testnet' AND campaign_id = 1
             FOR UPDATE`,
          );
          await client.query(insert);
          let settled = false;
          const activation = activateSnapshot(pool, {
            environment: 'testnet',
            campaignId: 1n,
            approvedBy: 'ops',
            approvalRef: 'ref',
          }).then(
            (row) => {
              settled = true;
              return row;
            },
            (error: unknown) => {
              settled = true;
              throw error;
            },
          );
          await sleep(25);
          expect(settled).toBe(false);
          await client.query('COMMIT');
          await expect(activation).rejects.toMatchObject({
            code: 'INVALID_REQUEST',
            status: 409,
          });
        } finally {
          await client.query('ROLLBACK').catch(() => {});
          client.release();
        }
        const snapshot = await pool.query<{ active: boolean }>(
          'SELECT active FROM claim_snapshot WHERE environment = $1',
          ['testnet'],
        );
        expect(snapshot.rows[0]?.active).toBe(false);
      }
    } finally {
      cleanupDir(dir);
    }
  });

  it('serializes concurrent cross-chain lock races with CHAIN_LOCK_CONFLICT', async () => {
    const pool = getPool();
    const harness = await createHarness(pool);
    const first = await merkleRequest(harness, { targetChainId: 11155111 });
    const second = await merkleRequest(harness, { targetChainId: 84532 });
    const outcomes = await Promise.allSettled([
      harness.service.authorizeMerkle(await first.build()),
      harness.service.authorizeMerkle(await second.build()),
    ]);
    const fulfilled = outcomes.filter((outcome) => outcome.status === 'fulfilled');
    const rejected = outcomes.filter((outcome) => outcome.status === 'rejected');
    expect(fulfilled).toHaveLength(1);
    expect(rejected).toHaveLength(1);
    const reason = (rejected[0] as PromiseRejectedResult).reason;
    expect(reason).toBeInstanceOf(ClaimError);
    expect((reason as ClaimError).code).toBe('CHAIN_LOCK_CONFLICT');
    expect([11155111, 84532]).toContain((reason as ClaimError).details.lockedChainId);
    const locks = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM claim_chain_lock',
    );
    expect(locks.rows[0]?.count).toBe('1');
    const authorizations = await pool.query<{ count: string }>(
      'SELECT count(*)::text AS count FROM claim_authorization',
    );
    expect(authorizations.rows[0]?.count).toBe('1');
    expect(ETHER).toBe(10n ** 18n);
  });

  it('atomically rejects a competing chain lease without overwriting the active lease', async () => {
    const pool = getPool();
    const first = await pool.connect();
    const second = await pool.connect();
    try {
      await first.query('BEGIN');
      const acquired = await acquireChainLease(first, {
        environment: 'testnet',
        campaignId: 1n,
        account: FIXTURE_EVM_0,
        targetChainId: 11155111,
        nonce: randomNonce(),
        deadline: NOW + 300,
        nowSeconds: NOW,
      });
      expect(acquired.ok).toBe(true);
      if (!acquired.ok) throw new Error('expected first lease');

      await second.query('BEGIN');
      const competitor = acquireChainLease(second, {
        environment: 'testnet',
        campaignId: 1n,
        account: FIXTURE_EVM_0,
        targetChainId: 84532,
        nonce: randomNonce(),
        deadline: NOW + 400,
        nowSeconds: NOW,
      });
      await sleep(25);
      await first.query('COMMIT');
      const result = await competitor;
      expect(result.ok).toBe(false);
      if (result.ok) throw new Error('competing lease unexpectedly won');
      expect(result.existing.targetChainId).toBe(11155111);
      await second.query('COMMIT');

      await second.query('BEGIN');
      const sameChain = await acquireChainLease(second, {
        environment: 'testnet',
        campaignId: 1n,
        account: FIXTURE_EVM_0,
        targetChainId: 11155111,
        nonce: acquired.lease.nonce,
        deadline: NOW + 400,
        nowSeconds: NOW,
      });
      expect(sameChain.ok).toBe(false);
      await second.query('COMMIT');

      const { rows } = await pool.query<{ target_chain_id: number; nonce: string }>(
        `SELECT target_chain_id, nonce FROM claim_chain_lease
         WHERE environment = 'testnet' AND campaign_id = 1 AND account = $1`,
        [FIXTURE_EVM_0],
      );
      expect(rows[0]).toEqual({
        target_chain_id: 11155111,
        nonce: acquired.lease.nonce,
      });
    } finally {
      await first.query('ROLLBACK').catch(() => {});
      await second.query('ROLLBACK').catch(() => {});
      first.release();
      second.release();
    }
  });
});

import type { Pool, PoolClient } from 'pg';
import type { Hex } from 'viem';
import { generatePrivateKey, privateKeyToAccount } from 'viem/accounts';
import { describe, expect, it, vi } from 'vitest';

import type { ChainLog } from '../../src/airdrop/chain.ts';
import type { AirdropConfig } from '../../src/airdrop/config.ts';
import { voucherIdFor } from '../../src/airdrop/merkle.ts';
import {
  createAirdropService,
  type AirdropService,
  type VerifiedRateLimitSubject,
} from '../../src/airdrop/service.ts';
import { createLocalSigner, createUnavailableSigner } from '../../src/airdrop/signer.ts';
import { createAirdropServer } from '../../src/airdrop/server.ts';
import { findAirdropRecord, findVoucherRecord } from '../../src/airdrop/store.ts';
import { useDbSuite } from '../helpers/db-suite.ts';
import {
  API_TOKEN,
  BASE_CREDIT,
  BASE_DISTRIBUTOR,
  CLAIM_TABLES,
  ETHER,
  ETH_CREDIT,
  ETH_DISTRIBUTOR,
  EVM_TOTAL,
  FIXTURE_GLOBAL,
  FIXTURE_EVM_0,
  FIXTURE_EVM_1,
  FIXTURE_EVM_2,
  FIXTURE_SOLANA,
  NOW,
  SOLANA_TOTAL,
  buildChains,
  buildConfig,
  buildBindingMessage,
  buildSolanaLookupRequest,
  cleanupDir,
  createHarness,
  createProductionSnapshotDir,
  deferred,
  encodeBase58,
  fixtureAccount,
  merkleClaimedLog,
  randomNonce,
  signAccountLookup,
  signBindingMessage,
  signChainIntent,
  signVoucherIntent,
  solanaSigningKey,
  solanaSigningKeyForSeed,
  voucherClaimedLog,
  type Harness,
} from '../helpers/airdrop-fixtures.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const ZERO_ADDRESS = '0x0000000000000000000000000000000000000000' as const;

async function withMutationGuardsDisabled(
  pool: Pool,
  run: (client: PoolClient) => Promise<void>,
): Promise<void> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query('SET LOCAL session_replication_role = replica');
    await run(client);
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

function merkleLog(
  account: Hex,
  amountWei: bigint,
  txHash: Hex,
  blockNumber = 90n,
  overrides: Partial<Parameters<typeof merkleClaimedLog>[0]> = {},
): ChainLog {
  return merkleClaimedLog({
    campaignId: 1n,
    credit: ETH_CREDIT,
    account: account as `0x${string}`,
    amountWei,
    blockNumber,
    txHash,
    ...overrides,
  });
}

function voucherLog(
  account: Hex,
  amountWei: bigint,
  txHash: Hex,
  voucherId: Hex,
  blockNumber = 95n,
  overrides: Partial<Parameters<typeof voucherClaimedLog>[0]> = {},
): ChainLog {
  return voucherClaimedLog({
    poolId: 1n,
    voucherId,
    credit: ETH_CREDIT,
    account: account as `0x${string}`,
    amountWei,
    blockNumber,
    txHash,
    ...overrides,
  });
}

async function merkleRequestBody(
  harness: Harness,
  input: {
    accountIndex?: 0 | 1 | 2;
    targetChainId?: number;
    nonce?: Hex;
    deadline?: number;
    campaignId?: bigint;
    appDomain?: string;
    environment?: string;
  } = {},
) {
  const account = fixtureAccount(input.accountIndex ?? 0);
  const nonce = input.nonce ?? randomNonce();
  const deadline = input.deadline ?? NOW + 300;
  const targetChainId = input.targetChainId ?? 11155111;
  const appDomain = input.appDomain ?? harness.config.appDomain;
  const environment = input.environment ?? 'testnet';
  const signature = await signChainIntent(account, {
    appDomain,
    environment,
    campaignId: input.campaignId ?? 1n,
    targetChainId,
    nonce,
    deadline,
  });
  return {
    campaignId: (input.campaignId ?? 1n).toString(),
    account: account.address.toLowerCase(),
    targetChainId,
    appDomain,
    environment,
    nonce,
    deadline,
    signature,
  };
}

async function authorizeMerkleFor(
  harness: Harness,
  input: Parameters<typeof merkleRequestBody>[1] = {},
) {
  return await harness.service.authorizeMerkle(await merkleRequestBody(harness, input));
}

async function bindRequestFor(
  harness: Harness,
  input: {
    accountIndex?: 0 | 1 | 2;
    solanaAddress?: string;
    solanaSeedHex?: string;
    evmAddress?: string;
    nonce?: Hex;
    deadline?: number;
    targetChainId?: number;
    appDomain?: string;
    environment?: string;
  } = {},
) {
  const account = fixtureAccount(input.accountIndex ?? 0);
  const evmAddress = (input.evmAddress ?? account.address.toLowerCase()) as `0x${string}`;
  const nonce = input.nonce ?? randomNonce();
  const deadline = input.deadline ?? NOW + 300;
  const targetChainId = input.targetChainId ?? 11155111;
  const appDomain = input.appDomain ?? harness.config.appDomain;
  const environment = input.environment ?? 'testnet';
  const solanaKey = input.solanaSeedHex
    ? solanaSigningKeyForSeed(input.solanaSeedHex)
    : solanaSigningKey();
  const solanaAddress = input.solanaAddress ?? FIXTURE_SOLANA;
  const message = buildBindingMessage({
    appDomain,
    environment,
    poolId: 1n,
    solanaAddress,
    evmAddress,
    targetChainId,
    nonce,
    deadline,
  });
  const sigs = await signBindingMessage(account, solanaKey.privateKey, message);
  return {
    body: {
      poolId: '1',
      solanaAddress,
      evmAddress,
      targetChainId,
      appDomain,
      environment,
      nonce,
      deadline,
      ...sigs,
    },
  };
}

async function voucherRequestBody(
  harness: Harness,
  voucherId: Hex,
  input: {
    accountIndex?: 0 | 1 | 2;
    account?: string;
    nonce?: Hex;
    deadline?: number;
    poolId?: bigint;
    targetChainId?: number;
    voucherIdOverride?: Hex;
    appDomain?: string;
    environment?: string;
  } = {},
) {
  const account = fixtureAccount(input.accountIndex ?? 0);
  const accountAddress = input.account ?? account.address.toLowerCase();
  const nonce = input.nonce ?? randomNonce();
  const deadline = input.deadline ?? NOW + 300;
  const poolId = input.poolId ?? 1n;
  const targetChainId = input.targetChainId ?? 11155111;
  const appDomain = input.appDomain ?? harness.config.appDomain;
  const environment = input.environment ?? 'testnet';
  const signature = await signVoucherIntent(account, {
    appDomain,
    environment,
    poolId,
    voucherId: input.voucherIdOverride ?? voucherId,
    targetChainId,
    nonce,
    deadline,
  });
  return {
    poolId: poolId.toString(),
    voucherId,
    account: accountAddress,
    targetChainId,
    appDomain,
    environment,
    nonce,
    deadline,
    signature,
  };
}

async function bindFixtureVoucher(harness: Harness): Promise<Hex> {
  const { body } = await bindRequestFor(harness);
  const bound = await harness.service.bindSolana(body);
  return bound.binding.voucherId;
}

async function insertLock(
  pool: Pool,
  account: string,
  targetChainId: number,
  campaignId = '1',
): Promise<void> {
  await pool.query(
    `INSERT INTO airdrop_chain_lock (environment, campaign_id, account, target_chain_id)
     VALUES ('testnet', $1::numeric, $2, $3)`,
    [campaignId, account.toLowerCase(), targetChainId],
  );
}

const TEST_RATE_LIMIT = {
  windowMs: 60_000,
  globalMax: 1000,
  perAddressMax: 2,
  perSolanaMax: 2,
};

async function withClaimHttp(
  service: AirdropService,
  config: AirdropConfig,
  run: (baseUrl: string) => Promise<void>,
): Promise<void> {
  const server = createAirdropServer({ service, config });
  const port = await server.start(0, '127.0.0.1');
  try {
    await run(`http://127.0.0.1:${port}`);
  } finally {
    await server.close();
  }
}

async function postClaim(baseUrl: string, path: string, body: unknown): Promise<Response> {
  return await fetch(`${baseUrl}${path}`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      authorization: `Bearer ${API_TOKEN}`,
    },
    body: JSON.stringify(body),
  });
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe.skipIf(!databaseUrl)('claim service', () => {
  const getPool = useDbSuite(CLAIM_TABLES);

  describe('account views and reason codes', () => {
    it('reports SNAPSHOT_NOT_ACTIVE, invalid addresses and eligibility not found', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, { seed: false });
      await expect(harness.service.getAccount('not-an-address')).rejects.toMatchObject({
        code: 'INVALID_REQUEST',
        status: 400,
      });
      const inactive = await harness.service.getAccount(FIXTURE_EVM_0);
      expect(inactive).toMatchObject({
        eligible: false,
        claimable: false,
        reasonCode: 'SNAPSHOT_NOT_ACTIVE',
        allocation: null,
        lock: null,
        claimed: { status: 'unclaimed', chainId: null, txHash: null },
      });
      expect('solanaVouchers' in inactive).toBe(false);
      expect(inactive.snapshotUtc).toBeNull();

      await harness.service.seedFixture(FIXTURE_GLOBAL);
      const eligible = await harness.service.getAccount(FIXTURE_EVM_0);
      expect(eligible).toMatchObject({
        eligible: true,
        claimable: true,
        reasonCode: null,
        defaultTargetChainId: 11155111,
      });
      expect(eligible.allocation).toMatchObject({
        amountUsd: '10',
        amountWei: (10n * ETHER).toString(),
        primaryChain: 'ethereum',
      });
      const unknown = await harness.service.getAccount(
        '0x0000000000000000000000000000000000000099',
      );
      expect(unknown).toMatchObject({
        eligible: false,
        claimable: false,
        reasonCode: 'ELIGIBILITY_NOT_FOUND',
        allocation: null,
      });
      const account1 = await harness.service.getAccount(FIXTURE_EVM_1);
      expect(account1.defaultTargetChainId).toBe(11155111);
      const account2 = await harness.service.getAccount(FIXTURE_EVM_2);
      expect(account2.defaultTargetChainId).toBe(84532);
    });

    it('reports claimed state from DB records and on-chain reads', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      await insertLock(pool, FIXTURE_EVM_0, 11155111);
      await pool.query(
        `INSERT INTO airdrop_record (environment, campaign_id, account, chain_id, amount_wei, tx_hash, block_number)
         VALUES ('testnet', '1', $1, 11155111, $2, $3, 90)`,
        [FIXTURE_EVM_0, (10n * ETHER).toString(), `0x${'aa'.repeat(32)}`],
      );
      const fromDb = await harness.service.getAccount(FIXTURE_EVM_0);
      expect(fromDb.claimed).toEqual({
        status: 'claimed',
        chainId: 11155111,
        txHash: `0x${'aa'.repeat(32)}`,
      });
      expect(fromDb.reasonCode).toBe('ALREADY_CLAIMED');

      // Fresh second account claimed on a tracked chain read.
      const other = await createHarness(pool);
      other.chains.base.setClaimed(1n, FIXTURE_EVM_1, 10n * ETHER);
      const onChain = await other.service.getAccount(FIXTURE_EVM_1);
      expect(onChain.claimed).toEqual({ status: 'claimed', chainId: 84532, txHash: null });
      expect(onChain.reasonCode).toBe('ALREADY_CLAIMED');

      other.chains.base.setError('readClaimed', new Error('rpc down'));
      const rpcDown = await other.service.getAccount(FIXTURE_EVM_1);
      expect(rpcDown.claimed).toEqual({ status: 'unclaimed', chainId: null, txHash: null });
      expect(rpcDown.reasonCode).toBe('RPC_UNAVAILABLE');
    });

    it('reports signer, campaign status, config and chain availability reasons', async () => {
      const pool = getPool();
      const disabled = await createHarness(pool, {
        configOverrides: { signingEnabled: false },
      });
      expect((await disabled.service.getAccount(FIXTURE_EVM_0)).reasonCode).toBe(
        'SIGNER_UNAVAILABLE',
      );

      const paused = await createHarness(pool);
      paused.chains.ethereum.campaign!.paused = true;
      expect((await paused.service.getAccount(FIXTURE_EVM_0)).reasonCode).toBe('CAMPAIGN_PAUSED');

      const distPaused = await createHarness(pool);
      distPaused.chains.ethereum.distributorPaused = true;
      expect((await distPaused.service.getAccount(FIXTURE_EVM_0)).reasonCode).toBe(
        'CAMPAIGN_PAUSED',
      );

      const notStarted = await createHarness(pool, {
        chainOverrides: { ethereum: { startTime: NOW + 100 } },
      });
      notStarted.chains.ethereum.campaign!.startTime = NOW + 100;
      notStarted.chains.ethereum.voucherPool!.startTime = NOW + 100;
      expect((await notStarted.service.getAccount(FIXTURE_EVM_0)).reasonCode).toBe(
        'CAMPAIGN_NOT_STARTED',
      );

      const ended = await createHarness(pool, {
        chainOverrides: { ethereum: { endTime: NOW - 1 } },
      });
      ended.chains.ethereum.campaign!.endTime = NOW - 1;
      ended.chains.ethereum.voucherPool!.endTime = NOW - 1;
      expect((await ended.service.getAccount(FIXTURE_EVM_0)).reasonCode).toBe('CAMPAIGN_ENDED');

      const mismatch = await createHarness(pool);
      mismatch.chains.ethereum.campaign!.credit = BASE_CREDIT;
      expect((await mismatch.service.getAccount(FIXTURE_EVM_0)).reasonCode).toBe('CONFIG_MISMATCH');

      const missingCampaign = await createHarness(pool);
      missingCampaign.chains.ethereum.campaign = null;
      expect((await missingCampaign.service.getAccount(FIXTURE_EVM_0)).reasonCode).toBe(
        'CONFIG_MISMATCH',
      );

      const rpcFail = await createHarness(pool);
      rpcFail.chains.ethereum.failReads = true;
      expect((await rpcFail.service.getAccount(FIXTURE_EVM_0)).reasonCode).toBe('RPC_UNAVAILABLE');

      const capExhausted = await createHarness(pool);
      capExhausted.chains.ethereum.campaign!.minted = EVM_TOTAL;
      expect((await capExhausted.service.getAccount(FIXTURE_EVM_0)).reasonCode).toBe(
        'NO_ACTIVE_CHAIN',
      );

      const noChains = await createHarness(pool, {
        chainOverrides: {
          ethereum: { enabled: false, tracked: true },
          base: { enabled: false, tracked: true },
        },
      });
      expect((await noChains.service.getAccount(FIXTURE_EVM_0)).reasonCode).toBe('NO_ACTIVE_CHAIN');

      const lockedDisabled = await createHarness(pool, {
        chainOverrides: { base: { enabled: false, tracked: true } },
      });
      await insertLock(pool, FIXTURE_EVM_0, 84532);
      expect((await lockedDisabled.service.getAccount(FIXTURE_EVM_0)).reasonCode).toBe(
        'LOCKED_CHAIN_DISABLED',
      );

      const baseHarness = await createHarness(pool, { seed: false });
      const signerFailureService = createAirdropService({
        config: baseHarness.config,
        pool,
        evmSigner: createUnavailableSigner('down'),
        voucherSigner: baseHarness.voucherSigner,
        readers: new Map([
          [11155111, baseHarness.chains.ethereum],
          [84532, baseHarness.chains.base],
        ]),
        nowSeconds: () => NOW,
      });
      await signerFailureService.seedFixture(FIXTURE_GLOBAL);
      expect((await signerFailureService.getAccount(FIXTURE_EVM_0)).reasonCode).toBe(
        'SIGNER_UNAVAILABLE',
      );
    });

    it('keeps account read surfaces aligned with startup signing readiness', async () => {
      const pool = getPool();

      const expectedMismatch = await createHarness(pool, {
        configOverrides: { expectedEvmSignerAddress: ETH_CREDIT },
      });
      expect(await expectedMismatch.service.getAccount(FIXTURE_EVM_0)).toMatchObject({
        eligible: true,
        claimable: false,
        reasonCode: 'CONFIG_MISMATCH',
      });

      const sharedKey = generatePrivateKey();
      const sharedSigner = createLocalSigner({
        privateKey: sharedKey,
        environment: 'testnet',
        nodeEnv: 'test',
      });
      const equalSigners = await createHarness(pool, {
        evmSigner: sharedSigner,
        voucherSigner: sharedSigner,
      });
      expect(await equalSigners.service.getAccount(FIXTURE_EVM_0)).toMatchObject({
        eligible: true,
        claimable: false,
        reasonCode: 'CONFIG_MISMATCH',
      });

      const maxClaimMismatch = await createHarness(pool);
      maxClaimMismatch.chains.ethereum.voucherPool!.maxClaimAmount = 1n;
      expect(await maxClaimMismatch.service.getAccount(FIXTURE_EVM_0)).toMatchObject({
        eligible: true,
        claimable: false,
        reasonCode: 'CONFIG_MISMATCH',
      });

      const poolCapMismatch = await createHarness(pool);
      poolCapMismatch.chains.ethereum.voucherPool!.cap = 1n;
      expect(await poolCapMismatch.service.getAccount(FIXTURE_EVM_0)).toMatchObject({
        eligible: true,
        claimable: false,
        reasonCode: 'CONFIG_MISMATCH',
      });

      const otherChainMissing = await createHarness(pool);
      otherChainMissing.chains.base.campaign = null;
      expect(await otherChainMissing.service.getAccount(FIXTURE_EVM_0)).toMatchObject({
        eligible: true,
        claimable: false,
        reasonCode: 'CONFIG_MISMATCH',
      });
    });

    it('reports missing readers as RPC_UNAVAILABLE during account reads', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, { seed: false });
      const config = buildConfig(
        await harness.evmSigner.getAddress(),
        await harness.voucherSigner.getAddress(),
      );
      const chains = buildChains(
        await harness.evmSigner.getAddress(),
        await harness.voucherSigner.getAddress(),
      );
      const service = createAirdropService({
        config,
        pool,
        evmSigner: harness.evmSigner,
        voucherSigner: harness.voucherSigner,
        readers: new Map([[11155111, chains.ethereum]]),
        nowSeconds: () => NOW,
      });
      await service.seedFixture(FIXTURE_GLOBAL);
      const account = await service.getAccount(FIXTURE_EVM_0);
      expect(account.reasonCode).toBe('RPC_UNAVAILABLE');
      const claimConfig = await service.getConfig();
      expect(claimConfig.claimChains.find((chain) => chain.chainId === 84532)?.status).toBe(
        'unavailable',
      );
      expect(claimConfig.claimChains.find((chain) => chain.chainId === 11155111)?.status).toBe(
        'active',
      );
    });
  });

  describe('getConfig and validateStartup', () => {
    it('returns enabled chains, voucher status and deduplicates paused reads', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, {
        chainOverrides: { base: { enabled: false, tracked: true } },
      });
      harness.chains.ethereum.resetCounts();
      harness.chains.base.resetCounts();
      const config = await harness.service.getConfig();
      expect(config.claimChains.map((chain) => chain.chainId)).toEqual([11155111]);
      expect(config.campaignStatus).toBe('active');
      expect(config.solana).toMatchObject({
        enabled: true,
        wallet: 'phantom',
        status: 'active',
        claimChainId: 11155111,
        poolId: '1',
        capWei: SOLANA_TOTAL.toString(),
      });
      expect(harness.chains.ethereum.count('readDistributorPaused')).toBe(1);
      expect(harness.chains.ethereum.count('readCampaign')).toBe(1);
      expect(harness.chains.ethereum.count('readVoucherPool')).toBe(1);
      expect(harness.chains.base.count('readCampaign')).toBe(0);

      const paused = await createHarness(pool);
      paused.chains.ethereum.campaign!.paused = true;
      paused.chains.ethereum.distributorPaused = true;
      paused.chains.base.campaign!.paused = true;
      const pausedConfig = await paused.service.getConfig();
      expect(pausedConfig.campaignStatus).toBe('paused');
      expect(pausedConfig.claimChains[0]?.status).toBe('paused');
      expect(pausedConfig.solana.status).toBe('paused');

      const notStarted = await createHarness(pool, {
        chainOverrides: { ethereum: { startTime: NOW + 100 } },
      });
      expect((await notStarted.service.getConfig()).claimChains[0]?.status).toBe('not_started');

      const ended = await createHarness(pool, {
        chainOverrides: { ethereum: { endTime: NOW - 1 } },
      });
      expect((await ended.service.getConfig()).claimChains[0]?.status).toBe('ended');

      const unavailable = await createHarness(pool);
      unavailable.chains.ethereum.failReads = true;
      const degraded = await unavailable.service.getConfig();
      expect(degraded.claimChains[0]?.status).toBe('unavailable');
      expect(degraded.solana.status).toBe('unavailable');
      expect(degraded.campaignStatus).toBe('active');

      const disabledVoucher = await createHarness(pool, {
        chainOverrides: { ethereum: { enabled: false, tracked: true } },
      });
      disabledVoucher.chains.ethereum.resetCounts();
      const disabledConfig = await disabledVoucher.service.getConfig();
      expect(disabledConfig.claimChains.map((chain) => chain.chainId)).toEqual([84532]);
      expect(disabledConfig.solana).toMatchObject({
        enabled: false,
        status: 'unavailable',
        claimChainId: null,
        capWei: '0',
      });
      expect(disabledVoucher.chains.ethereum.count('readVoucherPool')).toBe(0);
      expect(disabledVoucher.chains.ethereum.count('readDistributorPaused')).toBe(0);

      const noVoucher = await createHarness(pool, {
        chainOverrides: { ethereum: { voucherPool: undefined } },
      });
      const noVoucherConfig = await noVoucher.service.getConfig();
      expect(noVoucherConfig.solana.enabled).toBe(false);
      expect(noVoucherConfig.claimChains).toHaveLength(2);
    });

    it('times out a hung paused read and degrades to unavailable', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, { configStatusTimeoutMs: 25 });
      harness.chains.ethereum.setHang('readDistributorPaused', true);
      const started = Date.now();
      const config = await harness.service.getConfig();
      expect(Date.now() - started).toBeLessThan(1000);
      expect(config.claimChains.find((chain) => chain.chainId === 11155111)?.status).toBe(
        'unavailable',
      );
      expect(config.solana.status).toBe('unavailable');
      expect(config.claimChains.find((chain) => chain.chainId === 84532)?.status).toBe('active');
    });

    it('coalesces concurrent getConfig reads when cache is enabled and disabled', async () => {
      const pool = getPool();
      const waitForCondition = async (predicate: () => boolean): Promise<void> => {
        const deadline = Date.now() + 3000;
        while (!predicate()) {
          if (Date.now() > deadline) throw new Error('timed out waiting for RPC');
          await new Promise((resolve) => setTimeout(resolve, 2));
        }
      };

      const cached = await createHarness(pool, { startupCacheMs: 60_000 });
      const cachedGate = deferred<void>();
      cached.chains.ethereum.setGate('readDistributorPaused', cachedGate.promise);
      cached.chains.base.setGate('readDistributorPaused', cachedGate.promise);
      const cachedCalls = Array.from({ length: 5 }, () => cached.service.getConfig());
      await waitForCondition(
        () =>
          cached.chains.ethereum.count('readDistributorPaused') === 1 &&
          cached.chains.base.count('readDistributorPaused') === 1,
      );
      cachedGate.resolve();
      const cachedResults = await Promise.all(cachedCalls);
      for (const result of cachedResults) expect(result).toEqual(cachedResults[0]);
      expect(cached.chains.ethereum.count('readCampaign')).toBe(1);
      expect(cached.chains.ethereum.count('readVoucherPool')).toBe(1);
      expect(cached.chains.ethereum.count('readDistributorPaused')).toBe(1);
      expect(cached.chains.base.count('readCampaign')).toBe(1);
      expect(cached.chains.base.count('readDistributorPaused')).toBe(1);

      await cached.service.getConfig();
      expect(cached.chains.ethereum.count('readCampaign')).toBe(1);
      expect(cached.chains.base.count('readCampaign')).toBe(1);

      const uncached = await createHarness(pool, { startupCacheMs: 0 });
      const uncachedGate = deferred<void>();
      uncached.chains.ethereum.setGate('readDistributorPaused', uncachedGate.promise);
      uncached.chains.base.setGate('readDistributorPaused', uncachedGate.promise);
      const uncachedCalls = Array.from({ length: 5 }, () => uncached.service.getConfig());
      await waitForCondition(
        () =>
          uncached.chains.ethereum.count('readDistributorPaused') === 1 &&
          uncached.chains.base.count('readDistributorPaused') === 1,
      );
      uncachedGate.resolve();
      const uncachedResults = await Promise.all(uncachedCalls);
      for (const result of uncachedResults) expect(result).toEqual(uncachedResults[0]);
      expect(uncached.chains.ethereum.count('readCampaign')).toBe(1);
      expect(uncached.chains.ethereum.count('readVoucherPool')).toBe(1);
      expect(uncached.chains.ethereum.count('readDistributorPaused')).toBe(1);
      expect(uncached.chains.base.count('readCampaign')).toBe(1);
      expect(uncached.chains.base.count('readDistributorPaused')).toBe(1);

      await uncached.service.getConfig();
      expect(uncached.chains.ethereum.count('readCampaign')).toBe(2);
      expect(uncached.chains.ethereum.count('readVoucherPool')).toBe(2);
      expect(uncached.chains.ethereum.count('readDistributorPaused')).toBe(2);
      expect(uncached.chains.base.count('readCampaign')).toBe(2);
      expect(uncached.chains.base.count('readDistributorPaused')).toBe(2);
    });

    it('prevents invalidated in-flight getConfig reads from overwriting cache and forces fresh reads', async () => {
      const pool = getPool();
      const waitForCondition = async (predicate: () => boolean): Promise<void> => {
        const deadline = Date.now() + 3000;
        while (!predicate()) {
          if (Date.now() > deadline) throw new Error('timed out waiting for RPC');
          await new Promise((resolve) => setTimeout(resolve, 2));
        }
      };

      const harness = await createHarness(pool, { startupCacheMs: 60_000 });
      const staleGate = deferred<void>();
      harness.chains.ethereum.setGate('readCampaign', staleGate.promise);
      const staleCall = harness.service.getConfig();
      await waitForCondition(
        () =>
          harness.chains.ethereum.count('readCampaign') === 1 &&
          harness.chains.ethereum.count('readDistributorPaused') === 1 &&
          harness.chains.ethereum.count('readVoucherPool') === 1,
      );

      await harness.service.activateSnapshot({ approvedBy: 'ops', approvalRef: 'ref-1' });
      harness.chains.ethereum.distributorPaused = true;
      harness.chains.ethereum.setGate('readCampaign', null);

      const freshCall = await harness.service.getConfig();
      expect(freshCall.claimChains.find((chain) => chain.chainId === 11155111)?.status).toBe(
        'paused',
      );
      expect(freshCall.solana.status).toBe('paused');
      expect(harness.chains.ethereum.count('readCampaign')).toBe(2);

      staleGate.resolve();
      const staleResult = await staleCall;
      expect(staleResult.claimChains.find((chain) => chain.chainId === 11155111)?.status).toBe(
        'active',
      );

      const afterStale = await harness.service.getConfig();
      expect(afterStale.claimChains.find((chain) => chain.chainId === 11155111)?.status).toBe(
        'paused',
      );
      expect(harness.chains.ethereum.count('readCampaign')).toBe(2);

      const secondGate = deferred<void>();
      await harness.service.activateSnapshot({ approvedBy: 'ops', approvalRef: 'ref-2' });
      harness.chains.ethereum.distributorPaused = false;
      harness.chains.ethereum.setGate('readCampaign', secondGate.promise);
      const orphanedCall = harness.service.getConfig();
      await waitForCondition(
        () =>
          harness.chains.ethereum.count('readCampaign') === 3 &&
          harness.chains.ethereum.count('readDistributorPaused') === 3,
      );

      await harness.service.activateSnapshot({ approvedBy: 'ops', approvalRef: 'ref-3' });
      harness.chains.ethereum.distributorPaused = true;
      harness.chains.ethereum.setGate('readCampaign', null);
      secondGate.resolve();
      const orphanedResult = await orphanedCall;
      expect(orphanedResult.claimChains.find((chain) => chain.chainId === 11155111)?.status).toBe(
        'active',
      );

      const reloaded = await harness.service.getConfig();
      expect(reloaded.claimChains.find((chain) => chain.chainId === 11155111)?.status).toBe(
        'paused',
      );
      expect(harness.chains.ethereum.count('readCampaign')).toBe(4);
    });

    it('clears in-flight getConfig on rejection without caching or unhandled rejections', async () => {
      const pool = getPool();
      const waitForCondition = async (predicate: () => boolean): Promise<void> => {
        const deadline = Date.now() + 3000;
        while (!predicate()) {
          if (Date.now() > deadline) throw new Error('timed out waiting for RPC');
          await new Promise((resolve) => setTimeout(resolve, 2));
        }
      };

      const harness = await createHarness(pool, { startupCacheMs: 60_000 });
      const originalAppDomain = harness.config.appDomain;
      const unhandled: unknown[] = [];
      const onUnhandled = (reason: unknown): void => {
        unhandled.push(reason);
      };
      process.on('unhandledRejection', onUnhandled);
      try {
        Object.defineProperty(harness.config, 'appDomain', {
          configurable: true,
          enumerable: true,
          get: () => {
            throw new Error('config build failure');
          },
        });
        const gate = deferred<void>();
        harness.chains.ethereum.setGate('readDistributorPaused', gate.promise);
        const pending = Array.from({ length: 3 }, () => harness.service.getConfig());
        await waitForCondition(() => harness.chains.ethereum.count('readDistributorPaused') === 1);
        gate.resolve();
        const settled = await Promise.allSettled(pending);
        expect(settled).toHaveLength(3);
        for (const outcome of settled) {
          expect(outcome.status).toBe('rejected');
          expect((outcome as PromiseRejectedResult).reason).toMatchObject({
            message: 'config build failure',
          });
        }
        await new Promise((resolve) => setTimeout(resolve, 10));
        expect(unhandled).toEqual([]);

        Object.defineProperty(harness.config, 'appDomain', {
          configurable: true,
          enumerable: true,
          writable: true,
          value: originalAppDomain,
        });
        const recovered = await harness.service.getConfig();
        expect(recovered.appDomain).toBe(originalAppDomain);
        expect(harness.chains.ethereum.count('readDistributorPaused')).toBe(2);
      } finally {
        process.off('unhandledRejection', onUnhandled);
      }
    });

    it('validates chain configuration and reports every startup issue family', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      expect(await harness.service.validateStartup()).toEqual([]);

      const mutateIssue = async (
        mutate: (h: Harness) => void,
        expected: { code: string; message: RegExp },
      ) => {
        const h = await createHarness(pool);
        mutate(h);
        const issues = await h.service.validateStartup();
        expect(issues).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              code: expected.code,
              message: expect.stringMatching(expected.message),
            }),
          ]),
        );
      };

      await mutateIssue(
        (h) => {
          h.chains.ethereum.campaign = null;
        },
        { code: 'CONFIG_MISMATCH', message: /MerkleCampaign is missing/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.campaign!.credit = BASE_CREDIT;
        },
        { code: 'CONFIG_MISMATCH', message: /campaign credit/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.campaign!.requireSigner = false;
        },
        { code: 'CONFIG_MISMATCH', message: /requireSigner/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.campaign!.signer = BASE_DISTRIBUTOR;
        },
        { code: 'CONFIG_MISMATCH', message: /campaign signer/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.campaign!.startTime = 5;
        },
        { code: 'CONFIG_MISMATCH', message: /time window/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.campaign!.cap = 1n;
        },
        { code: 'CONFIG_MISMATCH', message: /campaign cap does not match configuration/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.campaign!.merkleRoot = `0x${'ab'.repeat(32)}`;
        },
        { code: 'CONFIG_MISMATCH', message: /merkleRoot/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.voucherPool = null;
        },
        { code: 'CONFIG_MISMATCH', message: /VoucherPool is missing/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.voucherPool!.credit = BASE_CREDIT;
        },
        { code: 'CONFIG_MISMATCH', message: /VoucherPool credit/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.voucherPool!.signer = BASE_DISTRIBUTOR;
        },
        { code: 'CONFIG_MISMATCH', message: /VoucherPool signer/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.voucherPool!.startTime = 5;
        },
        { code: 'CONFIG_MISMATCH', message: /VoucherPool time window/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.voucherPool!.cap = 1n;
        },
        { code: 'CONFIG_MISMATCH', message: /VoucherPool cap does not match configuration/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.voucherPool!.maxClaimAmount = 1n;
        },
        { code: 'CONFIG_MISMATCH', message: /maxClaimAmount/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.voucherPool!.cap = SOLANA_TOTAL + 1n;
        },
        { code: 'CONFIG_MISMATCH', message: /VoucherPool cap does not equal/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.mintCap = 0n;
        },
        { code: 'CONFIG_MISMATCH', message: /mintCap is below/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.symbol = 'OTHER';
        },
        { code: 'CONFIG_MISMATCH', message: /credit metadata/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.code.set(ETH_DISTRIBUTOR, false);
        },
        { code: 'CONFIG_MISMATCH', message: /has no code/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.setError('readSymbol', new Error('boom'));
        },
        { code: 'RPC_UNAVAILABLE', message: /RPC read failed during startup validation/ },
      );
      await mutateIssue(
        (h) => {
          h.chains.ethereum.reachable = false;
        },
        { code: 'RPC_UNAVAILABLE', message: /RPC is unreachable/ },
      );

      const zeroConfig = await createHarness(pool, {
        chainOverrides: { ethereum: { distributor: ZERO_ADDRESS } },
      });
      expect(await zeroConfig.service.validateStartup()).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            code: 'CONFIG_MISMATCH',
            message: expect.stringMatching(/non-zero/),
          }),
        ]),
      );

      const voucherSnapshotMismatch = await createHarness(pool);
      await withMutationGuardsDisabled(pool, async (client) => {
        await client.query(
          `UPDATE airdrop_snapshot SET solana_pool_id = '2' WHERE environment = 'testnet'`,
        );
      });
      expect(await voucherSnapshotMismatch.service.validateStartup()).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            code: 'CONFIG_MISMATCH',
            message: expect.stringMatching(/VoucherPool id does not match/),
          }),
        ]),
      );
      await withMutationGuardsDisabled(pool, async (client) => {
        await client.query(
          `UPDATE airdrop_snapshot SET solana_pool_id = '1' WHERE environment = 'testnet'`,
        );
        await client.query(
          `UPDATE airdrop_snapshot SET evm_total_wei = '1' WHERE environment = 'testnet'`,
        );
      });
      expect(await voucherSnapshotMismatch.service.validateStartup()).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            code: 'CONFIG_MISMATCH',
            message: expect.stringMatching(/active snapshot EVM total/),
          }),
        ]),
      );

      const missingReaderConfig = buildConfig(
        await harness.evmSigner.getAddress(),
        await harness.voucherSigner.getAddress(),
      );
      const missingReaderService = createAirdropService({
        config: missingReaderConfig,
        pool,
        evmSigner: harness.evmSigner,
        voucherSigner: harness.voucherSigner,
        readers: new Map(),
      });
      expect(await missingReaderService.validateStartup()).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            code: 'RPC_UNAVAILABLE',
            message: expect.stringMatching(/no RPC reader configured/),
          }),
        ]),
      );

      const disabledChain = await createHarness(pool, {
        chainOverrides: { base: { enabled: false, tracked: true } },
      });
      disabledChain.chains.base.campaign = null;
      disabledChain.chains.base.code.clear();
      const disabledIssues = await disabledChain.service.validateStartup();
      expect(disabledIssues.filter((issue) => issue.chainId === 84532)).toEqual([]);
    });
  });

  describe('merkle authorization and claims', () => {
    it('authorizes, replays, reuses same-chain authorization, and rejects nonce reuse', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      const body = await merkleRequestBody(harness);
      const first = await harness.service.authorizeMerkle(body);
      expect(first.lock).toMatchObject({
        campaignId: '1',
        account: FIXTURE_EVM_0,
        targetChainId: 11155111,
      });
      expect(first.authorization).toMatchObject({
        mode: 'merkle_signer',
        chainId: 11155111,
        campaignId: '1',
        verifyingContract: ETH_DISTRIBUTOR,
        credit: ETH_CREDIT,
        account: FIXTURE_EVM_0,
        amountUsd: '10',
        amountWei: (10n * ETHER).toString(),
        deadline: NOW + 300,
      });
      expect(first.authorization.signature).toMatch(/^0x[0-9a-f]{130}$/);

      const replay = await harness.service.authorizeMerkle(body);
      expect(replay).toEqual(first);

      const otherDeadline = await merkleRequestBody(harness, {
        nonce: body.nonce,
        deadline: body.deadline + 1,
      });
      await expect(harness.service.authorizeMerkle(otherDeadline)).rejects.toMatchObject({
        code: 'INTENT_REPLAY',
        status: 409,
      });

      const nextNonce = randomNonce();
      const second = await authorizeMerkleFor(harness, {
        nonce: nextNonce,
        deadline: NOW + 400,
      });
      expect(second.authorization.signature).toBe(first.authorization.signature);
      expect(second.authorization.deadline).toBe(NOW + 300);
      expect(second.lock.targetChainId).toBe(11155111);
      const authorizations = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM airdrop_authorization',
      );
      expect(authorizations.rows[0]?.count).toBe('1');

      const crossChainBody = await merkleRequestBody(harness, { targetChainId: 84532 });
      await expect(harness.service.authorizeMerkle(crossChainBody)).rejects.toMatchObject({
        code: 'CHAIN_LOCK_CONFLICT',
        status: 409,
        details: { lockedChainId: 11155111 },
      });
    });

    it('reuses a valid authorization until near expiry, then signs a fresh one', async () => {
      const pool = getPool();
      let clock = NOW;
      const harness = await createHarness(pool, { nowSeconds: () => clock });
      const first = await authorizeMerkleFor(harness, { deadline: NOW + 300 });
      const reused = await authorizeMerkleFor(harness, { deadline: NOW + 400 });
      expect(reused.authorization.signature).toBe(first.authorization.signature);
      expect(reused.authorization.deadline).toBe(NOW + 300);

      clock = NOW + 200;
      const fresh = await authorizeMerkleFor(harness, { deadline: clock + 300 });
      expect(fresh.authorization.deadline).toBe(clock + 300);
      expect(fresh.authorization.signature).not.toBe(first.authorization.signature);
      const authorizations = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM airdrop_authorization',
      );
      expect(authorizations.rows[0]?.count).toBe('2');
    });

    it('rejects invalid requests, signatures, unsupported chains and campaign states', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      for (const invalid of [null, [], 'text']) {
        await expect(harness.service.authorizeMerkle(invalid)).rejects.toMatchObject({
          code: 'INVALID_REQUEST',
        });
      }
      const baseBody = await merkleRequestBody(harness);
      await expect(
        harness.service.authorizeMerkle({ ...baseBody, campaignId: '2' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.authorizeMerkle({ ...baseBody, account: 'bad' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.authorizeMerkle({ ...baseBody, targetChainId: 'x' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.authorizeMerkle({ ...baseBody, appDomain: 'other.example' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.authorizeMerkle({ ...baseBody, environment: 'mainnet' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.authorizeMerkle({ ...baseBody, signature: '0x1234' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });

      const expired = await merkleRequestBody(harness, { deadline: NOW - 10 });
      await expect(harness.service.authorizeMerkle(expired)).rejects.toMatchObject({
        code: 'INTENT_EXPIRED',
        status: 400,
      });
      const tooFar = await merkleRequestBody(harness, { deadline: NOW + 901 });
      await expect(harness.service.authorizeMerkle(tooFar)).rejects.toMatchObject({
        code: 'INVALID_REQUEST',
      });
      const wrongSigBody = await merkleRequestBody(harness, { targetChainId: 84532 });
      await expect(
        harness.service.authorizeMerkle({ ...wrongSigBody, targetChainId: 11155111 }),
      ).rejects.toMatchObject({ code: 'INVALID_SIGNATURE', status: 400 });

      const disabledTarget = await merkleRequestBody(harness, { targetChainId: 84532 });
      const disabledHarness = await createHarness(pool, {
        chainOverrides: { base: { enabled: false, tracked: true } },
      });
      await expect(disabledHarness.service.authorizeMerkle(disabledTarget)).rejects.toMatchObject({
        code: 'CHAIN_NOT_SUPPORTED',
        status: 422,
      });
      const unknownTarget = await merkleRequestBody(harness, { targetChainId: 999 });
      await expect(harness.service.authorizeMerkle(unknownTarget)).rejects.toMatchObject({
        code: 'CHAIN_NOT_SUPPORTED',
        status: 422,
        details: { targetChainId: 999 },
      });

      const strangerKey = generatePrivateKey();
      const stranger = privateKeyToAccount(strangerKey);
      const strangerNonce = randomNonce();
      const strangerBody = {
        campaignId: '1',
        account: stranger.address.toLowerCase(),
        targetChainId: 11155111,
        appDomain: harness.config.appDomain,
        environment: 'testnet',
        nonce: strangerNonce,
        deadline: NOW + 300,
        signature: await stranger.signTypedData({
          domain: {
            name: 'OutrunAirdrop',
            version: '1',
            chainId: 11155111,
          },
          types: {
            ClaimChainIntent: [
              { name: 'appDomain', type: 'string' },
              { name: 'environment', type: 'string' },
              { name: 'campaignId', type: 'uint256' },
              { name: 'account', type: 'address' },
              { name: 'targetChainId', type: 'uint256' },
              { name: 'nonce', type: 'bytes32' },
              { name: 'deadline', type: 'uint256' },
            ],
          },
          primaryType: 'ClaimChainIntent',
          message: {
            appDomain: harness.config.appDomain,
            environment: 'testnet',
            campaignId: 1n,
            account: stranger.address,
            targetChainId: 11155111n,
            nonce: strangerNonce,
            deadline: BigInt(NOW + 300),
          },
        }),
      };
      await expect(harness.service.authorizeMerkle(strangerBody)).rejects.toMatchObject({
        code: 'ELIGIBILITY_NOT_FOUND',
        status: 404,
      });

      await pool.query(
        `INSERT INTO airdrop_record (environment, campaign_id, account, chain_id, amount_wei, tx_hash, block_number)
         VALUES ('testnet', '1', $1, 11155111, $2, $3, 90)`,
        [FIXTURE_EVM_2, (100n * ETHER).toString(), `0x${'21'.repeat(32)}`],
      );
      const claimedBody = await merkleRequestBody(harness, { accountIndex: 2 });
      await expect(harness.service.authorizeMerkle(claimedBody)).rejects.toMatchObject({
        code: 'ALREADY_CLAIMED',
        status: 409,
      });

      for (const pause of ['distributor', 'campaign'] as const) {
        const pausedHarness = await createHarness(pool);
        if (pause === 'distributor') pausedHarness.chains.ethereum.distributorPaused = true;
        else pausedHarness.chains.ethereum.campaign!.paused = true;
        const body = await merkleRequestBody(pausedHarness);
        await expect(pausedHarness.service.authorizeMerkle(body)).rejects.toMatchObject({
          code: 'CAMPAIGN_PAUSED',
          status: 409,
        });
      }

      const chain = harness.config.chains.find((entry) => entry.chainId === 11155111)!;
      const campaign = harness.chains.ethereum.campaign!;
      const voucherPool = harness.chains.ethereum.voucherPool!;
      const originalStart = chain.startTime;
      chain.startTime = NOW + 100;
      campaign.startTime = NOW + 100;
      voucherPool.startTime = NOW + 100;
      const notStarted = await merkleRequestBody(harness);
      await expect(harness.service.authorizeMerkle(notStarted)).rejects.toMatchObject({
        code: 'CAMPAIGN_NOT_ACTIVE',
        message: 'campaign has not started',
      });
      chain.startTime = originalStart;
      campaign.startTime = originalStart;
      voucherPool.startTime = originalStart;
      const originalEnd = chain.endTime;
      chain.endTime = NOW - 1;
      campaign.endTime = NOW - 1;
      voucherPool.endTime = NOW - 1;
      const ended = await merkleRequestBody(harness);
      await expect(harness.service.authorizeMerkle(ended)).rejects.toMatchObject({
        code: 'CAMPAIGN_NOT_ACTIVE',
        message: 'campaign has ended',
      });
      chain.endTime = originalEnd;
      campaign.endTime = originalEnd;
      voucherPool.endTime = originalEnd;

      campaign.minted = campaign.cap;
      const capBody = await merkleRequestBody(harness);
      await expect(harness.service.authorizeMerkle(capBody)).rejects.toMatchObject({
        code: 'CAMPAIGN_NOT_ACTIVE',
        details: { reason: 'CAP_EXCEEDED' },
      });
      campaign.minted = 0n;

      harness.chains.base.setError('readClaimed', new Error('rpc down'));
      const rpcBody = await merkleRequestBody(harness);
      await expect(harness.service.authorizeMerkle(rpcBody)).rejects.toMatchObject({
        code: 'RPC_UNAVAILABLE',
        status: 503,
      });
      harness.chains.base.setError('readClaimed', null);
      harness.chains.base.setClaimed(1n, FIXTURE_EVM_0, 10n * ETHER);
      const claimedOnBase = await merkleRequestBody(harness);
      await expect(harness.service.authorizeMerkle(claimedOnBase)).rejects.toMatchObject({
        code: 'ALREADY_CLAIMED',
        details: { chainId: 84532 },
      });
    });

    it('fails closed before startup issues, inside-transaction config checks and signer failures', async () => {
      const pool = getPool();
      const disabled = await createHarness(pool, { configOverrides: { signingEnabled: false } });
      const disabledBody = await merkleRequestBody(disabled);
      await expect(disabled.service.authorizeMerkle(disabledBody)).rejects.toMatchObject({
        code: 'SIGNER_UNAVAILABLE',
        status: 503,
        message: 'claim signing is disabled',
      });

      const unreachable = await createHarness(pool);
      unreachable.chains.base.reachable = false;
      const unreachableBody = await merkleRequestBody(unreachable);
      await expect(unreachable.service.authorizeMerkle(unreachableBody)).rejects.toMatchObject({
        code: 'RPC_UNAVAILABLE',
        status: 503,
      });

      const cached = await createHarness(pool, { startupCacheMs: 60_000 });
      await cached.service.validateStartup();
      cached.chains.ethereum.campaign!.credit = BASE_CREDIT;
      const cachedBody = await merkleRequestBody(cached);
      await expect(cached.service.authorizeMerkle(cachedBody)).rejects.toMatchObject({
        code: 'CONFIG_MISMATCH',
        status: 503,
      });

      const baseHarness = await createHarness(pool, { seed: false });
      const signer = createLocalSigner({
        privateKey: generatePrivateKey(),
        environment: 'testnet',
        nodeEnv: 'test',
      });
      const signerAddress = await signer.getAddress();
      const chains = buildChains(signerAddress, await baseHarness.voucherSigner.getAddress());
      const config = buildConfig(signerAddress, await baseHarness.voucherSigner.getAddress());
      const failingSigner = {
        getAddress: async () => signerAddress,
        signDigest: async () => {
          throw new Error('signer down');
        },
      };
      const service = createAirdropService({
        config,
        pool,
        evmSigner: failingSigner,
        voucherSigner: baseHarness.voucherSigner,
        readers: new Map([
          [11155111, chains.ethereum],
          [84532, chains.base],
        ]),
        nowSeconds: () => NOW,
      });
      await service.seedFixture(FIXTURE_GLOBAL);
      const body = await merkleRequestBody({ ...baseHarness, config, service });
      await expect(service.authorizeMerkle(body)).rejects.toMatchObject({
        code: 'SIGNER_UNAVAILABLE',
        status: 503,
      });
      const lockRows = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM airdrop_chain_lock',
      );
      expect(lockRows.rows[0]?.count).toBe('0');
      const leaseRows = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM airdrop_chain_lease',
      );
      expect(leaseRows.rows[0]?.count).toBe('1');
      const intentRows = await pool.query<{ response_json: unknown }>(
        `SELECT response_json FROM airdrop_intent WHERE action = 'merkle_authorize'`,
      );
      expect(intentRows.rows[0]?.response_json).toBeNull();
      const authRows = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM airdrop_authorization',
      );
      expect(authRows.rows[0]?.count).toBe('0');
    });

    it('verifies finalized merkle claims and keeps txHash idempotency', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      await insertLock(pool, FIXTURE_EVM_0, 11155111);
      const txHash = `0x${'aa'.repeat(32)}` as Hex;
      const amount = 10n * ETHER;
      const body = { campaignId: '1', chainId: 11155111, account: FIXTURE_EVM_0, txHash };

      await expect(harness.service.reportMerkleClaim(body)).rejects.toMatchObject({
        code: 'TX_PENDING',
        status: 202,
      });
      harness.chains.ethereum.setError('getReceipt', new Error('rpc down'));
      await expect(harness.service.reportMerkleClaim(body)).rejects.toMatchObject({
        code: 'RPC_UNAVAILABLE',
      });
      harness.chains.ethereum.setError('getReceipt', null);
      harness.chains.ethereum.setReceipt({
        transactionHash: txHash,
        blockNumber: 101n,
        status: 'success',
        logs: [],
      });
      await expect(harness.service.reportMerkleClaim(body)).rejects.toMatchObject({
        code: 'TX_PENDING',
        status: 202,
      });
      harness.chains.ethereum.setReceipt({
        transactionHash: txHash,
        blockNumber: 90n,
        status: 'reverted',
        logs: [],
      });
      await expect(harness.service.reportMerkleClaim(body)).rejects.toMatchObject({
        code: 'TX_VERIFICATION_FAILED',
      });

      const baseLog = merkleLog(FIXTURE_EVM_0, amount, txHash);
      const mismatchedLogs: ChainLog[][] = [
        [],
        [{ ...baseLog, address: BASE_DISTRIBUTOR }],
        [{ ...baseLog, topics: baseLog.topics.slice(0, 3) }],
        [{ ...baseLog, topics: [`0x${'00'.repeat(32)}` as Hex, ...baseLog.topics.slice(1)] }],
        [merkleLog(FIXTURE_EVM_0, amount, txHash, 90n, { campaignId: 2n })],
        [merkleLog(FIXTURE_EVM_0, amount, txHash, 90n, { credit: BASE_CREDIT })],
        [merkleLog(FIXTURE_EVM_1, amount, txHash)],
        [merkleLog(FIXTURE_EVM_0, amount, txHash, 90n, { to: FIXTURE_EVM_1 })],
        [merkleLog(FIXTURE_EVM_0, amount + 1n, txHash)],
      ];
      for (const logs of mismatchedLogs) {
        harness.chains.ethereum.setReceipt({
          transactionHash: txHash,
          blockNumber: 90n,
          status: 'success',
          logs,
        });
        await expect(harness.service.reportMerkleClaim(body)).rejects.toMatchObject({
          code: 'TX_VERIFICATION_FAILED',
        });
      }
      harness.chains.ethereum.setReceipt({
        transactionHash: txHash,
        blockNumber: 90n,
        status: 'success',
        logs: [baseLog],
      });
      harness.chains.ethereum.setClaimed(1n, FIXTURE_EVM_0, amount + 1n);
      await expect(harness.service.reportMerkleClaim(body)).rejects.toMatchObject({
        code: 'TX_VERIFICATION_FAILED',
      });
      harness.chains.ethereum.setClaimed(1n, FIXTURE_EVM_0, amount);
      harness.chains.ethereum.setError('getFinalizedBlock', new Error('rpc down'));
      await expect(harness.service.reportMerkleClaim(body)).rejects.toMatchObject({
        code: 'RPC_UNAVAILABLE',
      });
      harness.chains.ethereum.setError('getFinalizedBlock', null);
      harness.chains.ethereum.setError('readClaimed', new Error('rpc down'));
      await expect(harness.service.reportMerkleClaim(body)).rejects.toMatchObject({
        code: 'RPC_UNAVAILABLE',
      });
      harness.chains.ethereum.setError('readClaimed', null);

      const claimed = await harness.service.reportMerkleClaim(body);
      expect(claimed).toEqual({
        campaignId: '1',
        account: FIXTURE_EVM_0,
        chainId: 11155111,
        status: 'claimed',
        txHash,
        blockNumber: '90',
        amountWei: amount.toString(),
      });
      expect(await harness.service.reportMerkleClaim(body)).toEqual(claimed);
      await expect(
        harness.service.reportMerkleClaim({ ...body, txHash: `0x${'bb'.repeat(32)}` }),
      ).rejects.toMatchObject({ code: 'ALREADY_CLAIMED', status: 409 });
      const account = await harness.service.getAccount(FIXTURE_EVM_0);
      expect(account.claimed).toEqual({ status: 'claimed', chainId: 11155111, txHash });
      expect(account.reasonCode).toBe('ALREADY_CLAIMED');
    });

    it('orphans a merkle report when the block hash changes between verification and commit', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      await insertLock(pool, FIXTURE_EVM_0, 11155111);
      const txHash = `0x${'ab'.repeat(32)}` as Hex;
      const amount = 10n * ETHER;
      harness.chains.ethereum.setReceipt({
        transactionHash: txHash,
        blockNumber: 90n,
        status: 'success',
        logs: [merkleLog(FIXTURE_EVM_0, amount, txHash, 90n)],
      });
      harness.chains.ethereum.setClaimed(1n, FIXTURE_EVM_0, amount);

      const getBlockHash = harness.chains.ethereum.getBlockHash.bind(harness.chains.ethereum);
      let calls = 0;
      harness.chains.ethereum.getBlockHash = async (blockNumber) => {
        calls += 1;
        if (calls === 2) {
          harness.chains.ethereum.setBlockHash(90n, `0x${'ef'.repeat(32)}` as Hex);
        }
        return await getBlockHash(blockNumber);
      };

      await expect(
        harness.service.reportMerkleClaim({
          campaignId: '1',
          chainId: 11155111,
          account: FIXTURE_EVM_0,
          txHash,
        }),
      ).rejects.toMatchObject({ code: 'TX_PENDING', status: 202 });
      expect(await findAirdropRecord(pool, 'testnet', 1n, FIXTURE_EVM_0)).toBeNull();
      const audit = await pool.query<{ action: string }>(
        'SELECT action FROM airdrop_reorg_audit ORDER BY id',
      );
      expect(audit.rows).toEqual([{ action: 'orphaned' }]);
    });

    it('rejects merkle claim precondition failures and reports disabled tracked chains', async () => {
      const pool = getPool();
      const inactive = await createHarness(pool, { seed: false });
      await expect(
        inactive.service.reportMerkleClaim({
          campaignId: '1',
          chainId: 11155111,
          account: FIXTURE_EVM_0,
          txHash: `0x${'aa'.repeat(32)}`,
        }),
      ).rejects.toMatchObject({ code: 'SNAPSHOT_NOT_ACTIVE', status: 503 });

      const harness = await createHarness(pool);
      await expect(
        harness.service.reportMerkleClaim({
          campaignId: '2',
          chainId: 11155111,
          account: FIXTURE_EVM_0,
          txHash: `0x${'aa'.repeat(32)}`,
        }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.reportMerkleClaim({
          campaignId: '1',
          chainId: 56,
          account: FIXTURE_EVM_0,
          txHash: `0x${'aa'.repeat(32)}`,
        }),
      ).rejects.toMatchObject({ code: 'CHAIN_NOT_SUPPORTED', status: 422 });
      await expect(
        harness.service.reportMerkleClaim({
          campaignId: '1',
          chainId: 11155111,
          account: '0x0000000000000000000000000000000000000099',
          txHash: `0x${'aa'.repeat(32)}`,
        }),
      ).rejects.toMatchObject({ code: 'ELIGIBILITY_NOT_FOUND', status: 404 });
      await expect(
        harness.service.reportMerkleClaim({
          campaignId: '1',
          chainId: 11155111,
          account: FIXTURE_EVM_0,
          txHash: `0x${'aa'.repeat(32)}`,
        }),
      ).rejects.toMatchObject({ code: 'CHAIN_LOCK_CONFLICT', status: 409 });
      await insertLock(pool, FIXTURE_EVM_1, 84532);
      await expect(
        harness.service.reportMerkleClaim({
          campaignId: '1',
          chainId: 11155111,
          account: FIXTURE_EVM_1,
          txHash: `0x${'aa'.repeat(32)}`,
        }),
      ).rejects.toMatchObject({ code: 'CHAIN_LOCK_CONFLICT' });

      const disabledBase = await createHarness(pool, {
        chainOverrides: { base: { enabled: false, tracked: true } },
      });
      await insertLock(pool, FIXTURE_EVM_0, 84532);
      const txHash = `0x${'cc'.repeat(32)}` as Hex;
      const amount = 10n * ETHER;
      disabledBase.chains.base.setReceipt({
        transactionHash: txHash,
        blockNumber: 90n,
        status: 'success',
        logs: [
          merkleLog(FIXTURE_EVM_0, amount, txHash, 90n, {
            distributor: BASE_DISTRIBUTOR,
            credit: BASE_CREDIT,
          }),
        ],
      });
      disabledBase.chains.base.setClaimed(1n, FIXTURE_EVM_0, amount);
      const reported = await disabledBase.service.reportMerkleClaim({
        campaignId: '1',
        chainId: 84532,
        account: FIXTURE_EVM_0,
        txHash,
      });
      expect(reported.chainId).toBe(84532);
    });
  });

  describe('solana binding and vouchers', () => {
    it('validates Solana binding requests and supports replay and conflicts', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      await expect(harness.service.getSolanaAccount('bad')).rejects.toMatchObject({
        code: 'INVALID_REQUEST',
      });
      await expect(harness.service.getSolanaAccount('')).rejects.toMatchObject({
        code: 'INVALID_REQUEST',
      });
      const initial = await harness.service.getSolanaAccount(FIXTURE_SOLANA);
      expect(initial).toMatchObject({
        eligible: true,
      });
      expect('bound' in initial).toBe(false);
      expect('claimChainId' in initial).toBe(false);
      expect(initial.allocation).toMatchObject({ amountUsd: '25' });

      for (const invalid of [null, [], 'text']) {
        await expect(harness.service.bindSolana(invalid)).rejects.toMatchObject({
          code: 'INVALID_REQUEST',
        });
      }
      const good = await bindRequestFor(harness);
      await expect(harness.service.bindSolana({ ...good.body, poolId: '2' })).rejects.toMatchObject(
        { code: 'INVALID_REQUEST' },
      );
      await expect(
        harness.service.bindSolana({ ...good.body, solanaAddress: 'bad' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.bindSolana({ ...good.body, evmAddress: 'bad' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.bindSolana({ ...good.body, targetChainId: 'x' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.bindSolana({ ...good.body, evmSignature: '0x1234' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.bindSolana({ ...good.body, solanaSignature: '0x1234' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.bindSolana({ ...good.body, evmSignature: `0x${'11'.repeat(65)}` }),
      ).rejects.toMatchObject({ code: 'INVALID_SIGNATURE' });
      await expect(
        harness.service.bindSolana({ ...good.body, solanaSignature: `0x${'11'.repeat(64)}` }),
      ).rejects.toMatchObject({ code: 'INVALID_SIGNATURE' });

      const wrongDomain = await bindRequestFor(harness, { appDomain: 'wrong.example' });
      await expect(harness.service.bindSolana(wrongDomain.body)).rejects.toMatchObject({
        code: 'INVALID_REQUEST',
      });
      const wrongEnvironment = await bindRequestFor(harness, { environment: 'mainnet' });
      await expect(harness.service.bindSolana(wrongEnvironment.body)).rejects.toMatchObject({
        code: 'INVALID_REQUEST',
      });
      const expired = await bindRequestFor(harness, { deadline: NOW - 10 });
      await expect(harness.service.bindSolana(expired.body)).rejects.toMatchObject({
        code: 'INTENT_EXPIRED',
      });
      const wrongTarget = await bindRequestFor(harness, { targetChainId: 84532 });
      await expect(harness.service.bindSolana(wrongTarget.body)).rejects.toMatchObject({
        code: 'CHAIN_NOT_SUPPORTED',
        status: 422,
      });

      const seed2 = `${'00'.repeat(31)}01`;
      const secret2 = solanaSigningKeyForSeed(seed2);
      const address2 = encodeBase58(secret2.rawPublic);
      const notEligible = await bindRequestFor(harness, {
        solanaAddress: address2,
        solanaSeedHex: seed2,
      });
      await expect(harness.service.bindSolana(notEligible.body)).rejects.toMatchObject({
        code: 'ELIGIBILITY_NOT_FOUND',
        status: 404,
      });

      const noVoucherHarness = await createHarness(pool, {
        chainOverrides: { ethereum: { voucherPool: undefined } },
      });
      const noVoucherBind = await bindRequestFor(noVoucherHarness);
      await expect(noVoucherHarness.service.bindSolana(noVoucherBind.body)).rejects.toMatchObject({
        code: 'CHAIN_NOT_SUPPORTED',
      });
      const untrackedVoucherHarness = await createHarness(pool, {
        chainOverrides: { ethereum: { tracked: false } },
      });
      const untrackedBind = await bindRequestFor(untrackedVoucherHarness);
      await expect(
        untrackedVoucherHarness.service.bindSolana(untrackedBind.body),
      ).rejects.toMatchObject({ code: 'CHAIN_NOT_SUPPORTED' });

      await pool.query(`TRUNCATE ${CLAIM_TABLES.join(', ')}`);
      const inactive = await createHarness(pool, { seed: false });
      const inactiveBind = await bindRequestFor(inactive);
      await expect(inactive.service.bindSolana(inactiveBind.body)).rejects.toMatchObject({
        code: 'SNAPSHOT_NOT_ACTIVE',
        status: 503,
      });

      const paused = await createHarness(pool);
      paused.chains.ethereum.voucherPool!.paused = true;
      const pausedBind = await bindRequestFor(paused);
      await expect(paused.service.bindSolana(pausedBind.body)).rejects.toMatchObject({
        code: 'VOUCHER_POOL_PAUSED',
        status: 409,
      });
      paused.chains.ethereum.voucherPool!.paused = false;
      paused.chains.ethereum.distributorPaused = true;
      const distPausedBind = await bindRequestFor(paused);
      await expect(paused.service.bindSolana(distPausedBind.body)).rejects.toMatchObject({
        code: 'VOUCHER_POOL_PAUSED',
      });

      const timing = await createHarness(pool);
      const voucherChain = timing.config.chains.find((entry) => entry.chainId === 11155111)!;
      const voucherPool = timing.chains.ethereum.voucherPool!;
      const timingCampaign = timing.chains.ethereum.campaign!;
      voucherChain.startTime = NOW + 100;
      timingCampaign.startTime = NOW + 100;
      voucherPool.startTime = NOW + 100;
      const futureBind = await bindRequestFor(timing);
      await expect(timing.service.bindSolana(futureBind.body)).rejects.toMatchObject({
        code: 'CAMPAIGN_NOT_ACTIVE',
      });
      voucherChain.startTime = 0;
      timingCampaign.startTime = 0;
      voucherPool.startTime = 0;
      voucherChain.endTime = NOW - 1;
      timingCampaign.endTime = NOW - 1;
      voucherPool.endTime = NOW - 1;
      const endedBind = await bindRequestFor(timing);
      await expect(timing.service.bindSolana(endedBind.body)).rejects.toMatchObject({
        code: 'CAMPAIGN_NOT_ACTIVE',
      });
      voucherChain.endTime = 0;
      timingCampaign.endTime = 0;
      voucherPool.endTime = 0;

      const cached = await createHarness(pool, { startupCacheMs: 60_000 });
      await cached.service.validateStartup();
      cached.chains.ethereum.voucherPool!.credit = BASE_CREDIT;
      const creditBind = await bindRequestFor(cached);
      await expect(cached.service.bindSolana(creditBind.body)).rejects.toMatchObject({
        code: 'CONFIG_MISMATCH',
      });

      const bound = await harness.service.bindSolana(good.body);
      expect(bound.binding).toMatchObject({
        poolId: '1',
        solanaAddress: FIXTURE_SOLANA,
        evmAddress: FIXTURE_EVM_0,
        claimChainId: 11155111,
        amountUsd: '25',
        amountWei: (25n * ETHER).toString(),
      });
      expect(await harness.service.bindSolana(good.body)).toEqual(bound);
      const nonceReuse = await bindRequestFor(harness, {
        nonce: good.body.nonce,
        deadline: good.body.deadline + 1,
      });
      await expect(harness.service.bindSolana(nonceReuse.body)).rejects.toMatchObject({
        code: 'INTENT_REPLAY',
        status: 409,
      });
      const sameEvmAgain = await bindRequestFor(harness);
      expect((await harness.service.bindSolana(sameEvmAgain.body)).binding.evmAddress).toBe(
        FIXTURE_EVM_0,
      );
      const otherEvm = await bindRequestFor(harness, { accountIndex: 1 });
      await expect(harness.service.bindSolana(otherEvm.body)).rejects.toMatchObject({
        code: 'SOLANA_BINDING_CONFLICT',
        status: 409,
      });

      const solanaState = await harness.service.getSolanaAccount(FIXTURE_SOLANA);
      expect('bound' in solanaState).toBe(false);
      expect('claimChainId' in solanaState).toBe(false);
      expect('binding' in solanaState).toBe(false);
      expect('voucher' in solanaState).toBe(false);
      const solanaLookup = await harness.service.lookupSolanaBinding(
        buildSolanaLookupRequest({
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          solanaAddress: FIXTURE_SOLANA,
        }),
      );
      expect(solanaLookup.binding).toMatchObject({
        evmAddress: FIXTURE_EVM_0,
        claimChainId: 11155111,
      });
      expect(solanaLookup.voucher).toEqual({
        voucherId: bound.binding.voucherId,
        claimChainId: 11155111,
        status: 'unclaimed',
        txHash: null,
      });
      const evmState = await harness.service.getAccount(FIXTURE_EVM_0);
      expect('solanaVouchers' in evmState).toBe(false);
      const lookupNonce = `0x${'21'.repeat(32)}` as Hex;
      const lookupDeadline = NOW + 300;
      const evmVouchers = await harness.service.getAccountVouchers({
        account: FIXTURE_EVM_0,
        chainId: 11155111,
        appDomain: harness.config.appDomain,
        environment: 'testnet',
        nonce: lookupNonce,
        deadline: lookupDeadline,
        signature: await signAccountLookup(fixtureAccount(0), {
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          chainId: 11155111,
          nonce: lookupNonce,
          deadline: lookupDeadline,
        }),
      });
      expect(evmVouchers.solanaVouchers).toEqual([
        {
          solanaAddress: FIXTURE_SOLANA,
          voucherId: bound.binding.voucherId,
          amountUsd: '25',
          amountWei: (25n * ETHER).toString(),
          tier: 'T3',
          protocols: ['pump_fun'],
          claimChainId: 11155111,
          status: 'unclaimed',
          txHash: null,
        },
      ]);
      const unsupportedNonce = `0x${'22'.repeat(32)}` as Hex;
      await expect(
        harness.service.getAccountVouchers({
          account: FIXTURE_EVM_0,
          chainId: 1,
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          nonce: unsupportedNonce,
          deadline: NOW + 300,
          signature: await signAccountLookup(fixtureAccount(0), {
            appDomain: harness.config.appDomain,
            environment: 'testnet',
            chainId: 1,
            nonce: unsupportedNonce,
            deadline: NOW + 300,
          }),
        }),
      ).rejects.toMatchObject({ code: 'CHAIN_NOT_SUPPORTED', status: 422 });
    });

    it('authorizes vouchers with replay, validation and in-transaction checks', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, { startupCacheMs: 60_000 });
      await harness.service.validateStartup();
      const voucherId = await bindFixtureVoucher(harness);
      const body = await voucherRequestBody(harness, voucherId);
      const authorized = await harness.service.authorizeVoucher(body);
      expect(authorized.authorization).toMatchObject({
        mode: 'voucher',
        chainId: 11155111,
        poolId: '1',
        voucherId,
        verifyingContract: ETH_DISTRIBUTOR,
        credit: ETH_CREDIT,
        account: FIXTURE_EVM_0,
        amountUsd: '25',
        amountWei: (25n * ETHER).toString(),
        deadline: NOW + 300,
      });
      expect(await harness.service.authorizeVoucher(body)).toEqual(authorized);
      const replayDifferent = await voucherRequestBody(harness, voucherId, {
        nonce: body.nonce,
        deadline: body.deadline + 1,
      });
      await expect(harness.service.authorizeVoucher(replayDifferent)).rejects.toMatchObject({
        code: 'INTENT_REPLAY',
        status: 409,
      });
      const reused = await harness.service.authorizeVoucher(
        await voucherRequestBody(harness, voucherId, { nonce: randomNonce() }),
      );
      expect(reused).toEqual(authorized);
      const voucherAuthorizations = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM airdrop_authorization',
      );
      expect(voucherAuthorizations.rows[0]?.count).toBe('1');

      for (const invalid of [null, []]) {
        await expect(harness.service.authorizeVoucher(invalid)).rejects.toMatchObject({
          code: 'INVALID_REQUEST',
        });
      }
      const freshBody = (await voucherRequestBody(harness, voucherId)) as Record<string, unknown>;
      await expect(
        harness.service.authorizeVoucher({ ...freshBody, poolId: '2' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.authorizeVoucher({ ...freshBody, voucherId: '0x1234' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.authorizeVoucher({ ...freshBody, account: 'bad' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.authorizeVoucher({ ...freshBody, targetChainId: 'x' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.authorizeVoucher({ ...freshBody, appDomain: 'wrong.example' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.authorizeVoucher({ ...freshBody, environment: 'mainnet' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.authorizeVoucher({ ...freshBody, signature: '0x1234' }),
      ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      await expect(
        harness.service.authorizeVoucher({ ...freshBody, signature: `0x${'11'.repeat(65)}` }),
      ).rejects.toMatchObject({ code: 'INVALID_SIGNATURE' });

      const expired = await voucherRequestBody(harness, voucherId, { deadline: NOW - 1 });
      await expect(harness.service.authorizeVoucher(expired)).rejects.toMatchObject({
        code: 'INTENT_EXPIRED',
      });
      const wrongTarget = await voucherRequestBody(harness, voucherId, { targetChainId: 84532 });
      await expect(harness.service.authorizeVoucher(wrongTarget)).rejects.toMatchObject({
        code: 'CHAIN_NOT_SUPPORTED',
      });
      const wrongVoucherSig = await voucherRequestBody(harness, voucherId, {
        voucherIdOverride: `0x${'99'.repeat(32)}`,
      });
      await expect(harness.service.authorizeVoucher(wrongVoucherSig)).rejects.toMatchObject({
        code: 'INVALID_SIGNATURE',
      });
      const missingVoucher = await voucherRequestBody(harness, `0x${'88'.repeat(32)}`);
      await expect(harness.service.authorizeVoucher(missingVoucher)).rejects.toMatchObject({
        code: 'VOUCHER_NOT_FOUND',
        status: 404,
      });
      const conflictAccount = await voucherRequestBody(harness, voucherId, { accountIndex: 1 });
      await expect(harness.service.authorizeVoucher(conflictAccount)).rejects.toMatchObject({
        code: 'SOLANA_BINDING_CONFLICT',
        status: 409,
      });

      const poolReader = harness.chains.ethereum.voucherPool!;
      const voucherChain = harness.config.chains.find((entry) => entry.chainId === 11155111)!;
      const setPool = async (
        mutate: () => void,
        expected: { code: string; details?: Record<string, unknown>; message?: RegExp },
      ) => {
        mutate();
        const request = await voucherRequestBody(harness, voucherId);
        await expect(harness.service.authorizeVoucher(request)).rejects.toMatchObject(expected);
      };
      await setPool(
        () => {
          poolReader.credit = BASE_CREDIT;
        },
        { code: 'CONFIG_MISMATCH' },
      );
      poolReader.credit = ETH_CREDIT;
      await setPool(
        () => {
          poolReader.signer = BASE_DISTRIBUTOR;
        },
        { code: 'CONFIG_MISMATCH' },
      );
      poolReader.signer = await harness.voucherSigner.getAddress();
      await setPool(
        () => {
          poolReader.cap = SOLANA_TOTAL + 1n;
        },
        { code: 'CONFIG_MISMATCH' },
      );
      poolReader.cap = SOLANA_TOTAL;
      await setPool(
        () => {
          poolReader.paused = true;
        },
        { code: 'VOUCHER_POOL_PAUSED' },
      );
      poolReader.paused = false;
      await setPool(
        () => {
          voucherChain.startTime = NOW + 100;
          poolReader.startTime = NOW + 100;
        },
        { code: 'CAMPAIGN_NOT_ACTIVE', message: /not started/ },
      );
      voucherChain.startTime = 0;
      poolReader.startTime = 0;
      await setPool(
        () => {
          voucherChain.endTime = NOW - 1;
          poolReader.endTime = NOW - 1;
        },
        { code: 'CAMPAIGN_NOT_ACTIVE', message: /ended/ },
      );
      voucherChain.endTime = 0;
      poolReader.endTime = 0;
      await setPool(
        () => {
          poolReader.maxClaimAmount = 1n;
        },
        { code: 'CHAIN_NOT_SUPPORTED' },
      );
      poolReader.maxClaimAmount = 300n * ETHER;
      await setPool(
        () => {
          poolReader.minted = 1n;
        },
        { code: 'CAMPAIGN_NOT_ACTIVE', details: { reason: 'CAP_EXCEEDED' } },
      );
      poolReader.minted = 0n;
      await setPool(
        () => {
          harness.chains.ethereum.setUsedVoucher(1n, voucherId, true);
        },
        { code: 'VOUCHER_ALREADY_USED', details: { usedOnChain: true } },
      );
      harness.chains.ethereum.setUsedVoucher(1n, voucherId, false);
      await setPool(
        () => {
          harness.chains.ethereum.setError('readUsedVoucher', new Error('rpc down'));
        },
        { code: 'RPC_UNAVAILABLE' },
      );
      harness.chains.ethereum.setError('readUsedVoucher', null);

      const pubkey = Buffer.from(solanaSigningKey().rawPublic);
      await pool.query(
        `INSERT INTO voucher_record
           (environment, pool_id, voucher_id, evm_address, solana_pubkey, amount_wei, tx_hash, block_number)
         VALUES ('testnet', '1', $1, $2, $3, $4, $5, 90)`,
        [voucherId, FIXTURE_EVM_0, pubkey, (25n * ETHER).toString(), `0x${'dd'.repeat(32)}`],
      );
      const existingRecord = await voucherRequestBody(harness, voucherId);
      await expect(harness.service.authorizeVoucher(existingRecord)).rejects.toMatchObject({
        code: 'VOUCHER_ALREADY_USED',
        details: { alreadyRecorded: true },
      });
    });

    it('handles unbound and inactive voucher authorization/reporting preconditions', async () => {
      const pool = getPool();
      const unbound = await createHarness(pool);
      const voucherId = voucherIdFor(
        1n,
        `0x${solanaSigningKey().rawPublic.toString('hex')}` as Hex,
      );
      const unboundAuth = await voucherRequestBody(unbound, voucherId);
      await expect(unbound.service.authorizeVoucher(unboundAuth)).rejects.toMatchObject({
        code: 'SOLANA_BINDING_CONFLICT',
        status: 409,
      });
      await expect(
        unbound.service.reportVoucherClaim({
          poolId: '1',
          voucherId,
          account: FIXTURE_EVM_0,
          chainId: 11155111,
          txHash: `0x${'aa'.repeat(32)}`,
        }),
      ).rejects.toMatchObject({ code: 'TX_PENDING', status: 202 });

      await pool.query(`TRUNCATE ${CLAIM_TABLES.join(', ')}`);
      const inactive = await createHarness(pool, { seed: false });
      expect(await inactive.service.getSolanaAccount(FIXTURE_SOLANA)).toMatchObject({
        eligible: false,
        allocation: null,
      });
      expect('bound' in (await inactive.service.getSolanaAccount(FIXTURE_SOLANA))).toBe(false);
      await expect(
        inactive.service.reportVoucherClaim({
          poolId: '1',
          voucherId,
          account: FIXTURE_EVM_0,
          chainId: 11155111,
          txHash: `0x${'aa'.repeat(32)}`,
        }),
      ).rejects.toMatchObject({ code: 'SNAPSHOT_NOT_ACTIVE', status: 503 });
    });

    it('rejects voucher authorization when the stored binding proof is invalid', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      const pubkey = Buffer.from(solanaSigningKey().rawPublic);
      const voucherId = voucherIdFor(1n, `0x${pubkey.toString('hex')}` as Hex);
      await pool.query(
        `INSERT INTO solana_binding
           (environment, pool_id, solana_pubkey, evm_address, base58_address,
            app_domain, target_chain_id, nonce, deadline, evm_signature, solana_signature)
         VALUES ('testnet', '1', $1, $2, $3, $4, 11155111, $5, $6, $7, $8)`,
        [
          pubkey,
          FIXTURE_EVM_0,
          FIXTURE_SOLANA,
          harness.config.appDomain,
          randomNonce(),
          NOW + 300,
          `0x${'11'.repeat(65)}`,
          `0x${'22'.repeat(64)}`,
        ],
      );
      const request = await voucherRequestBody(harness, voucherId);
      await expect(harness.service.authorizeVoucher(request)).rejects.toMatchObject({
        code: 'CONFIG_MISMATCH',
        status: 503,
      });
    });

    it('reports voucher claims and exposes claimed/unclaimed voucher statuses', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      const voucherId1 = await bindFixtureVoucher(harness);
      const seed2 = `${'00'.repeat(31)}01`;
      const secret2 = solanaSigningKeyForSeed(seed2);
      const address2 = encodeBase58(secret2.rawPublic);
      const voucherId2 = voucherIdFor(1n, `0x${secret2.rawPublic.toString('hex')}` as Hex);
      await withMutationGuardsDisabled(pool, async (client) => {
        await client.query(
          `INSERT INTO airdrop_solana_allocation
             (environment, pool_id, solana_pubkey, solana_address, voucher_id, amount_usd, amount_wei, tier, protocols)
           VALUES ('testnet', '1', $1, $2, $3, '5', $4, 'T2', '{}')`,
          [secret2.rawPublic, address2, voucherId2, (5n * ETHER).toString()],
        );
      });
      const bind2 = await bindRequestFor(harness, {
        solanaAddress: address2,
        solanaSeedHex: seed2,
      });
      const bound2 = await harness.service.bindSolana(bind2.body);
      expect(bound2.binding.voucherId).toBe(voucherId2);

      const vouchersNonce1 = `0x${'31'.repeat(32)}` as Hex;
      const twoVouchers = await harness.service.getAccountVouchers({
        account: FIXTURE_EVM_0,
        chainId: 11155111,
        appDomain: harness.config.appDomain,
        environment: 'testnet',
        nonce: vouchersNonce1,
        deadline: NOW + 300,
        signature: await signAccountLookup(fixtureAccount(0), {
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          chainId: 11155111,
          nonce: vouchersNonce1,
          deadline: NOW + 300,
        }),
      });
      expect(twoVouchers.solanaVouchers).toHaveLength(2);
      expect(twoVouchers.solanaVouchers.map((item) => item.voucherId).sort()).toEqual(
        [voucherId1, voucherId2].sort(),
      );
      expect(
        (
          await harness.service.lookupSolanaBinding(
            buildSolanaLookupRequest({
              appDomain: harness.config.appDomain,
              environment: 'testnet',
              solanaAddress: address2,
              solanaSeedHex: seed2,
            }),
          )
        ).voucher,
      ).toMatchObject({
        voucherId: voucherId2,
        status: 'unclaimed',
        txHash: null,
      });

      const txHash = `0x${'dd'.repeat(32)}` as Hex;
      const amount = 25n * ETHER;
      const baseBody = {
        poolId: '1',
        voucherId: voucherId1,
        account: FIXTURE_EVM_0,
        chainId: 11155111,
        txHash,
      };
      for (const patch of [{ poolId: '2' }, { voucherId: '0x1234' }, { account: 'bad' }]) {
        await expect(
          harness.service.reportVoucherClaim({ ...baseBody, ...patch }),
        ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
      }
      await expect(
        harness.service.reportVoucherClaim({ ...baseBody, chainId: 84532 }),
      ).rejects.toMatchObject({ code: 'CHAIN_NOT_SUPPORTED', status: 422 });
      await expect(
        harness.service.reportVoucherClaim({ ...baseBody, voucherId: `0x${'77'.repeat(32)}` }),
      ).rejects.toMatchObject({ code: 'VOUCHER_NOT_FOUND', status: 404 });
      await expect(
        harness.service.reportVoucherClaim({ ...baseBody, account: FIXTURE_EVM_1 }),
      ).rejects.toMatchObject({ code: 'TX_PENDING', status: 202 });

      await expect(harness.service.reportVoucherClaim(baseBody)).rejects.toMatchObject({
        code: 'TX_PENDING',
        status: 202,
      });
      harness.chains.ethereum.setError('getReceipt', new Error('rpc down'));
      await expect(harness.service.reportVoucherClaim(baseBody)).rejects.toMatchObject({
        code: 'RPC_UNAVAILABLE',
      });
      harness.chains.ethereum.setError('getReceipt', null);
      harness.chains.ethereum.setReceipt({
        transactionHash: txHash,
        blockNumber: 101n,
        status: 'success',
        logs: [],
      });
      await expect(harness.service.reportVoucherClaim(baseBody)).rejects.toMatchObject({
        code: 'TX_PENDING',
      });
      harness.chains.ethereum.setReceipt({
        transactionHash: txHash,
        blockNumber: 90n,
        status: 'reverted',
        logs: [],
      });
      await expect(harness.service.reportVoucherClaim(baseBody)).rejects.toMatchObject({
        code: 'TX_VERIFICATION_FAILED',
      });

      const baseLog = voucherLog(FIXTURE_EVM_0, amount, txHash, voucherId1, 90n);
      const mismatchedLogs: ChainLog[][] = [
        [],
        [{ ...baseLog, address: BASE_DISTRIBUTOR }],
        [{ ...baseLog, topics: baseLog.topics.slice(0, 3) }],
        [
          {
            ...baseLog,
            topics: [`0x${'00'.repeat(32)}` as Hex, ...baseLog.topics.slice(1)],
          },
        ],
        [voucherLog(FIXTURE_EVM_0, amount, txHash, voucherId1, 95n, { poolId: 2n })],
        [voucherLog(FIXTURE_EVM_0, amount, txHash, `0x${'66'.repeat(32)}`)],
        [voucherLog(FIXTURE_EVM_0, amount, txHash, voucherId1, 95n, { credit: BASE_CREDIT })],
        [voucherLog(FIXTURE_EVM_0, amount, txHash, voucherId1, 95n, { to: FIXTURE_EVM_1 })],
        [voucherLog(FIXTURE_EVM_0, amount + 1n, txHash, voucherId1)],
      ];
      for (const logs of mismatchedLogs) {
        harness.chains.ethereum.setReceipt({
          transactionHash: txHash,
          blockNumber: 90n,
          status: 'success',
          logs,
        });
        await expect(harness.service.reportVoucherClaim(baseBody)).rejects.toMatchObject({
          code: 'TX_VERIFICATION_FAILED',
        });
      }
      harness.chains.ethereum.setReceipt({
        transactionHash: txHash,
        blockNumber: 90n,
        status: 'success',
        logs: [baseLog],
      });
      await expect(harness.service.reportVoucherClaim(baseBody)).rejects.toMatchObject({
        code: 'TX_VERIFICATION_FAILED',
      });
      harness.chains.ethereum.setError('readUsedVoucher', new Error('rpc down'));
      await expect(harness.service.reportVoucherClaim(baseBody)).rejects.toMatchObject({
        code: 'RPC_UNAVAILABLE',
      });
      harness.chains.ethereum.setError('readUsedVoucher', null);
      harness.chains.ethereum.setError('getFinalizedBlock', new Error('rpc down'));
      await expect(harness.service.reportVoucherClaim(baseBody)).rejects.toMatchObject({
        code: 'RPC_UNAVAILABLE',
      });
      harness.chains.ethereum.setError('getFinalizedBlock', null);
      harness.chains.ethereum.setUsedVoucher(1n, voucherId1, true);

      const claimed = await harness.service.reportVoucherClaim(baseBody);
      expect(claimed).toEqual({
        poolId: '1',
        voucherId: voucherId1,
        account: FIXTURE_EVM_0,
        chainId: 11155111,
        status: 'claimed',
        txHash,
        blockNumber: '90',
        amountWei: amount.toString(),
      });
      expect(await harness.service.reportVoucherClaim(baseBody)).toEqual(claimed);
      await expect(
        harness.service.reportVoucherClaim({ ...baseBody, txHash: `0x${'ee'.repeat(32)}` }),
      ).rejects.toMatchObject({ code: 'VOUCHER_ALREADY_USED', status: 409 });

      const vouchersNonce2 = `0x${'32'.repeat(32)}` as Hex;
      const afterClaim = await harness.service.getAccountVouchers({
        account: FIXTURE_EVM_0,
        chainId: 11155111,
        appDomain: harness.config.appDomain,
        environment: 'testnet',
        nonce: vouchersNonce2,
        deadline: NOW + 300,
        signature: await signAccountLookup(fixtureAccount(0), {
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          chainId: 11155111,
          nonce: vouchersNonce2,
          deadline: NOW + 300,
        }),
      });
      const byVoucher = new Map(afterClaim.solanaVouchers.map((item) => [item.voucherId, item]));
      expect(byVoucher.get(voucherId1)).toMatchObject({
        status: 'claimed',
        txHash,
      });
      expect(byVoucher.get(voucherId2)).toMatchObject({
        status: 'unclaimed',
        txHash: null,
      });
      const solana1 = await harness.service.lookupSolanaBinding(
        buildSolanaLookupRequest({
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          solanaAddress: FIXTURE_SOLANA,
        }),
      );
      expect(solana1.voucher).toEqual({
        voucherId: voucherId1,
        claimChainId: 11155111,
        status: 'claimed',
        txHash,
      });
      const solana2 = await harness.service.lookupSolanaBinding(
        buildSolanaLookupRequest({
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          solanaAddress: address2,
          solanaSeedHex: seed2,
        }),
      );
      expect(solana2.voucher).toMatchObject({
        voucherId: voucherId2,
        status: 'unclaimed',
        txHash: null,
      });
    });

    it('orphans a voucher report when the block hash changes between verification and commit', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      const voucherId = voucherIdFor(
        1n,
        `0x${solanaSigningKey().rawPublic.toString('hex')}` as Hex,
      );
      const txHash = `0x${'bc'.repeat(32)}` as Hex;
      const amount = 25n * ETHER;
      harness.chains.ethereum.setReceipt({
        transactionHash: txHash,
        blockNumber: 90n,
        status: 'success',
        logs: [voucherLog(FIXTURE_EVM_0, amount, txHash, voucherId, 90n)],
      });
      harness.chains.ethereum.setUsedVoucher(1n, voucherId, true);

      const getBlockHash = harness.chains.ethereum.getBlockHash.bind(harness.chains.ethereum);
      let calls = 0;
      harness.chains.ethereum.getBlockHash = async (blockNumber) => {
        calls += 1;
        if (calls === 2) {
          harness.chains.ethereum.setBlockHash(90n, `0x${'fe'.repeat(32)}` as Hex);
        }
        return await getBlockHash(blockNumber);
      };

      await expect(
        harness.service.reportVoucherClaim({
          poolId: '1',
          voucherId,
          account: FIXTURE_EVM_0,
          chainId: 11155111,
          txHash,
        }),
      ).rejects.toMatchObject({ code: 'TX_PENDING', status: 202 });
      expect(await findVoucherRecord(pool, 'testnet', 1n, voucherId)).toBeNull();
      const audit = await pool.query<{ action: string }>(
        'SELECT action FROM airdrop_reorg_audit ORDER BY id',
      );
      expect(audit.rows).toEqual([{ action: 'orphaned' }]);
    });

    it('keeps disabled tracked voucher chains queryable and reportable while refusing new signing', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, {
        chainOverrides: { ethereum: { enabled: false, tracked: true } },
      });
      const { body: bindBody } = await bindRequestFor(harness);
      const bound = await harness.service.bindSolana(bindBody);
      const state = await harness.service.lookupSolanaBinding(
        buildSolanaLookupRequest({
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          solanaAddress: FIXTURE_SOLANA,
        }),
      );
      expect(state.voucher?.status).toBe('unclaimed');
      const authorization = await voucherRequestBody(harness, bound.binding.voucherId);
      await expect(harness.service.authorizeVoucher(authorization)).rejects.toMatchObject({
        code: 'CHAIN_NOT_SUPPORTED',
        status: 422,
      });
      const txHash = `0x${'ab'.repeat(32)}` as Hex;
      const amount = 25n * ETHER;
      harness.chains.ethereum.setReceipt({
        transactionHash: txHash,
        blockNumber: 90n,
        status: 'success',
        logs: [voucherLog(FIXTURE_EVM_0, amount, txHash, bound.binding.voucherId, 90n)],
      });
      harness.chains.ethereum.setUsedVoucher(1n, bound.binding.voucherId, true);
      const reported = await harness.service.reportVoucherClaim({
        poolId: '1',
        voucherId: bound.binding.voucherId,
        account: FIXTURE_EVM_0,
        chainId: 11155111,
        txHash,
      });
      expect(reported.status).toBe('claimed');
      const vouchersNonce3 = `0x${'33'.repeat(32)}` as Hex;
      const account = await harness.service.getAccountVouchers({
        account: FIXTURE_EVM_0,
        chainId: 11155111,
        appDomain: harness.config.appDomain,
        environment: 'testnet',
        nonce: vouchersNonce3,
        deadline: NOW + 300,
        signature: await signAccountLookup(fixtureAccount(0), {
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          chainId: 11155111,
          nonce: vouchersNonce3,
          deadline: NOW + 300,
        }),
      });
      expect(account.solanaVouchers[0]).toMatchObject({ status: 'claimed', txHash });
    });

    it('maps voucher signer failures to SIGNER_UNAVAILABLE after persisting the intent', async () => {
      const pool = getPool();
      const baseHarness = await createHarness(pool, { seed: false });
      const evmSigner = createLocalSigner({
        privateKey: generatePrivateKey(),
        environment: 'testnet',
        nodeEnv: 'test',
      });
      const voucherKey = generatePrivateKey();
      const voucherAccount = privateKeyToAccount(voucherKey);
      const voucherAddress = voucherAccount.address.toLowerCase() as `0x${string}`;
      const evmAddress = await evmSigner.getAddress();
      const chains = buildChains(evmAddress, voucherAddress);
      const config = buildConfig(evmAddress, voucherAddress);
      const failingVoucherSigner = {
        getAddress: async () => voucherAddress,
        signDigest: async () => {
          throw new Error('voucher signer down');
        },
      };
      const service = createAirdropService({
        config,
        pool,
        evmSigner,
        voucherSigner: failingVoucherSigner,
        readers: new Map([
          [11155111, chains.ethereum],
          [84532, chains.base],
        ]),
        nowSeconds: () => NOW,
      });
      await service.seedFixture(FIXTURE_GLOBAL);
      const harnessLike = {
        ...baseHarness,
        service,
        config,
        evmSigner,
        voucherSigner: failingVoucherSigner,
        chains,
      } as unknown as Harness;
      const bind = await bindRequestFor(harnessLike);
      const bound = await service.bindSolana(bind.body);
      const voucherBody = await voucherRequestBody(harnessLike, bound.binding.voucherId);
      await expect(service.authorizeVoucher(voucherBody)).rejects.toMatchObject({
        code: 'SIGNER_UNAVAILABLE',
        status: 503,
      });
      const intents = await pool.query<{ response_json: unknown }>(
        `SELECT response_json FROM airdrop_intent WHERE action = 'voucher_authorize'`,
      );
      expect(intents.rows[0]?.response_json).toBeNull();
      const auth = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM airdrop_authorization',
      );
      expect(auth.rows[0]?.count).toBe('0');
    });
  });

  describe('signed write verification hooks and HTTP rate limiting', () => {
    it('invokes onVerified only after cryptographic verification and startup readiness', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      const events: string[] = [];
      const verifiedSubjects: VerifiedRateLimitSubject[] = [];
      const invalidMerkle = {
        ...(await merkleRequestBody(harness)),
        signature: `0x${'11'.repeat(65)}` as Hex,
      };
      await expect(
        harness.service.authorizeMerkle(invalidMerkle, {
          onVerified: (subject) => {
            events.push('merkle');
            verifiedSubjects.push(subject);
          },
        }),
      ).rejects.toMatchObject({ code: 'INVALID_SIGNATURE' });
      expect(events).toEqual([]);
      const merkleBody = await merkleRequestBody(harness);
      await harness.service.authorizeMerkle(merkleBody, {
        onVerified: (subject) => {
          events.push('merkle');
          verifiedSubjects.push(subject);
        },
      });
      expect(events).toEqual(['merkle']);
      expect(verifiedSubjects).toEqual([{ evmAddress: FIXTURE_EVM_0 }]);

      const { body: bindBody } = await bindRequestFor(harness);
      const invalidBind = { ...bindBody, solanaSignature: `0x${'11'.repeat(64)}` as Hex };
      await expect(
        harness.service.bindSolana(invalidBind, {
          onVerified: (subject) => {
            events.push('bind');
            verifiedSubjects.push(subject);
          },
        }),
      ).rejects.toMatchObject({ code: 'INVALID_SIGNATURE' });
      expect(events).toEqual(['merkle']);
      const validBind = await bindRequestFor(harness);
      const bound = await harness.service.bindSolana(validBind.body, {
        onVerified: (subject) => {
          events.push('bind');
          verifiedSubjects.push(subject);
        },
      });
      expect(events).toEqual(['merkle', 'bind']);
      expect(verifiedSubjects).toEqual([
        { evmAddress: FIXTURE_EVM_0 },
        { evmAddress: FIXTURE_EVM_0, solanaAddress: FIXTURE_SOLANA },
      ]);

      const voucherBody = await voucherRequestBody(harness, bound.binding.voucherId);
      const invalidVoucher = {
        ...voucherBody,
        signature: `0x${'11'.repeat(65)}` as Hex,
      };
      await expect(
        harness.service.authorizeVoucher(invalidVoucher, {
          onVerified: (subject) => {
            events.push('voucher');
            verifiedSubjects.push(subject);
          },
        }),
      ).rejects.toMatchObject({ code: 'INVALID_SIGNATURE' });
      expect(events).toEqual(['merkle', 'bind']);
      await harness.service.authorizeVoucher(voucherBody, {
        onVerified: (subject) => {
          events.push('voucher');
          verifiedSubjects.push(subject);
        },
      });
      expect(events).toEqual(['merkle', 'bind', 'voucher']);
      expect(verifiedSubjects).toEqual([
        { evmAddress: FIXTURE_EVM_0 },
        { evmAddress: FIXTURE_EVM_0, solanaAddress: FIXTURE_SOLANA },
        { evmAddress: FIXTURE_EVM_0 },
      ]);

      const mismatch = await createHarness(pool);
      mismatch.chains.ethereum.campaign!.credit = BASE_CREDIT;
      let mismatchCalls = 0;
      await expect(
        mismatch.service.authorizeMerkle(await merkleRequestBody(mismatch), {
          onVerified: () => {
            mismatchCalls += 1;
          },
        }),
      ).rejects.toMatchObject({ code: 'CONFIG_MISMATCH' });
      expect(mismatchCalls).toBe(0);
    });

    it('does not charge subject quota for unsigned claim reports across the campaign', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, {
        configOverrides: { rateLimit: TEST_RATE_LIMIT },
      });
      await insertLock(pool, FIXTURE_EVM_0, 11155111);
      await withClaimHttp(harness.service, harness.config, async (baseUrl) => {
        for (let index = 0; index < 5; index += 1) {
          const hash = `0x${(index + 1).toString(16).padStart(64, '0')}`;
          const merkle = await postClaim(baseUrl, '/v1/airdrop/merkle/claims', {
            campaignId: '1',
            chainId: 11155111,
            account: FIXTURE_EVM_0,
            txHash: hash,
          });
          expect(merkle.status, 'merkle report').toBe(202);
          const voucher = await postClaim(baseUrl, '/v1/airdrop/vouchers/claims', {
            poolId: '1',
            voucherId: hash,
            account: FIXTURE_EVM_0,
            chainId: 11155111,
            txHash: hash,
          });
          expect(voucher.status, 'voucher report').toBe(404);
        }
        const merkleAuth = await postClaim(
          baseUrl,
          '/v1/airdrop/merkle/authorizations',
          await merkleRequestBody(harness),
        );
        expect(merkleAuth.status).toBe(200);
        const bindBody = await bindRequestFor(harness);
        const bind = await postClaim(baseUrl, '/v1/airdrop/solana/bindings', bindBody.body);
        expect(bind.status).toBe(200);
      });
    });

    it('does not consume subject quota for signed routes that fail before verification', async () => {
      const pool = getPool();
      for (const mode of ['config', 'rpc'] as const) {
        await pool.query(`TRUNCATE ${CLAIM_TABLES.join(', ')}`);
        const harness = await createHarness(pool, {
          configOverrides: { rateLimit: TEST_RATE_LIMIT },
        });
        if (mode === 'config') harness.chains.ethereum.campaign!.credit = BASE_CREDIT;
        else harness.chains.ethereum.failReads = true;
        await withClaimHttp(harness.service, harness.config, async (baseUrl) => {
          for (let index = 0; index < 5; index += 1) {
            const degraded = await postClaim(
              baseUrl,
              '/v1/airdrop/merkle/authorizations',
              await merkleRequestBody(harness),
            );
            expect(degraded.status, mode).toBe(503);
          }
          if (mode === 'config') {
            harness.chains.ethereum.campaign!.credit = ETH_CREDIT;
          } else {
            harness.chains.ethereum.failReads = false;
          }
          const first = await postClaim(
            baseUrl,
            '/v1/airdrop/merkle/authorizations',
            await merkleRequestBody(harness),
          );
          expect(first.status, mode).toBe(200);
          const second = await postClaim(
            baseUrl,
            '/v1/airdrop/merkle/authorizations',
            await merkleRequestBody(harness),
          );
          expect(second.status, mode).toBe(200);
          const third = await postClaim(
            baseUrl,
            '/v1/airdrop/merkle/authorizations',
            await merkleRequestBody(harness),
          );
          expect(third.status, mode).toBe(429);
        });
      }
    });

    it('atomically enforces the subject limit across concurrent verified requests', async () => {
      const pool = getPool();
      const baseSigner = createLocalSigner({
        privateKey: generatePrivateKey(),
        environment: 'testnet',
        nodeEnv: 'test',
      });
      let signCalls = 0;
      const slowSigner = {
        getAddress: async () => await baseSigner.getAddress(),
        signDigest: async (digest: Hex) => {
          signCalls += 1;
          await sleep(25);
          return await baseSigner.signDigest(digest);
        },
      };
      let connectCalls = 0;
      const delayedPool = new Proxy(pool, {
        get(target, prop) {
          if (prop === 'connect') {
            return async () => {
              connectCalls += 1;
              await sleep(25);
              return await target.connect();
            };
          }
          const value = Reflect.get(target, prop, target);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
      const harness = await createHarness(delayedPool, {
        evmSigner: slowSigner,
        configOverrides: { rateLimit: TEST_RATE_LIMIT },
      });
      const signBaseline = signCalls;
      const connectBaseline = connectCalls;
      const bodies: Array<Awaited<ReturnType<typeof merkleRequestBody>>> = [];
      for (let index = 0; index < TEST_RATE_LIMIT.perAddressMax + 5; index += 1) {
        bodies.push(await merkleRequestBody(harness));
      }
      await withClaimHttp(harness.service, harness.config, async (baseUrl) => {
        const responses = await Promise.all(
          bodies.map((body) => postClaim(baseUrl, '/v1/airdrop/merkle/authorizations', body)),
        );
        const statuses = responses.map((response) => response.status).sort((a, b) => a - b);
        expect(statuses).toEqual([200, 409, 429, 429, 429, 429, 429]);
        for (const response of responses.filter((res) => res.status === 429)) {
          expect(response.headers.get('retry-after')).toBeTruthy();
        }
      });
      expect(signCalls - signBaseline).toBe(1);
      expect(connectCalls - connectBaseline).toBe(3);
      const intents = await pool.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM airdrop_intent WHERE action = 'merkle_authorize'`,
      );
      expect(intents.rows[0]?.count).toBe('1');
      const auths = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM airdrop_authorization',
      );
      expect(auths.rows[0]?.count).toBe('1');
    });
  });

  describe('reconciliation', () => {
    const simpleChains = { base: { enabled: false, tracked: false } };

    it('does not advance the cursor while no snapshot is active', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, {
        seed: false,
        chainOverrides: simpleChains,
      });
      harness.chains.ethereum.finalizedBlock = 90n;
      harness.chains.ethereum.addLog(
        merkleLog(FIXTURE_EVM_0, 10n * ETHER, `0x${'ef'.repeat(32)}` as Hex, 80n),
      );
      expect((await harness.service.reconcile()).chains).toEqual([]);
      const rows = await pool.query('SELECT * FROM airdrop_sync_state');
      expect(rows.rows).toHaveLength(0);
    });

    it('skips the empty active-anchor queries once the stored cursor has reached finalized', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, { chainOverrides: simpleChains });
      const anchorSql: string[] = [];
      const original = pool.query.bind(pool);
      vi.spyOn(pool, 'query').mockImplementation((async (text: string, params?: unknown[]) => {
        const sql = String(text);
        if (
          sql.includes('orphaned_at IS NULL') &&
          (sql.includes('FROM airdrop_record') || sql.includes('FROM voucher_record'))
        ) {
          anchorSql.push(sql);
        }
        return original(text as never, params as never);
      }) as typeof pool.query);

      harness.chains.ethereum.finalizedBlock = 100n;
      await harness.service.reconcile();
      expect(anchorSql).toHaveLength(2);

      anchorSql.length = 0;
      await harness.service.reconcile();
      expect(anchorSql).toHaveLength(0);

      harness.chains.ethereum.finalizedBlock = 90n;
      await harness.service.reconcile();
      expect(anchorSql).toHaveLength(0);

      harness.chains.ethereum.finalizedBlock = 110n;
      await harness.service.reconcile();
      expect(anchorSql).toHaveLength(2);
    });

    it('reconciles merkle and voucher events, writes voucher records without bindings and advances monotonically', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, { chainOverrides: simpleChains });
      const voucherId = voucherIdFor(
        1n,
        `0x${solanaSigningKey().rawPublic.toString('hex')}` as Hex,
      );
      const merkleTx = `0x${'aa'.repeat(32)}` as Hex;
      const voucherTx = `0x${'bb'.repeat(32)}` as Hex;
      harness.chains.ethereum.finalizedBlock = 100n;
      harness.chains.ethereum.addLog(merkleLog(FIXTURE_EVM_0, 10n * ETHER, merkleTx, 80n));
      harness.chains.ethereum.setClaimed(1n, FIXTURE_EVM_0, 10n * ETHER);
      harness.chains.ethereum.addLog(
        voucherLog(FIXTURE_EVM_0, 25n * ETHER, voucherTx, voucherId, 85n),
      );
      harness.chains.ethereum.setUsedVoucher(1n, voucherId, true);

      const round1 = await harness.service.reconcile();
      expect(round1.chains).toEqual([
        {
          chainId: 11155111,
          fromBlock: '0',
          toBlock: '100',
          merkleEvents: 1,
          voucherEvents: 1,
        },
      ]);
      const claimRecords = await pool.query<{ tx_hash: string }>(
        'SELECT tx_hash FROM airdrop_record WHERE account = $1',
        [FIXTURE_EVM_0],
      );
      expect(claimRecords.rows[0]?.tx_hash).toBe(merkleTx);
      const voucherRecords = await pool.query<{
        evm_address: string;
        tx_hash: string;
        solana_pubkey: Buffer;
      }>('SELECT evm_address, tx_hash, solana_pubkey FROM voucher_record');
      expect(voucherRecords.rows[0]?.evm_address).toBe(FIXTURE_EVM_0);
      expect(voucherRecords.rows[0]?.tx_hash).toBe(voucherTx);
      expect(Buffer.from(voucherRecords.rows[0]!.solana_pubkey).toString('hex')).toBe(
        solanaSigningKey().rawPublic.toString('hex'),
      );
      const bindings = await pool.query('SELECT * FROM solana_binding');
      expect(bindings.rows).toHaveLength(0);
      const sync = await pool.query<{ finalized_block: string }>(
        'SELECT finalized_block FROM airdrop_sync_state WHERE chain_id = 11155111',
      );
      expect(sync.rows[0]?.finalized_block).toBe('100');

      await pool.query(
        `INSERT INTO solana_binding
           (environment, pool_id, solana_pubkey, evm_address, base58_address)
         VALUES ('testnet', '1', $1, $2, $3)`,
        [Buffer.from(solanaSigningKey().rawPublic), FIXTURE_EVM_0, FIXTURE_SOLANA],
      );
      const solanaState = await harness.service.lookupSolanaBinding(
        buildSolanaLookupRequest({
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          solanaAddress: FIXTURE_SOLANA,
        }),
      );
      expect(solanaState.voucher).toEqual({
        voucherId,
        claimChainId: 11155111,
        status: 'claimed',
        txHash: voucherTx,
      });
      const vouchersNonce4 = `0x${'34'.repeat(32)}` as Hex;
      const accountState = await harness.service.getAccountVouchers({
        account: FIXTURE_EVM_0,
        chainId: 11155111,
        appDomain: harness.config.appDomain,
        environment: 'testnet',
        nonce: vouchersNonce4,
        deadline: NOW + 300,
        signature: await signAccountLookup(fixtureAccount(0), {
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          chainId: 11155111,
          nonce: vouchersNonce4,
          deadline: NOW + 300,
        }),
      });
      expect(accountState.solanaVouchers).toEqual([
        expect.objectContaining({ voucherId, status: 'claimed', txHash: voucherTx }),
      ]);

      harness.chains.ethereum.finalizedBlock = 120n;
      const merkleTx2 = `0x${'cc'.repeat(32)}` as Hex;
      harness.chains.ethereum.addLog(merkleLog(FIXTURE_EVM_1, 50n * ETHER, merkleTx2, 110n));
      harness.chains.ethereum.setClaimed(1n, FIXTURE_EVM_1, 50n * ETHER);
      const round2 = await harness.service.reconcile();
      expect(round2.chains[0]).toEqual({
        chainId: 11155111,
        fromBlock: '101',
        toBlock: '120',
        merkleEvents: 1,
        voucherEvents: 0,
      });
      const sync2 = await pool.query<{ finalized_block: string }>(
        'SELECT finalized_block FROM airdrop_sync_state WHERE chain_id = 11155111',
      );
      expect(sync2.rows[0]?.finalized_block).toBe('120');

      harness.chains.ethereum.finalizedBlock = 90n;
      const round3 = await harness.service.reconcile();
      expect(round3.chains[0]?.fromBlock).toBe('121');
      expect(round3.chains[0]?.merkleEvents).toBe(0);
      const sync3 = await pool.query<{ finalized_block: string }>(
        'SELECT finalized_block FROM airdrop_sync_state WHERE chain_id = 11155111',
      );
      expect(sync3.rows[0]?.finalized_block).toBe('120');
    });

    it('rewinds to the last canonical checkpoint and reinstates replaced events after a reorg', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, {
        chainOverrides: simpleChains,
        configOverrides: { logBlockRange: 100n },
      });
      const oldClaimTx = `0x${'11'.repeat(32)}` as Hex;
      const newClaimTx = `0x${'22'.repeat(32)}` as Hex;
      const oldVoucherTx = `0x${'33'.repeat(32)}` as Hex;
      const newVoucherTx = `0x${'44'.repeat(32)}` as Hex;
      const voucherId = voucherIdFor(
        1n,
        `0x${solanaSigningKey().rawPublic.toString('hex')}` as Hex,
      );
      harness.chains.ethereum.finalizedBlock = 299n;
      harness.chains.ethereum.addLog(merkleLog(FIXTURE_EVM_0, 10n * ETHER, oldClaimTx, 180n));
      harness.chains.ethereum.setClaimed(1n, FIXTURE_EVM_0, 10n * ETHER);
      harness.chains.ethereum.addLog(
        voucherLog(FIXTURE_EVM_0, 25n * ETHER, oldVoucherTx, voucherId, 185n),
      );
      harness.chains.ethereum.setUsedVoucher(1n, voucherId, true);

      await harness.service.reconcile();
      const before = await pool.query<{ block_number: string }>(
        `SELECT block_number
         FROM airdrop_finalized_checkpoint
         WHERE chain_id = 11155111
         ORDER BY block_number`,
      );
      expect(before.rows.map((row) => String(row.block_number))).toEqual(['99', '199', '299']);

      const reorgedClaimHash = `0x${'aa'.repeat(32)}` as Hex;
      const reorgedVoucherHash = `0x${'bb'.repeat(32)}` as Hex;
      harness.chains.ethereum.logs = [
        merkleLog(FIXTURE_EVM_0, 10n * ETHER, newClaimTx, 150n, {
          blockHash: reorgedClaimHash,
        }),
        voucherLog(FIXTURE_EVM_0, 25n * ETHER, newVoucherTx, voucherId, 160n, {
          blockHash: reorgedVoucherHash,
        }),
      ];
      harness.chains.ethereum.setBlockHash(150n, reorgedClaimHash);
      harness.chains.ethereum.setBlockHash(160n, reorgedVoucherHash);
      harness.chains.ethereum.setBlockHash(199n, `0x${'cc'.repeat(32)}` as Hex);
      harness.chains.ethereum.setBlockHash(299n, `0x${'dd'.repeat(32)}` as Hex);
      harness.chains.ethereum.setBlockHash(320n, `0x${'ee'.repeat(32)}` as Hex);
      harness.chains.ethereum.finalizedBlock = 320n;

      const recovered = await harness.service.reconcile();
      expect(recovered.chains[0]).toMatchObject({
        fromBlock: '100',
        toBlock: '320',
        merkleEvents: 1,
        voucherEvents: 1,
      });
      const claims = await pool.query<{
        tx_hash: string;
        orphaned_at: string | null;
      }>('SELECT tx_hash, orphaned_at FROM airdrop_record');
      expect(claims.rows).toEqual([{ tx_hash: newClaimTx, orphaned_at: null }]);
      const vouchers = await pool.query<{
        tx_hash: string;
        orphaned_at: string | null;
      }>('SELECT tx_hash, orphaned_at FROM voucher_record');
      expect(vouchers.rows).toEqual([{ tx_hash: newVoucherTx, orphaned_at: null }]);

      const audit = await pool.query<{
        table_name: string;
        action: string;
        before_tx: string;
      }>(
        `SELECT table_name,
                action,
                row_before->>'tx_hash' AS before_tx
         FROM airdrop_reorg_audit
         ORDER BY id`,
      );
      expect(audit.rows).toEqual([
        { table_name: 'airdrop_record', action: 'orphaned', before_tx: oldClaimTx },
        { table_name: 'voucher_record', action: 'orphaned', before_tx: oldVoucherTx },
        { table_name: 'airdrop_record', action: 'reinstated', before_tx: oldClaimTx },
        { table_name: 'voucher_record', action: 'reinstated', before_tx: oldVoucherTx },
      ]);
      const checkpoints = await pool.query<{ block_number: string }>(
        `SELECT block_number
         FROM airdrop_finalized_checkpoint
         WHERE chain_id = 11155111
         ORDER BY block_number`,
      );
      expect(checkpoints.rows.map((row) => String(row.block_number))).toEqual([
        '99',
        '199',
        '299',
        '320',
      ]);
    });

    it('orphans active records from a reorg above the cursor and reinstates only canonical replacements', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, { chainOverrides: simpleChains });
      harness.chains.ethereum.finalizedBlock = 100n;
      await harness.service.reconcile();

      const oldBlock105 = (await harness.chains.ethereum.getBlockHash(105n))!;
      const oldBlock106 = (await harness.chains.ethereum.getBlockHash(106n))!;
      const oldClaimTx0 = `0x${'51'.repeat(32)}` as Hex;
      const oldClaimTx1 = `0x${'52'.repeat(32)}` as Hex;
      const replacementTx1 = `0x${'53'.repeat(32)}` as Hex;
      await pool.query(
        `INSERT INTO airdrop_record
           (environment, campaign_id, account, chain_id, amount_wei, tx_hash, block_number, block_hash, log_index)
         VALUES
           ('testnet', 1, $1, 11155111, $2, $3, 105, $4, 0),
           ('testnet', 1, $5, 11155111, $6, $7, 106, $8, 0)`,
        [
          FIXTURE_EVM_0,
          (10n * ETHER).toString(),
          oldClaimTx0,
          oldBlock105,
          FIXTURE_EVM_1,
          (50n * ETHER).toString(),
          oldClaimTx1,
          oldBlock106,
        ],
      );

      const reorgedBlock110 = `0x${'61'.repeat(32)}` as Hex;
      const reorgedBlock120 = `0x${'62'.repeat(32)}` as Hex;
      harness.chains.ethereum.logs = [
        merkleLog(FIXTURE_EVM_1, 50n * ETHER, replacementTx1, 110n, {
          blockHash: reorgedBlock110,
        }),
      ];
      harness.chains.ethereum.setClaimed(1n, FIXTURE_EVM_1, 50n * ETHER);
      harness.chains.ethereum.setBlockHash(105n, `0x${'63'.repeat(32)}` as Hex);
      harness.chains.ethereum.setBlockHash(106n, `0x${'64'.repeat(32)}` as Hex);
      harness.chains.ethereum.setBlockHash(110n, reorgedBlock110);
      harness.chains.ethereum.setBlockHash(120n, reorgedBlock120);
      harness.chains.ethereum.finalizedBlock = 120n;

      const result = await harness.service.reconcile();
      expect(result.chains[0]).toMatchObject({
        fromBlock: '101',
        toBlock: '120',
        merkleEvents: 1,
      });
      expect(await findAirdropRecord(pool, 'testnet', 1n, FIXTURE_EVM_0)).toBeNull();
      const replacement = await findAirdropRecord(pool, 'testnet', 1n, FIXTURE_EVM_1);
      expect(replacement?.txHash).toBe(replacementTx1);
      expect(replacement?.blockNumber).toBe(110n);
      expect(replacement?.orphanedAt).toBeNull();
      const allClaims = await pool.query<{
        account: string;
        tx_hash: string;
        orphaned_at: string | null;
      }>(
        `SELECT account, tx_hash, orphaned_at
         FROM airdrop_record
         ORDER BY account`,
      );
      expect(allClaims.rows).toEqual([
        { account: FIXTURE_EVM_1, tx_hash: replacementTx1, orphaned_at: null },
        { account: FIXTURE_EVM_0, tx_hash: oldClaimTx0, orphaned_at: expect.any(Date) },
      ]);
      const audit = await pool.query<{ action: string; count: string }>(
        `SELECT action, count(*)::text AS count
         FROM airdrop_reorg_audit
         GROUP BY action
         ORDER BY action`,
      );
      expect(audit.rows).toEqual([
        { action: 'orphaned', count: '2' },
        { action: 'reinstated', count: '1' },
      ]);
    });

    it('ignores logs that do not decode as current campaign events', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, { chainOverrides: simpleChains });
      harness.chains.ethereum.finalizedBlock = 100n;
      const tx = `0x${'12'.repeat(32)}` as Hex;
      const valid = merkleLog(FIXTURE_EVM_0, 10n * ETHER, tx, 80n);
      harness.chains.ethereum.addLog({
        ...valid,
        topics: [valid.topics[0]!],
      });
      harness.chains.ethereum.addLog(
        merkleLog(FIXTURE_EVM_0, 10n * ETHER, tx, 81n, { credit: BASE_CREDIT }),
      );
      const voucherLogBase = voucherLog(
        FIXTURE_EVM_0,
        25n * ETHER,
        tx,
        `0x${'77'.repeat(32)}`,
        90n,
      );
      harness.chains.ethereum.addLog({
        ...voucherLogBase,
        topics: [voucherLogBase.topics[0]!],
      });
      harness.chains.ethereum.addLog(
        voucherLog(FIXTURE_EVM_0, 25n * ETHER, tx, `0x${'77'.repeat(32)}`, 91n, {
          poolId: 2n,
        }),
      );
      harness.chains.ethereum.addLog(
        voucherLog(FIXTURE_EVM_0, 25n * ETHER, tx, `0x${'77'.repeat(32)}`, 92n, {
          credit: BASE_CREDIT,
        }),
      );

      const result = await harness.service.reconcile();
      expect(result.chains[0]).toMatchObject({
        merkleEvents: 0,
        voucherEvents: 0,
        toBlock: '100',
      });
      expect((await pool.query('SELECT * FROM airdrop_record')).rows).toHaveLength(0);
      expect((await pool.query('SELECT * FROM voucher_record')).rows).toHaveLength(0);
      const sync = await pool.query<{ finalized_block: string }>(
        'SELECT finalized_block FROM airdrop_sync_state WHERE chain_id = 11155111',
      );
      expect(sync.rows[0]?.finalized_block).toBe('100');
    });

    it('fails closed without advancing the cursor on inconsistent relevant events', async () => {
      const pool = getPool();
      const voucherId = voucherIdFor(
        1n,
        `0x${solanaSigningKey().rawPublic.toString('hex')}` as Hex,
      );
      const unknownVoucherId = `0x${'77'.repeat(32)}` as Hex;
      const tx = `0x${'12'.repeat(32)}` as Hex;
      const cases: Array<[string, (harness: Harness) => void]> = [
        [
          'missing merkle allocation',
          (harness) => {
            harness.chains.ethereum.addLog(merkleLog(ZERO_ADDRESS, 10n * ETHER, tx, 80n));
          },
        ],
        [
          'merkle amount mismatch',
          (harness) => {
            harness.chains.ethereum.addLog(merkleLog(FIXTURE_EVM_0, 11n * ETHER, tx, 80n));
          },
        ],
        [
          'merkle recipient mismatch',
          (harness) => {
            harness.chains.ethereum.addLog(
              merkleLog(FIXTURE_EVM_0, 10n * ETHER, tx, 80n, { to: FIXTURE_EVM_1 }),
            );
          },
        ],
        [
          'claimed readback mismatch',
          (harness) => {
            harness.chains.ethereum.addLog(merkleLog(FIXTURE_EVM_2, 100n * ETHER, tx, 80n));
            harness.chains.ethereum.setClaimed(1n, FIXTURE_EVM_2, 101n * ETHER);
          },
        ],
        [
          'missing voucher allocation',
          (harness) => {
            harness.chains.ethereum.addLog(
              voucherLog(FIXTURE_EVM_0, 25n * ETHER, tx, unknownVoucherId, 81n),
            );
            harness.chains.ethereum.setUsedVoucher(1n, unknownVoucherId, true);
          },
        ],
        [
          'voucher amount mismatch',
          (harness) => {
            harness.chains.ethereum.addLog(
              voucherLog(FIXTURE_EVM_0, 26n * ETHER, tx, voucherId, 81n),
            );
            harness.chains.ethereum.setUsedVoucher(1n, voucherId, true);
          },
        ],
        [
          'voucher recipient mismatch',
          (harness) => {
            harness.chains.ethereum.addLog(
              voucherLog(FIXTURE_EVM_0, 25n * ETHER, tx, voucherId, 81n, {
                to: FIXTURE_EVM_1,
              }),
            );
            harness.chains.ethereum.setUsedVoucher(1n, voucherId, true);
          },
        ],
        [
          'usedVoucher readback mismatch',
          (harness) => {
            harness.chains.ethereum.addLog(
              voucherLog(FIXTURE_EVM_0, 25n * ETHER, tx, voucherId, 81n),
            );
          },
        ],
      ];

      for (const [name, arrange] of cases) {
        await pool.query(`TRUNCATE ${CLAIM_TABLES.join(', ')}`);
        const harness = await createHarness(pool, { chainOverrides: simpleChains });
        harness.chains.ethereum.finalizedBlock = 100n;
        arrange(harness);

        await expect(harness.service.reconcile(), name).rejects.toMatchObject({
          code: 'CONFIG_MISMATCH',
        });
        expect((await pool.query('SELECT * FROM airdrop_record')).rows, name).toHaveLength(0);
        expect((await pool.query('SELECT * FROM voucher_record')).rows, name).toHaveLength(0);
        expect((await pool.query('SELECT * FROM airdrop_sync_state')).rows, name).toHaveLength(0);
      }
    });

    it('rolls back earlier writes when a later record conflicts in the chunk transaction', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, { chainOverrides: simpleChains });
      const existingTx = `0x${'aa'.repeat(32)}` as Hex;
      const firstTx = `0x${'bb'.repeat(32)}` as Hex;
      const secondTx = `0x${'cc'.repeat(32)}` as Hex;
      await pool.query(
        `INSERT INTO airdrop_record
           (environment, campaign_id, account, chain_id, amount_wei, tx_hash, block_number)
         VALUES ('testnet', 1, $1, 11155111, $2, $3, 70)`,
        [FIXTURE_EVM_1, (50n * ETHER).toString(), existingTx],
      );
      harness.chains.ethereum.finalizedBlock = 100n;
      harness.chains.ethereum.addLog(merkleLog(FIXTURE_EVM_0, 10n * ETHER, firstTx, 80n));
      harness.chains.ethereum.addLog(merkleLog(FIXTURE_EVM_1, 50n * ETHER, secondTx, 81n));
      harness.chains.ethereum.setClaimed(1n, FIXTURE_EVM_0, 10n * ETHER);
      harness.chains.ethereum.setClaimed(1n, FIXTURE_EVM_1, 50n * ETHER);

      await expect(harness.service.reconcile()).rejects.toMatchObject({
        code: 'CONFIG_MISMATCH',
      });
      const claims = await pool.query<{ account: string }>(
        'SELECT account FROM airdrop_record ORDER BY account',
      );
      expect(claims.rows).toEqual([{ account: FIXTURE_EVM_1 }]);
      expect((await pool.query('SELECT * FROM airdrop_sync_state')).rows).toHaveLength(0);
    });

    it('requires a startBlock, halves log spans on range limits and rejects pruned history', async () => {
      const pool = getPool();
      const missingStart = await createHarness(pool, {
        chainOverrides: {
          ...simpleChains,
          ethereum: { startBlock: undefined },
        },
      });
      missingStart.chains.ethereum.finalizedBlock = 90n;
      await expect(missingStart.service.reconcile()).rejects.toMatchObject({
        code: 'CONFIG_MISMATCH',
        message: 'tracked chain startBlock is required',
      });
      expect(missingStart.chains.ethereum.count('getLogs')).toBe(0);

      const adaptive = await createHarness(pool, { chainOverrides: simpleChains });
      adaptive.chains.ethereum.finalizedBlock = 5000n;
      adaptive.chains.ethereum.maxLogRange = 1500n;
      const result = await adaptive.service.reconcile();
      expect(result.chains[0]).toMatchObject({ fromBlock: '0', toBlock: '5000' });
      const logCalls = adaptive.chains.ethereum.callArgs.filter(
        (call) => call.method === 'getLogs',
      );
      const first = logCalls[0]!.args[0] as { fromBlock: bigint; toBlock: bigint };
      const second = logCalls[1]!.args[0] as { fromBlock: bigint; toBlock: bigint };
      expect(first).toMatchObject({ fromBlock: 0n, toBlock: 1999n });
      expect(second).toMatchObject({ fromBlock: 0n, toBlock: 999n });
      const sync = await pool.query<{ finalized_block: string }>(
        'SELECT finalized_block FROM airdrop_sync_state WHERE chain_id = 11155111',
      );
      expect(sync.rows[0]?.finalized_block).toBe('5000');

      await pool.query(`TRUNCATE ${CLAIM_TABLES.join(', ')}`);
      const minimum = await createHarness(pool, { chainOverrides: simpleChains });
      minimum.chains.ethereum.finalizedBlock = 3000n;
      minimum.chains.ethereum.maxLogRange = 50n;
      await expect(minimum.service.reconcile()).rejects.toMatchObject({
        code: 'RPC_UNAVAILABLE',
        message: 'reconcile RPC read failed',
      });
      expect((await pool.query('SELECT * FROM airdrop_sync_state')).rows).toHaveLength(0);

      await pool.query(`TRUNCATE ${CLAIM_TABLES.join(', ')}`);
      const pruned = await createHarness(pool, { chainOverrides: simpleChains });
      pruned.chains.ethereum.finalizedBlock = 100n;
      pruned.chains.ethereum.getLogsError = () =>
        Object.assign(new Error('pruned history unavailable'), { code: 4444 });
      await expect(pruned.service.reconcile()).rejects.toMatchObject({
        code: 'CONFIG_MISMATCH',
        message: 'RPC pruned history for configured startBlock',
      });
      expect((await pool.query('SELECT * FROM airdrop_sync_state')).rows).toHaveLength(0);
    });

    it('reconciles voucher events for disabled tracked chains and reports missing readers', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, {
        chainOverrides: {
          base: { enabled: false, tracked: false },
          ethereum: { enabled: false, tracked: true },
        },
      });
      const voucherId = voucherIdFor(
        1n,
        `0x${solanaSigningKey().rawPublic.toString('hex')}` as Hex,
      );
      const txHash = `0x${'5a'.repeat(32)}` as Hex;
      harness.chains.ethereum.finalizedBlock = 100n;
      harness.chains.ethereum.addLog(
        voucherLog(FIXTURE_EVM_0, 25n * ETHER, txHash, voucherId, 90n),
      );
      harness.chains.ethereum.setUsedVoucher(1n, voucherId, true);
      const result = await harness.service.reconcile();
      expect(result.chains[0]).toMatchObject({ voucherEvents: 1, merkleEvents: 0 });
      const records = await pool.query<{ tx_hash: string }>('SELECT tx_hash FROM voucher_record');
      expect(records.rows[0]?.tx_hash).toBe(txHash);

      await pool.query(`TRUNCATE ${CLAIM_TABLES.join(', ')}`);
      const seeded = await createHarness(pool);
      const missingReader = createAirdropService({
        config: seeded.config,
        pool,
        evmSigner: seeded.evmSigner,
        voucherSigner: seeded.voucherSigner,
        readers: new Map([[11155111, seeded.chains.ethereum]]),
        nowSeconds: () => NOW,
      });
      seeded.chains.ethereum.finalizedBlock = 100n;
      await expect(missingReader.reconcile()).rejects.toMatchObject({
        code: 'RPC_UNAVAILABLE',
        message: 'missing tracked chain reader',
      });

      await pool.query(`TRUNCATE ${CLAIM_TABLES.join(', ')}`);
      const errorHarness = await createHarness(pool, { chainOverrides: simpleChains });
      const voucherId2 = voucherIdFor(
        1n,
        `0x${solanaSigningKey().rawPublic.toString('hex')}` as Hex,
      );
      const tx2 = `0x${'6b'.repeat(32)}` as Hex;
      errorHarness.chains.ethereum.finalizedBlock = 100n;
      errorHarness.chains.ethereum.addLog(
        voucherLog(FIXTURE_EVM_0, 25n * ETHER, tx2, voucherId2, 90n),
      );
      errorHarness.chains.ethereum.setError('readUsedVoucher', new Error('rpc down'));
      await expect(errorHarness.service.reconcile()).rejects.toMatchObject({
        code: 'RPC_UNAVAILABLE',
      });
    });
  });

  describe('service lifecycle helpers', () => {
    it('imports production snapshots, validates approvals and hides bindings without a voucher pool', async () => {
      const pool = getPool();
      const harness = await createHarness(pool, { seed: false });
      const dir = createProductionSnapshotDir();
      try {
        const imported = await harness.service.importSnapshot(dir, 'production');
        expect(imported.active).toBe(false);
        expect((await harness.service.getAccount(FIXTURE_EVM_0)).reasonCode).toBe(
          'SNAPSHOT_NOT_ACTIVE',
        );
        await expect(
          harness.service.activateSnapshot({ approvedBy: '   ', approvalRef: 'ref' }),
        ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
        const activated = await harness.service.activateSnapshot({
          approvedBy: 'ops',
          approvalRef: 'ref',
          snapshotId: imported.snapshotId,
        });
        expect(activated.active).toBe(true);
      } finally {
        cleanupDir(dir);
      }

      await pool.query(`TRUNCATE ${CLAIM_TABLES.join(', ')}`);
      const noVoucher = await createHarness(pool, {
        chainOverrides: { ethereum: { voucherPool: undefined } },
      });
      await pool.query(
        `INSERT INTO solana_binding
           (environment, pool_id, solana_pubkey, evm_address, base58_address)
         VALUES ('testnet', '1', $1, $2, $3)`,
        [Buffer.from(solanaSigningKey().rawPublic), FIXTURE_EVM_0, FIXTURE_SOLANA],
      );
      const state = await noVoucher.service.lookupSolanaBinding(
        buildSolanaLookupRequest({
          appDomain: noVoucher.config.appDomain,
          environment: 'testnet',
          solanaAddress: FIXTURE_SOLANA,
        }),
      );
      expect(state.binding).toBeNull();
      expect(state.voucher).toBeNull();
    });
  });

  describe('transaction infrastructure error mapping', () => {
    it('maps busy database failures to retryable RATE_LIMITED errors and preserves other failures', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      const makeService = (
        connect: () => Promise<{
          query: (sql: string) => Promise<unknown>;
          release: () => void;
        }>,
      ) => {
        const wrappedPool = {
          query: (...args: unknown[]) =>
            (pool.query as (...a: unknown[]) => Promise<unknown>)(...args),
          connect,
          end: async () => {},
          on: () => {},
        } as unknown as Pool;
        return createAirdropService({
          config: harness.config,
          pool: wrappedPool,
          evmSigner: harness.evmSigner,
          voucherSigner: harness.voucherSigner,
          readers: new Map([
            [11155111, harness.chains.ethereum],
            [84532, harness.chains.base],
          ]),
          nowSeconds: () => NOW,
        });
      };

      for (const code of ['57014', '55P03', '40P01', '40001']) {
        const service = makeService(async () => {
          throw Object.assign(new Error('busy'), { code });
        });
        const merkle = await merkleRequestBody(harness);
        await expect(service.authorizeMerkle(merkle)).rejects.toMatchObject({
          code: 'RATE_LIMITED',
          status: 429,
          details: { retryAfter: 1 },
        });
      }
      const timeoutService = makeService(async () => {
        throw new Error('timeout exceeded when trying to connect');
      });
      const bind = await bindRequestFor(harness);
      await expect(timeoutService.bindSolana(bind.body)).rejects.toMatchObject({
        code: 'RATE_LIMITED',
        status: 429,
      });
      const nonInfraService = makeService(async () => {
        throw new Error('unexpected connection failure');
      });
      const merkleForFailure = await merkleRequestBody(harness);
      await expect(nonInfraService.authorizeMerkle(merkleForFailure)).rejects.toThrow(
        'unexpected connection failure',
      );

      const rollbackQueries: string[] = [];
      const release = vi.fn();
      const lockedService = makeService(async () => ({
        query: async (sql: string) => {
          rollbackQueries.push(sql);
          if (sql === 'ROLLBACK') throw new Error('rollback failed');
          throw Object.assign(new Error('lock timeout'), { code: '55P03' });
        },
        release,
      }));
      const merkle = await merkleRequestBody(harness);
      await expect(lockedService.authorizeMerkle(merkle)).rejects.toMatchObject({
        code: 'RATE_LIMITED',
      });
      expect(release).toHaveBeenCalledOnce();
      expect(rollbackQueries).toContain('ROLLBACK');
    });

    it('maps a post-signing persistence failure while leaving the committed intent in place', async () => {
      const pool = getPool();
      const harness = await createHarness(pool);
      let connectCount = 0;
      const wrappedPool = {
        query: (...args: unknown[]) =>
          (pool.query as (...a: unknown[]) => Promise<unknown>)(...args),
        connect: async () => {
          connectCount += 1;
          if (connectCount === 1) return await pool.connect();
          return {
            query: async () => {
              throw Object.assign(new Error('statement timeout'), { code: '57014' });
            },
            release: () => {},
          };
        },
        end: async () => {},
        on: () => {},
      } as unknown as Pool;
      const service = createAirdropService({
        config: harness.config,
        pool: wrappedPool,
        evmSigner: harness.evmSigner,
        voucherSigner: harness.voucherSigner,
        readers: new Map([
          [11155111, harness.chains.ethereum],
          [84532, harness.chains.base],
        ]),
        nowSeconds: () => NOW,
      });
      const body = await merkleRequestBody(harness);
      await expect(service.authorizeMerkle(body)).rejects.toMatchObject({
        code: 'RATE_LIMITED',
        status: 429,
      });
      const lock = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM airdrop_chain_lock',
      );
      expect(lock.rows[0]?.count).toBe('0');
      const lease = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM airdrop_chain_lease',
      );
      expect(lease.rows[0]?.count).toBe('1');
      const intent = await pool.query<{ response_json: unknown }>(
        `SELECT response_json FROM airdrop_intent WHERE action = 'merkle_authorize'`,
      );
      expect(intent.rows[0]?.response_json).toBeNull();
      const authorization = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM airdrop_authorization',
      );
      expect(authorization.rows[0]?.count).toBe('0');
    });
  });
});

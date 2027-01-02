import { recoverAddress, type Hex } from 'viem';
import type { Logger } from 'pino';
import { describe, expect, it, vi } from 'vitest';

import { voucherIdFor } from '../../src/airdrop/merkle.ts';
import {
  createSignerServiceServer,
  type SignerServiceServer,
} from '../../src/airdrop/signer-service.ts';
import {
  createRemoteAirdropSigner,
  digestForSignRequest,
  isDefinitiveSignerFailure,
  type AirdropSignRequest,
} from '../../src/airdrop/signer.ts';
import { useDbSuite } from '../helpers/db-suite.ts';
import {
  API_TOKEN,
  CLAIM_TABLES,
  ETH_CREDIT,
  ETH_DISTRIBUTOR,
  FIXTURE_EVM_0,
  FIXTURE_EVM_1,
  FIXTURE_SOLANA,
  NOW,
  buildBindingMessage,
  createHarness,
  deferred,
  fixtureAccount,
  randomNonce,
  signBindingMessage,
  signChainIntent,
  signVoucherIntent,
  solanaSigningKey,
  type Harness,
} from '../helpers/airdrop-fixtures.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

function signerServiceConfig() {
  return {
    host: '127.0.0.1',
    port: 0,
    token: API_TOKEN,
    maxDeadlineSeconds: 900,
    dbPoolMax: 2,
  };
}

async function startSignerService(harness: Harness): Promise<{
  server: SignerServiceServer;
  baseUrl: string;
}> {
  const server = createSignerServiceServer({
    config: signerServiceConfig(),
    claimConfig: harness.config,
    pool: harness.pool,
    evmSigner: harness.evmSigner,
    voucherSigner: harness.voucherSigner,
    readers: new Map([
      [11155111, harness.chains.ethereum],
      [84532, harness.chains.base],
    ]),
    nowSeconds: () => NOW,
  });
  const port = await server.start(0, '127.0.0.1');
  return { server, baseUrl: `http://127.0.0.1:${port}` };
}

async function insertLock(harness: Harness): Promise<void> {
  await harness.pool.query(
    `INSERT INTO airdrop_chain_lock (environment, campaign_id, account, target_chain_id)
     VALUES ('testnet', '1', $1, 11155111)`,
    [FIXTURE_EVM_0],
  );
}

async function merkleRequest(harness: Harness): Promise<AirdropSignRequest> {
  const nonce = randomNonce();
  const deadline = NOW + 300;
  const account = fixtureAccount(0);
  return {
    kind: 'merkle',
    appDomain: harness.config.appDomain,
    environment: 'testnet',
    campaignId: '1',
    account: FIXTURE_EVM_0,
    targetChainId: 11155111,
    nonce,
    deadline,
    userSignature: await signChainIntent(account, {
      appDomain: harness.config.appDomain,
      environment: 'testnet',
      campaignId: 1n,
      targetChainId: 11155111,
      nonce,
      deadline,
    }),
    chainId: 11155111,
    verifyingContract: ETH_DISTRIBUTOR,
    credit: ETH_CREDIT,
  };
}

async function bindFixtureSolana(harness: Harness): Promise<void> {
  const nonce = randomNonce();
  const deadline = NOW + 300;
  const account = fixtureAccount(0);
  const solana = solanaSigningKey();
  const message = buildBindingMessage({
    appDomain: harness.config.appDomain,
    environment: 'testnet',
    poolId: 1n,
    solanaAddress: FIXTURE_SOLANA,
    evmAddress: FIXTURE_EVM_0,
    targetChainId: 11155111,
    nonce,
    deadline,
  });
  const signatures = await signBindingMessage(account, solana.privateKey, message);
  await harness.service.bindSolana({
    poolId: '1',
    solanaAddress: FIXTURE_SOLANA,
    evmAddress: FIXTURE_EVM_0,
    targetChainId: 11155111,
    appDomain: harness.config.appDomain,
    environment: 'testnet',
    nonce,
    deadline,
    ...signatures,
  });
}

async function voucherRequest(
  harness: Harness,
  voucherId: Hex,
  accountIndex: 0 | 1 | 2 = 0,
): Promise<AirdropSignRequest> {
  const nonce = randomNonce();
  const deadline = NOW + 300;
  const account = fixtureAccount(accountIndex);
  return {
    kind: 'voucher',
    appDomain: harness.config.appDomain,
    environment: 'testnet',
    poolId: '1',
    voucherId,
    amount: (25n * 10n ** 18n).toString(),
    account: account.address.toLowerCase() as Hex,
    targetChainId: 11155111,
    nonce,
    deadline,
    userSignature: await signVoucherIntent(account, {
      appDomain: harness.config.appDomain,
      environment: 'testnet',
      poolId: 1n,
      voucherId,
      targetChainId: 11155111,
      nonce,
      deadline,
    }),
    chainId: 11155111,
    verifyingContract: ETH_DISTRIBUTOR,
    credit: ETH_CREDIT,
  };
}

async function postSign(baseUrl: string, request: unknown, token = API_TOKEN): Promise<Response> {
  return await fetch(`${baseUrl}/v1/sign`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify({ request }),
  });
}

describe.skipIf(!databaseUrl)('independent signer service', () => {
  const getPool = useDbSuite(CLAIM_TABLES);

  it('requires authentication and exposes both signer identities', async () => {
    const harness = await createHarness(getPool());
    const { server, baseUrl } = await startSignerService(harness);
    try {
      const unauthorized = await fetch(`${baseUrl}/v1/identities`);
      expect(unauthorized.status).toBe(401);
      const identities = await fetch(`${baseUrl}/v1/identities`, {
        headers: { authorization: `Bearer ${API_TOKEN}` },
      });
      expect(identities.status).toBe(200);
      expect(await identities.json()).toEqual({
        evmAddress: await harness.evmSigner.getAddress(),
        voucherAddress: await harness.voucherSigner.getAddress(),
      });
    } finally {
      await server.close();
    }
  });

  it('signs a Merkle request only after signature, eligibility, chain lock and claimed checks', async () => {
    const harness = await createHarness(getPool());
    await insertLock(harness);
    const { server, baseUrl } = await startSignerService(harness);
    try {
      const request = await merkleRequest(harness);
      const signed = await postSign(baseUrl, request);
      expect(signed.status).toBe(200);
      const body = (await signed.json()) as { signature: Hex };
      expect(body.signature).toMatch(/^0x[0-9a-f]{130}$/);
      expect(
        (
          await recoverAddress({ hash: digestForSignRequest(request), signature: body.signature })
        ).toLowerCase(),
      ).toBe(await harness.evmSigner.getAddress());

      const invalidSignature = await postSign(baseUrl, {
        ...request,
        userSignature: `0x${'00'.repeat(65)}` as Hex,
      });
      expect(invalidSignature.status).toBe(400);
      expect(await invalidSignature.json()).toMatchObject({
        error: { code: 'INVALID_SIGNATURE' },
      });

      harness.chains.base.claimed.set('1:0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266', 1n);
      const alreadyClaimed = await postSign(baseUrl, await merkleRequest(harness));
      expect(alreadyClaimed.status).toBe(409);
      expect(await alreadyClaimed.json()).toMatchObject({
        error: { code: 'ALREADY_CLAIMED' },
      });
    } finally {
      await server.close();
    }
  });

  it('rejects a Merkle request without a matching permanent chain lock', async () => {
    const harness = await createHarness(getPool());
    const { server, baseUrl } = await startSignerService(harness);
    try {
      const response = await postSign(baseUrl, await merkleRequest(harness));
      expect(response.status).toBe(409);
      expect(await response.json()).toMatchObject({
        error: { code: 'CHAIN_LOCK_CONFLICT' },
      });
    } finally {
      await server.close();
    }
  });

  it('revalidates live campaign and voucher pool policy before signing', async () => {
    const harness = await createHarness(getPool());
    await insertLock(harness);
    const { server, baseUrl } = await startSignerService(harness);
    try {
      const campaign = harness.chains.ethereum.campaign;
      expect(campaign).not.toBeNull();
      campaign!.paused = true;
      const pausedCampaign = await postSign(baseUrl, await merkleRequest(harness));
      expect(pausedCampaign.status).toBe(409);
      expect(await pausedCampaign.json()).toMatchObject({
        error: { code: 'CAMPAIGN_PAUSED' },
      });

      campaign!.paused = false;
      campaign!.minted = campaign!.cap;
      const exhaustedCampaign = await postSign(baseUrl, await merkleRequest(harness));
      expect(exhaustedCampaign.status).toBe(409);
      expect(await exhaustedCampaign.json()).toMatchObject({
        error: { code: 'CAMPAIGN_NOT_ACTIVE' },
      });

      await bindFixtureSolana(harness);
      const voucherId = voucherIdFor(
        1n,
        `0x${solanaSigningKey().rawPublic.toString('hex')}` as Hex,
      );
      const voucherPool = harness.chains.ethereum.voucherPool;
      expect(voucherPool).not.toBeNull();
      voucherPool!.paused = true;
      const pausedPool = await postSign(baseUrl, await voucherRequest(harness, voucherId));
      expect(pausedPool.status).toBe(409);
      expect(await pausedPool.json()).toMatchObject({
        error: { code: 'VOUCHER_POOL_PAUSED' },
      });

      voucherPool!.paused = false;
      voucherPool!.minted = voucherPool!.cap;
      const exhaustedPool = await postSign(baseUrl, await voucherRequest(harness, voucherId));
      expect(exhaustedPool.status).toBe(409);
      expect(await exhaustedPool.json()).toMatchObject({
        error: { code: 'CAMPAIGN_NOT_ACTIVE' },
      });
    } finally {
      await server.close();
    }
  });

  it('signs a voucher only after allocation, binding and unused checks', async () => {
    const harness = await createHarness(getPool());
    await bindFixtureSolana(harness);
    const voucherId = voucherIdFor(1n, `0x${solanaSigningKey().rawPublic.toString('hex')}` as Hex);
    const { server, baseUrl } = await startSignerService(harness);
    try {
      const request = await voucherRequest(harness, voucherId);
      const signed = await postSign(baseUrl, request);
      expect(signed.status).toBe(200);
      const body = (await signed.json()) as { signature: Hex };
      expect(
        (
          await recoverAddress({ hash: digestForSignRequest(request), signature: body.signature })
        ).toLowerCase(),
      ).toBe(await harness.voucherSigner.getAddress());

      const wrongAmount = await postSign(baseUrl, {
        ...request,
        amount: '1',
      });
      expect(wrongAmount.status).toBe(400);
      expect(await wrongAmount.json()).toMatchObject({
        error: { code: 'INVALID_REQUEST' },
      });

      harness.chains.ethereum.usedVouchers.add(`1:${voucherId.toLowerCase()}`);
      const used = await postSign(baseUrl, await voucherRequest(harness, voucherId));
      expect(used.status).toBe(409);
      expect(await used.json()).toMatchObject({
        error: { code: 'VOUCHER_ALREADY_USED' },
      });
    } finally {
      await server.close();
    }
  });

  it('rejects voucher signing when the stored Solana binding proof is forged', async () => {
    const harness = await createHarness(getPool());
    const pubkey = Buffer.from(solanaSigningKey().rawPublic);
    const voucherId = voucherIdFor(1n, `0x${pubkey.toString('hex')}` as Hex);
    await harness.pool.query(
      `INSERT INTO solana_binding
         (environment, pool_id, solana_pubkey, evm_address, base58_address,
          app_domain, target_chain_id, nonce, deadline, evm_signature, solana_signature)
       VALUES ('testnet', '1', $1, $2, $3, $4, 11155111, $5, $6, $7, $8)`,
      [
        pubkey,
        FIXTURE_EVM_1,
        FIXTURE_SOLANA,
        harness.config.appDomain,
        randomNonce(),
        NOW + 300,
        `0x${'11'.repeat(65)}`,
        `0x${'22'.repeat(64)}`,
      ],
    );
    const { server, baseUrl } = await startSignerService(harness);
    try {
      const forged = await postSign(baseUrl, await voucherRequest(harness, voucherId, 1));
      expect(forged.status).toBe(503);
      expect(await forged.json()).toMatchObject({
        error: { code: 'CONFIG_MISMATCH' },
      });
    } finally {
      await server.close();
    }
  });

  it('round-trips through the remote signer client with structured requests', async () => {
    const harness = await createHarness(getPool());
    await insertLock(harness);
    const { server, baseUrl } = await startSignerService(harness);
    try {
      const remote = createRemoteAirdropSigner({
        baseUrl,
        token: API_TOKEN,
        kind: 'evm',
      });
      expect(await remote.getAddress()).toBe(await harness.evmSigner.getAddress());
      const request = await merkleRequest(harness);
      const signature = await remote.signClaim?.(request);
      expect(signature).toBeDefined();
      expect(
        (
          await recoverAddress({
            hash: digestForSignRequest(request),
            signature: signature!,
          })
        ).toLowerCase(),
      ).toBe(await harness.evmSigner.getAddress());
      await expect(remote.signDigest(`0x${'11'.repeat(32)}` as Hex)).rejects.toMatchObject({
        code: 'SIGNER_UNAVAILABLE',
      });
    } finally {
      await server.close();
    }
  });

  it('rejects a remote signature that does not match the Signer Service identity', async () => {
    const harness = await createHarness(getPool());
    const remote = createRemoteAirdropSigner({
      baseUrl: 'http://signer-service.invalid',
      token: API_TOKEN,
      kind: 'evm',
      fetchImpl: async (input) => {
        if (String(input).endsWith('/v1/identities')) {
          return new Response(
            JSON.stringify({
              evmAddress: await harness.evmSigner.getAddress(),
              voucherAddress: await harness.voucherSigner.getAddress(),
            }),
            { status: 200, headers: { 'content-type': 'application/json' } },
          );
        }
        return new Response(JSON.stringify({ signature: `0x${'11'.repeat(65)}` }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      },
    });
    await expect(remote.signClaim?.(await merkleRequest(harness))).rejects.toMatchObject({
      code: 'SIGNER_UNAVAILABLE',
    });
  });

  it('treats non-JSON HTTP 4xx responses as a definitive signer rejection', async () => {
    for (const status of [403, 404]) {
      const remote = createRemoteAirdropSigner({
        baseUrl: 'http://signer-service.invalid',
        token: API_TOKEN,
        kind: 'evm',
        fetchImpl: async () =>
          new Response('<html>gateway error</html>', {
            status,
            headers: { 'content-type': 'text/html' },
          }),
      });
      const error = await remote.getAddress().catch((caught: unknown) => caught);
      expect(error).toMatchObject({
        code: 'SIGNER_UNAVAILABLE',
        definitive: true,
        status,
      });
      expect(isDefinitiveSignerFailure(error)).toBe(true);
    }
  });

  it('maps an unexpected signer failure to 503 and audits its errorCode', async () => {
    const harness = await createHarness(getPool());
    await insertLock(harness);
    const infos: Array<Record<string, unknown>> = [];
    const log = {
      info: (object: Record<string, unknown>) => {
        infos.push(object);
      },
      warn: () => {},
      error: () => {},
      debug: () => {},
    } as unknown as Logger;
    const server = createSignerServiceServer({
      config: signerServiceConfig(),
      claimConfig: harness.config,
      pool: harness.pool,
      evmSigner: {
        getAddress: () => harness.evmSigner.getAddress(),
        signDigest: async () => `0x${'00'.repeat(65)}` as Hex,
        signClaim: async () => {
          throw new Error('kms signing failed');
        },
      },
      voucherSigner: harness.voucherSigner,
      readers: new Map([
        [11155111, harness.chains.ethereum],
        [84532, harness.chains.base],
      ]),
      nowSeconds: () => NOW,
      logger: log,
    });
    const port = await server.start(0, '127.0.0.1');
    try {
      const response = await postSign(`http://127.0.0.1:${port}`, await merkleRequest(harness));
      expect(response.status).toBe(503);
      expect(await response.json()).toMatchObject({
        error: { code: 'SIGNER_UNAVAILABLE' },
      });
      const audit = infos.filter((entry) => entry.path === '/v1/sign').at(-1);
      expect(audit).toMatchObject({ status: 503, errorCode: 'SIGNER_UNAVAILABLE' });
    } finally {
      await server.close();
    }
  });

  it('treats HTTP 4xx as definitive rejection and HTTP 5xx as an uncertain signer outcome', async () => {
    for (const [status, definitive] of [
      [400, true],
      [409, true],
      [500, false],
      [503, false],
    ] as const) {
      const remote = createRemoteAirdropSigner({
        baseUrl: 'http://signer-service.invalid',
        token: API_TOKEN,
        kind: 'evm',
        fetchImpl: async () =>
          new Response(JSON.stringify({ error: { code: 'SIGNER_UNAVAILABLE' } }), {
            status,
            headers: { 'content-type': 'application/json' },
          }),
      });
      const error = await remote.getAddress().catch((caught: unknown) => caught);
      expect(error).toMatchObject({
        code: 'SIGNER_UNAVAILABLE',
        definitive,
        status,
      });
      expect(isDefinitiveSignerFailure(error)).toBe(definitive);
    }
  });

  it('has a deterministic error path when the signer service token is missing', async () => {
    const harness = await createHarness(getPool());
    const { server, baseUrl } = await startSignerService(harness);
    try {
      const response = await postSign(baseUrl, await merkleRequest(harness), 'short');
      expect(response.status).toBe(401);
    } finally {
      await server.close();
    }
  });

  it('uses one narrow read-only SQL per sign path and still honors leases and DB claim records', async () => {
    const harness = await createHarness(getPool());
    const { server, baseUrl } = await startSignerService(harness);
    try {
      const request = await merkleRequest(harness);
      await harness.pool.query(
        `INSERT INTO airdrop_chain_lease
           (environment, campaign_id, account, target_chain_id, nonce, deadline, expires_at)
         VALUES ('testnet', '1', $1, 11155111, $2, $3::bigint, to_timestamp($4::double precision))`,
        [FIXTURE_EVM_0, request.nonce, request.deadline, request.deadline],
      );
      const sqls: string[] = [];
      const original = harness.pool.query.bind(harness.pool);
      vi.spyOn(harness.pool, 'query').mockImplementation((async (
        text: string,
        params?: unknown[],
      ) => {
        sqls.push(String(text));
        return original(text as never, params as never);
      }) as typeof harness.pool.query);

      const leased = await postSign(baseUrl, request);
      expect(leased.status).toBe(200);
      expect(sqls).toHaveLength(1);
      expect(sqls[0]).toContain('LEFT JOIN airdrop_evm_allocation');
      expect(sqls[0]).toContain('LEFT JOIN airdrop_chain_lease');
      expect(sqls[0]).not.toContain('proof');
      expect(sqls[0]).not.toContain('protocols');
      expect(sqls[0]).not.toContain('allocation_sha256');

      await insertLock(harness);
      await harness.pool.query(
        `INSERT INTO airdrop_record
           (environment, campaign_id, account, chain_id, amount_wei, tx_hash, block_number)
         VALUES ('testnet', '1', $1, 11155111, '1000000000000000000', $2, 100)`,
        [FIXTURE_EVM_0, `0x${'ab'.repeat(32)}`],
      );
      sqls.length = 0;
      const claimed = await postSign(baseUrl, await merkleRequest(harness));
      expect(claimed.status).toBe(409);
      expect(await claimed.json()).toMatchObject({ error: { code: 'ALREADY_CLAIMED' } });
      expect(sqls).toHaveLength(1);

      await bindFixtureSolana(harness);
      const voucherId = voucherIdFor(
        1n,
        `0x${solanaSigningKey().rawPublic.toString('hex')}` as Hex,
      );
      sqls.length = 0;
      const signed = await postSign(baseUrl, await voucherRequest(harness, voucherId));
      expect(signed.status).toBe(200);
      expect(sqls).toHaveLength(1);
      expect(sqls[0]).toContain('LEFT JOIN airdrop_solana_allocation');
      expect(sqls[0]).toContain('LEFT JOIN solana_binding');
      expect(sqls[0]).not.toContain('protocols');
      expect(sqls[0]).not.toContain('allocation_sha256');
    } finally {
      await server.close();
    }
  });

  it('reads tracked claimed state in parallel', async () => {
    const harness = await createHarness(getPool());
    const { server, baseUrl } = await startSignerService(harness);
    try {
      const request = await merkleRequest(harness);
      await harness.pool.query(
        `INSERT INTO airdrop_chain_lease
           (environment, campaign_id, account, target_chain_id, nonce, deadline, expires_at)
         VALUES ('testnet', '1', $1, 11155111, $2, $3::bigint, to_timestamp($4::double precision))`,
        [FIXTURE_EVM_0, request.nonce, request.deadline, request.deadline],
      );
      const gate = deferred<void>();
      harness.chains.ethereum.setGate('readClaimed', gate.promise);
      const pending = postSign(baseUrl, request);
      const deadline = Date.now() + 2_000;
      while (harness.chains.base.count('readClaimed') === 0 && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(harness.chains.base.count('readClaimed')).toBe(1);
      gate.resolve();
      expect((await pending).status).toBe(200);
    } finally {
      await server.close();
    }
  });
});

import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

import type { Logger } from 'pino';
import type { Hex } from 'viem';
import { generatePrivateKey } from 'viem/accounts';
import { describe, expect, it } from 'vitest';

import { loadAirdropConfig } from '../../src/airdrop/config.ts';
import { voucherIdFor } from '../../src/airdrop/merkle.ts';
import {
  createUpstashRedisRateLimitStore,
  RateLimitBackendError,
  type RateLimitStore,
} from '../../src/http/rate-limit.ts';
import { createAirdropServer } from '../../src/airdrop/server.ts';
import { createAirdropService } from '../../src/airdrop/service.ts';
import {
  createLocalSigner,
  createRemoteAirdropSigner,
  SignerCallError,
  type AirdropSigner,
} from '../../src/airdrop/signer.ts';
import {
  createSignerServiceServer,
  loadSignerServiceConfig,
} from '../../src/airdrop/signer-service.ts';
import { readSyncStateRecord } from '../../src/airdrop/store.ts';
import { useDbSuite } from '../helpers/db-suite.ts';
import {
  API_TOKEN,
  CLAIM_TABLES,
  ETH_CREDIT,
  ETHER,
  FIXTURE_EVM_0,
  FIXTURE_GLOBAL,
  FIXTURE_SOLANA,
  NOW,
  buildChains,
  buildConfig,
  buildBindingMessage,
  buildSolanaLookupRequest,
  createHarness,
  fixtureAccount,
  merkleClaimedLog,
  randomNonce,
  signAccountLookup,
  signBindingMessage,
  signChainIntent,
  solanaSigningKey,
  voucherClaimedLog,
} from '../helpers/airdrop-fixtures.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

function captureLogger(): Logger & { entries: Array<Record<string, unknown>> } {
  const entries: Array<Record<string, unknown>> = [];
  return {
    entries,
    info: (obj: Record<string, unknown>) => entries.push(obj),
    warn: (obj: Record<string, unknown>) => entries.push(obj),
    error: (obj: Record<string, unknown>) => entries.push(obj),
  } as unknown as Logger & { entries: Array<Record<string, unknown>> };
}

function generateMtlsMaterial(): {
  dir: string;
  ca: string;
  serverCert: string;
  serverKey: string;
  clientCert: string;
  clientKey: string;
  otherClientCert: string;
  otherClientKey: string;
  paths: {
    ca: string;
    serverCert: string;
    serverKey: string;
    clientCert: string;
    clientKey: string;
  };
} {
  const dir = mkdtempSync(join(tmpdir(), 'outrun-mtls-'));
  const caKey = join(dir, 'ca.key');
  const caCert = join(dir, 'ca.crt');
  const serverKey = join(dir, 'server.key');
  const serverCsr = join(dir, 'server.csr');
  const serverCert = join(dir, 'server.crt');
  const clientKey = join(dir, 'client.key');
  const clientCsr = join(dir, 'client.csr');
  const clientCert = join(dir, 'client.crt');
  const otherKey = join(dir, 'other.key');
  const otherCsr = join(dir, 'other.csr');
  const otherCert = join(dir, 'other.crt');
  const ext = join(dir, 'server.ext');
  execFileSync('openssl', [
    'req',
    '-x509',
    '-newkey',
    'ec',
    '-pkeyopt',
    'ec_paramgen_curve:prime256v1',
    '-nodes',
    '-keyout',
    caKey,
    '-out',
    caCert,
    '-days',
    '1',
    '-subj',
    '/CN=outrun-test-ca',
  ]);
  execFileSync('openssl', [
    'req',
    '-newkey',
    'ec',
    '-pkeyopt',
    'ec_paramgen_curve:prime256v1',
    '-nodes',
    '-keyout',
    serverKey,
    '-out',
    serverCsr,
    '-subj',
    '/CN=127.0.0.1',
  ]);
  writeFileSync(ext, 'subjectAltName=IP:127.0.0.1,DNS:localhost\n');
  execFileSync('openssl', [
    'x509',
    '-req',
    '-in',
    serverCsr,
    '-CA',
    caCert,
    '-CAkey',
    caKey,
    '-CAcreateserial',
    '-out',
    serverCert,
    '-days',
    '1',
    '-extfile',
    ext,
  ]);
  for (const [k, csr, cert, cn] of [
    [clientKey, clientCsr, clientCert, 'airdrop-api'],
    [otherKey, otherCsr, otherCert, 'other-service'],
  ] as const) {
    execFileSync('openssl', [
      'req',
      '-newkey',
      'ec',
      '-pkeyopt',
      'ec_paramgen_curve:prime256v1',
      '-nodes',
      '-keyout',
      k,
      '-out',
      csr,
      '-subj',
      `/CN=${cn}`,
    ]);
    execFileSync('openssl', [
      'x509',
      '-req',
      '-in',
      csr,
      '-CA',
      caCert,
      '-CAkey',
      caKey,
      '-CAcreateserial',
      '-out',
      cert,
      '-days',
      '1',
    ]);
  }
  return {
    dir,
    ca: readFileSync(caCert, 'utf8'),
    serverCert: readFileSync(serverCert, 'utf8'),
    serverKey: readFileSync(serverKey, 'utf8'),
    clientCert: readFileSync(clientCert, 'utf8'),
    clientKey: readFileSync(clientKey, 'utf8'),
    otherClientCert: readFileSync(otherCert, 'utf8'),
    otherClientKey: readFileSync(otherKey, 'utf8'),
    paths: { ca: caCert, serverCert, serverKey, clientCert, clientKey },
  };
}

describe.skipIf(!databaseUrl)('claim security hardening', () => {
  const getPool = useDbSuite(CLAIM_TABLES);

  it('releases chain lease on definitive signer rejection and allows immediate chain switch', async () => {
    const pool = getPool();
    const realEvmSigner = createLocalSigner({
      privateKey: generatePrivateKey(),
      environment: 'testnet',
      nodeEnv: 'test',
    });
    const voucherSigner = createLocalSigner({
      privateKey: generatePrivateKey(),
      environment: 'testnet',
      nodeEnv: 'test',
    });
    const evmAddress = await realEvmSigner.getAddress();
    const voucherAddress = await voucherSigner.getAddress();
    let rejectOnce = true;
    const flakySigner: AirdropSigner = {
      getAddress: () => realEvmSigner.getAddress(),
      signDigest: (digest) => realEvmSigner.signDigest(digest),
      async signClaim(request) {
        if (rejectOnce) {
          rejectOnce = false;
          throw new SignerCallError('SIGNER_UNAVAILABLE', 'rejected by signer', true);
        }
        return await realEvmSigner.signClaim!(request);
      },
    };
    const config = buildConfig(evmAddress, voucherAddress);
    const chains = buildChains(evmAddress, voucherAddress);
    const service = createAirdropService({
      config,
      pool,
      evmSigner: flakySigner,
      voucherSigner,
      readers: new Map([
        [11155111, chains.ethereum],
        [84532, chains.base],
      ]),
      nowSeconds: () => NOW,
    });
    await service.seedFixture(FIXTURE_GLOBAL);
    const account = fixtureAccount(0);
    const nonce1 = randomNonce();
    const ethBody = {
      campaignId: '1',
      account: FIXTURE_EVM_0,
      targetChainId: 11155111,
      appDomain: config.appDomain,
      environment: 'testnet',
      nonce: nonce1,
      deadline: NOW + 300,
      signature: await signChainIntent(account, {
        appDomain: config.appDomain,
        environment: 'testnet',
        campaignId: 1n,
        targetChainId: 11155111,
        nonce: nonce1,
        deadline: NOW + 300,
      }),
    };
    await expect(service.authorizeMerkle(ethBody)).rejects.toMatchObject({
      code: 'SIGNER_UNAVAILABLE',
    });
    expect(
      (
        await pool.query<{ count: string }>(
          'SELECT count(*)::text AS count FROM airdrop_chain_lock',
        )
      ).rows[0]?.count,
    ).toBe('0');
    expect(
      (
        await pool.query<{ count: string }>(
          'SELECT count(*)::text AS count FROM airdrop_chain_lease',
        )
      ).rows[0]?.count,
    ).toBe('0');

    const nonce2 = randomNonce();
    const baseBody = {
      campaignId: '1',
      account: FIXTURE_EVM_0,
      targetChainId: 84532,
      appDomain: config.appDomain,
      environment: 'testnet',
      nonce: nonce2,
      deadline: NOW + 300,
      signature: await signChainIntent(account, {
        appDomain: config.appDomain,
        environment: 'testnet',
        campaignId: 1n,
        targetChainId: 84532,
        nonce: nonce2,
        deadline: NOW + 300,
      }),
    };
    const authorized = await service.authorizeMerkle(baseBody);
    expect(authorized.lock.targetChainId).toBe(84532);
    expect(
      (
        await pool.query<{ count: string }>(
          'SELECT count(*)::text AS count FROM airdrop_chain_lock',
        )
      ).rows[0]?.count,
    ).toBe('1');
    expect(
      (
        await pool.query<{ count: string }>(
          'SELECT count(*)::text AS count FROM airdrop_chain_lease',
        )
      ).rows[0]?.count,
    ).toBe('0');
  });

  it('holds chain lease until deadline on uncertain signer timeout and allows switch after expiry', async () => {
    const pool = getPool();
    const realEvmSigner = createLocalSigner({
      privateKey: generatePrivateKey(),
      environment: 'testnet',
      nodeEnv: 'test',
    });
    const voucherSigner = createLocalSigner({
      privateKey: generatePrivateKey(),
      environment: 'testnet',
      nodeEnv: 'test',
    });
    const evmAddress = await realEvmSigner.getAddress();
    const voucherAddress = await voucherSigner.getAddress();
    let currentTime = NOW;
    let timeoutFirst = true;
    const signer: AirdropSigner = {
      getAddress: () => realEvmSigner.getAddress(),
      signDigest: (digest) => realEvmSigner.signDigest(digest),
      async signClaim(request) {
        if (timeoutFirst) {
          timeoutFirst = false;
          throw new SignerCallError('SIGNER_UNAVAILABLE', 'network timeout', false);
        }
        return await realEvmSigner.signClaim!(request);
      },
    };
    const config = buildConfig(evmAddress, voucherAddress);
    const chains = buildChains(evmAddress, voucherAddress);
    const service = createAirdropService({
      config,
      pool,
      evmSigner: signer,
      voucherSigner,
      readers: new Map([
        [11155111, chains.ethereum],
        [84532, chains.base],
      ]),
      nowSeconds: () => currentTime,
    });
    await service.seedFixture(FIXTURE_GLOBAL);
    const account = fixtureAccount(0);
    const makeBody = async (targetChainId: number, deadline: number) => {
      const nonce = randomNonce();
      return {
        campaignId: '1',
        account: FIXTURE_EVM_0,
        targetChainId,
        appDomain: config.appDomain,
        environment: 'testnet',
        nonce,
        deadline,
        signature: await signChainIntent(account, {
          appDomain: config.appDomain,
          environment: 'testnet',
          campaignId: 1n,
          targetChainId,
          nonce,
          deadline,
        }),
      };
    };
    await expect(service.authorizeMerkle(await makeBody(11155111, NOW + 60))).rejects.toMatchObject(
      {
        code: 'SIGNER_UNAVAILABLE',
      },
    );
    await expect(service.authorizeMerkle(await makeBody(84532, NOW + 120))).rejects.toMatchObject({
      code: 'CHAIN_LOCK_CONFLICT',
      details: { lockedChainId: 11155111 },
    });
    currentTime = NOW + 61;
    const switched = await service.authorizeMerkle(await makeBody(84532, currentTime + 300));
    expect(switched.lock.targetChainId).toBe(84532);
  });

  it('enforces canonical finalized block hashes on receipts and reconcile cursor continuity', async () => {
    const pool = getPool();
    const harness = await createHarness(pool);
    const txHash = `0x${'cc'.repeat(32)}` as Hex;
    const account = fixtureAccount(0);
    const nonce = randomNonce();
    await harness.service.authorizeMerkle({
      campaignId: '1',
      account: FIXTURE_EVM_0,
      targetChainId: 11155111,
      appDomain: harness.config.appDomain,
      environment: 'testnet',
      nonce,
      deadline: NOW + 300,
      signature: await signChainIntent(account, {
        appDomain: harness.config.appDomain,
        environment: 'testnet',
        campaignId: 1n,
        targetChainId: 11155111,
        nonce,
        deadline: NOW + 300,
      }),
    });
    harness.chains.ethereum.finalizedBlock = 100n;
    harness.chains.ethereum.setBlockHash(90n, `0x${'aa'.repeat(32)}` as Hex);
    harness.chains.ethereum.setReceipt({
      transactionHash: txHash,
      blockNumber: 90n,
      blockHash: `0x${'bb'.repeat(32)}` as Hex,
      status: 'success',
      logs: [
        merkleClaimedLog({
          campaignId: 1n,
          credit: ETH_CREDIT,
          account: FIXTURE_EVM_0,
          amountWei: 10n * ETHER,
          blockNumber: 90n,
          txHash,
        }),
      ],
    });
    harness.chains.ethereum.setClaimed(1n, FIXTURE_EVM_0, 10n * ETHER);
    await expect(
      harness.service.reportMerkleClaim({
        campaignId: '1',
        chainId: 11155111,
        account: FIXTURE_EVM_0,
        txHash,
      }),
    ).rejects.toMatchObject({ code: 'TX_VERIFICATION_FAILED' });

    harness.chains.ethereum.setReceipt({
      transactionHash: txHash,
      blockNumber: 90n,
      blockHash: `0x${'aa'.repeat(32)}` as Hex,
      status: 'success',
      logs: [
        merkleClaimedLog({
          campaignId: 1n,
          credit: ETH_CREDIT,
          account: FIXTURE_EVM_0,
          amountWei: 10n * ETHER,
          blockNumber: 90n,
          blockHash: `0x${'cc'.repeat(32)}` as Hex,
          txHash,
        }),
      ],
    });
    await expect(
      harness.service.reportMerkleClaim({
        campaignId: '1',
        chainId: 11155111,
        account: FIXTURE_EVM_0,
        txHash,
      }),
    ).rejects.toMatchObject({ code: 'TX_VERIFICATION_FAILED' });

    await harness.service.reconcile();
    const state = await readSyncStateRecord(pool, 'testnet', 11155111);
    expect(state?.finalizedBlock).toBe(100n);
    expect(state?.finalizedBlockHash).toMatch(/^0x[0-9a-f]{64}$/);

    harness.chains.ethereum.finalizedBlock = 110n;
    harness.chains.ethereum.setBlockHash(100n, `0x${'ff'.repeat(32)}` as Hex);
    const recovered = await harness.service.reconcile();
    expect(recovered.chains.find((chain) => chain.chainId === 11155111)?.fromBlock).toBe('0');
    const afterMismatch = await readSyncStateRecord(pool, 'testnet', 11155111);
    expect(afterMismatch?.finalizedBlock).toBe(110n);
  });

  it('rejects reconcile logs that are not anchored to the canonical block hash', async () => {
    const pool = getPool();
    const harness = await createHarness(pool);
    const txHash = `0x${'cd'.repeat(32)}` as Hex;
    harness.chains.ethereum.finalizedBlock = 100n;
    harness.chains.ethereum.setClaimed(1n, FIXTURE_EVM_0, 10n * ETHER);
    harness.chains.ethereum.logs = [
      merkleClaimedLog({
        campaignId: 1n,
        credit: ETH_CREDIT,
        account: FIXTURE_EVM_0,
        amountWei: 10n * ETHER,
        blockNumber: 90n,
        blockHash: `0x${'de'.repeat(32)}` as Hex,
        txHash,
      }),
    ];
    await expect(harness.service.reconcile()).rejects.toMatchObject({ code: 'CONFIG_MISMATCH' });
    expect(await readSyncStateRecord(pool, 'testnet', 11155111)).toBeNull();
  });

  it('rejects a legacy reconcile cursor that has no block hash', async () => {
    const pool = getPool();
    const harness = await createHarness(pool);
    await pool.query(
      `INSERT INTO airdrop_sync_state
         (environment, chain_id, finalized_block, finalized_block_hash)
       VALUES ('testnet', 11155111, 90, NULL)`,
    );
    await expect(harness.service.reconcile()).rejects.toMatchObject({
      code: 'CONFIG_MISMATCH',
      details: { chainId: 11155111 },
    });
  });

  it('enforces mTLS, client CN allowlist, end-to-end requestId correlation, and lease-based signing', async () => {
    const pool = getPool();
    const material = generateMtlsMaterial();
    const signerLogger = captureLogger();
    const apiLogger = captureLogger();
    const localEvm = createLocalSigner({
      privateKey: generatePrivateKey(),
      environment: 'testnet',
      nodeEnv: 'test',
    });
    const localVoucher = createLocalSigner({
      privateKey: generatePrivateKey(),
      environment: 'testnet',
      nodeEnv: 'test',
    });
    const evmAddr = await localEvm.getAddress();
    const voucherAddr = await localVoucher.getAddress();
    const chains = buildChains(evmAddr, voucherAddr);
    const baseConfig = buildConfig(evmAddr, voucherAddr);
    const signerServer = createSignerServiceServer({
      config: {
        host: '127.0.0.1',
        port: 0,
        token: API_TOKEN,
        maxDeadlineSeconds: 900,
        dbPoolMax: 2,
        tls: {
          cert: material.serverCert,
          key: material.serverKey,
          ca: material.ca,
          allowedClientCns: ['airdrop-api'],
        },
      },
      claimConfig: baseConfig,
      pool,
      evmSigner: localEvm,
      voucherSigner: localVoucher,
      readers: new Map([
        [11155111, chains.ethereum],
        [84532, chains.base],
      ]),
      nowSeconds: () => NOW,
      logger: signerLogger,
    });
    try {
      const signerPort = await signerServer.start();
      const signerUrl = `https://127.0.0.1:${signerPort}`;

      // Unauthorized CN is rejected with 403
      const badCnRemote = createRemoteAirdropSigner({
        baseUrl: signerUrl,
        token: API_TOKEN,
        kind: 'evm',
        tls: { cert: material.otherClientCert, key: material.otherClientKey, ca: material.ca },
      });
      await expect(badCnRemote.getAddress()).rejects.toMatchObject({ code: 'SIGNER_UNAVAILABLE' });

      // Authorized CN succeeds end-to-end through AirdropServer -> AirdropService -> RemoteSigner -> SignerService
      const remoteEvm = createRemoteAirdropSigner({
        baseUrl: signerUrl,
        token: API_TOKEN,
        kind: 'evm',
        tls: { cert: material.clientCert, key: material.clientKey, ca: material.ca },
      });
      const remoteVoucher = createRemoteAirdropSigner({
        baseUrl: signerUrl,
        token: API_TOKEN,
        kind: 'voucher',
        tls: { cert: material.clientCert, key: material.clientKey, ca: material.ca },
      });
      const service = createAirdropService({
        config: baseConfig,
        pool,
        evmSigner: remoteEvm,
        voucherSigner: remoteVoucher,
        readers: new Map([
          [11155111, chains.ethereum],
          [84532, chains.base],
        ]),
        nowSeconds: () => NOW,
      });
      await service.seedFixture(FIXTURE_GLOBAL);
      const apiServer = createAirdropServer({
        service,
        config: baseConfig,
        logger: apiLogger,
      });
      const apiPort = await apiServer.start(0, '127.0.0.1');
      try {
        const account = fixtureAccount(0);
        const nonce = randomNonce();
        const traceId = 'trace-mtls-e2e-0001';
        const response = await fetch(
          `http://127.0.0.1:${apiPort}/v1/airdrop/merkle/authorizations`,
          {
            method: 'POST',
            headers: {
              authorization: `Bearer ${API_TOKEN}`,
              'content-type': 'application/json',
              'x-request-id': traceId,
            },
            body: JSON.stringify({
              campaignId: '1',
              account: FIXTURE_EVM_0,
              targetChainId: 84532,
              appDomain: baseConfig.appDomain,
              environment: 'testnet',
              nonce,
              deadline: NOW + 300,
              signature: await signChainIntent(account, {
                appDomain: baseConfig.appDomain,
                environment: 'testnet',
                campaignId: 1n,
                targetChainId: 84532,
                nonce,
                deadline: NOW + 300,
              }),
            }),
          },
        );
        expect(response.status).toBe(200);
        expect(response.headers.get('x-request-id')).toBe(traceId);
        expect(
          apiLogger.entries.some(
            (entry) =>
              entry.requestId === traceId &&
              entry.action === 'authorize_merkle' &&
              entry.actor === FIXTURE_EVM_0 &&
              entry.chainId === 84532 &&
              entry.rateLimitResult === 'allowed',
          ),
        ).toBe(true);
        expect(
          signerLogger.entries.some(
            (entry) =>
              entry.requestId === traceId &&
              entry.action === 'sign_merkle' &&
              entry.actor === FIXTURE_EVM_0 &&
              entry.clientCn === 'airdrop-api',
          ),
        ).toBe(true);
      } finally {
        await apiServer.close();
      }

      // Production config always requires mTLS; local sidecar overrides are forbidden
      expect(() =>
        loadSignerServiceConfig({
          NODE_ENV: 'production',
          SIGNER_SERVICE_TOKEN: API_TOKEN,
        }),
      ).toThrow(/mTLS/);
      expect(() =>
        loadSignerServiceConfig({
          NODE_ENV: 'production',
          SIGNER_SERVICE_TOKEN: API_TOKEN,
          SIGNER_SERVICE_ALLOW_HTTP_SIDECAR: 'true',
        }),
      ).toThrow(/forbidden in production/);
      expect(() =>
        loadSignerServiceConfig({
          NODE_ENV: 'production',
          SIGNER_SERVICE_TOKEN: API_TOKEN,
          SIGNER_SERVICE_TLS_CERT_PATH: material.paths.serverCert,
          SIGNER_SERVICE_TLS_KEY_PATH: material.paths.serverKey,
          SIGNER_SERVICE_TLS_CA_PATH: material.paths.ca,
        }),
      ).toThrow(/ALLOWED_CLIENT_CNS/);
      expect(
        loadSignerServiceConfig({
          NODE_ENV: 'production',
          SIGNER_SERVICE_TOKEN: API_TOKEN,
          SIGNER_SERVICE_TLS_CERT_PATH: material.paths.serverCert,
          SIGNER_SERVICE_TLS_KEY_PATH: material.paths.serverKey,
          SIGNER_SERVICE_TLS_CA_PATH: material.paths.ca,
          SIGNER_SERVICE_TLS_ALLOWED_CLIENT_CNS: 'airdrop-api',
        }).tls?.allowedClientCns,
      ).toEqual(['airdrop-api']);
      expect(() =>
        loadAirdropConfig({
          NODE_ENV: 'production',
          AIRDROP_API_TOKEN: API_TOKEN,
          AIRDROP_APP_DOMAIN: 'airdrop.outrun.local',
          AIRDROP_SIGNER_PROVIDER: 'signer-service',
          AIRDROP_SIGNER_SERVICE_URL: 'https://signer.internal:4180',
          AIRDROP_SIGNER_SERVICE_TOKEN: API_TOKEN,
          AIRDROP_ETHEREUM_START_BLOCK: '1',
          AIRDROP_BASE_START_BLOCK: '1',
        }),
      ).toThrow(/mTLS/);
      expect(() =>
        loadAirdropConfig({
          NODE_ENV: 'production',
          AIRDROP_API_TOKEN: API_TOKEN,
          AIRDROP_APP_DOMAIN: 'airdrop.outrun.local',
          AIRDROP_SIGNER_PROVIDER: 'signer-service',
          AIRDROP_SIGNER_SERVICE_URL: 'http://127.0.0.1:4180',
          AIRDROP_SIGNER_SERVICE_TOKEN: API_TOKEN,
          AIRDROP_SIGNER_SERVICE_ALLOW_HTTP_SIDECAR: 'true',
          AIRDROP_ETHEREUM_START_BLOCK: '1',
          AIRDROP_BASE_START_BLOCK: '1',
        }),
      ).toThrow(/forbidden in production/);
      const productionBase = {
        NODE_ENV: 'production',
        AIRDROP_API_TOKEN: API_TOKEN,
        AIRDROP_APP_DOMAIN: 'airdrop.outrun.local',
        AIRDROP_SIGNER_PROVIDER: 'signer-service',
        AIRDROP_SIGNER_SERVICE_URL: 'https://signer.internal:4180',
        AIRDROP_SIGNER_SERVICE_TOKEN: API_TOKEN,
        AIRDROP_SIGNER_SERVICE_TLS_CERT_PATH: material.paths.clientCert,
        AIRDROP_SIGNER_SERVICE_TLS_KEY_PATH: material.paths.clientKey,
        AIRDROP_SIGNER_SERVICE_TLS_CA_PATH: material.paths.ca,
        AIRDROP_ETHEREUM_START_BLOCK: '1',
        AIRDROP_BASE_START_BLOCK: '1',
      };
      expect(() =>
        loadAirdropConfig({
          ...productionBase,
          UPSTASH_REDIS_REST_URL: 'http://redis.internal',
          UPSTASH_REDIS_REST_TOKEN: 'r'.repeat(40),
        }),
      ).toThrow(/must use https/);
      expect(
        loadAirdropConfig({
          ...productionBase,
          UPSTASH_REDIS_REST_URL: 'https://redis.internal',
          UPSTASH_REDIS_REST_TOKEN: 'r'.repeat(40),
        }).rateLimit.redisRestUrl,
      ).toBe('https://redis.internal');
      expect(() =>
        loadAirdropConfig({
          ...productionBase,
          AIRDROP_ETHEREUM_RPC: 'http://rpc.internal',
        }),
      ).toThrow(/rpcUrl must use https/);
      expect(() =>
        loadAirdropConfig({
          ...productionBase,
          AIRDROP_API_HOST: '0.0.0.0',
        }),
      ).toThrow(/must bind loopback/);
    } finally {
      await signerServer.close();
      rmSync(material.dir, { recursive: true, force: true });
    }
  });

  it('supports Upstash Redis rate limiting, fail-closed 503 on writes, failed-tx cooldown, and private lookup routes', async () => {
    const pool = getPool();
    const harness = await createHarness(pool);
    const commands: unknown[] = [];
    const redisStore = createUpstashRedisRateLimitStore({
      restUrl: 'https://redis.example.test',
      restToken: 'secret-token',
      windowMs: 60_000,
      fetchImpl: async (_input, init) => {
        commands.push(JSON.parse(String(init?.body ?? 'null')));
        return new Response(JSON.stringify({ result: [1, 0] }), { status: 200 });
      },
    });
    expect(await redisStore.consume('global', 10)).toEqual({ allowed: true, retryAfterSeconds: 0 });
    expect(commands).toHaveLength(1);

    // Failing Redis store: POST fails closed with 503, GET degrades to local memory limiter
    const failingStore: RateLimitStore = {
      async consumeMany() {
        throw new RateLimitBackendError('redis down');
      },
      async consume() {
        throw new RateLimitBackendError('redis down');
      },
    };
    const degradedServer = createAirdropServer({
      service: harness.service,
      config: harness.config,
      rateLimitStore: failingStore,
    });
    const degradedPort = await degradedServer.start(0, '127.0.0.1');
    try {
      const getRes = await fetch(`http://127.0.0.1:${degradedPort}/v1/airdrop/config`, {
        headers: { authorization: `Bearer ${API_TOKEN}` },
      });
      expect(getRes.status).toBe(200);
      const postRes = await fetch(
        `http://127.0.0.1:${degradedPort}/v1/airdrop/merkle/authorizations`,
        {
          method: 'POST',
          headers: {
            authorization: `Bearer ${API_TOKEN}`,
            'content-type': 'application/json',
          },
          body: JSON.stringify({}),
        },
      );
      expect(postRes.status).toBe(503);
    } finally {
      await degradedServer.close();
    }

    // Private lookup routes over HTTP + failed txHash cooldown
    const server = createAirdropServer({
      service: harness.service,
      config: {
        ...harness.config,
        accountCacheMs: 5_000,
        rateLimit: { ...harness.config.rateLimit, reportCooldownMs: 60_000 },
      },
    });
    const port = await server.start(0, '127.0.0.1');
    try {
      // Bind Solana first
      const bindNonce = randomNonce();
      const evmAccount = fixtureAccount(0);
      const bindingMessage = buildBindingMessage({
        appDomain: harness.config.appDomain,
        environment: 'testnet',
        poolId: 1n,
        solanaAddress: FIXTURE_SOLANA,
        evmAddress: FIXTURE_EVM_0,
        targetChainId: 11155111,
        nonce: bindNonce,
        deadline: NOW + 300,
      });
      const { evmSignature, solanaSignature } = await signBindingMessage(
        evmAccount,
        solanaSigningKey().privateKey,
        bindingMessage,
      );
      const bindRes = await fetch(`http://127.0.0.1:${port}/v1/airdrop/solana/bindings`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${API_TOKEN}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify({
          poolId: '1',
          solanaAddress: FIXTURE_SOLANA,
          evmAddress: FIXTURE_EVM_0,
          targetChainId: 11155111,
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          nonce: bindNonce,
          deadline: NOW + 300,
          evmSignature,
          solanaSignature,
        }),
      });
      expect(bindRes.status).toBe(200);

      // Public GET returns eligibility/allocation only, with no binding state or details
      const pubEvm = (await (
        await fetch(`http://127.0.0.1:${port}/v1/airdrop/accounts/${FIXTURE_EVM_0}`, {
          headers: { authorization: `Bearer ${API_TOKEN}` },
        })
      ).json()) as Record<string, unknown>;
      expect('solanaVouchers' in pubEvm).toBe(false);
      const pubSol = (await (
        await fetch(`http://127.0.0.1:${port}/v1/airdrop/solana/${FIXTURE_SOLANA}`, {
          headers: { authorization: `Bearer ${API_TOKEN}` },
        })
      ).json()) as Record<string, unknown>;
      expect('bound' in pubSol).toBe(false);
      expect('claimChainId' in pubSol).toBe(false);
      expect('binding' in pubSol).toBe(false);
      expect('voucher' in pubSol).toBe(false);

      // Signed private lookups succeed
      const lookupNonce = randomNonce();
      const evmVouchersRes = await fetch(`http://127.0.0.1:${port}/v1/airdrop/accounts/vouchers`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${API_TOKEN}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify({
          account: FIXTURE_EVM_0,
          chainId: 11155111,
          appDomain: harness.config.appDomain,
          environment: 'testnet',
          nonce: lookupNonce,
          deadline: NOW + 300,
          signature: await signAccountLookup(evmAccount, {
            appDomain: harness.config.appDomain,
            environment: 'testnet',
            chainId: 11155111,
            nonce: lookupNonce,
            deadline: NOW + 300,
          }),
        }),
      });
      expect(evmVouchersRes.status).toBe(200);
      const vouchersBody = (await evmVouchersRes.json()) as { solanaVouchers: unknown[] };
      expect(vouchersBody.solanaVouchers).toHaveLength(1);

      const solLookupRes = await fetch(`http://127.0.0.1:${port}/v1/airdrop/solana/lookup`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${API_TOKEN}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify(
          buildSolanaLookupRequest({
            appDomain: harness.config.appDomain,
            environment: 'testnet',
            solanaAddress: FIXTURE_SOLANA,
          }),
        ),
      });
      expect(solLookupRes.status).toBe(200);
      const solBody = (await solLookupRes.json()) as { binding: { evmAddress: string } | null };
      expect(solBody.binding?.evmAddress).toBe(FIXTURE_EVM_0);

      // Failed voucher claim report triggers txHash cooldown on immediate retry
      const badTx = `0x${'ee'.repeat(32)}` as Hex;
      const voucherId = voucherIdFor(
        1n,
        `0x${solanaSigningKey().rawPublic.toString('hex')}` as Hex,
      );
      harness.chains.ethereum.setReceipt({
        transactionHash: badTx,
        blockNumber: 80n,
        status: 'reverted',
        logs: [
          voucherClaimedLog({
            poolId: 1n,
            voucherId,
            credit: ETH_CREDIT,
            account: FIXTURE_EVM_0,
            amountWei: 25n * ETHER,
            blockNumber: 80n,
            txHash: badTx,
          }),
        ],
      });
      const firstFail = await fetch(`http://127.0.0.1:${port}/v1/airdrop/vouchers/claims`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${API_TOKEN}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify({
          poolId: '1',
          voucherId,
          account: FIXTURE_EVM_0,
          chainId: 11155111,
          txHash: badTx,
        }),
      });
      expect(firstFail.status).toBe(409);
      const cooledDown = await fetch(`http://127.0.0.1:${port}/v1/airdrop/vouchers/claims`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${API_TOKEN}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify({
          poolId: '1',
          voucherId,
          account: FIXTURE_EVM_0,
          chainId: 11155111,
          txHash: badTx,
        }),
      });
      expect(cooledDown.status).toBe(429);
    } finally {
      await server.close();
    }

    // Verify least-privilege SQL script covers exact read-only grant set
    const sqlPath = fileURLToPath(
      new URL('../../scripts/signer-readonly-role.sql', import.meta.url),
    );
    const sql = readFileSync(sqlPath, 'utf8');
    expect(sql).toContain('default_transaction_read_only = on');
    for (const table of [
      'airdrop_snapshot',
      'airdrop_evm_allocation',
      'airdrop_solana_allocation',
      'airdrop_chain_lock',
      'airdrop_chain_lease',
      'solana_binding',
      'airdrop_record',
      'voucher_record',
    ]) {
      expect(sql).toContain(`public.${table}`);
    }
    expect(sql).not.toMatch(/GRANT\s+(INSERT|UPDATE|DELETE|ALL)/i);
  });
});

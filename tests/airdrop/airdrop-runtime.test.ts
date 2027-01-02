import type { Pool } from 'pg';
import type { Logger } from 'pino';
import { generatePrivateKey, privateKeyToAccount } from 'viem/accounts';
import { describe, expect, it, vi } from 'vitest';

import {
  buildAirdropRuntime,
  ensureVoucherIdsBackfilled,
  parseShutdownGraceMs,
  parseStartupCacheMs,
  runCli,
  type AirdropRuntimeFactory,
} from '../../src/airdrop-api.ts';
import { buildAirdropReconcileRuntime } from '../../src/airdrop-reconcile.ts';
import type { ChainReader } from '../../src/airdrop/chain.ts';
import { AirdropConfigError } from '../../src/airdrop/config.ts';
import { AirdropError } from '../../src/airdrop/errors.ts';
import { parseReconcileIntervalMs } from '../../src/airdrop/reconcile-loop.ts';
import { createAirdropService } from '../../src/airdrop/service.ts';
import { createLocalSigner, createUnavailableSigner } from '../../src/airdrop/signer.ts';
import {
  buildSigner,
  createSdkKmsClient,
  parsePrivateKey,
} from '../../src/airdrop/signer-runtime.ts';
import {
  API_TOKEN,
  BASE_CREDIT,
  BASE_DISTRIBUTOR,
  ETH_CREDIT,
  ETH_DISTRIBUTOR,
  EVM_TOTAL,
  FIXTURE_EVM_0,
  FIXTURE_GLOBAL,
  MERKLE_ROOT,
  SOLANA_TOTAL,
  buildChains,
  buildConfig,
  createProductionSnapshotDir,
  cleanupDir,
} from '../helpers/airdrop-fixtures.ts';

function fakePool(): Pool & { query: ReturnType<typeof vi.fn>; ended: boolean } {
  const pool = {
    query: vi.fn(async () => ({ rows: [] })),
    connect: vi.fn(async () => {
      throw new Error('connect should not be used');
    }),
    end: vi.fn(async () => {
      pool.ended = true;
    }),
    on: vi.fn(),
    ended: false,
  };
  return pool as unknown as Pool & { query: ReturnType<typeof vi.fn>; ended: boolean };
}

function fakeLog(): Logger & { warnings: unknown[]; infos: unknown[] } {
  const warnings: unknown[] = [];
  const infos: unknown[] = [];
  return {
    warnings,
    infos,
    warn: (value: unknown) => {
      warnings.push(value);
    },
    info: (value: unknown) => {
      infos.push(value);
    },
    error: () => {},
    debug: () => {},
  } as unknown as Logger & { warnings: unknown[]; infos: unknown[] };
}

function baseRuntimeEnv(overrides: Record<string, string | undefined> = {}) {
  return {
    AIRDROP_ENVIRONMENT: 'testnet',
    AIRDROP_API_TOKEN: API_TOKEN,
    AIRDROP_APP_DOMAIN: 'airdrop-testnet.outrun.local',
    DATABASE_URL: 'postgres:///outrun?host=/var/run/postgresql',
    AIRDROP_ETHEREUM_DISTRIBUTOR: ETH_DISTRIBUTOR,
    AIRDROP_ETHEREUM_CREDIT: ETH_CREDIT,
    AIRDROP_BASE_DISTRIBUTOR: BASE_DISTRIBUTOR,
    AIRDROP_BASE_CREDIT: BASE_CREDIT,
    AIRDROP_ETHEREUM_START_BLOCK: '100',
    AIRDROP_BASE_START_BLOCK: '200',
    ...overrides,
  };
}

describe('parsePrivateKey and KMS SDK loader', () => {
  it('parses keys from the supplied env only', () => {
    const privateKey = generatePrivateKey();
    expect(parsePrivateKey({ KEY: privateKey }, 'KEY')).toBe(privateKey);
    expect(() => parsePrivateKey({}, 'KEY')).toThrow(/KEY is required/);
    expect(() => parsePrivateKey({ KEY: '0x1234' }, 'KEY')).toThrow(/32-byte hex private key/);
    expect(() => parsePrivateKey({ KEY: 'not-hex' }, 'KEY')).toThrow(/32-byte hex private key/);
  });

  it('reports missing SDK module and wraps SDK commands', async () => {
    await expect(
      createSdkKmsClient('arn', async () => {
        throw new Error('module missing');
      }),
    ).rejects.toThrow(/requires @aws-sdk\/client-kms/);

    const sent: unknown[] = [];
    const sdk = {
      KMSClient: class {
        async send(command: { input: unknown; kind: string }) {
          sent.push(command);
          if (command.kind === 'getPublicKey') {
            return { PublicKey: new Uint8Array([1, 2, 3]) };
          }
          return { Signature: new Uint8Array([4, 5]) };
        }
      },
      GetPublicKeyCommand: class {
        readonly kind = 'getPublicKey';
        readonly input: unknown;
        constructor(input: unknown) {
          this.input = input;
        }
      },
      SignCommand: class {
        readonly kind = 'sign';
        readonly input: unknown;
        constructor(input: unknown) {
          this.input = input;
        }
      },
    };
    const client = await createSdkKmsClient('arn:key', async () => sdk);
    expect(await client.getPublicKey()).toEqual({ PublicKey: new Uint8Array([1, 2, 3]) });
    expect(
      await client.sign({
        KeyId: 'arn:key',
        SigningAlgorithm: 'ECDSA_SHA_256',
        MessageType: 'DIGEST',
        Message: new Uint8Array([9]),
      }),
    ).toEqual({ Signature: new Uint8Array([4, 5]) });
    expect(sent).toHaveLength(2);
    expect((sent[0] as { input: unknown }).input).toEqual({ KeyId: 'arn:key' });
  });
});

describe('buildSigner', () => {
  it('returns an unavailable signer without reading keys or loading KMS when signing is disabled', async () => {
    const config = {
      environment: 'testnet' as const,
      signingEnabled: false,
      signerProvider: 'aws-kms' as const,
      evmKmsKeyArn: 'arn:evm',
      voucherKmsKeyArn: 'arn:voucher',
    };
    const log = fakeLog();
    const loader = vi.fn(async () => {
      throw new Error('must not load');
    });
    const signer = await buildSigner({}, 'evm', config as never, log as unknown as Logger, loader);
    expect(loader).not.toHaveBeenCalled();
    await expect(signer.getAddress()).rejects.toMatchObject({ code: 'SIGNER_UNAVAILABLE' });
    expect(log.warnings).toHaveLength(0);
  });

  it('degrades to unavailable on key and KMS loader failures with redacted logs', async () => {
    const log = fakeLog();
    const localConfig = {
      environment: 'testnet' as const,
      signingEnabled: true,
      signerProvider: 'local' as const,
    };
    const missing = await buildSigner({}, 'evm', localConfig as never, log as unknown as Logger);
    await expect(missing.getAddress()).rejects.toMatchObject({
      code: 'SIGNER_UNAVAILABLE',
      message: 'claim signer is unavailable',
    });
    const invalid = await buildSigner(
      { AIRDROP_SIGNER_VOUCHER_PRIVATE_KEY: '0x1234' },
      'voucher',
      localConfig as never,
      log as unknown as Logger,
    );
    await expect(invalid.getAddress()).rejects.toBeInstanceOf(AirdropError);
    expect(log.warnings.length).toBeGreaterThanOrEqual(2);

    const kmsConfig = {
      environment: 'testnet' as const,
      signingEnabled: true,
      signerProvider: 'aws-kms' as const,
      evmKmsKeyArn: 'arn:evm',
      voucherKmsKeyArn: 'arn:voucher',
    };
    const kmsMissing = await buildSigner(
      {},
      'voucher',
      { ...kmsConfig, voucherKmsKeyArn: undefined } as never,
      log as unknown as Logger,
    );
    await expect(kmsMissing.getAddress()).rejects.toMatchObject({ code: 'SIGNER_UNAVAILABLE' });
    const kmsLoadFail = await buildSigner(
      {},
      'evm',
      kmsConfig as never,
      log as unknown as Logger,
      async () => {
        throw new Error('loader failed https://rpc.example/secret?apikey=hidden');
      },
    );
    await expect(kmsLoadFail.getAddress()).rejects.toMatchObject({ code: 'SIGNER_UNAVAILABLE' });
    expect(JSON.stringify(log.warnings)).not.toContain('rpc.example');
  });

  it('builds local signers from env private keys and KMS signers through the SDK loader', async () => {
    const evmKey = generatePrivateKey();
    const evmAddress = privateKeyToAccount(evmKey).address.toLowerCase();
    const config = {
      environment: 'testnet' as const,
      signingEnabled: true,
      signerProvider: 'local' as const,
    };
    const signer = await buildSigner(
      { AIRDROP_SIGNER_EVM_PRIVATE_KEY: evmKey },
      'evm',
      config as never,
      fakeLog() as unknown as Logger,
    );
    expect(await signer.getAddress()).toBe(evmAddress);

    const publicKey = Buffer.from(privateKeyToAccount(evmKey).publicKey.slice(2), 'hex');
    const sdk = {
      KMSClient: class {
        async send(command: { kind: string }) {
          if (command.kind === 'getPublicKey') {
            return { PublicKey: new Uint8Array(publicKey) };
          }
          return { Signature: new Uint8Array(8) };
        }
      },
      GetPublicKeyCommand: class {
        readonly kind = 'getPublicKey';
        readonly input: unknown;
        constructor(input: unknown) {
          this.input = input;
        }
      },
      SignCommand: class {
        readonly kind = 'sign';
        readonly input: unknown;
        constructor(input: unknown) {
          this.input = input;
        }
      },
    };
    const kmsConfig = {
      environment: 'testnet' as const,
      signingEnabled: true,
      signerProvider: 'aws-kms' as const,
      evmKmsKeyArn: 'arn:evm',
      voucherKmsKeyArn: 'arn:voucher',
    };
    const kmsSigner = await buildSigner(
      {},
      'evm',
      kmsConfig as never,
      fakeLog() as unknown as Logger,
      async () => sdk,
    );
    expect(await kmsSigner.getAddress()).toBe(evmAddress);
  });
});

describe('buildAirdropRuntime and CLI', () => {
  it('parses airdrop api timing env strictly and trims empty values to defaults', () => {
    expect(parseReconcileIntervalMs({})).toBe(60_000);
    expect(parseReconcileIntervalMs({ AIRDROP_RECONCILE_INTERVAL_MS: '' })).toBe(60_000);
    expect(parseReconcileIntervalMs({ AIRDROP_RECONCILE_INTERVAL_MS: '   ' })).toBe(60_000);
    expect(parseReconcileIntervalMs({ AIRDROP_RECONCILE_INTERVAL_MS: '0' })).toBeNull();
    expect(parseReconcileIntervalMs({ AIRDROP_RECONCILE_INTERVAL_MS: '2500' })).toBe(2500);
    for (const bad of ['0x10', '-1', '1.5', 'abc']) {
      expect(() => parseReconcileIntervalMs({ AIRDROP_RECONCILE_INTERVAL_MS: bad })).toThrow(
        /AIRDROP_RECONCILE_INTERVAL_MS/,
      );
    }

    expect(parseShutdownGraceMs({})).toBe(20_000);
    expect(parseShutdownGraceMs({ AIRDROP_SHUTDOWN_GRACE_MS: '' })).toBe(20_000);
    expect(parseShutdownGraceMs({ AIRDROP_SHUTDOWN_GRACE_MS: '   ' })).toBe(20_000);
    expect(parseShutdownGraceMs({ AIRDROP_SHUTDOWN_GRACE_MS: '0' })).toBe(0);
    expect(parseShutdownGraceMs({ AIRDROP_SHUTDOWN_GRACE_MS: '1500' })).toBe(1500);
    expect(() => parseShutdownGraceMs({ AIRDROP_SHUTDOWN_GRACE_MS: '0x10' })).toThrow(
      /AIRDROP_SHUTDOWN_GRACE_MS/,
    );
    expect(() => parseShutdownGraceMs({ AIRDROP_SHUTDOWN_GRACE_MS: '-1' })).toThrow(
      AirdropConfigError,
    );

    expect(parseStartupCacheMs({})).toBe(30_000);
    expect(parseStartupCacheMs({ AIRDROP_STARTUP_CACHE_MS: '' })).toBe(30_000);
    expect(parseStartupCacheMs({ AIRDROP_STARTUP_CACHE_MS: '   ' })).toBe(30_000);
    expect(parseStartupCacheMs({ AIRDROP_STARTUP_CACHE_MS: '0' })).toBe(0);
    expect(parseStartupCacheMs({ AIRDROP_STARTUP_CACHE_MS: '2500' })).toBe(2500);
    expect(() => parseStartupCacheMs({ AIRDROP_STARTUP_CACHE_MS: 'abc' })).toThrow(
      /AIRDROP_STARTUP_CACHE_MS/,
    );
    expect(() => parseStartupCacheMs({ AIRDROP_STARTUP_CACHE_MS: '-1' })).toThrow(
      AirdropConfigError,
    );
  });

  it('validates all timing env before creating pools, runtimes or starting the server', async () => {
    const startupCreatePool = vi.fn((_databaseUrl: string) => fakePool());
    await expect(
      buildAirdropRuntime(baseRuntimeEnv({ AIRDROP_STARTUP_CACHE_MS: 'abc' }), fakeLog(), {
        createPool: startupCreatePool,
      }),
    ).rejects.toBeInstanceOf(AirdropConfigError);
    expect(startupCreatePool).not.toHaveBeenCalled();

    for (const badEnv of [
      { AIRDROP_SHUTDOWN_GRACE_MS: '-1' },
      { AIRDROP_STARTUP_CACHE_MS: 'abc' },
    ]) {
      const createPool = vi.fn((_databaseUrl: string) => fakePool());
      const start = vi.fn(async () => 0);
      const runtimeFactory = vi.fn(async () => ({
        service: {},
        server: { start },
        config: {},
      })) as unknown as AirdropRuntimeFactory;
      await expect(
        runCli(['serve'], baseRuntimeEnv(badEnv), { createPool, runtimeFactory }),
      ).rejects.toBeInstanceOf(AirdropConfigError);
      expect(createPool, JSON.stringify(badEnv)).not.toHaveBeenCalled();
      expect(runtimeFactory, JSON.stringify(badEnv)).not.toHaveBeenCalled();
      expect(start, JSON.stringify(badEnv)).not.toHaveBeenCalled();
    }
  });

  it('assembles a runtime from env and injected dependencies', async () => {
    const evmKey = generatePrivateKey();
    const voucherKey = generatePrivateKey();
    const evmAddress = privateKeyToAccount(evmKey).address.toLowerCase() as `0x${string}`;
    const voucherAddress = privateKeyToAccount(voucherKey).address.toLowerCase() as `0x${string}`;
    const env = baseRuntimeEnv({
      AIRDROP_SIGNING_ENABLED: 'true',
      AIRDROP_SIGNER_EVM_PRIVATE_KEY: evmKey,
      AIRDROP_SIGNER_VOUCHER_PRIVATE_KEY: voucherKey,
      AIRDROP_SIGNER_EVM_ADDRESS: evmAddress,
      AIRDROP_SIGNER_VOUCHER_ADDRESS: voucherAddress,
    });
    const chains = buildChains(evmAddress, voucherAddress);
    const pool = fakePool();
    const runtime = await buildAirdropRuntime(env, fakeLog(), {
      pool,
      readers: new Map<number, ChainReader>([
        [11155111, chains.ethereum],
        [84532, chains.base],
      ]),
    });
    expect(runtime.config.chains).toHaveLength(2);
    const issues = await runtime.service.validateStartup();
    expect(issues).toEqual([]);
    const configBody = await runtime.service.getConfig();
    expect(configBody.campaignStatus).toBe('active');
    expect(runtime.server.address()).toBeNull();
  });

  it('creates viem readers when none are injected and accepts KMS loaders', async () => {
    const env = baseRuntimeEnv();
    const pool = fakePool();
    const runtime = await buildAirdropRuntime(env, fakeLog(), { pool });
    expect(runtime.config.signerProvider).toBe('local');
    expect(runtime.config.chains).toHaveLength(2);
  });

  it('creates and ends its own pool when none is injected', async () => {
    const env = baseRuntimeEnv({ AIRDROP_SIGNING_ENABLED: 'false' });
    const runtime = await buildAirdropRuntime(env, fakeLog(), { readers: new Map() });
    expect(runtime.config.signingEnabled).toBe(false);
    await runtime.service.pool.end();
  });

  it('uses an injected pool factory when no pool is supplied', async () => {
    const pool = fakePool();
    const createPool = vi.fn((_databaseUrl: string) => pool);
    const runtime = await buildAirdropRuntime(
      baseRuntimeEnv({ AIRDROP_SIGNING_ENABLED: 'false' }),
      fakeLog(),
      { createPool, readers: new Map() },
    );
    expect(createPool).toHaveBeenCalledOnce();
    expect(runtime.service.pool).toBe(pool);
    await runtime.service.pool.end();
  });

  it('builds the reconcile runtime without Airdrop API credentials or signer access', async () => {
    const pool = fakePool();
    const runtime = await buildAirdropReconcileRuntime(
      baseRuntimeEnv({
        AIRDROP_API_TOKEN: undefined,
        AIRDROP_SIGNER_PROVIDER: 'signer-service',
        AIRDROP_SIGNER_SERVICE_URL: undefined,
        AIRDROP_SIGNER_SERVICE_TOKEN: undefined,
      }),
      fakeLog(),
      { pool, readers: new Map() },
    );
    expect(runtime.config.signerProvider).toBe('signer-service');
    expect(runtime.service.pool).toBe(pool);
    await runtime.pool.end();
    expect(pool.ended).toBe(true);
  });

  it('validates signer distinctness, expected addresses and deduplicates in-flight startup checks', async () => {
    const key = generatePrivateKey();
    const address = privateKeyToAccount(key).address.toLowerCase() as `0x${string}`;
    const chains = buildChains(address, address);
    const pool = fakePool();
    const config = buildConfig(address, address, {}, { base: { enabled: false } });
    const service = createAirdropService({
      config,
      pool,
      evmSigner: createUnavailableSigner('x'),
      voucherSigner: createUnavailableSigner('x'),
      readers: new Map([
        [11155111, chains.ethereum],
        [84532, chains.base],
      ]),
    });
    const unavailableIssues = await service.validateStartup();
    expect(unavailableIssues).toContainEqual(
      expect.objectContaining({ code: 'SIGNER_UNAVAILABLE' }),
    );
    expect(unavailableIssues.some((issue) => issue.code === 'CONFIG_MISMATCH')).toBe(false);

    const sameSignerService = createAirdropService({
      config,
      pool,
      evmSigner: {
        getAddress: async () => address,
        signDigest: async () => `0x${'00'.repeat(65)}` as `0x${string}`,
      },
      voucherSigner: {
        getAddress: async () => address,
        signDigest: async () => `0x${'00'.repeat(65)}` as `0x${string}`,
      },
      readers: new Map([
        [11155111, chains.ethereum],
        [84532, chains.base],
      ]),
    });
    expect(await sameSignerService.validateStartup()).toContainEqual(
      expect.objectContaining({
        code: 'CONFIG_MISMATCH',
        message: 'EVM and voucher signers must be distinct',
      }),
    );

    const mismatchChains = buildChains(ETH_DISTRIBUTOR, BASE_DISTRIBUTOR);
    const distinctConfig = buildConfig(
      ETH_DISTRIBUTOR,
      BASE_DISTRIBUTOR,
      { expectedEvmSignerAddress: ETH_CREDIT },
      { base: { enabled: false } },
    );
    const mismatchService = createAirdropService({
      config: distinctConfig,
      pool,
      evmSigner: { getAddress: async () => ETH_DISTRIBUTOR, signDigest: async () => '0x' },
      voucherSigner: {
        getAddress: async () => BASE_DISTRIBUTOR,
        signDigest: async () => '0x',
      },
      readers: new Map([
        [11155111, mismatchChains.ethereum],
        [84532, mismatchChains.base],
      ]),
    });
    const mismatchIssues = await mismatchService.validateStartup();
    expect(mismatchIssues).toContainEqual(
      expect.objectContaining({
        code: 'CONFIG_MISMATCH',
        message: 'EVM signer address does not match configured expected address',
      }),
    );

    const delayedChains = buildChains(address, address);
    delayedChains.ethereum.setDelay('readCampaign', 15);
    const dedupService = createAirdropService({
      config: buildConfig(address, address, {}, { base: { enabled: false } }),
      pool,
      evmSigner: { getAddress: async () => address, signDigest: async () => '0x' },
      voucherSigner: { getAddress: async () => address, signDigest: async () => '0x' },
      readers: new Map([[11155111, delayedChains.ethereum]]),
    });
    const [first, second] = await Promise.all([
      dedupService.validateStartup(),
      dedupService.validateStartup(),
    ]);
    expect(first).toBe(second);
    expect(delayedChains.ethereum.count('readCampaign')).toBe(1);
  });

  it('prefers Multicall3 batch reads for startup validation and config', async () => {
    const evmSigner = createLocalSigner({
      privateKey: generatePrivateKey(),
      environment: 'testnet',
      nodeEnv: 'test',
    });
    const voucherSigner = createLocalSigner({
      privateKey: generatePrivateKey(),
      environment: 'testnet',
      nodeEnv: 'test',
    });
    const evmAddress = await evmSigner.getAddress();
    const voucherAddress = await voucherSigner.getAddress();
    const chains = buildChains(evmAddress, voucherAddress);
    let validationCalls = 0;
    let configCalls = 0;
    Object.assign(chains.ethereum, {
      readValidationBundle: async () => {
        validationCalls += 1;
        return {
          symbol: chains.ethereum.symbol,
          decimals: chains.ethereum.decimals,
          campaign: chains.ethereum.campaign,
          voucherPool: chains.ethereum.voucherPool,
          mintCap: chains.ethereum.mintCap,
          failed: {
            symbol: false,
            decimals: false,
            campaign: false,
            voucherPool: false,
            mintCap: false,
          },
        };
      },
      readConfigState: async () => {
        configCalls += 1;
        return {
          paused: chains.ethereum.distributorPaused,
          campaign: chains.ethereum.campaign,
          voucherPool: chains.ethereum.voucherPool,
        };
      },
    });
    const pool = fakePool();
    const service = createAirdropService({
      config: buildConfig(evmAddress, voucherAddress),
      pool,
      evmSigner,
      voucherSigner,
      readers: new Map([
        [11155111, chains.ethereum],
        [84532, chains.base],
      ]),
      startupCacheMs: 30_000,
    });
    expect(await service.validateStartup()).toEqual([]);
    expect(validationCalls).toBe(1);
    expect(chains.ethereum.count('readCampaign')).toBe(0);
    expect(chains.ethereum.count('readVoucherPool')).toBe(0);
    expect(chains.ethereum.count('readMintCap')).toBe(0);

    const config = await service.getConfig();
    expect(config.campaignStatus).toBe('active');
    expect(configCalls).toBe(1);
    expect(chains.ethereum.count('readCampaign')).toBe(0);
    expect(chains.ethereum.count('readVoucherPool')).toBe(0);
    expect(chains.ethereum.count('readDistributorPaused')).toBe(0);
  });

  it('does not cache a failed startup validation', async () => {
    const evmSigner = createLocalSigner({
      privateKey: generatePrivateKey(),
      environment: 'testnet',
      nodeEnv: 'test',
    });
    const voucherSigner = createLocalSigner({
      privateKey: generatePrivateKey(),
      environment: 'testnet',
      nodeEnv: 'test',
    });
    const evmAddress = await evmSigner.getAddress();
    const voucherAddress = await voucherSigner.getAddress();
    const chains = buildChains(evmAddress, voucherAddress);
    const snapshotUtc = new Date(1_800_000_000 * 1000);
    const pool = {
      query: vi.fn(async (sql: string) => {
        if (sql.includes('WITH active AS')) {
          return {
            rows: [
              {
                snapshot_utc: snapshotUtc,
                merkle_root: MERKLE_ROOT,
                evm_total_wei: EVM_TOTAL.toString(),
                solana_pool_id: '1',
                solana_total_wei: SOLANA_TOTAL.toString(),
                amount_usd: '25',
                amount_wei: (25n * 10n ** 18n).toString(),
                tier: 'T1',
                primary_chain: 'ethereum',
                protocols: ['pump_fun'],
                target_chain_id: null,
                locked_at: null,
                chain_id: null,
                tx_hash: null,
              },
            ],
          };
        }
        if (sql.includes('FROM airdrop_snapshot')) {
          return {
            rows: [
              {
                id: 1,
                environment: 'testnet',
                campaign_id: '1',
                solana_pool_id: '1',
                snapshot_utc: snapshotUtc,
                manifest_sha256: 'a'.repeat(64),
                review_sha256: null,
                merkle_root: MERKLE_ROOT,
                evm_leaf_count: 3,
                evm_total_wei: EVM_TOTAL.toString(),
                solana_count: 1,
                solana_total_wei: SOLANA_TOTAL.toString(),
                source_dir: 'fixture',
                allocation_sha256: null,
                active: true,
                approved_by: null,
                approval_ref: null,
                approved_at: null,
                created_at: snapshotUtc,
              },
            ],
          };
        }
        return { rows: [] };
      }),
      connect: vi.fn(async () => {
        throw new Error('connect should not be used');
      }),
      end: vi.fn(async () => {}),
      on: vi.fn(),
    } as unknown as Pool;
    const service = createAirdropService({
      config: buildConfig(evmAddress, voucherAddress),
      pool,
      evmSigner,
      voucherSigner,
      readers: new Map([
        [11155111, chains.ethereum],
        [84532, chains.base],
      ]),
      nowSeconds: () => 1_800_000_000,
      startupCacheMs: 30_000,
    });
    chains.ethereum.campaign!.credit = BASE_CREDIT;
    const failed = await service.getAccount(FIXTURE_EVM_0);
    expect(failed.reasonCode).toBe('CONFIG_MISMATCH');
    const failedValidationReads = chains.ethereum.count('hasCode');
    expect(failedValidationReads).toBe(2);

    chains.ethereum.campaign!.credit = ETH_CREDIT;
    const recovered = await service.getAccount(FIXTURE_EVM_0);
    expect(recovered.claimable).toBe(true);
    expect(chains.ethereum.count('hasCode')).toBe(failedValidationReads + 2);
  });

  it('dispatches CLI commands and guards fixture seeding', async () => {
    const runServe = vi.fn(async () => {});
    await runCli(['serve'], baseRuntimeEnv(), { runServe });
    expect(runServe).toHaveBeenCalledOnce();

    await expect(runCli(['unknown'], baseRuntimeEnv())).rejects.toThrow(
      /unknown airdrop-api command/,
    );
    await expect(runCli(['import'], baseRuntimeEnv())).rejects.toThrow(/usage: import/);
    await expect(runCli(['seed-fixture'], baseRuntimeEnv())).rejects.toThrow(/usage: seed-fixture/);
    await expect(runCli(['activate'], baseRuntimeEnv())).rejects.toThrow(/usage: activate/);
    await expect(runCli(['activate', 'abc'], baseRuntimeEnv())).rejects.toThrow(/usage: activate/);
    await expect(runCli(['activate', '1'], baseRuntimeEnv())).rejects.toThrow(
      /requires --approved-by/,
    );

    const remoteEnv = baseRuntimeEnv({ DATABASE_URL: 'postgres://db.example.com/outrun' });
    const createPool = vi.fn();
    await expect(
      runCli(['seed-fixture', FIXTURE_GLOBAL], remoteEnv, { createPool }),
    ).rejects.toThrow(/refusing to seed/);
    expect(createPool).not.toHaveBeenCalled();

    const sentinel = new Error('stop-after-pool');
    const allowPool = vi.fn(() => {
      throw sentinel;
    });
    await expect(
      runCli(
        ['seed-fixture', FIXTURE_GLOBAL, '--allow-remote'],
        baseRuntimeEnv({ DATABASE_URL: 'postgres://db.example.com/outrun' }),
        {
          createPool: allowPool,
        },
      ),
    ).rejects.toThrow(sentinel);
    expect(allowPool).toHaveBeenCalledOnce();

    const envAllowPool = vi.fn(() => {
      throw sentinel;
    });
    await expect(
      runCli(
        ['seed-fixture', FIXTURE_GLOBAL],
        baseRuntimeEnv({
          DATABASE_URL: 'postgres://db.example.com/outrun',
          AIRDROP_FIXTURE_ALLOW_REMOTE: '1',
        }),
        { createPool: envAllowPool },
      ),
    ).rejects.toThrow(sentinel);
    expect(envAllowPool).toHaveBeenCalledOnce();

    const badShaPool = vi.fn();
    await expect(
      runCli(
        ['seed-fixture', FIXTURE_GLOBAL],
        baseRuntimeEnv({
          DATABASE_URL: 'postgres:///outrun?host=/var/run/postgresql',
          AIRDROP_FIXTURE_MANIFEST_SHA256: 'a'.repeat(64),
        }),
        { createPool: badShaPool },
      ),
    ).rejects.toThrow(/manifest sha256/);
    expect(badShaPool).not.toHaveBeenCalled();

    await expect(
      runCli(['seed-fixture', FIXTURE_GLOBAL, '--environment', 'mainnet'], baseRuntimeEnv()),
    ).rejects.toThrow(/testnet only/);

    const prodDir = createProductionSnapshotDir();
    try {
      const importPool = vi.fn(() => {
        throw sentinel;
      });
      await expect(
        runCli(['import', prodDir], baseRuntimeEnv(), { createPool: importPool }),
      ).rejects.toThrow(sentinel);
      expect(importPool).toHaveBeenCalledOnce();

      const blankEnvPool = vi.fn(() => {
        throw sentinel;
      });
      await expect(
        runCli(['import', prodDir], baseRuntimeEnv({ AIRDROP_ENVIRONMENT: '' }), {
          createPool: blankEnvPool,
        }),
      ).rejects.toThrow(sentinel);
      expect(blankEnvPool).toHaveBeenCalledOnce();
      await expect(
        runCli(['import', prodDir], baseRuntimeEnv({ AIRDROP_ENVIRONMENT: 'mainnet' }), {
          createPool: vi.fn(),
        }),
      ).rejects.toThrow(/AIRDROP_ENVIRONMENT must be testnet/);
      await expect(
        runCli(['import', prodDir, '--environment', 'mainnet'], baseRuntimeEnv(), {
          createPool: vi.fn(),
        }),
      ).rejects.toThrow(/testnet only/);

      const missingFlagValuePool = vi.fn();
      await expect(
        runCli(['activate', '1', '--approved-by', '--approval-ref', 'TICKET-1'], baseRuntimeEnv(), {
          createPool: missingFlagValuePool,
        }),
      ).rejects.toThrow(/requires --approved-by and --approval-ref/);
      expect(missingFlagValuePool).not.toHaveBeenCalled();
      await expect(
        runCli(
          ['activate', '1', '--approved-by', 'ops', '--approval-ref', 'TICKET-1'],
          baseRuntimeEnv({ AIRDROP_ENVIRONMENT: 'mainnet' }),
          { createPool: vi.fn() },
        ),
      ).rejects.toThrow(/AIRDROP_ENVIRONMENT must be testnet/);
    } finally {
      cleanupDir(prodDir);
    }

    const printed: unknown[] = [];
    const row = {
      id: 1,
      environment: 'testnet',
      campaign_id: '1',
      solana_pool_id: '1',
      snapshot_utc: '2026-01-01T00:00:00.000Z',
      manifest_sha256: 'a'.repeat(64),
      review_sha256: null,
      merkle_root: `0x${'00'.repeat(32)}`,
      evm_leaf_count: 0,
      evm_total_wei: '0',
      solana_count: 0,
      solana_total_wei: '0',
      source_dir: '/tmp/snapshot',
      allocation_sha256: null,
      active: false,
      approved_by: null,
      approval_ref: null,
      approved_at: null,
      created_at: '2026-01-01T00:00:00.000Z',
    };
    const ended = vi.fn(async () => {});
    const fakeClient = {
      async query(sql: string) {
        if (sql.includes('SELECT * FROM airdrop_snapshot')) return { rows: [row], rowCount: 1 };
        if (sql.includes('airdrop_chain_lock')) {
          return {
            rows: [
              {
                chain_locks: '0',
                intents: '0',
                authorizations: '0',
                claims: '0',
                bindings: '0',
                vouchers: '0',
              },
            ],
            rowCount: 1,
          };
        }
        if (sql.includes('UPDATE airdrop_snapshot')) {
          return {
            rows: [{ ...row, active: true, approved_by: 'ops', approval_ref: 'TICKET-1' }],
            rowCount: 1,
          };
        }
        return { rows: [], rowCount: 0 };
      },
      release: vi.fn(),
    };
    const activatePool = {
      connect: vi.fn(async () => fakeClient),
      end: ended,
    } as unknown as Pool;
    await runCli(
      ['activate', '1', '--approved-by', 'ops', '--approval-ref', 'TICKET-1'],
      baseRuntimeEnv(),
      {
        createPool: () => activatePool,
        print: (value) => {
          printed.push(value);
        },
      },
    );
    expect(printed).toEqual([
      {
        command: 'activate',
        environment: 'testnet',
        snapshotId: 1,
        campaignId: '1',
        active: true,
        approvedBy: 'ops',
        approvalRef: 'TICKET-1',
      },
    ]);
    expect(ended).toHaveBeenCalledOnce();
  });

  it('supports env-provided approval flags for activate', async () => {
    const ended = vi.fn(async () => {});
    const fakeClient = {
      async query(sql: string) {
        if (sql.includes('SELECT * FROM airdrop_snapshot')) {
          return {
            rows: [
              {
                id: 1,
                environment: 'testnet',
                campaign_id: '1',
                solana_pool_id: '1',
                snapshot_utc: '2026-01-01T00:00:00.000Z',
                manifest_sha256: 'a'.repeat(64),
                review_sha256: null,
                merkle_root: `0x${'00'.repeat(32)}`,
                evm_leaf_count: 0,
                evm_total_wei: '0',
                solana_count: 0,
                solana_total_wei: '0',
                source_dir: '/tmp/snapshot',
                allocation_sha256: null,
                active: false,
                approved_by: null,
                approval_ref: null,
                approved_at: null,
                created_at: '2026-01-01T00:00:00.000Z',
              },
            ],
            rowCount: 1,
          };
        }
        if (sql.includes('airdrop_chain_lock')) {
          return {
            rows: [
              {
                chain_locks: '0',
                intents: '0',
                authorizations: '0',
                claims: '0',
                bindings: '0',
                vouchers: '0',
              },
            ],
            rowCount: 1,
          };
        }
        if (sql.includes('UPDATE airdrop_snapshot')) {
          return {
            rows: [
              {
                id: 1,
                environment: 'testnet',
                campaign_id: '1',
                solana_pool_id: '1',
                snapshot_utc: '2026-01-01T00:00:00.000Z',
                manifest_sha256: 'a'.repeat(64),
                review_sha256: null,
                merkle_root: `0x${'00'.repeat(32)}`,
                evm_leaf_count: 0,
                evm_total_wei: '0',
                solana_count: 0,
                solana_total_wei: '0',
                source_dir: '/tmp/snapshot',
                allocation_sha256: null,
                active: true,
                approved_by: 'env-ops',
                approval_ref: 'env-ref',
                approved_at: null,
                created_at: '2026-01-01T00:00:00.000Z',
              },
            ],
            rowCount: 1,
          };
        }
        return { rows: [], rowCount: 0 };
      },
      release: vi.fn(),
    };
    const printed: unknown[] = [];
    await runCli(
      ['activate', '1'],
      baseRuntimeEnv({
        AIRDROP_APPROVED_BY: 'env-ops',
        AIRDROP_APPROVAL_REF: 'env-ref',
        AIRDROP_CAMPAIGN_ID: '1',
      }),
      {
        createPool: () =>
          ({
            connect: async () => fakeClient,
            end: ended,
          }) as unknown as Pool,
        print: (value) => printed.push(value),
      },
    );
    expect(printed).toHaveLength(1);
    expect(ended).toHaveBeenCalled();
  });

  it('rejects an invalid AIRDROP_CAMPAIGN_ID on activate before opening a pool', async () => {
    for (const campaignId of ['0', 'abc', '1'.repeat(79), '9'.repeat(78), '']) {
      const createPool = vi.fn();
      await expect(
        runCli(
          ['activate', '1', '--approved-by', 'ops', '--approval-ref', 'TICKET-1'],
          baseRuntimeEnv({ AIRDROP_CAMPAIGN_ID: campaignId }),
          { createPool, print: vi.fn() },
        ),
        `AIRDROP_CAMPAIGN_ID=${campaignId}`,
      ).rejects.toThrow(AirdropConfigError);
      expect(createPool).not.toHaveBeenCalled();
    }
  });
});

describe('ensureVoucherIdsBackfilled', () => {
  it('checks missing voucher ids once when none are missing', async () => {
    const calls: string[] = [];
    const pool = {
      query: async (sql: string) => {
        calls.push(sql);
        return { rows: [{ count: '0' }] };
      },
    } as unknown as Pool;
    await ensureVoucherIdsBackfilled(pool);
    expect(calls).toHaveLength(1);
    expect(calls[0]).toContain('count(*)::text AS count FROM airdrop_solana_allocation');
  });

  it('backfills and recounts when missing voucher ids exist', async () => {
    const calls: string[] = [];
    let countCalls = 0;
    const pool = {
      query: async (sql: string) => {
        calls.push(sql);
        if (sql.includes('count(*)::text AS count')) {
          countCalls += 1;
          return { rows: [{ count: countCalls === 1 ? '1' : '0' }] };
        }
        return { rows: [] };
      },
    } as unknown as Pool;
    await ensureVoucherIdsBackfilled(pool);
    expect(countCalls).toBe(2);
    expect(calls.some((sql) => sql.includes('LIMIT $1'))).toBe(true);
  });

  it('throws when rows still lack voucher_id after backfill', async () => {
    const pool = {
      query: async (sql: string) => {
        if (sql.includes('count(*)::text AS count')) {
          return { rows: [{ count: '1' }] };
        }
        return { rows: [] };
      },
    } as unknown as Pool;
    await expect(ensureVoucherIdsBackfilled(pool)).rejects.toThrow(AirdropConfigError);
  });
});

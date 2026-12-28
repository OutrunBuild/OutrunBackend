import { pathToFileURL } from 'node:url';

import type { Pool } from 'pg';
import type { Logger } from 'pino';
import type { Hex } from 'viem';

import { createViemChainReader, type ChainReader } from './claim/chain.ts';
import { loadClaimConfig, ClaimConfigError, type ClaimConfig } from './claim/config.ts';
import { loadValidatedSnapshot } from './claim/manifest.ts';
import { createClaimServer, type ClaimServer } from './claim/server.ts';
import { createClaimService, type ClaimService } from './claim/service.ts';
import {
  createSignerFromConfig,
  createUnavailableSigner,
  type ClaimSigner,
  type KmsSignClient,
} from './claim/signer.ts';
import {
  activateSnapshot,
  backfillVoucherIds,
  countMissingVoucherIds,
  importValidatedSnapshot,
} from './claim/store.ts';
import { createDatabasePool } from './db.ts';
import { logger } from './logger.ts';
import { errorMessageOf } from './redact.ts';
import { assertLocalDatabaseTarget } from './seed.ts';

function requireEnv(env: Record<string, string | undefined>, name: string): string {
  const value = env[name]?.trim();
  if (value === undefined || value.length === 0) throw new ClaimConfigError(`${name} is required`);
  return value;
}

export function parsePrivateKey(env: Record<string, string | undefined>, name: string): Hex {
  const value = requireEnv(env, name);
  if (!/^0x[0-9a-fA-F]{64}$/.test(value)) {
    throw new ClaimConfigError(`${name} must be a 32-byte hex private key`);
  }
  return value as Hex;
}

export type KmsModuleLoader = () => Promise<Record<string, unknown>>;

export async function createSdkKmsClient(
  keyArn: string,
  loader: KmsModuleLoader = () =>
    import('@aws-sdk/client-kms') as unknown as Promise<Record<string, unknown>>,
): Promise<KmsSignClient> {
  let sdk: Record<string, unknown>;
  try {
    sdk = await loader();
  } catch {
    throw new ClaimConfigError(
      'CLAIM_SIGNER_PROVIDER=aws-kms requires @aws-sdk/client-kms in the runtime image',
    );
  }
  const KMSClient = sdk.KMSClient as new () => { send(command: unknown): Promise<unknown> };
  const GetPublicKeyCommand = sdk.GetPublicKeyCommand as new (input: unknown) => unknown;
  const SignCommand = sdk.SignCommand as new (input: unknown) => unknown;
  const client = new KMSClient();
  return {
    async getPublicKey() {
      const result = (await client.send(new GetPublicKeyCommand({ KeyId: keyArn }))) as {
        PublicKey: Uint8Array;
      };
      return { PublicKey: result.PublicKey };
    },
    async sign(input) {
      const result = (await client.send(new SignCommand(input))) as { Signature: Uint8Array };
      return { Signature: result.Signature };
    },
  };
}

export async function buildSigner(
  env: Record<string, string | undefined>,
  kind: 'evm' | 'voucher',
  config: ClaimConfig,
  log: Logger = logger,
  kmsLoader: KmsModuleLoader = () =>
    import('@aws-sdk/client-kms') as unknown as Promise<Record<string, unknown>>,
): Promise<ClaimSigner> {
  if (!config.signingEnabled) {
    return createUnavailableSigner('claim signing is disabled');
  }
  const prefix = kind === 'evm' ? 'EVM' : 'VOUCHER';
  try {
    if (config.signerProvider === 'local') {
      const envName = `CLAIM_SIGNER_${prefix}_PRIVATE_KEY`;
      const privateKey = parsePrivateKey(env, envName);
      return await createSignerFromConfig({
        provider: 'local',
        environment: config.environment,
        nodeEnv: env.NODE_ENV,
        localPrivateKey: privateKey,
        localPrivateKeyEnvName: envName,
      });
    }
    const keyArn = kind === 'evm' ? config.evmKmsKeyArn : config.voucherKmsKeyArn;
    if (keyArn === undefined) {
      throw new ClaimConfigError(
        `CLAIM_${prefix}_KMS_KEY_ARN is required for the aws-kms signer provider`,
      );
    }
    const kmsClient = await createSdkKmsClient(keyArn, kmsLoader);
    return await createSignerFromConfig({
      provider: 'aws-kms',
      environment: config.environment,
      nodeEnv: env.NODE_ENV,
      kmsKeyArn: keyArn,
      kmsClient,
    });
  } catch (error) {
    log.warn({ kind, error: errorMessageOf(error) }, 'claim signer is unavailable');
    return createUnavailableSigner('claim signer is unavailable');
  }
}

export interface ClaimRuntimeDeps {
  pool?: Pool;
  createPool?: (databaseUrl: string) => Pool;
  readers?: Map<number, ChainReader>;
  evmSigner?: ClaimSigner;
  voucherSigner?: ClaimSigner;
  kmsLoader?: KmsModuleLoader;
}

export interface ClaimRuntime {
  service: ClaimService;
  server: ClaimServer;
  config: ClaimConfig;
}

export type ClaimRuntimeFactory = (
  env: Record<string, string | undefined>,
  log: Logger,
  deps: ClaimRuntimeDeps,
) => Promise<ClaimRuntime>;

function parseNonNegativeIntegerEnv(
  value: string | undefined,
  name: string,
  fallback: number,
): number {
  const trimmed = value?.trim();
  if (trimmed === undefined || trimmed === '') return fallback;
  if (!/^[0-9]+$/.test(trimmed)) {
    throw new ClaimConfigError(`${name} must be a non-negative integer`);
  }
  const parsed = Number(trimmed);
  if (!Number.isSafeInteger(parsed)) {
    throw new ClaimConfigError(`${name} must be a non-negative integer`);
  }
  return parsed;
}

export function parseStartupCacheMs(env: Record<string, string | undefined>): number {
  return parseNonNegativeIntegerEnv(env.CLAIM_STARTUP_CACHE_MS, 'CLAIM_STARTUP_CACHE_MS', 5000);
}

export function parseReconcileIntervalMs(env: Record<string, string | undefined>): number | null {
  const intervalMs = parseNonNegativeIntegerEnv(
    env.CLAIM_RECONCILE_INTERVAL_MS,
    'CLAIM_RECONCILE_INTERVAL_MS',
    60_000,
  );
  return intervalMs === 0 ? null : intervalMs;
}

export function parseShutdownGraceMs(env: Record<string, string | undefined>): number {
  return parseNonNegativeIntegerEnv(env.CLAIM_SHUTDOWN_GRACE_MS, 'CLAIM_SHUTDOWN_GRACE_MS', 20_000);
}

export async function buildClaimRuntime(
  env: Record<string, string | undefined> = process.env,
  log: Logger = logger,
  deps: ClaimRuntimeDeps = {},
): Promise<ClaimRuntime> {
  const startupCacheMs = parseStartupCacheMs(env);
  const config = loadClaimConfig(env);
  const databaseUrl = env.DATABASE_URL?.trim();
  if (databaseUrl === undefined || databaseUrl.length === 0) {
    throw new ClaimConfigError('DATABASE_URL is required');
  }
  let pool: Pool;
  if (deps.pool !== undefined) {
    pool = deps.pool;
  } else if (deps.createPool !== undefined) {
    pool = deps.createPool(databaseUrl);
  } else {
    pool = createDatabasePool(
      databaseUrl,
      5,
      (error) => {
        log.error({ error: errorMessageOf(error) }, 'claim database pool idle error');
      },
      { connectionTimeoutMs: 10_000 },
    );
  }
  const evmSigner = deps.evmSigner ?? (await buildSigner(env, 'evm', config, log, deps.kmsLoader));
  const voucherSigner =
    deps.voucherSigner ?? (await buildSigner(env, 'voucher', config, log, deps.kmsLoader));
  const readers = deps.readers ?? new Map<number, ChainReader>();
  if (deps.readers === undefined) {
    for (const chain of config.chains) {
      readers.set(
        chain.chainId,
        createViemChainReader({
          chainId: chain.chainId,
          rpcUrl: chain.rpcUrl,
          distributor: chain.distributor,
          credit: chain.credit,
          finalityConfirmations: config.finalityConfirmations,
        }),
      );
    }
  }
  const service = createClaimService({
    config,
    pool,
    evmSigner,
    voucherSigner,
    readers,
    logger: log,
    startupCacheMs,
  });
  const server = createClaimServer({ service, config, logger: log });
  return { service, server, config };
}

export interface ReconcileLoop {
  stop(): Promise<void>;
}

export function startReconcileLoop(options: {
  run: () => Promise<void>;
  intervalMs: number | null;
  log?: Logger | undefined;
  runImmediately?: boolean | undefined;
}): ReconcileLoop {
  const { run, intervalMs, log } = options;
  let timer: NodeJS.Timeout | null = null;
  let inFlight: Promise<void> | null = null;
  let stopped = false;

  const scheduleNext = (): void => {
    if (stopped || intervalMs === null || !Number.isFinite(intervalMs) || intervalMs <= 0) return;
    if (timer !== null) return;
    timer = setTimeout(() => {
      timer = null;
      tick();
    }, intervalMs);
    timer.unref?.();
  };

  const tick = (): void => {
    if (stopped) return;
    if (inFlight !== null) {
      scheduleNext();
      return;
    }
    const round = (async () => {
      try {
        await run();
      } catch (error) {
        log?.warn({ error: errorMessageOf(error) }, 'claim reconcile round failed');
      }
    })();
    inFlight = round;
    void round.then(() => {
      if (inFlight === round) inFlight = null;
      scheduleNext();
    });
  };

  if (options.runImmediately === false) scheduleNext();
  else tick();

  return {
    async stop() {
      stopped = true;
      if (timer !== null) {
        clearTimeout(timer);
        timer = null;
      }
      if (inFlight !== null) await inFlight;
    },
  };
}

export interface ClaimShutdownDeps {
  server: ClaimServer;
  pool: Pick<Pool, 'end'>;
  stopLoop: () => Promise<void>;
  graceMs: number;
  log?: Logger | undefined;
}

const shutdownPromises = new WeakMap<object, Promise<void>>();

export function shutdownClaimApi(deps: ClaimShutdownDeps): Promise<void> {
  const existing = shutdownPromises.get(deps.server);
  if (existing !== undefined) return existing;
  const shutdown = (async () => {
    deps.log?.info({}, 'claim api shutting down');
    const stopPromise = deps.stopLoop().catch((error: unknown) => {
      deps.log?.warn({ error: errorMessageOf(error) }, 'claim reconcile loop stop failed');
    });
    const closePromise = deps.server.close().catch((error: unknown) => {
      deps.log?.warn({ error: errorMessageOf(error) }, 'claim server close failed');
    });
    const drained = Promise.all([stopPromise, closePromise]);
    const outcome = await new Promise<'drained' | 'timeout'>((resolve) => {
      let settled = false;
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        resolve('timeout');
      }, deps.graceMs);
      timer.unref?.();
      void drained.then(() => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve('drained');
      });
    });
    if (outcome === 'timeout') {
      deps.log?.warn({ graceMs: deps.graceMs }, 'claim api shutdown grace expired; forcing close');
      deps.server.forceClose();
    }
    await deps.pool.end();
  })();
  shutdownPromises.set(deps.server, shutdown);
  return shutdown;
}

async function runServe(
  env: Record<string, string | undefined> = process.env,
  cliDeps: ClaimCliDeps = {},
): Promise<void> {
  const intervalMs = parseReconcileIntervalMs(env);
  const graceMs = parseShutdownGraceMs(env);
  parseStartupCacheMs(env);
  const runtimeFactory = cliDeps.runtimeFactory ?? buildClaimRuntime;
  const { service, server } = await runtimeFactory(env, logger, {
    createPool: cliDeps.createPool,
  });
  const missingBefore = await countMissingVoucherIds(service.pool);
  if (missingBefore > 0) {
    await backfillVoucherIds(service.pool);
  }
  const missingAfter = await countMissingVoucherIds(service.pool);
  if (missingAfter > 0) {
    throw new ClaimConfigError('claim_solana_allocation still has rows without voucher_id');
  }
  await server.start();
  logger.info({ address: server.address() }, 'claim api listening');
  void service.validateStartup().then(
    (issues) => {
      if (issues.length > 0) {
        logger.warn({ issues }, 'claim api startup validation issues; signing is fail-closed');
      }
    },
    (error: unknown) => {
      logger.warn(
        { error: errorMessageOf(error) },
        'claim api startup validation failed; signing is fail-closed',
      );
    },
  );
  const loop = startReconcileLoop({
    run: () => service.reconcile().then(() => undefined),
    intervalMs,
    log: logger,
  });
  let shuttingDown: Promise<void> | null = null;
  const shutdown = (): Promise<void> => {
    if (shuttingDown === null) {
      shuttingDown = shutdownClaimApi({
        server,
        pool: service.pool,
        stopLoop: () => loop.stop(),
        graceMs,
        log: logger,
      }).then(() => {
        process.exit(0);
      });
    }
    return shuttingDown;
  };
  process.on('SIGINT', () => void shutdown());
  process.on('SIGTERM', () => void shutdown());
  logger.info({ port: server.address()?.port ?? null }, 'claim api ready');
  void cliDeps;
}

function readFlag(args: string[], name: string): string | null {
  const index = args.indexOf(name);
  if (index < 0) return null;
  return args[index + 1] ?? null;
}

export interface ClaimCliDeps {
  createPool?: ((databaseUrl: string) => Pool) | undefined;
  print?: ((value: unknown) => void) | undefined;
  runServe?: (() => Promise<void>) | undefined;
  runtimeFactory?: ClaimRuntimeFactory | undefined;
}

async function withPool<T>(
  env: Record<string, string | undefined>,
  run: (pool: Pool) => Promise<T>,
  deps: ClaimCliDeps,
): Promise<T> {
  const databaseUrl = requireEnv(env, 'DATABASE_URL');
  const pool =
    deps.createPool !== undefined
      ? deps.createPool(databaseUrl)
      : createDatabasePool(databaseUrl, 2);
  try {
    return await run(pool);
  } finally {
    await pool.end();
  }
}

export async function runCli(
  args: string[],
  env: Record<string, string | undefined> = process.env,
  deps: ClaimCliDeps = {},
): Promise<void> {
  const print = deps.print ?? ((value: unknown) => console.log(JSON.stringify(value)));
  const command = args[0] ?? 'serve';
  if (command === 'serve') {
    await (deps.runServe !== undefined ? deps.runServe() : runServe(env, deps));
    return;
  }
  const environment = env.CLAIM_ENVIRONMENT?.trim() || 'testnet';
  if (command === 'import') {
    const dir = args[1];
    if (dir === undefined)
      throw new ClaimConfigError('usage: import <global-dir> [--environment testnet]');
    const envName = readFlag(args, '--environment') ?? environment;
    const snapshot = loadValidatedSnapshot(dir, 'production');
    const result = await withPool(
      env,
      (pool) => importValidatedSnapshot(pool, envName, snapshot, { activate: false }),
      deps,
    );
    print({
      command: 'import',
      environment: envName,
      snapshotId: result.snapshotId,
      created: result.created,
      active: result.active,
    });
    return;
  }
  if (command === 'seed-fixture') {
    const dir = args[1];
    if (dir === undefined)
      throw new ClaimConfigError('usage: seed-fixture <global-dir> [--environment testnet]');
    const envName = readFlag(args, '--environment') ?? environment;
    if (envName !== 'testnet') throw new ClaimConfigError('seed-fixture is testnet only');
    const allowRemote =
      args.includes('--allow-remote') || env.CLAIM_FIXTURE_ALLOW_REMOTE?.trim() === '1';
    const databaseUrl = requireEnv(env, 'DATABASE_URL');
    assertLocalDatabaseTarget(databaseUrl, allowRemote);
    const snapshot = loadValidatedSnapshot(dir, 'fixture');
    const expectedSha = env.CLAIM_FIXTURE_MANIFEST_SHA256?.trim();
    if (
      expectedSha !== undefined &&
      expectedSha.length > 0 &&
      expectedSha !== snapshot.manifestSha256
    ) {
      throw new ClaimConfigError(
        'fixture manifest sha256 does not match CLAIM_FIXTURE_MANIFEST_SHA256',
      );
    }
    const result = await withPool(
      env,
      (pool) =>
        importValidatedSnapshot(pool, envName, snapshot, {
          activate: true,
          approvedBy: 'fixture-seed',
          approvalRef: 'fixture-seed',
        }),
      deps,
    );
    print({
      command: 'seed-fixture',
      environment: envName,
      snapshotId: result.snapshotId,
      created: result.created,
      active: result.active,
    });
    return;
  }
  if (command === 'activate') {
    const snapshotIdRaw = args[1];
    if (snapshotIdRaw === undefined || !/^[0-9]+$/.test(snapshotIdRaw)) {
      throw new ClaimConfigError(
        'usage: activate <snapshot-id> --approved-by <name> --approval-ref <ref>',
      );
    }
    const approvedBy = readFlag(args, '--approved-by') ?? env.CLAIM_APPROVED_BY ?? '';
    const approvalRef = readFlag(args, '--approval-ref') ?? env.CLAIM_APPROVAL_REF ?? '';
    if (approvedBy.length === 0 || approvalRef.length === 0) {
      throw new ClaimConfigError('activate requires --approved-by and --approval-ref');
    }
    const campaignId = BigInt(env.CLAIM_CAMPAIGN_ID?.trim() || '1');
    const snapshotId = Number(snapshotIdRaw);
    const result = await withPool(
      env,
      (pool) =>
        activateSnapshot(pool, {
          environment,
          campaignId,
          snapshotId,
          approvedBy,
          approvalRef,
        }),
      deps,
    );
    print({
      command: 'activate',
      environment,
      snapshotId: result.id,
      campaignId: result.campaignId.toString(),
      active: result.active,
      approvedBy: result.approvedBy,
      approvalRef: result.approvalRef,
    });
    return;
  }
  throw new ClaimConfigError(`unknown claim-api command: ${command}`);
}

const isMain =
  process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href;
if (isMain) {
  runCli(process.argv.slice(2)).catch((error: unknown) => {
    console.error(errorMessageOf(error));
    process.exitCode = 1;
  });
}

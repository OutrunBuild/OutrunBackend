import { pathToFileURL } from 'node:url';

import type { Pool } from 'pg';
import type { Logger } from 'pino';

import { createViemChainReader, type ChainReader } from './airdrop/chain.ts';
import {
  loadAirdropConfig,
  parseAirdropCampaignId,
  parseAirdropEnvironment,
  AirdropConfigError,
  type AirdropConfig,
} from './airdrop/config.ts';
import { loadValidatedSnapshot } from './airdrop/manifest.ts';
import { createAirdropServer, type AirdropServer } from './airdrop/server.ts';
import { createAirdropService, type AirdropService } from './airdrop/service.ts';
import type { AirdropSigner } from './airdrop/signer.ts';
import { buildSigner, type KmsModuleLoader } from './airdrop/signer-runtime.ts';
import {
  activateSnapshot,
  backfillVoucherIds,
  countMissingVoucherIds,
  importValidatedSnapshot,
} from './airdrop/store.ts';
import { createDatabasePool } from './db.ts';
import { logger } from './logger.ts';
import { errorMessageOf } from './redact.ts';
import { assertLocalDatabaseTarget } from './seed.ts';

function requireEnv(env: Record<string, string | undefined>, name: string): string {
  const value = env[name]?.trim();
  if (value === undefined || value.length === 0)
    throw new AirdropConfigError(`${name} is required`);
  return value;
}

interface AirdropRuntimeDeps {
  pool?: Pool;
  createPool?: (databaseUrl: string) => Pool;
  readers?: Map<number, ChainReader>;
  evmSigner?: AirdropSigner;
  voucherSigner?: AirdropSigner;
  kmsLoader?: KmsModuleLoader;
}

interface AirdropRuntime {
  service: AirdropService;
  server: AirdropServer;
  config: AirdropConfig;
}

export type AirdropRuntimeFactory = (
  env: Record<string, string | undefined>,
  log: Logger,
  deps: AirdropRuntimeDeps,
) => Promise<AirdropRuntime>;

function parseNonNegativeIntegerEnv(
  value: string | undefined,
  name: string,
  fallback: number,
): number {
  const trimmed = value?.trim();
  if (trimmed === undefined || trimmed === '') return fallback;
  if (!/^[0-9]+$/.test(trimmed)) {
    throw new AirdropConfigError(`${name} must be a non-negative integer`);
  }
  const parsed = Number(trimmed);
  if (!Number.isSafeInteger(parsed)) {
    throw new AirdropConfigError(`${name} must be a non-negative integer`);
  }
  return parsed;
}

export function parseStartupCacheMs(env: Record<string, string | undefined>): number {
  return parseNonNegativeIntegerEnv(
    env.AIRDROP_STARTUP_CACHE_MS,
    'AIRDROP_STARTUP_CACHE_MS',
    30_000,
  );
}

export function parseShutdownGraceMs(env: Record<string, string | undefined>): number {
  return parseNonNegativeIntegerEnv(
    env.AIRDROP_SHUTDOWN_GRACE_MS,
    'AIRDROP_SHUTDOWN_GRACE_MS',
    20_000,
  );
}

export async function buildAirdropRuntime(
  env: Record<string, string | undefined> = process.env,
  log: Logger = logger,
  deps: AirdropRuntimeDeps = {},
): Promise<AirdropRuntime> {
  const startupCacheMs = parseStartupCacheMs(env);
  const config = loadAirdropConfig(env);
  const databaseUrl = env.DATABASE_URL?.trim();
  if (databaseUrl === undefined || databaseUrl.length === 0) {
    throw new AirdropConfigError('DATABASE_URL is required');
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
  const service = createAirdropService({
    config,
    pool,
    evmSigner,
    voucherSigner,
    readers,
    logger: log,
    startupCacheMs,
  });
  const server = createAirdropServer({ service, config, logger: log });
  return { service, server, config };
}

interface AirdropShutdownDeps {
  server: AirdropServer;
  pool: Pick<Pool, 'end'>;
  graceMs: number;
  log?: Logger | undefined;
}

const shutdownPromises = new WeakMap<object, Promise<void>>();

export function shutdownAirdropApi(deps: AirdropShutdownDeps): Promise<void> {
  const existing = shutdownPromises.get(deps.server);
  if (existing !== undefined) return existing;
  const shutdown = (async () => {
    deps.log?.info({}, 'airdrop api shutting down');
    const closePromise = deps.server.close().catch((error: unknown) => {
      deps.log?.warn({ error: errorMessageOf(error) }, 'airdrop server close failed');
    });
    const outcome = await new Promise<'drained' | 'timeout'>((resolve) => {
      let settled = false;
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        resolve('timeout');
      }, deps.graceMs);
      timer.unref?.();
      void closePromise.then(() => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve('drained');
      });
    });
    if (outcome === 'timeout') {
      deps.log?.warn(
        { graceMs: deps.graceMs },
        'airdrop api shutdown grace expired; forcing close',
      );
      deps.server.forceClose();
    }
    await deps.pool.end().catch((error: unknown) => {
      deps.log?.warn({ error: errorMessageOf(error) }, 'claim database pool close failed');
    });
  })();
  shutdownPromises.set(deps.server, shutdown);
  return shutdown;
}

export async function ensureVoucherIdsBackfilled(pool: Pool): Promise<void> {
  const missingBefore = await countMissingVoucherIds(pool);
  if (missingBefore > 0) {
    await backfillVoucherIds(pool);
    const missingAfter = await countMissingVoucherIds(pool);
    if (missingAfter > 0) {
      throw new AirdropConfigError('airdrop_solana_allocation still has rows without voucher_id');
    }
  }
}

async function runServe(
  env: Record<string, string | undefined> = process.env,
  cliDeps: ClaimCliDeps = {},
): Promise<void> {
  const graceMs = parseShutdownGraceMs(env);
  parseStartupCacheMs(env);
  const runtimeFactory = cliDeps.runtimeFactory ?? buildAirdropRuntime;
  const { service, server } = await runtimeFactory(env, logger, {
    createPool: cliDeps.createPool,
  });
  await ensureVoucherIdsBackfilled(service.pool);
  await server.start();
  logger.info({ address: server.address() }, 'airdrop api listening');
  void service.validateStartup().then(
    (issues) => {
      if (issues.length > 0) {
        logger.warn({ issues }, 'airdrop api startup validation issues; signing is fail-closed');
      }
    },
    (error: unknown) => {
      logger.warn(
        { error: errorMessageOf(error) },
        'airdrop api startup validation failed; signing is fail-closed',
      );
    },
  );
  let shuttingDown: Promise<void> | null = null;
  const shutdown = (): Promise<void> => {
    if (shuttingDown === null) {
      shuttingDown = shutdownAirdropApi({
        server,
        pool: service.pool,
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
  logger.info({ port: server.address()?.port ?? null }, 'airdrop api ready');
}

function readFlag(args: string[], name: string): string | null {
  const index = args.indexOf(name);
  if (index < 0) return null;
  const value = args[index + 1];
  if (value === undefined || value.startsWith('--')) return null;
  return value;
}

interface ClaimCliDeps {
  createPool?: ((databaseUrl: string) => Pool) | undefined;
  print?: ((value: unknown) => void) | undefined;
  runServe?: (() => Promise<void>) | undefined;
  runtimeFactory?: AirdropRuntimeFactory | undefined;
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
  const environment = parseAirdropEnvironment(env);
  if (command === 'import') {
    const dir = args[1];
    if (dir === undefined)
      throw new AirdropConfigError('usage: import <global-dir> [--environment testnet]');
    const envName = readFlag(args, '--environment') ?? environment;
    if (envName !== 'testnet') throw new AirdropConfigError('import is testnet only');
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
      throw new AirdropConfigError('usage: seed-fixture <global-dir> [--environment testnet]');
    const envName = readFlag(args, '--environment') ?? environment;
    if (envName !== 'testnet') throw new AirdropConfigError('seed-fixture is testnet only');
    const allowRemote =
      args.includes('--allow-remote') || env.AIRDROP_FIXTURE_ALLOW_REMOTE?.trim() === '1';
    const databaseUrl = requireEnv(env, 'DATABASE_URL');
    assertLocalDatabaseTarget(databaseUrl, allowRemote);
    const snapshot = loadValidatedSnapshot(dir, 'fixture');
    const expectedSha = env.AIRDROP_FIXTURE_MANIFEST_SHA256?.trim();
    if (
      expectedSha !== undefined &&
      expectedSha.length > 0 &&
      expectedSha !== snapshot.manifestSha256
    ) {
      throw new AirdropConfigError(
        'fixture manifest sha256 does not match AIRDROP_FIXTURE_MANIFEST_SHA256',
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
      throw new AirdropConfigError(
        'usage: activate <snapshot-id> --approved-by <name> --approval-ref <ref>',
      );
    }
    const approvedBy = readFlag(args, '--approved-by') ?? env.AIRDROP_APPROVED_BY ?? '';
    const approvalRef = readFlag(args, '--approval-ref') ?? env.AIRDROP_APPROVAL_REF ?? '';
    if (approvedBy.length === 0 || approvalRef.length === 0) {
      throw new AirdropConfigError('activate requires --approved-by and --approval-ref');
    }
    const campaignId = parseAirdropCampaignId(env);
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
  throw new AirdropConfigError(`unknown airdrop-api command: ${command}`);
}

const isMain =
  process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href;
if (isMain) {
  runCli(process.argv.slice(2)).catch((error: unknown) => {
    console.error(errorMessageOf(error));
    process.exitCode = 1;
  });
}

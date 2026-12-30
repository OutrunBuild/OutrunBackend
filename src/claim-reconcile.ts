import { pathToFileURL } from 'node:url';

import type { Pool } from 'pg';
import type { Logger } from 'pino';

import { createViemChainReader, type ChainReader } from './claim/chain.ts';
import { ClaimConfigError, loadClaimPolicyConfig, type ClaimPolicyConfig } from './claim/config.ts';
import { parseReconcileIntervalMs, startReconcileLoop } from './claim/reconcile-loop.ts';
import { createClaimService, type ClaimService } from './claim/service.ts';
import { createUnavailableSigner } from './claim/signer.ts';
import { createDatabasePool } from './db.ts';
import { logger } from './logger.ts';
import { errorMessageOf } from './redact.ts';

const RECONCILE_ADVISORY_LOCK_ID = '847392615204';

export interface ClaimReconcileRuntime {
  config: ClaimPolicyConfig;
  pool: Pool;
  service: ClaimService;
  ownsPool: boolean;
}

export interface ClaimReconcileRuntimeDeps {
  pool?: Pool | undefined;
  createPool?: ((databaseUrl: string, max: number) => Pool) | undefined;
  readers?: Map<number, ChainReader> | undefined;
}

function requireDatabaseUrl(env: Record<string, string | undefined>): string {
  const value = env.DATABASE_URL?.trim();
  if (value === undefined || value.length === 0) {
    throw new ClaimConfigError('DATABASE_URL is required');
  }
  return value;
}

export async function buildClaimReconcileRuntime(
  env: Record<string, string | undefined> = process.env,
  log: Logger = logger,
  deps: ClaimReconcileRuntimeDeps = {},
): Promise<ClaimReconcileRuntime> {
  const config = loadClaimPolicyConfig(env);
  const databaseUrl = requireDatabaseUrl(env);
  const pool =
    deps.pool ??
    (deps.createPool !== undefined
      ? deps.createPool(databaseUrl, 2)
      : createDatabasePool(
          databaseUrl,
          2,
          (error) => {
            log.error({ error: errorMessageOf(error) }, 'claim reconcile database pool idle error');
          },
          { connectionTimeoutMs: 10_000 },
        ));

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
    evmSigner: createUnavailableSigner('signer is not used by claim reconcile'),
    voucherSigner: createUnavailableSigner('signer is not used by claim reconcile'),
    readers,
    logger: log,
  });
  return { config, pool, service, ownsPool: deps.pool === undefined };
}

async function runWithAdvisoryLock(
  pool: Pool,
  log: Logger,
  run: () => Promise<void>,
): Promise<void> {
  const client = await pool.connect();
  let releaseError: Error | null = null;
  try {
    const lock = await client.query<{ locked: boolean }>(
      'SELECT pg_try_advisory_lock($1::bigint) AS locked',
      [RECONCILE_ADVISORY_LOCK_ID],
    );
    if (!lock.rows[0]?.locked) {
      log.info({}, 'claim reconcile skipped; another instance holds the advisory lock');
      return;
    }
    try {
      await run();
    } finally {
      try {
        await client.query('SELECT pg_advisory_unlock($1::bigint)', [RECONCILE_ADVISORY_LOCK_ID]);
      } catch (error) {
        // A session lock left on a released connection stays held by the pool;
        // release with the error so pg-pool destroys the connection instead.
        releaseError = error instanceof Error ? error : new Error(errorMessageOf(error));
        throw releaseError;
      }
    }
  } finally {
    if (releaseError !== null) {
      client.release(releaseError);
    } else {
      client.release();
    }
  }
}

export async function runClaimReconcile(
  args: string[] = process.argv.slice(2),
  env: Record<string, string | undefined> = process.env,
  log: Logger = logger,
  deps: ClaimReconcileRuntimeDeps = {},
): Promise<void> {
  const once = args.includes('--once');
  const intervalMs = once ? null : parseReconcileIntervalMs(env);
  const runtime = await buildClaimReconcileRuntime(env, log, deps);
  const runRound = async (): Promise<void> => {
    await runWithAdvisoryLock(runtime.pool, log, async () => {
      const result = await runtime.service.reconcile();
      log.info({ chains: result.chains }, 'claim reconcile round completed');
    });
  };

  if (once || intervalMs === null) {
    try {
      await runRound();
    } finally {
      if (runtime.ownsPool) await runtime.pool.end();
    }
    return;
  }

  const loop = startReconcileLoop({ run: runRound, intervalMs, log });
  log.info({ intervalMs }, 'claim reconcile loop started');
  let shuttingDown: Promise<void> | null = null;
  const shutdown = (): Promise<void> => {
    if (shuttingDown === null) {
      shuttingDown = loop
        .stop()
        .catch((error: unknown) => {
          log.warn({ error: errorMessageOf(error) }, 'claim reconcile loop stop failed');
        })
        .then(async () => {
          if (runtime.ownsPool) await runtime.pool.end();
        })
        .then(() => {
          process.exit(0);
        });
    }
    return shuttingDown;
  };
  process.on('SIGINT', () => void shutdown());
  process.on('SIGTERM', () => void shutdown());
}

const isMain =
  process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href;
if (isMain) {
  runClaimReconcile().catch((error: unknown) => {
    console.error(errorMessageOf(error));
    process.exitCode = 1;
  });
}

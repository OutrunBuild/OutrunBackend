import { pathToFileURL } from 'node:url';

import type { Pool } from 'pg';
import type { Logger } from 'pino';

import { createDatabasePool } from './db.ts';
import { logger } from './logger.ts';
import { errorMessageOf } from './redact.ts';
import { loadReferralConfig, ReferralConfigError, type ReferralConfig } from './referral/config.ts';
import { createReferralServer, type ReferralServer } from './referral/server.ts';

export interface ReferralRuntime {
  server: ReferralServer;
  pool: Pool;
  config: ReferralConfig;
}

export interface ReferralRuntimeDeps {
  pool?: Pool | undefined;
  createPool?: ((databaseUrl: string) => Pool) | undefined;
}

export function buildReferralRuntime(
  env: Record<string, string | undefined> = process.env,
  log: Logger = logger,
  deps: ReferralRuntimeDeps = {},
): ReferralRuntime {
  const config = loadReferralConfig(env);
  const databaseUrl = env.DATABASE_URL?.trim();
  if (databaseUrl === undefined || databaseUrl.length === 0) {
    throw new ReferralConfigError('DATABASE_URL is required');
  }
  const pool =
    deps.pool ??
    (deps.createPool !== undefined
      ? deps.createPool(databaseUrl)
      : createDatabasePool(
          databaseUrl,
          5,
          (error) => {
            log.error({ error: errorMessageOf(error) }, 'referral database pool idle error');
          },
          { connectionTimeoutMs: 5_000 },
        ));
  const server = createReferralServer({ pool, config, logger: log });
  return { server, pool, config };
}

export async function shutdownReferralApi(deps: {
  server: ReferralServer;
  pool: Pick<Pool, 'end'>;
  graceMs: number;
  log?: Logger | undefined;
}): Promise<void> {
  deps.log?.info({}, 'referral api shutting down');
  const closePromise = deps.server.close().catch((error: unknown) => {
    deps.log?.warn({ error: errorMessageOf(error) }, 'referral server close failed');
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
    deps.log?.warn({ graceMs: deps.graceMs }, 'referral api shutdown grace expired; forcing close');
    deps.server.forceClose();
  }
  await deps.pool.end().catch((error: unknown) => {
    deps.log?.warn({ error: errorMessageOf(error) }, 'referral database pool close failed');
  });
}

async function runServe(env: Record<string, string | undefined> = process.env): Promise<void> {
  const { server, pool, config } = buildReferralRuntime(env, logger);
  await server.start();
  logger.info({ address: server.address() }, 'referral api listening');
  let shuttingDown: Promise<void> | null = null;
  const shutdown = (): Promise<void> => {
    if (shuttingDown === null) {
      shuttingDown = shutdownReferralApi({
        server,
        pool,
        graceMs: config.shutdownGraceMs,
        log: logger,
      }).then(() => {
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
  runServe().catch((error: unknown) => {
    console.error(errorMessageOf(error));
    process.exitCode = 1;
  });
}

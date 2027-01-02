import { pathToFileURL } from 'node:url';

import type { Pool } from 'pg';
import type { Logger } from 'pino';

import {
  AccountConfigError,
  loadAccountApiConfig,
  type AccountApiConfig,
} from './account/config.ts';
import { createAccountServer, type AccountServer } from './account/server.ts';
import { createDatabasePool } from './db.ts';
import { logger } from './logger.ts';
import { errorMessageOf } from './redact.ts';

export interface AccountApiRuntime {
  server: AccountServer;
  pool: Pool;
  config: AccountApiConfig;
}

export interface AccountApiRuntimeDeps {
  pool?: Pool | undefined;
  createPool?: ((databaseUrl: string) => Pool) | undefined;
}

export function buildAccountApiRuntime(
  env: Record<string, string | undefined> = process.env,
  log: Logger = logger,
  deps: AccountApiRuntimeDeps = {},
): AccountApiRuntime {
  const config = loadAccountApiConfig(env);
  const databaseUrl = env.DATABASE_URL?.trim();
  if (databaseUrl === undefined || databaseUrl.length === 0) {
    throw new AccountConfigError('DATABASE_URL is required');
  }
  const pool =
    deps.pool ??
    (deps.createPool !== undefined
      ? deps.createPool(databaseUrl)
      : createDatabasePool(
          databaseUrl,
          5,
          (error) => {
            log.error({ error: errorMessageOf(error) }, 'account database pool idle error');
          },
          { connectionTimeoutMs: 5_000 },
        ));
  const server = createAccountServer({ pool, config, logger: log });
  return { server, pool, config };
}

export async function shutdownAccountApi(deps: {
  server: AccountServer;
  pool: Pick<Pool, 'end'>;
  graceMs: number;
  log?: Logger | undefined;
}): Promise<void> {
  deps.log?.info({}, 'account api shutting down');
  const closePromise = deps.server.close().catch((error: unknown) => {
    deps.log?.warn({ error: errorMessageOf(error) }, 'account server close failed');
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
    deps.log?.warn({ graceMs: deps.graceMs }, 'account api shutdown grace expired; forcing close');
    deps.server.forceClose();
  }
  await deps.pool.end().catch((error: unknown) => {
    deps.log?.warn({ error: errorMessageOf(error) }, 'account database pool close failed');
  });
}

async function runServe(env: Record<string, string | undefined> = process.env): Promise<void> {
  const { server, pool, config } = buildAccountApiRuntime(env, logger);
  await server.start();
  logger.info(
    { address: server.address(), notifyEnabled: config.notify !== null },
    'account api listening',
  );
  let shuttingDown: Promise<void> | null = null;
  const shutdown = (): Promise<void> => {
    if (shuttingDown === null) {
      shuttingDown = shutdownAccountApi({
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

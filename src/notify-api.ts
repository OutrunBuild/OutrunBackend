import { pathToFileURL } from 'node:url';

import type { Pool } from 'pg';
import type { Logger } from 'pino';

import { NotifyConfigError, loadNotifyApiConfig, type NotifyApiConfig } from './notify/config.ts';
import { createNotifyServer, type NotifyServer } from './notify/server.ts';
import { createDatabasePool } from './db.ts';
import { logger } from './logger.ts';
import { errorMessageOf } from './redact.ts';

export interface NotifyApiRuntime {
  server: NotifyServer;
  pool: Pool;
  config: NotifyApiConfig;
}

export interface NotifyApiRuntimeDeps {
  pool?: Pool | undefined;
  createPool?: ((databaseUrl: string) => Pool) | undefined;
}

export function buildNotifyApiRuntime(
  env: Record<string, string | undefined> = process.env,
  log: Logger = logger,
  deps: NotifyApiRuntimeDeps = {},
): NotifyApiRuntime {
  const config = loadNotifyApiConfig(env);
  const databaseUrl = env.DATABASE_URL?.trim();
  if (databaseUrl === undefined || databaseUrl.length === 0) {
    throw new NotifyConfigError('DATABASE_URL is required');
  }
  const pool =
    deps.pool ??
    (deps.createPool !== undefined
      ? deps.createPool(databaseUrl)
      : createDatabasePool(
          databaseUrl,
          5,
          (error) => {
            log.error({ error: errorMessageOf(error) }, 'notify database pool idle error');
          },
          { connectionTimeoutMs: 5_000 },
        ));
  const server = createNotifyServer({ pool, config, logger: log });
  return { server, pool, config };
}

export async function shutdownNotifyApi(deps: {
  server: NotifyServer;
  pool: Pick<Pool, 'end'>;
  graceMs: number;
  log?: Logger | undefined;
}): Promise<void> {
  deps.log?.info({}, 'notify api shutting down');
  const closePromise = deps.server.close().catch((error: unknown) => {
    deps.log?.warn({ error: errorMessageOf(error) }, 'notify server close failed');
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
    deps.log?.warn({ graceMs: deps.graceMs }, 'notify api shutdown grace expired; forcing close');
    deps.server.forceClose();
  }
  await deps.pool.end().catch((error: unknown) => {
    deps.log?.warn({ error: errorMessageOf(error) }, 'notify database pool close failed');
  });
}

async function runServe(env: Record<string, string | undefined> = process.env): Promise<void> {
  const { server, pool, config } = buildNotifyApiRuntime(env, logger);
  await server.start();
  logger.info({ address: server.address() }, 'notify api listening');
  let shuttingDown: Promise<void> | null = null;
  const shutdown = (): Promise<void> => {
    if (shuttingDown === null) {
      shuttingDown = shutdownNotifyApi({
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

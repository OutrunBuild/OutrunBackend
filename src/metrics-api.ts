import { pathToFileURL } from 'node:url';

import type { Pool } from 'pg';
import type { Logger } from 'pino';

import { createDatabasePool } from './db.ts';
import { logger as defaultLogger } from './logger.ts';
import {
  loadMetricsApiConfig,
  feedForChain,
  MetricsApiConfigError,
  type MetricsApiConfig,
} from './metrics/api/config.ts';
import { createMetricsGate } from './metrics/api/gate.ts';
import { createRankingPriceReader } from './metrics/api/price.ts';
import { createRankedQueryService } from './metrics/api/query.ts';
import {
  createPoolQueryExecutor,
  createReadOnlyPoolOptions,
} from './metrics/api/query-executor.ts';
import { createMetricsApiServer, type MetricsApiServer } from './metrics/api/server.ts';
import { errorMessageOf } from './redact.ts';

export interface MetricsApiRuntime {
  server: MetricsApiServer;
  pool: Pool;
  config: MetricsApiConfig;
}

export interface MetricsApiRuntimeDeps {
  pool?: Pool | undefined;
  createPool?: ((config: MetricsApiConfig, log: Logger) => Pool) | undefined;
  now?: (() => number) | undefined;
}

export function buildMetricsApiRuntime(
  env: Record<string, string | undefined> = process.env,
  log: Logger = defaultLogger,
  deps: MetricsApiRuntimeDeps = {},
): MetricsApiRuntime {
  const config = loadMetricsApiConfig(env);
  const pool =
    deps.pool ??
    (deps.createPool !== undefined
      ? deps.createPool(config, log)
      : createDatabasePool(
          config.databaseUrl,
          config.dbPoolMax,
          (error) => {
            log.error({ error: errorMessageOf(error) }, 'metrics api database pool idle error');
          },
          createReadOnlyPoolOptions(config.dbConnectionTimeoutMs, config.requestTimeoutMs + 1_000),
        ));
  const db = createPoolQueryExecutor(pool, deps.now === undefined ? {} : { now: deps.now });
  const gate = createMetricsGate({
    db,
    chainIds: [...config.chainIds].sort((a, b) => a - b),
    staleMs: config.staleMs,
    ttlMs: config.gateTtlMs,
    ...(deps.now !== undefined ? { now: deps.now } : {}),
    logger: log,
  });
  const feed = feedForChain(config);
  const priceReader = createRankingPriceReader({
    rpcUrls: config.priceRpcUrls,
    nativeUsdFeed: feed.nativeUsdFeed,
    ttlMs: config.priceTtlMs,
    retentionMs: config.priceRetentionMs,
    failureTtlMs: config.priceFailureTtlMs,
    ...(deps.now !== undefined ? { now: deps.now } : {}),
    logger: log,
  });
  const queryService = createRankedQueryService({
    db,
    gate,
    priceReader,
    chainIds: [...config.chainIds],
    probeTtlMs: config.probeTtlMs,
    ...(deps.now !== undefined ? { now: deps.now } : {}),
    logger: log,
  });
  const server = createMetricsApiServer({
    apiToken: config.apiToken,
    ...(config.apiTokenPrevious !== undefined ? { apiTokenPrevious: config.apiTokenPrevious } : {}),
    maxInFlight: config.maxInFlight,
    requestTimeoutMs: config.requestTimeoutMs,
    chainIds: config.chainIds,
    db,
    queryService,
    ...(deps.now !== undefined ? { now: deps.now } : {}),
    logger: log,
  });
  return { server, pool, config };
}

export async function shutdownMetricsApi(deps: {
  server: MetricsApiServer;
  pool: Pick<Pool, 'end'>;
  graceMs: number;
  log?: Logger | undefined;
}): Promise<void> {
  deps.log?.info({}, 'metrics api shutting down');
  const closePromise = deps.server.close().catch((error: unknown) => {
    deps.log?.warn({ error: errorMessageOf(error) }, 'metrics api server close failed');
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
    deps.log?.warn({ graceMs: deps.graceMs }, 'metrics api shutdown grace expired; forcing close');
    deps.server.forceClose();
  }
  await deps.pool.end().catch((error: unknown) => {
    deps.log?.warn({ error: errorMessageOf(error) }, 'metrics api pool close failed');
  });
}

async function runServe(env: Record<string, string | undefined> = process.env): Promise<void> {
  const runtime = buildMetricsApiRuntime(env, defaultLogger);
  await runtime.server.start(runtime.config.apiPort, runtime.config.apiHost);
  defaultLogger.info({ address: runtime.server.address() }, 'metrics api listening');
  let shuttingDown: Promise<void> | null = null;
  const shutdown = (): Promise<void> => {
    if (shuttingDown === null) {
      shuttingDown = shutdownMetricsApi({
        server: runtime.server,
        pool: runtime.pool,
        graceMs: runtime.config.shutdownGraceMs,
        log: defaultLogger,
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
    if (error instanceof MetricsApiConfigError) {
      console.error(error.message);
    } else {
      console.error(errorMessageOf(error));
    }
    process.exitCode = 1;
  });
}

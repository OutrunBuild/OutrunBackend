import { pathToFileURL } from 'node:url';

import { createDatabasePool } from './db.ts';
import { loadCandleChainRpcs, loadCandleWorkerConfig } from './candles/config.ts';
import { createCandleWorker } from './candles/worker.ts';
import { logger as defaultLogger } from './logger.ts';
import { errorMessageOf } from './redact.ts';
import { SHUTDOWN_GRACE_MS } from './worker/constants.ts';
import { stopWithinGrace } from './worker/lifecycle.ts';

function collectSecrets(env: Record<string, string | undefined>): string[] {
  const secrets: string[] = [];
  for (const [key, value] of Object.entries(env)) {
    if (
      typeof value === 'string' &&
      value.length > 0 &&
      (key.endsWith('_TOKEN') || key.startsWith('RPC_URL_') || key.startsWith('WS_RPC_URL_'))
    ) {
      secrets.push(value);
    }
  }
  return secrets;
}

async function main(): Promise<void> {
  const env = process.env;
  const workerConfig = loadCandleWorkerConfig(env);
  const chains = loadCandleChainRpcs(env);
  const databaseUrl = env.DATABASE_URL?.trim();
  if (databaseUrl === undefined || databaseUrl.length === 0) {
    throw new Error('DATABASE_URL is required');
  }
  const pool = createDatabasePool(databaseUrl, 8, (error) => {
    defaultLogger.warn(
      { error: errorMessageOf(error, collectSecrets(env)) },
      'candle database pool idle error',
    );
  });
  const worker = createCandleWorker({
    config: workerConfig,
    chains,
    pool,
    databaseUrl,
    logger: defaultLogger,
    secrets: collectSecrets(env),
  });

  const exitAfterStop = (code: number): void => {
    void stopWithinGrace(worker.stop(), SHUTDOWN_GRACE_MS).then(
      (stopped) => {
        if (!stopped) {
          defaultLogger.error(
            { graceMs: SHUTDOWN_GRACE_MS },
            'candle worker shutdown grace exceeded; exiting',
          );
        }
        process.exit(stopped ? code : 1);
      },
      (error: unknown) => {
        defaultLogger.error(
          { error: errorMessageOf(error, collectSecrets(env)) },
          'candle worker stop failed',
        );
        process.exit(1);
      },
    );
  };

  const shutdown = (signal: string): void => {
    defaultLogger.info({ signal }, 'shutting down candle worker');
    exitAfterStop(0);
  };
  process.once('SIGINT', () => shutdown('SIGINT'));
  process.once('SIGTERM', () => shutdown('SIGTERM'));

  try {
    const status = await worker.start();
    defaultLogger.info(
      {
        standby: status.standby,
        activeChains: status.activeChains,
        chains: status.chains.map((chain) => ({
          chainId: chain.chainId,
          leaseHeld: chain.leaseHeld,
          ready: chain.ready,
          reason: chain.reason,
        })),
      },
      'candle worker started',
    );
  } catch (error) {
    defaultLogger.error(
      { error: errorMessageOf(error, collectSecrets(env)) },
      'candle worker failed to start',
    );
    await worker.stop().catch(() => {});
    process.exitCode = 1;
  }
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error: unknown) => {
    defaultLogger.error(
      { error: errorMessageOf(error, collectSecrets(process.env)) },
      'candle worker failed to start',
    );
    process.exitCode = 1;
  });
}

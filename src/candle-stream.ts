import { pathToFileURL } from 'node:url';

import { loadCandleStreamConfig, readCandleChainsFile } from './candles/config.ts';
import { createCandleStreamServer } from './candles/stream-server.ts';
import { logger as defaultLogger } from './logger.ts';
import { errorMessageOf } from './redact.ts';

async function main(): Promise<void> {
  const env = process.env;
  const config = loadCandleStreamConfig(env);
  const { chainIds } = readCandleChainsFile();
  const server = createCandleStreamServer({
    config,
    allowedChainIds: chainIds,
    logger: defaultLogger,
  });
  await server.start();
  defaultLogger.info({ address: server.address() }, 'candle stream listening');

  let shuttingDown: Promise<void> | null = null;
  const shutdown = (): Promise<void> => {
    if (shuttingDown === null) {
      shuttingDown = server.close().then(() => {
        process.exit(0);
      });
    }
    return shuttingDown;
  };
  process.on('SIGINT', () => void shutdown());
  process.on('SIGTERM', () => void shutdown());
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error: unknown) => {
    defaultLogger.error(
      { error: errorMessageOf(error, [process.env.CANDLE_IPC_TOKEN ?? '']) },
      'candle stream failed',
    );
    process.exitCode = 1;
  });
}

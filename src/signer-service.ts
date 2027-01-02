import { pathToFileURL } from 'node:url';

import type { Pool } from 'pg';
import type { Logger } from 'pino';

import { createViemChainReader, type ChainReader } from './airdrop/chain.ts';
import {
  loadSignerServicePolicyConfig,
  AirdropConfigError,
  type AirdropPolicyConfig,
} from './airdrop/config.ts';
import {
  createSignerServiceServer,
  loadSignerServiceConfig,
  type SignerServiceConfig,
  type SignerServiceServer,
} from './airdrop/signer-service.ts';
import type { AirdropSigner } from './airdrop/signer.ts';
import { buildSigner, type KmsModuleLoader } from './airdrop/signer-runtime.ts';
import { createDatabasePool } from './db.ts';
import { logger } from './logger.ts';
import { errorMessageOf } from './redact.ts';

interface SignerServiceRuntime {
  config: SignerServiceConfig;
  claimConfig: AirdropPolicyConfig;
  pool: Pool;
  server: SignerServiceServer;
}

interface SignerServiceRuntimeDeps {
  pool?: Pool | undefined;
  createPool?: ((databaseUrl: string, max: number) => Pool) | undefined;
  readers?: Map<number, ChainReader> | undefined;
  evmSigner?: AirdropSigner | undefined;
  voucherSigner?: AirdropSigner | undefined;
  kmsLoader?: KmsModuleLoader | undefined;
}

function requireDatabaseUrl(env: Record<string, string | undefined>): string {
  const value = env.DATABASE_URL?.trim();
  if (value === undefined || value.length === 0) {
    throw new AirdropConfigError('DATABASE_URL is required');
  }
  return value;
}

async function buildSignerServiceRuntime(
  env: Record<string, string | undefined> = process.env,
  log: Logger = logger,
  deps: SignerServiceRuntimeDeps = {},
): Promise<SignerServiceRuntime> {
  const claimConfig = loadSignerServicePolicyConfig(env);
  const config = loadSignerServiceConfig(env);
  const databaseUrl = requireDatabaseUrl(env);
  const pool =
    deps.pool ??
    (deps.createPool !== undefined
      ? deps.createPool(databaseUrl, config.dbPoolMax)
      : createDatabasePool(
          databaseUrl,
          config.dbPoolMax,
          (error) => {
            log.error({ error: errorMessageOf(error) }, 'signer database pool idle error');
          },
          { connectionTimeoutMs: 10_000 },
        ));

  const evmSigner =
    deps.evmSigner ?? (await buildSigner(env, 'evm', claimConfig, log, deps.kmsLoader));
  const voucherSigner =
    deps.voucherSigner ?? (await buildSigner(env, 'voucher', claimConfig, log, deps.kmsLoader));

  const readers = deps.readers ?? new Map<number, ChainReader>();
  if (deps.readers === undefined) {
    for (const chain of claimConfig.chains) {
      readers.set(
        chain.chainId,
        createViemChainReader({
          chainId: chain.chainId,
          rpcUrl: chain.rpcUrl,
          distributor: chain.distributor,
          credit: chain.credit,
          finalityConfirmations: claimConfig.finalityConfirmations,
        }),
      );
    }
  }
  const server = createSignerServiceServer({
    config,
    claimConfig,
    pool,
    evmSigner,
    voucherSigner,
    readers,
    logger: log,
  });
  return { config, claimConfig, pool, server };
}

export const SIGNER_SHUTDOWN_GRACE_MS = 20_000;

export async function runSignerService(
  env: Record<string, string | undefined> = process.env,
  log: Logger = logger,
  deps: SignerServiceRuntimeDeps = {},
): Promise<void> {
  const runtime = await buildSignerServiceRuntime(env, log, deps);
  const port = await runtime.server.start();
  log.info({ address: runtime.server.address(), port }, 'signer service listening');
  let shuttingDown: Promise<void> | null = null;
  const shutdown = (): void => {
    if (shuttingDown !== null) return;
    shuttingDown = (async () => {
      let exitCode = 0;
      const closePromise = runtime.server.close().catch((error: unknown) => {
        log.warn({ error: errorMessageOf(error) }, 'signer service close failed');
      });
      const drained = await new Promise<boolean>((resolve) => {
        let settled = false;
        const timer = setTimeout(() => {
          if (settled) return;
          settled = true;
          resolve(false);
        }, SIGNER_SHUTDOWN_GRACE_MS);
        timer.unref?.();
        void closePromise.then(() => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          resolve(true);
        });
      });
      if (!drained) {
        log.warn(
          { graceMs: SIGNER_SHUTDOWN_GRACE_MS },
          'signer service shutdown grace expired; forcing close',
        );
        runtime.server.forceClose();
      }
      await runtime.pool.end().catch((error: unknown) => {
        exitCode = 1;
        log.warn({ error: errorMessageOf(error) }, 'signer service database pool close failed');
      });
      process.exit(exitCode);
    })();
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

const isMain =
  process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href;
if (isMain) {
  runSignerService().catch((error: unknown) => {
    console.error(errorMessageOf(error));
    process.exitCode = 1;
  });
}

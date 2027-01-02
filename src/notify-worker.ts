import { pathToFileURL } from 'node:url';

import { Client, type ClientConfig, type Pool } from 'pg';
import type { Logger } from 'pino';
import type { Address, PublicClient } from 'viem';

import {
  NOTIFY_ADVISORY_LOCK_KEY,
  NOTIFY_HEARTBEAT_ID,
  NotifyConfigError,
  loadNotifyWorkerConfig,
  type NotifyWorkerConfig,
} from './notify/config.ts';
import { dispatchDueDeliveries } from './notify/dispatcher.ts';
import { createDaoProposalsPorts, scanDaoProposals } from './notify/scanners/dao-proposals.ts';
import { createDaoRewardsPorts, scanDaoRewardExpiries } from './notify/scanners/dao-rewards.ts';
import {
  createProtectionWindowPorts,
  scanProtectionWindows,
} from './notify/scanners/protection-window.ts';
import { purgeExpiredEphemeralRecords, readCursor, writeCursor } from './notify/store.ts';
import {
  createTelegramClient,
  handleTelegramUpdate,
  type TelegramClient,
} from './notify/telegram.ts';
import { createDatabasePool, DB_CONNECTION_TIMEOUT_MS } from './db.ts';
import { beatHeartbeat } from './ingest/watermark.ts';
import { logger } from './logger.ts';
import { errorMessageOf, isAbortError } from './redact.ts';
import { createOutrunClient } from './rpc.ts';
import { readChainEntries } from './runtime.ts';
import {
  HEARTBEAT_MS,
  LOCK_HEARTBEAT_MS,
  LOCK_KEEPALIVE_DELAY_MS,
  LOCK_PROBE_TIMEOUT_MS,
  WORKER_BUSY_EXIT_CODE,
} from './worker/constants.ts';
import { WorkerBusyError } from './worker/lifecycle.ts';

const TG_UPDATES_CURSOR_KEY = 'tg:updates_offset';
const CLEANUP_INTERVAL_MS = 30 * 60_000;
const POLL_RETRY_BACKOFF_MS = 5_000;

export interface NotifyWorkerHandle {
  stop(): Promise<void>;
}

function resolveSubgraphUrls(
  chains: readonly number[],
  env: Record<string, string | undefined>,
): Record<number, string> {
  const urls: Record<number, string> = {};
  for (const chainId of chains) {
    const raw = (env[`SUBGRAPH_URL_${chainId}`] ?? '').trim();
    if (raw.length > 0) urls[chainId] = raw;
  }
  return urls;
}

export async function acquireAdvisoryLock(
  databaseUrl: string,
  createClient: (config: ClientConfig) => Client = (config) => new Client(config),
): Promise<Client> {
  const client = createClient({
    connectionString: databaseUrl,
    connectionTimeoutMillis: DB_CONNECTION_TIMEOUT_MS,
    query_timeout: LOCK_PROBE_TIMEOUT_MS,
    keepAlive: true,
    keepAliveInitialDelayMillis: LOCK_KEEPALIVE_DELAY_MS,
  });
  await client.connect();
  try {
    const { rows } = await client.query<{ locked: boolean }>(
      'SELECT pg_try_advisory_lock($1) AS locked',
      [NOTIFY_ADVISORY_LOCK_KEY],
    );
    if (rows[0]?.locked !== true) {
      throw new WorkerBusyError();
    }
  } catch (error) {
    await client.end().catch(() => {});
    throw error;
  }
  return client;
}

function sleepAbortable(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0 || signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

export async function startNotifyWorker(
  options: {
    env?: Record<string, string | undefined> | undefined;
    log?: Logger | undefined;
    telegram?: TelegramClient | undefined;
    onFatal?: ((error: Error) => void) | undefined;
  } = {},
): Promise<NotifyWorkerHandle> {
  const env = options.env ?? process.env;
  const log = options.log ?? logger;
  const config: NotifyWorkerConfig = loadNotifyWorkerConfig(env);
  const databaseUrl = env.DATABASE_URL?.trim();
  if (databaseUrl === undefined || databaseUrl.length === 0) {
    throw new NotifyConfigError('DATABASE_URL is required');
  }

  const lockClient = await acquireAdvisoryLock(databaseUrl);
  let closePool: (() => Promise<void>) | undefined;
  try {
    const pool: Pool = createDatabasePool(
      databaseUrl,
      6,
      (error) => {
        log.error({ error: errorMessageOf(error) }, 'notify worker database pool idle error');
      },
      { connectionTimeoutMs: DB_CONNECTION_TIMEOUT_MS },
    );
    closePool = () => pool.end();

    const chainEntries = readChainEntries();
    const chains = chainEntries.map((entry) => entry.chainId);
    const chainNames: Record<number, string> = {};
    const clientsByChain: Record<number, PublicClient> = {};
    const launchersByChain: Record<number, Address> = {};

    for (const entry of chainEntries) {
      chainNames[entry.chainId] = entry.name;
      clientsByChain[entry.chainId] = createOutrunClient(entry.chainId, entry.rpc.public, {
        name: entry.name,
      });
      const launcher = entry.contracts.MemeverseLauncher;
      if (launcher !== undefined) launchersByChain[entry.chainId] = launcher as Address;
    }

    const subgraphUrls = resolveSubgraphUrls(chains, env);
    const activeGraphChains = chains.filter((id) => subgraphUrls[id] !== undefined);
    const graphConfig = {
      subgraphUrls,
      graphRequestTimeoutMs: config.graphRequestTimeoutMs,
    };

    const telegram =
      options.telegram ??
      createTelegramClient({
        botToken: config.botToken,
        baseUrl: config.telegramApiBaseUrl,
      });

    const protectionPorts = createProtectionWindowPorts({
      graphConfig,
      clientsByChain,
      launchersByChain,
    });
    const daoRewardsPorts = createDaoRewardsPorts({ graphConfig, clientsByChain });
    const daoProposalsPorts = createDaoProposalsPorts({ graphConfig, clientsByChain });

    const shutdown = new AbortController();
    const timers = new Set<NodeJS.Timeout>();
    const inFlight = new Map<string, Promise<void>>();
    let lockLost = false;

    const triggerFatal = (error: Error) => {
      if (lockLost || shutdown.signal.aborted) return;
      lockLost = true;
      shutdown.abort(error);
      log.error({ error: errorMessageOf(error) }, 'notify worker lost advisory lock');
      if (options.onFatal !== undefined) options.onFatal(error);
      else process.exit(1);
    };

    lockClient.on('error', (error) => triggerFatal(error));
    lockClient.on('end', () => {
      if (!shutdown.signal.aborted) {
        triggerFatal(new Error('notify worker advisory lock connection closed unexpectedly'));
      }
    });

    const scheduleNonStacking = (
      name: string,
      intervalMs: number,
      run: () => Promise<void>,
      runImmediately = false,
    ) => {
      const tick = () => {
        if (shutdown.signal.aborted || inFlight.has(name)) return;
        const promise = run()
          .catch((error: unknown) => {
            if (shutdown.signal.aborted || isAbortError(error)) return;
            log.warn({ job: name, error: errorMessageOf(error) }, 'notify worker job failed');
          })
          .finally(() => {
            inFlight.delete(name);
          });
        inFlight.set(name, promise);
      };
      const timer = setInterval(tick, intervalMs);
      timer.unref?.();
      timers.add(timer);
      if (runImmediately) tick();
    };

    // Heartbeat loop (dedicated row id='notify-worker', never mutating id='worker').
    scheduleNonStacking(
      'heartbeat',
      HEARTBEAT_MS,
      async () => {
        await beatHeartbeat(pool, {
          id: NOTIFY_HEARTBEAT_ID,
          note: JSON.stringify({ ok: true, chains: activeGraphChains }),
        });
      },
      true,
    );

    // Lock session probe loop.
    scheduleNonStacking('lock-probe', LOCK_HEARTBEAT_MS, async () => {
      let timer: NodeJS.Timeout | undefined;
      try {
        await Promise.race([
          lockClient.query('SELECT 1'),
          new Promise<never>((_, reject) => {
            timer = setTimeout(
              () => reject(new Error('notify advisory lock probe timed out')),
              LOCK_PROBE_TIMEOUT_MS,
            );
          }),
        ]);
      } catch (error) {
        if (!shutdown.signal.aborted) {
          triggerFatal(error instanceof Error ? error : new Error(errorMessageOf(error)));
        }
      } finally {
        if (timer !== undefined) clearTimeout(timer);
      }
    });

    // High-risk scanners + priority dispatcher + periodic ephemeral cleanup.
    scheduleNonStacking(
      'protection-window',
      config.protectionScanMs,
      async () => {
        if (activeGraphChains.length === 0) return;
        await scanProtectionWindows({
          pool,
          chains: activeGraphChains,
          ports: protectionPorts,
          chainNames,
          publicWebOrigin: config.publicWebOrigin,
          logger: log,
          signal: shutdown.signal,
        });
      },
      true,
    );

    scheduleNonStacking(
      'dao-rewards',
      config.daoRewardsScanMs,
      async () => {
        if (activeGraphChains.length === 0) return;
        await scanDaoRewardExpiries({
          pool,
          chains: activeGraphChains,
          chainNames,
          ports: daoRewardsPorts,
          publicWebOrigin: config.publicWebOrigin,
          logger: log,
          signal: shutdown.signal,
        });
      },
      true,
    );

    scheduleNonStacking(
      'dao-proposals',
      config.daoProposalsScanMs,
      async () => {
        if (activeGraphChains.length === 0) return;
        await scanDaoProposals({
          pool,
          chains: activeGraphChains,
          chainNames,
          ports: daoProposalsPorts,
          publicWebOrigin: config.publicWebOrigin,
          dustBps: config.proposalDustBps,
          dailyCapPerDao: config.proposalDailyCap,
          logger: log,
          signal: shutdown.signal,
        });
      },
      true,
    );

    scheduleNonStacking(
      'dispatcher',
      config.dispatchIntervalMs,
      async () => {
        await dispatchDueDeliveries(
          {
            pool,
            telegram,
            paceMs: config.dispatchPaceMs,
            logger: log,
          },
          shutdown.signal,
        );
      },
      true,
    );

    scheduleNonStacking('cleanup', CLEANUP_INTERVAL_MS, async () => {
      await purgeExpiredEphemeralRecords(pool);
    });

    // Outbound Long-Polling Telegram updates loop.
    const pollLoop = (async () => {
      const saved = await readCursor(pool, TG_UPDATES_CURSOR_KEY).catch(() => null);
      let offset = saved !== null && /^[0-9]+$/.test(saved) ? Number(saved) : null;
      while (!shutdown.signal.aborted) {
        try {
          const updates = await telegram.getUpdates(
            offset,
            config.pollTimeoutSeconds,
            shutdown.signal,
          );
          for (const update of updates) {
            if (shutdown.signal.aborted) break;
            await handleTelegramUpdate(
              update,
              {
                pool,
                telegram,
                publicWebOrigin: config.publicWebOrigin,
                maxAddressesPerChat: config.maxAddressesPerChat,
                logger: log,
              },
              shutdown.signal,
            ).catch((error: unknown) => {
              if (shutdown.signal.aborted || isAbortError(error)) return;
              log.warn(
                { updateId: update.update_id, error: errorMessageOf(error) },
                'failed to process telegram update',
              );
            });
            offset = update.update_id + 1;
            await writeCursor(pool, TG_UPDATES_CURSOR_KEY, String(offset));
          }
        } catch (error) {
          if (shutdown.signal.aborted || isAbortError(error)) break;
          log.warn(
            { error: errorMessageOf(error) },
            'telegram getUpdates poll failed; backing off',
          );
          await sleepAbortable(POLL_RETRY_BACKOFF_MS, shutdown.signal);
        }
      }
    })();

    let stopPromise: Promise<void> | null = null;
    return {
      stop() {
        if (stopPromise !== null) return stopPromise;
        stopPromise = (async () => {
          log.info({}, 'notify worker shutting down');
          shutdown.abort();
          for (const timer of timers) clearInterval(timer);
          timers.clear();
          const drain = Promise.allSettled([pollLoop, ...inFlight.values()]);
          await Promise.race([
            drain,
            new Promise<void>((resolve) => {
              const t = setTimeout(resolve, config.shutdownGraceMs);
              t.unref?.();
            }),
          ]);
          // End the pool before releasing the advisory lock: pool.end() is the write barrier,
          // so a slow in-flight query cannot commit after a replacement worker takes the lock.
          await pool.end().catch(() => {});
          await lockClient
            .query('SELECT pg_advisory_unlock($1)', [NOTIFY_ADVISORY_LOCK_KEY])
            .catch(() => {});
          await lockClient.end().catch(() => {});
        })();
        return stopPromise;
      },
    };
  } catch (error) {
    if (closePool !== undefined) await closePool().catch(() => {});
    await lockClient.end().catch(() => {});
    throw error;
  }
}

async function main(): Promise<void> {
  const handle = await startNotifyWorker({ env: process.env, log: logger });
  logger.info({}, 'notify worker started');
  const onSignal = () => {
    void handle.stop().then(() => process.exit(0));
  };
  process.on('SIGINT', onSignal);
  process.on('SIGTERM', onSignal);
}

const isMain =
  process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href;
if (isMain) {
  main().catch((error: unknown) => {
    if (error instanceof WorkerBusyError) {
      console.error(error.message);
      process.exitCode = WORKER_BUSY_EXIT_CODE;
      return;
    }
    console.error(errorMessageOf(error));
    process.exit(1);
  });
}

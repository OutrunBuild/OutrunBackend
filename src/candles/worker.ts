import { rmSync } from 'node:fs';

import { Client, type Pool } from 'pg';
import type { Logger } from 'pino';

import { DB_CONNECTION_TIMEOUT_MS } from '../db.ts';
import { CANDLE_WORKER_HEARTBEAT_ID } from '../health/records.ts';
import { beatHeartbeat } from '../ingest/watermark.ts';
import type { CandleBucketRow } from './types.ts';
import { errorMessageOf } from '../redact.ts';

import type { CandleWorkerConfig, ResolvedChainRpc } from './config.ts';
import { createChainStreamEngine, type ChainStreamEngine } from './engine.ts';
import {
  alignUnixSecondsToStep,
  bucketRowToDto,
  composeProvisionalBuckets,
  readProvisionalFinalizedComponents,
} from './history.ts';
import {
  createCandleHistoryServer,
  type CandleHistoryServer,
  type CandleHistoryServerDeps,
} from './history-server.ts';
import {
  createCandleIpcServer,
  type CandleIpcServer,
  type CandleIpcServerOptions,
  type CandleTopicSnapshotMessage,
  type IpcClientMessage,
  type IpcPeer,
} from './ipc.ts';
import { createCandleRpc, type CandleRpc, type WsLogClient } from './rpc.ts';
import type { PoolMetadataResolver } from './registry.ts';
import { CANDLE_TF_SECONDS, isCandleTf, type CandleDto, type CandleTf } from './types.ts';

export function candleChainLeaseKey(chainId: number): number {
  return 742_119_100 + chainId;
}

export type CandleWorkerStatus = {
  started: boolean;
  standby: boolean;
  activeChains: number[];
  chains: Array<{
    chainId: number;
    leaseHeld: boolean;
    ready: boolean;
    reason: string | null;
    status: ReturnType<ChainStreamEngine['status']> | null;
  }>;
  stream: { connections: number; activeTopics: number } | null;
  ipcConnected: boolean;
};

export type CandleWorkerDeps = {
  config: CandleWorkerConfig;
  chains: readonly ResolvedChainRpc[];
  pool: Pool;
  databaseUrl?: string;
  createRpc?: (chain: ResolvedChainRpc) => CandleRpc;
  createWs?: (chain: ResolvedChainRpc, onClose: (reason: string) => void) => WsLogClient | null;
  resolverFactory?: (chain: ResolvedChainRpc, rpc: CandleRpc) => PoolMetadataResolver;
  createLockClient?: () => Client;
  createHistoryServer?: (deps: CandleHistoryServerDeps) => CandleHistoryServer;
  logger?: Logger;
  nowMs?: () => number;
  epoch?: string;
  disableWs?: boolean;
  secrets?: readonly string[];
  closePool?: boolean;
};

export type CandleWorker = {
  start(): Promise<CandleWorkerStatus>;
  stop(): Promise<void>;
  status(): CandleWorkerStatus;
};

type TopicSubscription = {
  peer: IpcPeer;
  id: string;
};

type TopicState = {
  key: string;
  chainId: number;
  verseId: bigint;
  tf: CandleTf;
  cachePromotedThroughTs: bigint | null;
  finalizedComponents: CandleBucketRow[];
  lastRevision: string;
  lastCandles: CandleDto[];
  subscriptions: Map<string, TopicSubscription>;
};

function sameCandle(a: CandleDto, b: CandleDto): boolean {
  return a.t === b.t && a.o === b.o && a.h === b.h && a.l === b.l && a.c === b.c && a.v === b.v;
}

export function createCandleWorker(deps: CandleWorkerDeps): CandleWorker {
  const workerConfig = deps.config;
  const chainConfigs = new Map<number, ResolvedChainRpc>();
  for (const chain of deps.chains) chainConfigs.set(chain.chainId, chain);
  const log = deps.logger;
  const nowMs = deps.nowMs ?? (() => Date.now());
  const secrets = deps.secrets ?? [workerConfig.api.token, workerConfig.ipc.token];
  const safeError = (error: unknown): string => errorMessageOf(error, secrets);
  const engines = new Map<number, ChainStreamEngine>();
  const activeLeases = new Set<number>();
  const startingChains = new Set<number>();
  const failureReasons = new Map<number, string>();
  const topics = new Map<string, TopicState>();
  const subscriptionsByPeer = new Map<number, Set<string>>();
  let streamStats: { connections: number; activeTopics: number } | null = null;
  let lockClient: Client | null = null;
  let started = false;
  let stopped = false;
  let historyServer: CandleHistoryServer | null = null;
  let ipcServer: CandleIpcServer | null = null;
  let leaseTimer: NodeJS.Timeout | null = null;
  let heartbeatTimer: NodeJS.Timeout | null = null;
  let lockReconnectTimer: NodeJS.Timeout | null = null;
  let lockProbeInFlight = false;
  let leasePollPromise: Promise<void> | null = null;
  let lifecycleGeneration = 0;
  let startPromise: Promise<CandleWorkerStatus> | null = null;
  const pendingStarts = new Set<Promise<void>>();

  function topicKey(chainId: number, verseId: bigint, tf: CandleTf): string {
    return `${chainId}:${verseId.toString()}:${tf}`;
  }

  async function computeTopicSnapshot(
    engine: ChainStreamEngine,
    topic: {
      chainId: number;
      verseId: bigint;
      tf: CandleTf;
      cachePromotedThroughTs: bigint | null;
      finalizedComponents: CandleBucketRow[];
    },
  ): Promise<CandleTopicSnapshotMessage | null> {
    const state = engine.streamState();
    if (state === null) return null;
    const promoted = state.promotedThroughTs;
    if (topic.cachePromotedThroughTs !== promoted) {
      topic.finalizedComponents = await readProvisionalFinalizedComponents(
        deps.pool,
        topic.chainId,
        topic.verseId,
        topic.tf,
        promoted,
      );
      topic.cachePromotedThroughTs = promoted;
    }
    const tailBuckets = engine.tailBucketsForVerse(topic.verseId);
    const rows = composeProvisionalBuckets(
      topic.chainId,
      topic.verseId,
      topic.tf,
      promoted,
      topic.finalizedComponents,
      tailBuckets,
    );
    const step = CANDLE_TF_SECONDS[topic.tf];
    const filtered = rows.filter((row) => row.bucketStart + step > promoted);
    const maxCandles = workerConfig.streamMaxSnapshotCandles;
    const truncated = filtered.length > maxCandles;
    const page = truncated ? filtered.slice(filtered.length - maxCandles) : filtered;
    const head = engine.head() ?? {
      number: Number(state.finalizedBlockNumber),
      hash: state.finalizedBlockHash,
    };
    return {
      chainId: topic.chainId,
      verseId: topic.verseId.toString(),
      tf: topic.tf,
      revision: engine.revision(),
      head,
      finalizedThroughTs: promoted > 0n ? Number(promoted) : null,
      tailFromTs: promoted > 0n ? Number(alignUnixSecondsToStep(promoted, topic.tf)) : null,
      truncated,
      candles: page.map(bucketRowToDto),
    };
  }

  async function broadcastChainChange(chainId: number): Promise<void> {
    const engine = engines.get(chainId);
    if (engine === undefined) return;
    for (const topic of [...topics.values()]) {
      if (topic.chainId !== chainId) continue;
      if (topic.subscriptions.size === 0) {
        topics.delete(topic.key);
        continue;
      }
      let snapshot: CandleTopicSnapshotMessage | null;
      try {
        snapshot = await computeTopicSnapshot(engine, topic);
      } catch (error) {
        log?.warn({ chainId, error: safeError(error) }, 'candle topic snapshot failed');
        continue;
      }
      if (snapshot === null) continue;
      const prev = topic.lastCandles;
      const next = snapshot.candles;
      let event: 'none' | 'bar' | 'reset' = 'none';
      let barCandle: CandleDto | null = null;
      if (snapshot.revision !== topic.lastRevision) {
        event = prev.length === 0 && next.length === 0 ? 'none' : 'reset';
      } else if (prev.length === 0 && next.length === 0) {
        event = 'none';
      } else {
        const prefixSame = (count: number): boolean => {
          for (let i = 0; i < count; i += 1) {
            if (!sameCandle(prev[i]!, next[i]!)) return false;
          }
          return true;
        };
        if (next.length === prev.length && prev.length > 0) {
          if (prefixSame(prev.length - 1)) {
            if (!sameCandle(prev[prev.length - 1]!, next[next.length - 1]!)) {
              event = 'bar';
              barCandle = next[next.length - 1]!;
            }
          } else {
            event = 'reset';
          }
        } else if (next.length === prev.length + 1 && prefixSame(prev.length)) {
          event = 'bar';
          barCandle = next[next.length - 1]!;
        } else {
          event = 'reset';
        }
      }
      if (event === 'reset' && snapshot.revision === topic.lastRevision) {
        const bumped = engine.bumpRevision();
        snapshot = { ...snapshot, revision: bumped };
      }
      if (event === 'reset') {
        for (const sub of topic.subscriptions.values()) {
          sub.peer.send({ type: 'reset', id: sub.id, snapshot });
        }
        topic.lastRevision = snapshot.revision;
        topic.lastCandles = next;
      } else if (event === 'bar' && barCandle !== null) {
        for (const sub of topic.subscriptions.values()) {
          sub.peer.send({
            type: 'bar',
            id: sub.id,
            bar: {
              chainId: topic.chainId,
              verseId: topic.verseId.toString(),
              tf: topic.tf,
              revision: snapshot.revision,
              candle: barCandle,
            },
          });
        }
        topic.lastCandles = next;
      } else {
        topic.lastCandles = next;
        topic.lastRevision = snapshot.revision;
      }
    }
  }

  function removePeerSubscriptions(peerId: number): void {
    const keys = subscriptionsByPeer.get(peerId);
    if (keys === undefined) return;
    subscriptionsByPeer.delete(peerId);
    for (const key of keys) {
      const topic = topics.get(key);
      if (topic === undefined) continue;
      for (const [subId, sub] of topic.subscriptions) {
        if (sub.peer.id === peerId) topic.subscriptions.delete(subId);
      }
      if (topic.subscriptions.size === 0) topics.delete(key);
    }
  }

  async function handleIpcMessage(peer: IpcPeer, message: IpcClientMessage): Promise<void> {
    if (message.type === 'ping') {
      peer.send({ type: 'pong', at: message.at });
      return;
    }
    if (message.type === 'stream-stats') {
      streamStats = {
        connections: message.connections,
        activeTopics: message.activeTopics,
      };
      return;
    }
    if (message.type === 'unsubscribe') {
      const topic = [...topics.values()].find((item) =>
        [...item.subscriptions.values()].some(
          (sub) => sub.peer.id === peer.id && sub.id === message.id,
        ),
      );
      if (topic !== undefined) {
        for (const [subId, sub] of topic.subscriptions) {
          if (sub.peer.id === peer.id && sub.id === message.id) topic.subscriptions.delete(subId);
        }
        if (topic.subscriptions.size === 0) topics.delete(topic.key);
        subscriptionsByPeer.get(peer.id)?.delete(topic.key);
      }
      return;
    }
    if (message.type !== 'subscribe') return;
    const unavailable = (status: number, code: string, text: string): void => {
      peer.send({ type: 'unavailable', id: message.id, status, code, message: text });
    };
    if (!Number.isSafeInteger(message.chainId) || !chainConfigs.has(message.chainId)) {
      unavailable(400, 'INVALID_REQUEST', 'unsupported chainId');
      return;
    }
    if (!isCandleTf(message.tf)) {
      unavailable(400, 'INVALID_REQUEST', 'invalid tf');
      return;
    }
    if (!/^(0|[1-9][0-9]*)$/.test(message.verseId) || message.verseId.length > 78) {
      unavailable(400, 'INVALID_REQUEST', 'invalid verseId');
      return;
    }
    const verseId = BigInt(message.verseId);
    const engine = engines.get(message.chainId);
    if (!activeLeases.has(message.chainId) || engine === undefined || !engine.status().ready) {
      unavailable(503, 'CANDLE_UNAVAILABLE', 'candle stream unavailable');
      return;
    }
    if (!engine.hasPoolForVerse(verseId)) {
      unavailable(404, 'POOL_NOT_FOUND', 'pool not found');
      return;
    }
    const peerKeys = subscriptionsByPeer.get(peer.id) ?? new Set<string>();
    if (peerKeys.size >= 256) {
      unavailable(429, 'RATE_LIMITED', 'too many subscriptions');
      return;
    }
    const key = topicKey(message.chainId, verseId, message.tf);
    let topic = topics.get(key);
    if (topic === undefined) {
      topic = {
        key,
        chainId: message.chainId,
        verseId,
        tf: message.tf,
        cachePromotedThroughTs: null,
        finalizedComponents: [],
        lastRevision: '',
        lastCandles: [],
        subscriptions: new Map(),
      };
      topics.set(key, topic);
    }
    const subscriptionId = message.id;
    topic.subscriptions.set(subscriptionId, { peer, id: subscriptionId });
    peerKeys.add(key);
    subscriptionsByPeer.set(peer.id, peerKeys);
    try {
      await engine.serialize(async () => {
        const snapshot = await computeTopicSnapshot(engine, topic!);
        if (snapshot === null) {
          unavailable(503, 'CANDLE_UNAVAILABLE', 'candle stream unavailable');
          topic!.subscriptions.delete(subscriptionId);
          return;
        }
        topic!.lastRevision = snapshot.revision;
        topic!.lastCandles = snapshot.candles;
        peer.send({ type: 'snapshot', id: subscriptionId, snapshot });
      });
    } catch (error) {
      log?.warn({ chainId: message.chainId, error: safeError(error) }, 'candle subscribe failed');
      unavailable(503, 'CANDLE_UNAVAILABLE', 'candle stream unavailable');
      topic.subscriptions.delete(subscriptionId);
    }
  }

  function tailProviderForHistory() {
    return (chainId: number, verseId: bigint) => {
      if (!activeLeases.has(chainId)) return null;
      const engine = engines.get(chainId);
      if (engine === undefined) return null;
      return {
        buckets: engine.tailBucketsForVerse(verseId),
        latestSwapTs: engine.latestSwapTimestamp(),
        head: engine.head(),
        revision: engine.revision(),
      };
    };
  }

  async function ensureServers(): Promise<void> {
    if (historyServer === null) {
      const historyDeps: CandleHistoryServerDeps = {
        pool: deps.pool,
        config: workerConfig.api,
        allowedChainIds: deps.chains.map((chain) => chain.chainId),
        isChainActive: (chainId) => activeLeases.has(chainId),
        canServeProvisional: (chainId) => activeLeases.has(chainId) && engines.has(chainId),
        tailProvider: tailProviderForHistory(),
        logger: log,
      };
      const server =
        deps.createHistoryServer !== undefined
          ? deps.createHistoryServer(historyDeps)
          : createCandleHistoryServer(historyDeps);
      await server.start();
      historyServer = server;
      log?.info({ port: server.address()?.port ?? null }, 'candle history api listening');
    }
    if (ipcServer === null) {
      rmSync(workerConfig.ipc.socketPath, { force: true });
      const server = createCandleIpcServer({
        socketPath: workerConfig.ipc.socketPath,
        token: workerConfig.ipc.token,
        onMessage: handleIpcMessage,
        onDisconnect: (peer) => removePeerSubscriptions(peer.id),
      } satisfies CandleIpcServerOptions);
      await server.start();
      ipcServer = server;
      log?.info({ socketPath: workerConfig.ipc.socketPath }, 'candle IPC listening');
    }
  }

  async function closeServers(): Promise<void> {
    for (const topic of topics.values()) {
      for (const sub of topic.subscriptions.values()) {
        sub.peer.send({
          type: 'unavailable',
          id: sub.id,
          status: 503,
          code: 'CANDLE_UNAVAILABLE',
          message: 'candle stream unavailable',
        });
      }
    }
    topics.clear();
    subscriptionsByPeer.clear();
    const ipc = ipcServer;
    ipcServer = null;
    if (ipc !== null) await ipc.close().catch(() => {});
    rmSync(workerConfig.ipc.socketPath, { force: true });
    const history = historyServer;
    historyServer = null;
    if (history !== null) await history.close().catch(() => {});
  }

  function trackEngineStart(chain: ResolvedChainRpc): Promise<void> {
    const task = startEngineForChain(chain).catch(() => {});
    pendingStarts.add(task);
    void task.then(() => {
      pendingStarts.delete(task);
    });
    return task;
  }

  async function startEngineForChain(chain: ResolvedChainRpc): Promise<void> {
    if (startingChains.has(chain.chainId) || engines.has(chain.chainId)) return;
    startingChains.add(chain.chainId);
    try {
      const rpc = deps.createRpc ? deps.createRpc(chain) : createCandleRpc(chain);
      const resolver =
        deps.resolverFactory !== undefined ? deps.resolverFactory(chain, rpc) : undefined;
      const engine = createChainStreamEngine({
        chain,
        rpc,
        pool: deps.pool,
        config: workerConfig,
        ...(log === undefined ? {} : { logger: log }),
        ...(resolver === undefined ? {} : { resolver }),
        ...(deps.createWs === undefined ? {} : { createWs: deps.createWs }),
        ...(deps.disableWs === undefined ? {} : { disableWs: deps.disableWs }),
        ...(deps.nowMs === undefined ? {} : { nowMs: deps.nowMs }),
        ...(deps.epoch === undefined ? {} : { epoch: deps.epoch }),
        secrets,
        onChange: (event) => broadcastChainChange(event.chainId),
      });
      await engine.start();
      if (stopped || !activeLeases.has(chain.chainId)) {
        await engine.stop();
        return;
      }
      engines.set(chain.chainId, engine);
      failureReasons.delete(chain.chainId);
    } catch (error) {
      const message = safeError(error);
      failureReasons.set(chain.chainId, message);
      log?.error({ chainId: chain.chainId, error: message }, 'candle chain engine failed to start');
    } finally {
      startingChains.delete(chain.chainId);
    }
  }

  function writeHeartbeat(): void {
    if (stopped || activeLeases.size === 0) return;
    const status = currentStatus();
    const chains = status.chains.map((entry) => {
      const engineStatus = entry.status;
      return {
        chainId: entry.chainId,
        leaseHeld: entry.leaseHeld,
        ready: entry.ready,
        reason: entry.reason,
        finalizedBlockNumber: engineStatus?.finalizedBlockNumber?.toString() ?? null,
        finalizedBlockHash: engineStatus?.finalizedBlockHash ?? null,
        finalizedBlockTimestamp: engineStatus?.finalizedBlockTimestamp?.toString() ?? null,
        promotedThroughTs: engineStatus?.promotedThroughTs.toString() ?? '0',
        overlayStartBlock: engineStatus?.overlayStartBlock.toString() ?? '0',
        coveredThroughBlock: engineStatus?.coveredThroughBlock?.toString() ?? null,
        tailBlocks: engineStatus?.tailBlocks.toString() ?? '0',
        maxTailBlocks: engineStatus?.maxTailBlocks.toString() ?? null,
        tailExceeded: engineStatus?.tailExceeded ?? false,
        barrierBlock: engineStatus?.barrierBlock?.toString() ?? null,
        wsConnected: engineStatus?.wsConnected ?? false,
        lastReconcileAt: engineStatus?.lastReconcileAt ?? null,
        lastReconcileError: engineStatus?.lastReconcileError ?? null,
        lastFinalizeError: engineStatus?.lastFinalizeError ?? null,
        finalizationMode: engineStatus?.finalizationMode ?? null,
        tagReliable: engineStatus?.tagReliable ?? null,
        rpcRequests: engineStatus?.rpcBudget.requests ?? 0,
        rpcGetLogsCalls: engineStatus?.rpcBudget.getLogsCalls ?? 0,
      };
    });
    const ready = status.chains.length > 0 && status.chains.every((entry) => entry.ready);
    const reason = status.chains.find((entry) => !entry.ready)?.reason ?? null;
    void beatHeartbeat(deps.pool, {
      id: CANDLE_WORKER_HEARTBEAT_ID,
      note: JSON.stringify({
        ready,
        reason,
        chains,
        stream: streamStats ?? { connections: 0, activeTopics: 0 },
        checkedAt: new Date(nowMs()).toISOString(),
      }),
    }).catch((error: unknown) => {
      log?.warn({ error: safeError(error) }, 'candle worker heartbeat write failed');
    });
  }

  async function deactivateAll(): Promise<void> {
    const running = [...engines.values()];
    engines.clear();
    activeLeases.clear();
    failureReasons.clear();
    startingChains.clear();
    await closeServers();
    await Promise.allSettled(running.map((engine) => engine.stop()));
  }

  function handleLockLost(error: Error): void {
    if (stopped) return;
    log?.error({ error: safeError(error) }, 'candle lease session lost; stopping active chains');
    const client = lockClient;
    lockClient = null;
    try {
      client?.removeAllListeners();
      void client?.end().catch(() => {});
    } catch {
      // session already gone
    }
    void deactivateAll().finally(() => {
      scheduleLockReconnect();
    });
  }

  function attachLockClient(client: Client): void {
    client.on('error', (error: Error) => {
      if (lockClient === client) handleLockLost(error);
    });
    client.on('end', () => {
      if (lockClient === client) handleLockLost(new Error('lock session ended'));
    });
  }

  async function connectLockClient(): Promise<Client> {
    if (deps.createLockClient !== undefined) {
      const client = deps.createLockClient();
      attachLockClient(client);
      await client.connect();
      return client;
    }
    const connectionString = deps.databaseUrl;
    if (connectionString === undefined) throw new Error('databaseUrl is required for chain leases');
    const client = new Client({
      connectionString,
      connectionTimeoutMillis: DB_CONNECTION_TIMEOUT_MS,
      keepAlive: true,
      keepAliveInitialDelayMillis: 10_000,
      query_timeout: 30_000,
    });
    attachLockClient(client);
    await client.connect();
    return client;
  }

  function scheduleLockReconnect(): void {
    if (stopped || lockReconnectTimer !== null) return;
    lockReconnectTimer = setTimeout(() => {
      lockReconnectTimer = null;
      triggerLeasePoll();
    }, workerConfig.leasePollMs);
    lockReconnectTimer.unref?.();
  }

  async function acquireChainLocks(client: Client): Promise<number[]> {
    const acquired: number[] = [];
    for (const chain of deps.chains) {
      if (activeLeases.has(chain.chainId)) continue;
      const res = await client.query<{ locked: boolean }>(
        'SELECT pg_try_advisory_lock($1) AS locked',
        [candleChainLeaseKey(chain.chainId)],
      );
      if (res.rows[0]?.locked === true) {
        activeLeases.add(chain.chainId);
        acquired.push(chain.chainId);
      }
    }
    return acquired;
  }

  function triggerLeasePoll(): void {
    if (stopped || lockProbeInFlight) return;
    const pending = pollLeases();
    leasePollPromise = pending;
    void pending
      .catch(() => {})
      .finally(() => {
        if (leasePollPromise === pending) leasePollPromise = null;
      });
  }

  async function pollLeases(): Promise<void> {
    if (stopped || lockProbeInFlight) return;
    lockProbeInFlight = true;
    try {
      if (lockClient === null) {
        let connected: Client;
        try {
          connected = await connectLockClient();
        } catch (error) {
          log?.warn({ error: safeError(error) }, 'candle lease connect failed');
          scheduleLockReconnect();
          return;
        }
        if (stopped || lockClient !== null) {
          await connected.end().catch(() => {});
          return;
        }
        lockClient = connected;
      }
      const client = lockClient;
      if (client === null) return;
      try {
        await client.query('SELECT 1');
        if (stopped) return;
        const acquired = await acquireChainLocks(client);
        if (stopped) return;
        if (acquired.length > 0 || activeLeases.size > 0) {
          try {
            await ensureServers();
          } catch (error) {
            log?.error({ error: safeError(error) }, 'candle servers failed to start');
            failureReasons.set(acquired[0] ?? -1, safeError(error));
            return;
          }
        }
        if (stopped) return;
        for (const chainId of acquired) {
          const chain = chainConfigs.get(chainId);
          if (chain === undefined) continue;
          await trackEngineStart(chain);
        }
        if (stopped) return;
        for (const chainId of activeLeases) {
          if (engines.has(chainId) || startingChains.has(chainId)) continue;
          const chain = chainConfigs.get(chainId);
          if (chain !== undefined) void trackEngineStart(chain);
        }
        if (acquired.length > 0) writeHeartbeat();
      } catch (error) {
        if (lockClient === client)
          handleLockLost(error instanceof Error ? error : new Error(safeError(error)));
      }
    } finally {
      lockProbeInFlight = false;
    }
  }

  function currentStatus(): CandleWorkerStatus {
    return {
      started,
      standby: activeLeases.size === 0,
      activeChains: [...activeLeases].sort((a, b) => a - b),
      chains: deps.chains
        .map((chain) => {
          const engine = engines.get(chain.chainId);
          const engineStatus = engine === undefined ? null : engine.status();
          return {
            chainId: chain.chainId,
            leaseHeld: activeLeases.has(chain.chainId),
            ready: engineStatus?.ready === true,
            reason:
              engineStatus?.reason ??
              failureReasons.get(chain.chainId) ??
              (activeLeases.has(chain.chainId) ? 'starting' : 'standby'),
            status: engineStatus,
          };
        })
        .sort((a, b) => a.chainId - b.chainId),
      stream: streamStats,
      ipcConnected: ipcServer !== null,
    };
  }

  return {
    async start() {
      if (started) return currentStatus();
      if (startPromise !== null) return startPromise;
      const generation = ++lifecycleGeneration;
      stopped = false;
      const pending = (async () => {
        const client = await connectLockClient();
        if (stopped || generation !== lifecycleGeneration) {
          await client.end().catch(() => {});
          return currentStatus();
        }
        lockClient = client;
        const acquired = await acquireChainLocks(client);
        if (stopped || generation !== lifecycleGeneration) return currentStatus();
        if (acquired.length > 0) {
          try {
            await ensureServers();
          } catch (error) {
            handleLockLost(error instanceof Error ? error : new Error(safeError(error)));
            throw error;
          }
          if (stopped || generation !== lifecycleGeneration) return currentStatus();
          await Promise.all(
            acquired.map((chainId) => {
              const chain = chainConfigs.get(chainId);
              return chain === undefined ? Promise.resolve() : trackEngineStart(chain);
            }),
          );
        } else {
          log?.info({ chains: deps.chains.map((chain) => chain.chainId) }, 'candle worker standby');
        }
        if (stopped || generation !== lifecycleGeneration) return currentStatus();
        started = true;
        leaseTimer = setInterval(() => {
          triggerLeasePoll();
        }, workerConfig.leasePollMs);
        heartbeatTimer = setInterval(() => writeHeartbeat(), workerConfig.heartbeatMs);
        leaseTimer.unref?.();
        heartbeatTimer.unref?.();
        writeHeartbeat();
        return currentStatus();
      })();
      startPromise = pending;
      try {
        return await pending;
      } finally {
        if (startPromise === pending) startPromise = null;
      }
    },
    async stop() {
      if (stopped) return;
      stopped = true;
      lifecycleGeneration += 1;
      if (leaseTimer !== null) clearInterval(leaseTimer);
      if (heartbeatTimer !== null) clearInterval(heartbeatTimer);
      if (lockReconnectTimer !== null) clearTimeout(lockReconnectTimer);
      leaseTimer = null;
      heartbeatTimer = null;
      lockReconnectTimer = null;
      const pending = new Set<Promise<unknown>>();
      if (startPromise !== null) pending.add(startPromise);
      if (leasePollPromise !== null) pending.add(leasePollPromise);
      for (const task of pendingStarts) pending.add(task);
      await Promise.allSettled([...pending]);
      while (pendingStarts.size > 0) await Promise.allSettled([...pendingStarts]);
      const client = lockClient;
      lockClient = null;
      const chains = [...activeLeases];
      await deactivateAll();
      if (client !== null) {
        try {
          for (const chainId of chains) {
            await client
              .query('SELECT pg_advisory_unlock($1)', [candleChainLeaseKey(chainId)])
              .catch(() => {});
          }
        } finally {
          client.removeAllListeners();
          await client.end().catch(() => {});
        }
      }
      if (deps.closePool === true) await deps.pool.end().catch(() => {});
      started = false;
    },
    status: currentStatus,
  };
}

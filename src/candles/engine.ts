import { randomUUID } from 'node:crypto';

import type { Pool } from 'pg';
import type { Logger } from 'pino';

import { CANDLE_RETENTION_SECONDS } from './constants.ts';
import type { CandleBucketRow } from './types.ts';
import { errorMessageOf } from '../redact.ts';

import {
  POOL_AUTHORIZED_TOPIC,
  POOL_INITIALIZED_TOPIC,
  SWAP_TOPIC,
  classifyLog,
  decodePoolAuthorizedLog,
  decodePoolInitializedLog,
  decodeSwapLog,
} from './abi.ts';
import type { CandleWorkerConfig, ResolvedChainRpc } from './config.ts';
import {
  createLauncherPoolMetadataResolver,
  createPoolRegistry,
  type PoolMetadataResolver,
  type PoolRegistry,
  type RegistrySnapshot,
} from './registry.ts';
import {
  createBlockHeaderCache,
  createWsLogClient,
  fetchLogsAdaptive,
  probeFinalizedHead,
  shardLogFilter,
  type CandleRpc,
  type LogFilter,
  type RpcBudgetSnapshot,
  type WsLogClient,
  type WsSubscriptionHandle,
} from './rpc.ts';
import {
  promoteFinalizedInTransaction,
  readCandlePools,
  readCandleStreamState,
  readPriorCloseForVerses,
  writeCandleStreamState,
  type CandleStoreDb,
} from './store.ts';
import { createTailLedger, type TailLedger } from './tail.ts';
import type {
  BlockHeader,
  CandlePoolRecord,
  CandleStreamState,
  CandleSwap,
  DecodedSwapLog,
  RawRpcLog,
} from './types.ts';

export class CandleStreamStateMissingError extends Error {
  constructor(chainId: number) {
    super(`candle_stream_state is not initialized for chain ${chainId}`);
    this.name = 'CandleStreamStateMissingError';
  }
}

export type ChainChangeEvent = {
  chainId: number;
  kind: 'swap' | 'reconcile' | 'reorg' | 'promotion';
  revision: string;
};

export type ReconcileOutcome = {
  chainId: number;
  latestBlock: bigint | null;
  reorg: bigint | null;
  addedSwaps: number;
  duplicateSwaps: number;
  bucketsChanged: boolean;
  coveredThroughBlock: bigint | null;
};

export type FinalizeOutcome = {
  chainId: number;
  promoted: boolean;
  reason: string | null;
  promotedThroughTs: bigint;
  finalizedBlockNumber: bigint | null;
  promotedBuckets: number;
  rolledHours: number;
  prunedMinutes: number;
  overlayStartBlock: bigint | null;
};

export type EngineStatus = {
  chainId: number;
  ready: boolean;
  reason: string | null;
  finalizedBlockNumber: bigint | null;
  finalizedBlockHash: string | null;
  finalizedBlockTimestamp: bigint | null;
  promotedThroughTs: bigint;
  overlayStartBlock: bigint;
  coveredThroughBlock: bigint | null;
  tailBlocks: bigint;
  maxTailBlocks: bigint;
  tailExceeded: boolean;
  barrierBlock: bigint | null;
  wsConnected: boolean;
  lastReconcileAt: number | null;
  lastReconcileError: string | null;
  lastFinalizeError: string | null;
  finalizationMode: 'tag' | 'confirmations' | null;
  tagReliable: boolean | null;
  registry: RegistrySnapshot;
  rpcBudget: RpcBudgetSnapshot;
};

export type ChainStreamEngineDeps = {
  chain: ResolvedChainRpc;
  rpc: CandleRpc;
  pool: Pool;
  config: Pick<
    CandleWorkerConfig,
    | 'reconcileMs'
    | 'finalityPollMs'
    | 'logRangeBlocks'
    | 'maxPoolsPerFilter'
    | 'wsReconnectMs'
    | 'wsReconnectMaxMs'
  >;
  logger?: Logger;
  resolver?: PoolMetadataResolver;
  createWs?: (chain: ResolvedChainRpc, onClose: (reason: string) => void) => WsLogClient | null;
  disableWs?: boolean;
  onChange?: (event: ChainChangeEvent) => void | Promise<void>;
  nowMs?: () => number;
  epoch?: string;
  secrets?: readonly string[];
};

export type ChainStreamEngine = {
  start(): Promise<void>;
  stop(): Promise<void>;
  reconcileNow(): Promise<ReconcileOutcome>;
  finalizeNow(): Promise<FinalizeOutcome>;
  handleWsLog(log: RawRpcLog): Promise<void>;
  serialize<T>(work: () => Promise<T> | T): Promise<T>;
  bumpRevision(): string;
  revision(): string;
  streamState(): CandleStreamState | null;
  tailBucketsForVerse(verseId: bigint): CandleBucketRow[];
  latestSwapTimestamp(): bigint | null;
  head(): { number: number; hash: string } | null;
  hasPoolForVerse(verseId: bigint): boolean;
  status(): EngineStatus;
};

function headerOrThrow(header: BlockHeader | null, number: bigint): BlockHeader {
  if (header === null) throw new Error(`block header ${number.toString()} is missing`);
  if (header.number !== number) {
    throw new Error(
      `block header mismatch: requested ${number.toString()}, got ${header.number.toString()}`,
    );
  }
  return header;
}

export function createChainStreamEngine(deps: ChainStreamEngineDeps): ChainStreamEngine {
  const chain = deps.chain;
  const chainId = chain.chainId;
  const log = deps.logger;
  const nowMs = deps.nowMs ?? (() => Date.now());
  const secrets = deps.secrets ?? [];
  const epoch = deps.epoch ?? randomUUID().slice(0, 8);

  let state: CandleStreamState | null = null;
  let registry: PoolRegistry | null = null;
  let ledger: TailLedger | null = null;
  let resolver: PoolMetadataResolver | null = null;
  let started = false;
  let stopped = false;
  let ready = false;
  let reason: string | null = null;
  let revisionCounter = 0;
  let coveredThroughBlock: bigint | null = null;
  let coveredThroughHash: string | null = null;
  let registryScannedThrough: bigint | null = null;
  let lastReconcileAt: number | null = null;
  let lastReconcileError: string | null = null;
  let lastFinalizeError: string | null = null;
  let finalizationMode: 'tag' | 'confirmations' | null = null;
  let tagReliable: boolean | null = null;
  let tailExceeded = false;
  let wsClient: WsLogClient | null = null;
  let wsConnected = false;
  let wsHandles: WsSubscriptionHandle[] = [];
  let wsSubscribedKey: string | null = null;
  let wsReconnectDelayMs = deps.config.wsReconnectMs;
  let wsReconnectTimer: NodeJS.Timeout | null = null;
  let reconcileTimer: NodeJS.Timeout | null = null;
  let finalizeTimer: NodeJS.Timeout | null = null;
  let queue: Promise<void> = Promise.resolve();
  const headerCache = createBlockHeaderCache({
    getBlockHeader: (block) => deps.rpc.getBlockHeader(block),
  });

  const revision = (): string => `r${epoch}:${revisionCounter}`;
  const bumpRevision = (): string => {
    revisionCounter += 1;
    return revision();
  };

  function enqueue<T>(work: () => Promise<T> | T): Promise<T> {
    const run = queue.then(work, work);
    queue = run.then(
      () => undefined,
      () => undefined,
    );
    return run;
  }

  const safeError = (error: unknown): string => errorMessageOf(error, secrets);

  async function freshHeader(block: bigint | 'latest' | 'finalized'): Promise<BlockHeader | null> {
    if (typeof block !== 'bigint') return deps.rpc.getBlockHeader(block);
    return deps.rpc.getBlockHeader(block);
  }

  async function getHeader(block: bigint, fresh = false): Promise<BlockHeader> {
    if (fresh) {
      const header = await freshHeader(block);
      const checked = headerOrThrow(header, block);
      headerCache.seed(checked);
      return checked;
    }
    return headerCache.get(block);
  }

  async function syncLedgerPools(): Promise<void> {
    if (ledger === null || registry === null) return;
    ledger.setPools(registry.registeredRecords());
  }

  function checkTailWindow(latestNumber: bigint): void {
    if (ledger === null) return;
    const overlay = ledger.overlayStartBlock();
    const tailBlocks = latestNumber >= overlay ? latestNumber - overlay + 1n : 0n;
    tailExceeded = tailBlocks > chain.finality.maxTailBlocks;
  }

  async function ensureWsSubscriptions(): Promise<void> {
    const client = wsClient;
    if (client === null || !wsConnected || registry === null || stopped) return;
    const poolIds = [...registry.registeredPoolIds()].sort();
    const key = `${chain.hook}:${poolIds.join(',')}`;
    if (key === wsSubscribedKey && wsHandles.length > 0) return;
    for (const handle of wsHandles) await handle.close().catch(() => {});
    wsHandles = [];
    const onLog = (raw: RawRpcLog): void => {
      void handleWsLogEnqueued(raw).catch(() => {});
    };
    try {
      const hookFilter: LogFilter = {
        address: chain.hook,
        topics: [[POOL_INITIALIZED_TOPIC, POOL_AUTHORIZED_TOPIC]],
      };
      wsHandles.push(await client.subscribeLogs(hookFilter, onLog));
      if (poolIds.length > 0) {
        const shards = shardLogFilter(
          { address: chain.poolManager, topics: [SWAP_TOPIC, poolIds] },
          deps.config.maxPoolsPerFilter,
        );
        for (const shard of shards) {
          wsHandles.push(await client.subscribeLogs(shard, onLog));
        }
      }
      wsSubscribedKey = key;
    } catch (error) {
      lastReconcileError = safeError(error);
      wsConnected = false;
      wsSubscribedKey = null;
      for (const handle of wsHandles) await handle.close().catch(() => {});
      wsHandles = [];
      scheduleWsReconnect();
    }
  }

  function scheduleWsReconnect(): void {
    if (stopped || wsReconnectTimer !== null || chain.wsUrl === null || deps.disableWs === true) {
      return;
    }
    const base = wsReconnectDelayMs;
    wsReconnectDelayMs = Math.min(
      deps.config.wsReconnectMaxMs,
      Math.max(deps.config.wsReconnectMs, base * 2),
    );
    wsReconnectTimer = setTimeout(() => {
      wsReconnectTimer = null;
      void connectWs().catch(() => {});
    }, base);
    wsReconnectTimer.unref?.();
  }

  function onWsClosed(reasonText: string): void {
    if (stopped) return;
    wsConnected = false;
    wsSubscribedKey = null;
    wsHandles = [];
    log?.warn({ chainId, reason: reasonText }, 'candle WS connection closed; reconnecting');
    scheduleWsReconnect();
  }

  async function connectWs(): Promise<void> {
    if (stopped || wsClient === null || wsConnected) return;
    try {
      await wsClient.connect();
      if (stopped) return;
      wsConnected = true;
      wsReconnectDelayMs = deps.config.wsReconnectMs;
      await ensureWsSubscriptions();
      // Reconcile after every reconnect so logs missed while offline are covered.
      void enqueue(() => reconcileNowInternal()).catch(() => {});
    } catch (error) {
      wsConnected = false;
      wsSubscribedKey = null;
      log?.warn({ chainId, error: safeError(error) }, 'candle WS connect failed');
      scheduleWsReconnect();
    }
  }

  async function resolveRegistry(): Promise<void> {
    if (registry === null || resolver === null) return;
    await registry.resolveAll(resolver);
    await syncLedgerPools();
  }

  async function reconcileInternal(): Promise<ReconcileOutcome> {
    if (stopped) {
      return {
        chainId,
        latestBlock: null,
        reorg: null,
        addedSwaps: 0,
        duplicateSwaps: 0,
        bucketsChanged: false,
        coveredThroughBlock,
      };
    }
    if (state === null || registry === null || ledger === null || resolver === null) {
      throw new CandleStreamStateMissingError(chainId);
    }
    const currentState = state;
    const latest = await freshHeader('latest');
    if (latest === null) throw new Error('latest block header is missing');
    if (
      currentState.finalizedBlockNumber > 0n &&
      latest.number < currentState.finalizedBlockNumber
    ) {
      throw new Error('latest block is behind the recorded finalized block');
    }

    const scanFrom =
      registryScannedThrough === null
        ? currentState.registryThroughBlock === 0n
          ? chain.startBlock
          : currentState.registryThroughBlock + 1n
        : registryScannedThrough + 1n;
    if (scanFrom <= latest.number) {
      const registryLogs = await fetchLogsAdaptive(
        deps.rpc,
        {
          address: chain.hook,
          topics: [[POOL_INITIALIZED_TOPIC, POOL_AUTHORIZED_TOPIC]],
        },
        scanFrom,
        latest.number,
        {
          maxRangeBlocks: deps.config.logRangeBlocks,
          maxPoolsPerFilter: deps.config.maxPoolsPerFilter,
        },
      );
      for (const raw of registryLogs) {
        const kind = classifyLog(raw);
        if (kind === 'poolInitialized') {
          const event = decodePoolInitializedLog(raw);
          if (event !== null) registry.ingestInitialized(event);
        } else if (kind === 'poolAuthorized') {
          const event = decodePoolAuthorizedLog(raw);
          if (event !== null) registry.ingestAuthorized(event);
        }
      }
    }
    await resolveRegistry();

    const poolIds = registry.registeredPoolIds();
    let swapLogs: RawRpcLog[] = [];
    if (poolIds.length > 0) {
      swapLogs = await fetchLogsAdaptive(
        deps.rpc,
        { address: chain.poolManager, topics: [SWAP_TOPIC, poolIds] },
        ledger.overlayStartBlock(),
        latest.number,
        {
          maxRangeBlocks: deps.config.logRangeBlocks,
          maxPoolsPerFilter: deps.config.maxPoolsPerFilter,
        },
      );
    }

    const decodedSwaps: Array<{ log: DecodedSwapLog; verseId: bigint }> = [];
    for (const raw of swapLogs) {
      const decoded = decodeSwapLog(chainId, raw);
      if (decoded === null) continue;
      const pool = registry.registeredPool(decoded.poolId);
      if (pool === undefined) continue;
      decodedSwaps.push({ log: decoded, verseId: pool.verseId });
    }

    const blockNumbers = new Set<bigint>([ledger.overlayStartBlock()]);
    for (const item of decodedSwaps) blockNumbers.add(item.log.blockNumber);
    const headersByNumber = new Map<bigint, BlockHeader>();
    for (const number of [...blockNumbers].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))) {
      const header = await getHeader(number, true);
      headersByNumber.set(number, header);
    }
    const headers = [...headersByNumber.values()].sort((a, b) =>
      a.number < b.number ? -1 : a.number > b.number ? 1 : 0,
    );
    const swaps: CandleSwap[] = [];
    for (const item of decodedSwaps) {
      const header = headersByNumber.get(item.log.blockNumber)!;
      if (header.hash !== item.log.blockHash) {
        throw new Error(
          `log block hash at block ${item.log.blockNumber.toString()} disagrees with the canonical header`,
        );
      }
      swaps.push({
        ...item.log,
        verseId: item.verseId,
        blockTimestamp: header.timestamp,
      });
    }

    // A reorg touching a recorded finalized block is a provider inconsistency,
    // not a legitimate rollback; refuse to mutate the ledger for it.
    const maxIncoming = headers[headers.length - 1]!.number;
    for (const stored of ledger.blocks()) {
      if (stored.number > currentState.finalizedBlockNumber) continue;
      if (stored.number < ledger.overlayStartBlock() || stored.number > maxIncoming) continue;
      const incoming = headersByNumber.get(stored.number);
      if (incoming === undefined || incoming.hash !== stored.hash) {
        throw new Error('reorg below finalized head');
      }
    }

    const result = ledger.reconcile({ headers, swaps });
    if (result.reorg !== null) {
      const rollbackTo = result.reorg.commonAncestor ?? currentState.finalizedBlockNumber;
      registry.rollbackAfter(rollbackTo);
      await syncLedgerPools();
      registryScannedThrough = currentState.registryThroughBlock;
    } else {
      registryScannedThrough = latest.number;
    }
    if (result.bucketsChanged) {
      // Pools may have been added or removed during registry rollback.
      await syncLedgerPools();
    }
    await resolveRegistry();

    coveredThroughBlock = latest.number;
    coveredThroughHash = latest.hash;
    lastReconcileAt = nowMs();
    lastReconcileError = null;
    checkTailWindow(latest.number);
    headerCache.clear();
    await ensureWsSubscriptions().catch(() => {});
    if (result.reorg !== null) {
      const nextRevision = bumpRevision();
      revision();
      if (deps.onChange !== undefined) {
        await deps.onChange({ chainId, kind: 'reorg', revision: nextRevision });
      }
    } else if (result.bucketsChanged) {
      // Normal reconnect/reconcile ingestion (including missed WS swaps) must not
      // invalidate the subscriber's revision: the SSE broadcaster compares the
      // actual candles and emits bar for a current bucket or reset for an older
      // correction. Revision bumps only on a real rollback/rebuild.
      if (deps.onChange !== undefined) {
        await deps.onChange({ chainId, kind: 'reconcile', revision: revision() });
      }
    }
    return {
      chainId,
      latestBlock: latest.number,
      reorg: result.reorg === null ? null : result.reorg.commonAncestor,
      addedSwaps: result.addedSwaps,
      duplicateSwaps: result.duplicateSwaps,
      bucketsChanged: result.bucketsChanged,
      coveredThroughBlock,
    };
  }

  async function reconcileNowInternal(): Promise<ReconcileOutcome> {
    try {
      return await reconcileInternal();
    } catch (error) {
      lastReconcileError = safeError(error);
      log?.warn({ chainId, error: lastReconcileError }, 'candle reconcile failed');
      throw error;
    }
  }

  function handleWsLogInternal(raw: RawRpcLog): Promise<void> {
    return enqueue(async () => {
      if (stopped || state === null || registry === null || ledger === null) return;
      const kind = classifyLog(raw);
      if (kind === 'poolInitialized') {
        const event = decodePoolInitializedLog(raw);
        if (event === null) return;
        registry.ingestInitialized(event);
        await resolveRegistry();
        await reconcileNowInternal();
        return;
      }
      if (kind === 'poolAuthorized') {
        const event = decodePoolAuthorizedLog(raw);
        if (event === null) return;
        registry.ingestAuthorized(event);
        await resolveRegistry();
        await reconcileNowInternal();
        return;
      }
      if (kind !== 'swap') return;
      const decoded = decodeSwapLog(chainId, raw);
      if (decoded === null) return;
      const pool = registry.registeredPool(decoded.poolId);
      if (pool === undefined) {
        registry.bufferUnknownSwap(decoded);
        await reconcileNowInternal();
        return;
      }
      if (registry.isPaused() || tailExceeded) return;
      const header = await getHeader(decoded.blockNumber);
      if (header.hash !== decoded.blockHash) {
        await reconcileNowInternal();
        return;
      }
      const swap: CandleSwap = {
        ...decoded,
        verseId: pool.verseId,
        blockTimestamp: header.timestamp,
      };
      const result = ledger.applyLive(header, [swap]);
      if (result.reorgNeeded) {
        await reconcileNowInternal();
        return;
      }
      if (result.added > 0) {
        if (ledger.latestBlock() !== null) checkTailWindow(ledger.latestBlock()!.number);
        if (deps.onChange !== undefined) {
          await deps.onChange({ chainId, kind: 'swap', revision: revision() });
        }
      }
    });
  }

  async function findFirstBlockAtOrAfterTimestamp(
    lowBlock: bigint,
    highBlock: bigint,
    targetTs: bigint,
  ): Promise<bigint> {
    let low = lowBlock;
    let high = highBlock;
    const lowHeader = await getHeader(low, true);
    if (lowHeader.timestamp >= targetTs) return low;
    while (low < high) {
      const mid = low + (high - low) / 2n;
      const header = await getHeader(mid, true);
      if (header.timestamp >= targetTs) {
        high = mid;
      } else {
        low = mid + 1n;
      }
    }
    return low;
  }

  async function finalizeInternal(): Promise<FinalizeOutcome> {
    const emptyOutcome = (reasonText: string | null): FinalizeOutcome => ({
      chainId,
      promoted: false,
      reason: reasonText,
      promotedThroughTs: state?.promotedThroughTs ?? 0n,
      finalizedBlockNumber: state?.finalizedBlockNumber ?? null,
      promotedBuckets: 0,
      rolledHours: 0,
      prunedMinutes: 0,
      overlayStartBlock: ledger?.overlayStartBlock() ?? null,
    });
    if (stopped || state === null || registry === null || ledger === null) {
      return emptyOutcome('engine not ready');
    }
    const currentState = state;
    let probe;
    try {
      probe = await probeFinalizedHead(deps.rpc, {
        mode: chain.finality.mode,
        confirmations: chain.finality.confirmations,
      });
    } catch (error) {
      lastFinalizeError = safeError(error);
      log?.warn({ chainId, error: lastFinalizeError }, 'candle finality probe failed');
      return emptyOutcome('finality probe failed');
    }
    finalizationMode = probe.mode;
    tagReliable = probe.tagReliable;
    if (probe.tagReliable === false) {
      log?.warn(
        { chainId, reason: probe.reason },
        'finalized tag unreliable; using conservative confirmation depth',
      );
    }
    const finalHeader = probe.header;
    if (finalHeader === null) return emptyOutcome('no finalized header');
    lastFinalizeError = null;

    if (coveredThroughBlock === null || coveredThroughBlock < finalHeader.number) {
      try {
        await reconcileInternal();
      } catch {
        return emptyOutcome('finalized target not yet covered');
      }
      if (coveredThroughBlock === null || coveredThroughBlock < finalHeader.number) {
        return emptyOutcome('finalized target not yet covered');
      }
    }

    const barrier = registry.barrierBlock();
    let promotionTargetBlock = finalHeader.number;
    if (barrier !== null && barrier <= promotionTargetBlock) {
      if (barrier <= 0n) return emptyOutcome('metadata barrier at genesis');
      promotionTargetBlock = barrier - 1n;
    }
    const overlay = ledger.overlayStartBlock();
    if (promotionTargetBlock < overlay) {
      return emptyOutcome('metadata barrier blocks all tail promotion');
    }
    let targetHeader: BlockHeader | null = null;
    if (promotionTargetBlock - overlay + 1n > chain.finality.maxTailBlocks) {
      let candidateTarget = overlay + chain.finality.maxTailBlocks - 1n;
      let candidateHeader: BlockHeader;
      try {
        candidateHeader = await getHeader(candidateTarget, true);
      } catch (error) {
        lastFinalizeError = safeError(error);
        return emptyOutcome('promotion target header unavailable');
      }
      if ((candidateHeader.timestamp / 60n) * 60n <= currentState.promotedThroughTs) {
        // A cap smaller than one minute's blocks cannot cross the next minute boundary;
        // advance to the first block of that minute so the capped tail always makes progress.
        let nextBlock: bigint | null;
        try {
          nextBlock = await findFirstBlockAtOrAfterTimestamp(
            overlay,
            promotionTargetBlock,
            currentState.promotedThroughTs + 60n,
          );
        } catch (error) {
          lastFinalizeError = safeError(error);
          return emptyOutcome('overlay boundary block unavailable');
        }
        if (nextBlock === null) return emptyOutcome('no newly finalized minute within tail cap');
        candidateTarget = nextBlock;
        try {
          candidateHeader = await getHeader(candidateTarget, true);
        } catch (error) {
          lastFinalizeError = safeError(error);
          return emptyOutcome('promotion target header unavailable');
        }
        if ((candidateHeader.timestamp / 60n) * 60n <= currentState.promotedThroughTs) {
          return emptyOutcome('no newly finalized minute within tail cap');
        }
      }
      promotionTargetBlock = candidateTarget;
      targetHeader = candidateHeader;
    }
    if (targetHeader === null) {
      try {
        targetHeader =
          promotionTargetBlock === finalHeader.number
            ? finalHeader
            : await getHeader(promotionTargetBlock, true);
      } catch (error) {
        lastFinalizeError = safeError(error);
        return emptyOutcome('promotion target header unavailable');
      }
    }
    const targetTs = (targetHeader.timestamp / 60n) * 60n;

    if (targetTs <= currentState.promotedThroughTs) {
      if (finalHeader.number > currentState.finalizedBlockNumber) {
        const updated: CandleStreamState = {
          ...currentState,
          finalizedBlockNumber: finalHeader.number,
          finalizedBlockHash: finalHeader.hash,
          finalizedBlockTimestamp: finalHeader.timestamp,
        };
        try {
          await writeCandleStreamState(deps.pool, updated);
          state = updated;
        } catch (error) {
          lastFinalizeError = safeError(error);
          return emptyOutcome('finalized state update failed');
        }
      }
      return emptyOutcome('no newly finalized minute');
    }

    let newOverlayBlock: bigint;
    let newOverlayHeader: BlockHeader;
    try {
      newOverlayBlock = await findFirstBlockAtOrAfterTimestamp(
        overlay,
        promotionTargetBlock,
        targetTs,
      );
      newOverlayHeader = await getHeader(newOverlayBlock, true);
      if (newOverlayHeader.timestamp < targetTs) {
        throw new Error('overlay boundary timestamp precedes promoted_through_ts');
      }
    } catch (error) {
      lastFinalizeError = safeError(error);
      return emptyOutcome('overlay boundary block unavailable');
    }

    const allBuckets = ledger.buckets();
    const promotedBuckets = allBuckets.filter((row) => row.bucketStart < targetTs);
    const lastCloseByVerse = new Map<string, { bucketStart: bigint; close: number }>();
    for (const bucket of promotedBuckets) {
      const key = bucket.verseId.toString();
      const existing = lastCloseByVerse.get(key);
      if (existing === undefined || bucket.bucketStart >= existing.bucketStart) {
        lastCloseByVerse.set(key, { bucketStart: bucket.bucketStart, close: bucket.closePrice });
      }
    }

    const finalizedPools: CandlePoolRecord[] = registry
      .registeredRecords()
      .filter((record) => !record.finalized && record.initBlockNumber <= promotionTargetBlock);
    const newState: CandleStreamState = {
      ...currentState,
      finalizedBlockNumber: finalHeader.number,
      finalizedBlockHash: finalHeader.hash,
      finalizedBlockTimestamp: finalHeader.timestamp,
      promotedThroughTs: targetTs,
      overlayStartBlock: newOverlayBlock,
      overlayStartHash: newOverlayHeader.hash,
      registryThroughBlock: promotionTargetBlock,
      registryThroughHash: targetHeader.hash,
    };
    const retentionCutoff =
      targetTs > CANDLE_RETENTION_SECONDS ? targetTs - CANDLE_RETENTION_SECONDS : 0n;
    let promoted: Awaited<ReturnType<typeof promoteFinalizedInTransaction>>;
    try {
      promoted = await promoteFinalizedInTransaction(deps.pool, {
        chainId,
        fromPromotedThroughTs: currentState.promotedThroughTs,
        buckets: promotedBuckets,
        finalizedPools,
        state: newState,
        retentionCutoffUnixSeconds: retentionCutoff,
      });
    } catch (error) {
      lastFinalizeError = safeError(error);
      log?.warn({ chainId, error: lastFinalizeError }, 'candle finalization write failed');
      return emptyOutcome('finalization transaction failed');
    }
    state = newState;
    lastFinalizeError = null;
    for (const [verseKey, close] of lastCloseByVerse) {
      ledger.seedPriorClose(BigInt(verseKey), close.close);
    }
    if (finalizedPools.length > 0) {
      registry.markPoolFinalized(finalizedPools.map((record) => record.poolId));
    }
    ledger.removePromoted(targetTs, newOverlayBlock, newOverlayHeader.hash);
    const nextRevision = bumpRevision();
    if (deps.onChange !== undefined) {
      await deps.onChange({ chainId, kind: 'promotion', revision: nextRevision });
    }
    if (coveredThroughBlock !== null) checkTailWindow(coveredThroughBlock);
    return {
      chainId,
      promoted: true,
      reason: null,
      promotedThroughTs: targetTs,
      finalizedBlockNumber: finalHeader.number,
      promotedBuckets: promotedBuckets.length,
      rolledHours: promoted.hoursRolledUp,
      prunedMinutes: promoted.prunedMinutes,
      overlayStartBlock: newOverlayBlock,
    };
  }

  async function handleWsLogEnqueued(raw: RawRpcLog): Promise<void> {
    await handleWsLogInternal(raw);
  }

  const engine: ChainStreamEngine = {
    async start() {
      if (started) return;
      stopped = false;
      const loadedState = await readCandleStreamState(deps.pool as CandleStoreDb, chainId);
      if (loadedState === null) {
        reason = `candle_stream_state is not initialized for chain ${chainId}`;
        ready = false;
        throw new CandleStreamStateMissingError(chainId);
      }
      state = loadedState;
      const finalizedPools = await readCandlePools(deps.pool as CandleStoreDb, chainId, {
        finalizedOnly: true,
      });
      registry = createPoolRegistry({ chainId });
      registry.loadFinalizedPools(finalizedPools);
      const priorClose = await readPriorCloseForVerses(
        deps.pool as CandleStoreDb,
        chainId,
        finalizedPools.map((record) => record.verseId),
        loadedState.promotedThroughTs,
      );
      ledger = createTailLedger({
        chainId,
        overlayStartBlock: loadedState.overlayStartBlock,
        overlayStartHash: loadedState.overlayStartHash,
        pools: finalizedPools,
        priorCloseByVerse: priorClose,
      });
      resolver =
        deps.resolver ??
        createLauncherPoolMetadataResolver({
          rpc: deps.rpc,
          launcher: chain.launcher,
        });
      registryScannedThrough = loadedState.registryThroughBlock;
      await reconcileInternal();
      started = true;
      ready = true;
      reason = null;
      reconcileTimer = setInterval(() => {
        void enqueue(() => reconcileNowInternal()).catch(() => {});
      }, deps.config.reconcileMs);
      finalizeTimer = setInterval(() => {
        void enqueue(() => finalizeInternal()).catch(() => {});
      }, deps.config.finalityPollMs);
      reconcileTimer.unref?.();
      finalizeTimer.unref?.();
      if (chain.wsUrl !== null && deps.disableWs !== true) {
        const closeHandler = (text: string): void => onWsClosed(text);
        wsClient = deps.createWs
          ? deps.createWs(chain, closeHandler)
          : createWsLogClient({ url: chain.wsUrl, onClose: closeHandler });
        if (wsClient !== null) void connectWs().catch(() => {});
      }
    },
    async stop() {
      stopped = true;
      ready = false;
      if (reconcileTimer !== null) clearInterval(reconcileTimer);
      if (finalizeTimer !== null) clearInterval(finalizeTimer);
      if (wsReconnectTimer !== null) clearTimeout(wsReconnectTimer);
      reconcileTimer = null;
      finalizeTimer = null;
      wsReconnectTimer = null;
      for (const handle of wsHandles) await handle.close().catch(() => {});
      wsHandles = [];
      wsSubscribedKey = null;
      if (wsClient !== null) {
        const client = wsClient;
        wsClient = null;
        wsConnected = false;
        await client.close().catch(() => {});
      }
      await queue;
    },
    reconcileNow: () => enqueue(() => reconcileNowInternal()),
    finalizeNow: () => enqueue(() => finalizeInternal()),
    handleWsLog: (raw) => handleWsLogInternal(raw),
    serialize: (work) => enqueue(work),
    bumpRevision,
    revision,
    streamState: () => state,
    tailBucketsForVerse(verseId) {
      if (ledger === null) return [];
      return ledger.bucketsForVerse(verseId);
    },
    latestSwapTimestamp: () => ledger?.latestSwapTimestamp() ?? null,
    head() {
      if (ledger !== null) {
        const latest = ledger.latestBlock();
        if (latest !== null) return { number: Number(latest.number), hash: latest.hash };
      }
      if (state !== null && state.finalizedBlockNumber > 0n) {
        return { number: Number(state.finalizedBlockNumber), hash: state.finalizedBlockHash };
      }
      return null;
    },
    hasPoolForVerse(verseId) {
      return registry?.registeredByVerse(verseId) !== undefined;
    },
    status() {
      const registrySnapshot: RegistrySnapshot = registry?.snapshot() ?? {
        registeredPools: 0,
        finalizedPools: 0,
        pendingEvents: 0,
        metadataErrors: 0,
        unknownPools: 0,
        unknownSwaps: 0,
        barrierBlock: null,
        paused: false,
        pauseReason: null,
      };
      const startedAndNotStopped = ready && !stopped;
      let unhealthyReason: string | null = null;
      if (!startedAndNotStopped) unhealthyReason = reason ?? 'engine not ready';
      else if (registrySnapshot.paused)
        unhealthyReason = registrySnapshot.pauseReason ?? 'registry paused';
      else if (lastReconcileError !== null) unhealthyReason = lastReconcileError;
      else if (lastFinalizeError !== null) unhealthyReason = lastFinalizeError;
      else if (registrySnapshot.barrierBlock !== null) {
        unhealthyReason = `pool metadata barrier at block ${registrySnapshot.barrierBlock.toString()}`;
      } else if (tailExceeded) unhealthyReason = 'tail exceeds max tail blocks';
      return {
        chainId,
        ready: startedAndNotStopped && unhealthyReason === null,
        reason: unhealthyReason,
        finalizedBlockNumber: state?.finalizedBlockNumber ?? null,
        finalizedBlockHash: state?.finalizedBlockHash ?? null,
        finalizedBlockTimestamp: state?.finalizedBlockTimestamp ?? null,
        promotedThroughTs: state?.promotedThroughTs ?? 0n,
        overlayStartBlock: ledger?.overlayStartBlock() ?? state?.overlayStartBlock ?? 0n,
        coveredThroughBlock,
        tailBlocks: ledger?.tailBlockCount() ?? 0n,
        maxTailBlocks: chain.finality.maxTailBlocks,
        tailExceeded,
        barrierBlock: registrySnapshot.barrierBlock,
        wsConnected,
        lastReconcileAt,
        lastReconcileError,
        lastFinalizeError,
        finalizationMode,
        tagReliable,
        registry: registrySnapshot,
        rpcBudget: deps.rpc.budget(),
      };
    },
  };
  void coveredThroughHash;
  return engine;
}

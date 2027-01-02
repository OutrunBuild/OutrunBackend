import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Client } from 'pg';

import { createChainStreamEngine } from '../../src/candles/engine.ts';
import { createCandleWorker } from '../../src/candles/worker.ts';
import {
  BackfillBudgetError,
  acquireChainLeaseClient,
  estimateBackfillBudget,
  runBackfill,
} from '../../src/candles/backfill.ts';
import type { ResolvedChainRpc } from '../../src/candles/config.ts';
import { runCutover } from '../../src/candles/cutover.ts';
import { queryCandleHistory } from '../../src/candles/history.ts';
import { createCandleHistoryServer } from '../../src/candles/history-server.ts';
import {
  readCandleStreamState,
  writeCandleStreamState,
  readCandlePools,
} from '../../src/candles/store.ts';
import type { PoolMetadataResolver } from '../../src/candles/registry.ts';
import { CANDLE_WORKER_HEARTBEAT_ID, INDEXER_READINESS_ID } from '../../src/health/records.ts';
import { health } from '../../src/health/snapshot.ts';
import { beatHeartbeat } from '../../src/ingest/watermark.ts';
import type { BlockHeader } from '../../src/candles/types.ts';
import {
  FakeRpc,
  ZERO_ADDRESS,
  hashOfNumber,
  makeBlock,
  poolAuthorizedLog,
  poolInitializedLog,
  swapLog,
} from '../helpers/candle-fake.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const Q96 = 1n << 96n;
const CHAIN_ID = 84532;
const POOL_ID = `0x${'a'.repeat(64)}`;
const MEMECOIN = '0x1111111111111111111111111111111111111111';
const UASSET = '0x2222222222222222222222222222222222222222';
const HOOK = '0x6efa0ab3817a215fbfc2adbccb71a12019dea8cc';
const POOL_MANAGER = '0xfb3e0c6f74eb1a21cc1da29aec80d2dfe6c9a317';

const resolver: PoolMetadataResolver = async (initialized) => {
  if (
    initialized.currency0.toLowerCase() === MEMECOIN.toLowerCase() &&
    initialized.currency1.toLowerCase() === UASSET.toLowerCase()
  ) {
    return {
      kind: 'main',
      verseId: 42n,
      uAsset: UASSET,
      memecoin: MEMECOIN,
      memecoinDecimals: 18,
      uAssetDecimals: 18,
    };
  }
  return { kind: 'nonMain' };
};

function chainConfig(): ResolvedChainRpc {
  return {
    chainId: CHAIN_ID,
    rpcUrl: 'http://rpc.invalid',
    wsUrl: null,
    startBlock: 100n,
    finality: {
      mode: 'confirmations',
      confirmations: 0,
      blockTimeSeconds: 2,
      maxTailBlocks: 100n,
    },
    poolManager: POOL_MANAGER,
    hook: HOOK,
    launcher: '0x75907c3bda491390ad36e277945c6014ce7587e',
  };
}

function buildChain(): { rpc: FakeRpc; blocks: BlockHeader[] } {
  const blocks: BlockHeader[] = [];
  const timestamps: Array<[bigint, bigint]> = [
    [100n, 3600n],
    [101n, 3659n],
    [102n, 3660n],
    [103n, 7190n],
    [104n, 7200n],
    [105n, 7205n],
    [106n, 7209n],
  ];
  let parent = hashOfNumber(99n);
  for (const [number, timestamp] of timestamps) {
    const block = makeBlock(number, timestamp, parent);
    blocks.push(block);
    parent = block.hash;
  }
  const byNumber = new Map(blocks.map((block) => [block.number, block]));
  const rpc = new FakeRpc(CHAIN_ID);
  rpc.setChain(blocks);
  const init = poolInitializedLog({
    poolId: POOL_ID,
    liquidityToken: UASSET,
    currency0: MEMECOIN,
    currency1: UASSET,
    blockNumber: 100n,
    blockHash: byNumber.get(100n)!.hash,
    logIndex: 0,
    hook: HOOK,
  });
  const auth = poolAuthorizedLog({
    poolId: POOL_ID,
    startPriceX96: Q96,
    blockNumber: 100n,
    blockHash: byNumber.get(100n)!.hash,
    logIndex: 1,
    hook: HOOK,
  });
  const UNIT = 10n ** 18n;
  const mkSwap = (
    number: bigint,
    logIndex: number,
    sqrtPriceX96: bigint,
    amount0: bigint,
    amount1: bigint,
  ) =>
    swapLog({
      poolId: POOL_ID,
      blockNumber: number,
      blockHash: byNumber.get(number)!.hash,
      logIndex,
      amount0: amount0 * UNIT,
      amount1: amount1 * UNIT,
      sqrtPriceX96,
      address: POOL_MANAGER,
    });
  rpc.logs = [
    init,
    auth,
    mkSwap(100n, 2, Q96 * 2n, -100n, 100n),
    mkSwap(101n, 0, (Q96 * 3n) / 2n, 50n, -100n),
    mkSwap(103n, 0, Q96, 10n, 50n),
    mkSwap(104n, 0, Q96 * 2n, -30n, 30n),
    mkSwap(105n, 0, Q96 * 3n, -20n, 10n),
    mkSwap(106n, 0, Q96 * 2n, -40n, 20n),
  ];
  return { rpc, blocks };
}

async function seedState(getPool: ReturnType<typeof useDbSuite>): Promise<void> {
  await writeCandleStreamState(getPool(), {
    chainId: CHAIN_ID,
    finalizedBlockNumber: 100n,
    finalizedBlockHash: hashOfNumber(100n),
    finalizedBlockTimestamp: 3600n,
    promotedThroughTs: 3600n,
    overlayStartBlock: 100n,
    overlayStartHash: hashOfNumber(100n),
    registryThroughBlock: 99n,
    registryThroughHash: hashOfNumber(99n),
  });
}

const engineConfig = {
  reconcileMs: 10 * 60_000,
  finalityPollMs: 10 * 60_000,
  logRangeBlocks: 1000n,
  maxPoolsPerFilter: 10,
  wsReconnectMs: 1_000,
  wsReconnectMaxMs: 5_000,
  heartbeatMs: 30_000,
  leasePollMs: 5_000,
  streamMaxSnapshotCandles: 500,
  rpcTimeoutMs: 5_000,
  api: {
    host: '127.0.0.1',
    port: 4182,
    token: 'history-token',
    maxInFlight: 16,
    timeoutMs: 5000,
    trustProxy: false,
    rateLimit: { windowMs: 60_000, globalMax: 1000, perIpMax: 1000 },
  },
  ipc: { socketPath: '/tmp/unused-candle.sock', token: 'ipc-token' },
};

describe.skipIf(!databaseUrl)('candle stream engine + DB', () => {
  const getPool = useDbSuite([
    'candle_pool',
    'candle_stream_state',
    'candle_backfill_checkpoint',
    'verse_candle_1m',
    'verse_candle_1h',
    'service_heartbeat',
    'sync_state',
    'verse_metrics',
    'verse_totals',
    'dirty',
  ]);

  async function seedPromoted(): Promise<{ rpc: FakeRpc; events: unknown[] }> {
    await seedState(getPool);
    const { rpc } = buildChain();
    const events: unknown[] = [];
    const engine = createChainStreamEngine({
      chain: chainConfig(),
      rpc,
      pool: getPool(),
      config: engineConfig,
      resolver,
      disableWs: true,
      epoch: 'test',
      onChange: (event) => {
        events.push(event);
      },
    });
    await engine.start();
    const outcome = await engine.finalizeNow();
    expect(outcome.promoted).toBe(true);
    return { rpc, events };
  }

  it('registers pools, rebuilds tail, promotes finalized minutes, rolls complete hours only and restarts from overlay', async () => {
    await seedState(getPool);
    const { rpc } = buildChain();
    const events: Array<{ kind: string; revision: string }> = [];
    const engine = createChainStreamEngine({
      chain: chainConfig(),
      rpc,
      pool: getPool(),
      config: engineConfig,
      resolver,
      disableWs: true,
      epoch: 'test',
      onChange: (event) => {
        events.push({ kind: event.kind, revision: event.revision });
      },
    });
    await engine.start();
    const status = engine.status();
    expect(status.ready).toBe(true);
    expect(status.registry.registeredPools).toBe(1);
    expect(status.barrierBlock).toBeNull();
    expect(engine.tailBucketsForVerse(42n).map((b) => b.bucketStart)).toEqual([
      3600n,
      7140n,
      7200n,
    ]);
    const pools = await readCandlePools(getPool(), CHAIN_ID, { finalizedOnly: true });
    expect(pools).toHaveLength(0);

    const outcome = await engine.finalizeNow();
    expect(outcome.promoted).toBe(true);
    expect(outcome.promotedThroughTs).toBe(7200n);
    expect(outcome.promotedBuckets).toBe(2);
    expect(outcome.overlayStartBlock).toBe(104n);
    expect(events.some((event) => event.kind === 'promotion')).toBe(true);

    const state = await readCandleStreamState(getPool(), CHAIN_ID);
    expect(state).toMatchObject({
      promotedThroughTs: 7200n,
      overlayStartBlock: 104n,
      overlayStartHash: hashOfNumber(104n),
      finalizedBlockNumber: 106n,
      finalizedBlockTimestamp: 7209n,
    });
    const poolsAfter = await readCandlePools(getPool(), CHAIN_ID, { finalizedOnly: true });
    expect(poolsAfter).toHaveLength(1);
    expect(poolsAfter[0]).toMatchObject({ poolId: POOL_ID, verseId: 42n, finalized: true });

    const minutes = await getPool().query<{ bucket_start: string; version: string }>(
      `SELECT EXTRACT(EPOCH FROM bucket_start)::bigint::text AS bucket_start, '1m' AS version
       FROM verse_candle_1m WHERE chain_id = $1 ORDER BY bucket_start`,
      [CHAIN_ID],
    );
    expect(minutes.rows.map((row) => row.bucket_start)).toEqual(['3600', '7140']);
    const hours = await getPool().query<{
      bucket_start: string;
      open_price: number;
      high_price: number;
      low_price: number;
      close_price: number;
      volume_uasset: string;
    }>(
      `SELECT EXTRACT(EPOCH FROM bucket_start)::bigint::text AS bucket_start,
              open_price, high_price, low_price, close_price, volume_uasset::text AS volume_uasset
       FROM verse_candle_1h WHERE chain_id = $1 ORDER BY bucket_start`,
      [CHAIN_ID],
    );
    expect(hours.rows).toHaveLength(1);
    expect(hours.rows[0]).toMatchObject({
      bucket_start: '3600',
      volume_uasset: (250n * 10n ** 18n).toString(),
    });
    expect(hours.rows[0]!.open_price).toBeCloseTo(1);
    expect(hours.rows[0]!.high_price).toBeCloseTo(4);
    expect(hours.rows[0]!.close_price).toBeCloseTo(1);

    // Tail after promotion keeps only the unfinalized 02:00 bucket.
    expect(engine.tailBucketsForVerse(42n).map((b) => b.bucketStart)).toEqual([7200n]);
    expect(engine.tailBucketsForVerse(42n)[0]!.openPrice).toBeCloseTo(1);
    expect(engine.tailBucketsForVerse(42n)[0]!.closePrice).toBeCloseTo(4);
    await engine.stop();

    // Restart from overlay_start_block=104: pool comes from candle_pool, tail rebuild
    // covers the unfinalized minute and seeds prior close from finalized history.
    const restarted = createChainStreamEngine({
      chain: chainConfig(),
      rpc,
      pool: getPool(),
      config: engineConfig,
      resolver,
      disableWs: true,
      epoch: 'restart',
    });
    await restarted.start();
    expect(restarted.status().registry.registeredPools).toBe(1);
    const tail = restarted.tailBucketsForVerse(42n);
    expect(tail.map((b) => b.bucketStart)).toEqual([7200n]);
    expect(tail[0]!.openPrice).toBeCloseTo(1);
    expect(tail[0]!.volumeUAsset).toBe(60n * 10n ** 18n);
    expect(restarted.revision()).not.toBe(engine.revision());

    // History queries against the same finalized tables and tail.
    const deps = {
      pool: getPool(),
      tailProvider: (_chainId: number, verseId: bigint) =>
        verseId === 42n
          ? {
              buckets: restarted.tailBucketsForVerse(verseId),
              latestSwapTs: restarted.latestSwapTimestamp(),
              head: restarted.head(),
              revision: restarted.revision(),
            }
          : null,
    };
    const oneMin = await queryCandleHistory(deps, {
      chainId: CHAIN_ID,
      verseId: 42n,
      tf: '1m',
      includeProvisional: false,
    });
    expect(oneMin.cacheable).toBe(true);
    expect(oneMin.candles.map((c) => c.v)).toEqual(['200', '50']);
    expect(oneMin.head).toBeUndefined();
    expect(oneMin.provisional).toBe(false);

    const provisional = await queryCandleHistory(deps, {
      chainId: CHAIN_ID,
      verseId: 42n,
      tf: '1m',
      includeProvisional: true,
    });
    expect(provisional.cacheable).toBe(false);
    expect(provisional.provisional).toBe(true);
    expect(provisional.candles.map((c) => c.v)).toEqual(['200', '50', '60']);
    expect(provisional.head).toEqual({ number: 106, hash: hashOfNumber(106n) });

    const oneHour = await queryCandleHistory(deps, {
      chainId: CHAIN_ID,
      verseId: 42n,
      tf: '1h',
      includeProvisional: false,
    });
    expect(oneHour.cacheable).toBe(true);
    expect(oneHour.candles).toHaveLength(1);
    expect(oneHour.candles[0]!.v).toBe('250');

    const oneHourProvisional = await queryCandleHistory(deps, {
      chainId: CHAIN_ID,
      verseId: 42n,
      tf: '1h',
      includeProvisional: true,
    });
    expect(oneHourProvisional.provisional).toBe(true);
    expect(oneHourProvisional.candles.map((c) => c.t)).toEqual([
      '1970-01-01T01:00:00.000Z',
      '1970-01-01T02:00:00.000Z',
    ]);

    const fiveMin = await queryCandleHistory(deps, {
      chainId: CHAIN_ID,
      verseId: 42n,
      tf: '5m',
      includeProvisional: false,
    });
    expect(fiveMin.candles).toHaveLength(2);
    const fourHour = await queryCandleHistory(deps, {
      chainId: CHAIN_ID,
      verseId: 42n,
      tf: '4h',
      includeProvisional: false,
    });
    // The 00:00-04:00 bucket is not fully finalized yet, so finalized-only excludes it.
    expect(fourHour.candles).toHaveLength(0);
    const fourHourProvisional = await queryCandleHistory(deps, {
      chainId: CHAIN_ID,
      verseId: 42n,
      tf: '4h',
      includeProvisional: true,
    });
    expect(fourHourProvisional.provisional).toBe(true);
    expect(fourHourProvisional.candles).toHaveLength(1);
    await restarted.stop();
  });

  it('keeps the revision stable for additive reconciliation and bumps it only on reorg', async () => {
    await seedState(getPool);
    const { rpc, blocks } = buildChain();
    const events: Array<{ kind: string; revision: string }> = [];
    const engine = createChainStreamEngine({
      chain: chainConfig(),
      rpc,
      pool: getPool(),
      config: engineConfig,
      resolver,
      disableWs: true,
      epoch: 'reconcile-test',
      onChange: (event) => {
        events.push({ kind: event.kind, revision: event.revision });
      },
    });
    await engine.start();
    events.length = 0;
    const before = engine.revision();

    const b107 = makeBlock(107n, 7210n, blocks[blocks.length - 1]!.hash);
    rpc.setChain([...blocks, b107]);
    rpc.logs.push(
      swapLog({
        poolId: POOL_ID,
        blockNumber: 107n,
        blockHash: b107.hash,
        logIndex: 0,
        amount0: -10n * 10n ** 18n,
        amount1: 10n * 10n ** 18n,
        sqrtPriceX96: Q96 * 2n,
        address: POOL_MANAGER,
      }),
    );
    const additive = await engine.reconcileNow();
    expect(additive.reorg).toBeNull();
    expect(additive.addedSwaps).toBe(1);
    expect(additive.bucketsChanged).toBe(true);
    expect(engine.revision()).toBe(before);
    expect(events.at(-1)).toEqual({ kind: 'reconcile', revision: before });

    const fork107 = makeBlock(107n, 7211n, blocks[blocks.length - 1]!.hash, hashOfNumber(107n, 7));
    rpc.setChain([...blocks, fork107]);
    rpc.logs = rpc.logs.filter((log) => log.blockNumber !== 107n);
    rpc.logs.push(
      swapLog({
        poolId: POOL_ID,
        blockNumber: 107n,
        blockHash: fork107.hash,
        logIndex: 0,
        amount0: -20n * 10n ** 18n,
        amount1: 20n * 10n ** 18n,
        sqrtPriceX96: (Q96 * 5n) / 2n,
        address: POOL_MANAGER,
      }),
    );
    const reorg = await engine.reconcileNow();
    expect(reorg.reorg).toBe(106n);
    expect(engine.revision()).not.toBe(before);
    expect(events.at(-1)).toEqual({ kind: 'reorg', revision: engine.revision() });
    await engine.stop();
  });

  it('serializes public handleWsLog through one queue boundary without deadlock', async () => {
    await seedState(getPool);
    const { rpc } = buildChain();
    const engine = createChainStreamEngine({
      chain: chainConfig(),
      rpc,
      pool: getPool(),
      config: engineConfig,
      resolver,
      disableWs: true,
      epoch: 'ws-log-entry',
    });
    await engine.start();
    const unknownLog = { ...rpc.logs[0]!, topics: [`0x${'f'.repeat(64)}`] };
    const outcome = await Promise.race([
      engine.handleWsLog(unknownLog).then(() => 'resolved' as const),
      new Promise<'timeout'>((resolve) => setTimeout(() => resolve('timeout'), 500)),
    ]);
    expect(outcome).toBe('resolved');
    await expect(engine.reconcileNow()).resolves.toBeDefined();
    await engine.stop();
  });

  it('fails closed instead of promoting the full tail when the capped header is unavailable', async () => {
    await seedState(getPool);
    const { rpc } = buildChain();
    const originalGetHeader = rpc.getBlockHeader.bind(rpc);
    let failBlock: bigint | null = null;
    rpc.getBlockHeader = async (block) => {
      if (failBlock !== null && block === failBlock) {
        throw new Error('injected capped header outage');
      }
      return originalGetHeader(block);
    };
    const engine = createChainStreamEngine({
      chain: {
        ...chainConfig(),
        finality: { ...chainConfig().finality, maxTailBlocks: 4n },
      },
      rpc,
      pool: getPool(),
      config: engineConfig,
      resolver,
      disableWs: true,
      epoch: 'capped-header-failure',
    });
    await engine.start();
    failBlock = 103n;
    const outcome = await engine.finalizeNow();
    expect(outcome.promoted).toBe(false);
    expect(engine.status().promotedThroughTs).toBe(3600n);
    expect(engine.status().lastFinalizeError).toContain('injected capped header outage');
    expect(engine.status().ready).toBe(false);
    await engine.stop();
  });

  it('advances one minute at a time when maxTailBlocks is smaller than one minute', async () => {
    await seedState(getPool);
    const { rpc } = buildChain();
    const engine = createChainStreamEngine({
      chain: {
        ...chainConfig(),
        finality: { ...chainConfig().finality, maxTailBlocks: 1n },
      },
      rpc,
      pool: getPool(),
      config: engineConfig,
      resolver,
      disableWs: true,
      epoch: 'sub-minute-tail-cap',
    });
    await engine.start();
    const outcome = await engine.finalizeNow();
    expect(outcome.promoted).toBe(true);
    expect(outcome.promotedThroughTs).toBe(3660n);
    expect(engine.status().tailExceeded).toBe(true);
    await engine.stop();
  });

  it('reports runtime failure and tail cap through ready/reason and recovers in bounded chunks', async () => {
    await seedState(getPool);
    const { rpc } = buildChain();
    const engine = createChainStreamEngine({
      chain: {
        ...chainConfig(),
        finality: { ...chainConfig().finality, maxTailBlocks: 4n },
      },
      rpc,
      pool: getPool(),
      config: engineConfig,
      resolver,
      disableWs: true,
      epoch: 'tail-cap',
    });
    await engine.start();
    expect(engine.status().tailExceeded).toBe(true);
    expect(engine.status().ready).toBe(false);
    expect(engine.status().reason).toContain('tail');

    rpc.failLogsFromBlock = 100n;
    await expect(engine.reconcileNow()).rejects.toThrow(/injected RPC outage/);
    expect(engine.status().ready).toBe(false);
    expect(engine.status().lastReconcileError).toContain('injected RPC outage');
    rpc.failLogsFromBlock = null;
    await engine.reconcileNow();
    expect(engine.status().lastReconcileError).toBeNull();

    const first = await engine.finalizeNow();
    expect(first.promoted).toBe(true);
    expect(first.promotedThroughTs).toBe(7140n);
    const second = await engine.finalizeNow();
    expect(second.promoted).toBe(true);
    expect(second.promotedThroughTs).toBe(7200n);
    expect(engine.status().tailExceeded).toBe(false);
    expect(engine.status().ready).toBe(true);
    await engine.stop();
  });

  it('stops promotion at a metadata barrier and never writes the incomplete hour', async () => {
    await seedState(getPool);
    const { rpc } = buildChain();
    // Add an initialized event without its authorization event at block 105.
    const b105 = rpc.blocks.get(105n)!;
    rpc.logs.push(
      poolInitializedLog({
        poolId: `0x${'b'.repeat(64)}`,
        liquidityToken: UASSET,
        currency0: `0x${'3'.repeat(40)}`,
        currency1: UASSET,
        blockNumber: 105n,
        blockHash: b105.hash,
        logIndex: 5,
        hook: HOOK,
      }),
    );
    const engine = createChainStreamEngine({
      chain: chainConfig(),
      rpc,
      pool: getPool(),
      config: engineConfig,
      resolver,
      disableWs: true,
      epoch: 'barrier',
    });
    await engine.start();
    expect(engine.status().barrierBlock).toBe(105n);
    const outcome = await engine.finalizeNow();
    expect(outcome.promoted).toBe(true);
    expect(outcome.promotedThroughTs).toBe(7200n);
    expect(engine.status().promotedThroughTs).toBe(7200n);
    const hours = await getPool().query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_candle_1h WHERE chain_id = $1',
      [CHAIN_ID],
    );
    expect(hours.rows[0]?.count).toBe('1');
    await engine.stop();
  });

  it('backfills via dry-run budget/checkpoint and cutover repairs the trailing tail atomically', async () => {
    const budget = estimateBackfillBudget({
      chainId: CHAIN_ID,
      fromBlock: 1n,
      toBlock: 1000n,
      poolCount: 12,
      logRangeBlocks: 500n,
      maxPoolsPerFilter: 10,
      blockTimeSeconds: 2,
    });
    expect(budget.blocks).toBe(1000);
    expect(budget.getLogsCalls).toBe(6);
    expect(budget.estimatedHours).toBeCloseTo(0.56, 2);

    const { rpc } = buildChain();
    const dry = await runBackfill(
      {
        pool: getPool(),
        chain: chainConfig(),
        workerConfig: engineConfig,
        rpc,
        resolver,
      },
      { fromBlock: 100n, toBlock: 106n, dryRun: true, confirmBudget: false },
    );
    expect(dry.dryRun).toBe(true);
    expect(dry.budget.blocks).toBe(7);
    await expect(
      runBackfill(
        {
          pool: getPool(),
          chain: chainConfig(),
          workerConfig: engineConfig,
          rpc,
          resolver,
        },
        { fromBlock: 100n, toBlock: 106n, dryRun: false, confirmBudget: false },
      ),
    ).rejects.toBeInstanceOf(BackfillBudgetError);

    const lease = await acquireChainLeaseClient(getPool(), [CHAIN_ID]);
    await expect(acquireChainLeaseClient(getPool(), [CHAIN_ID])).rejects.toThrow(/lease/);
    await lease.release();

    const backfilled = await runBackfill(
      {
        pool: getPool(),
        chain: chainConfig(),
        workerConfig: engineConfig,
        rpc,
        resolver,
      },
      { fromBlock: 100n, toBlock: 106n, dryRun: false, confirmBudget: true },
    );
    expect(backfilled.dryRun).toBe(false);
    expect(backfilled.hourBucketsWritten).toBe(1);
    expect(backfilled.minuteBucketsWritten).toBeGreaterThanOrEqual(2);
    const checkpoint = await getPool().query<{ checkpoint_block: string }>(
      'SELECT checkpoint_block::text AS checkpoint_block FROM candle_backfill_checkpoint WHERE chain_id = $1',
      [CHAIN_ID],
    );
    expect(checkpoint.rows[0]?.checkpoint_block).toBe('106');

    // Seed stale rows before cutover.
    await getPool().query(
      `INSERT INTO verse_candle_1m (
         chain_id, verse_id, bucket_start, open_price, high_price, low_price, close_price,
         volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
       ) VALUES
       ($1, 42, TIMESTAMPTZ 'epoch' + 7200 * INTERVAL '1 second', 1, 1, 1, 1, 1, 18, 1, 1, 1),
       ($1, 42, TIMESTAMPTZ 'epoch' + 7140 * INTERVAL '1 second', 9, 9, 9, 9, 9, 18, 1, 1, 1)
       ON CONFLICT (chain_id, verse_id, bucket_start) DO UPDATE
       SET open_price = EXCLUDED.open_price, close_price = EXCLUDED.close_price`,
      [CHAIN_ID],
    );
    await getPool().query(
      `INSERT INTO verse_candle_1h (
         chain_id, verse_id, bucket_start, open_price, high_price, low_price, close_price,
         volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
       ) VALUES ($1, 42, TIMESTAMPTZ 'epoch' + 7200 * INTERVAL '1 second', 1, 1, 1, 1, 1, 18, 1, 1, 1)
       ON CONFLICT (chain_id, verse_id, bucket_start) DO UPDATE
       SET open_price = EXCLUDED.open_price, close_price = EXCLUDED.close_price`,
      [CHAIN_ID],
    );
    const cut = await runCutover(
      {
        pool: getPool(),
        chains: [chainConfig()],
        workerConfig: engineConfig,
        rpcFactory: () => rpc,
        resolverFactory: () => resolver,
      },
      { chainIds: [CHAIN_ID], cutoverBlock: 106n },
    );
    expect(cut).toHaveLength(1);
    expect(cut[0]).toMatchObject({
      cutoverBlock: 106,
      promotedThroughTs: 7200,
      overlayStartBlock: 104,
      pools: 1,
    });
    const state = await readCandleStreamState(getPool(), CHAIN_ID);
    expect(state).toMatchObject({
      finalizedBlockNumber: 106n,
      promotedThroughTs: 7200n,
      overlayStartBlock: 104n,
      registryThroughBlock: 106n,
    });
    const remainingMinute7200 = await getPool().query<{ count: string }>(
      `SELECT count(*)::text AS count FROM verse_candle_1m
       WHERE chain_id = $1 AND bucket_start >= TIMESTAMPTZ 'epoch' + 7200 * INTERVAL '1 second'`,
      [CHAIN_ID],
    );
    expect(remainingMinute7200.rows[0]?.count).toBe('0');
    const staleHour = await getPool().query<{ count: string }>(
      `SELECT count(*)::text AS count FROM verse_candle_1h
       WHERE chain_id = $1 AND bucket_start = TIMESTAMPTZ 'epoch' + 7200 * INTERVAL '1 second'`,
      [CHAIN_ID],
    );
    expect(staleHour.rows[0]?.count).toBe('0');

    // Health reports candle readiness independently from the indexer probe.
    await beatHeartbeat(getPool(), {
      id: INDEXER_READINESS_ID,
      note: JSON.stringify({ ready: false, reason: 'subgraph down', chainId: CHAIN_ID }),
    });
    await beatHeartbeat(getPool(), {
      id: CANDLE_WORKER_HEARTBEAT_ID,
      note: JSON.stringify({
        ready: true,
        reason: null,
        chains: [
          {
            chainId: CHAIN_ID,
            leaseHeld: true,
            ready: true,
            reason: null,
            promotedThroughTs: '7200',
            overlayStartBlock: '104',
            tailBlocks: '1',
            maxTailBlocks: '100',
            wsConnected: false,
            rpcRequests: 3,
            rpcGetLogsCalls: 1,
          },
        ],
        stream: { connections: 2, activeTopics: 1 },
        checkedAt: new Date().toISOString(),
      }),
    });
    const report = await health({
      pool: getPool(),
      config: { chains: [CHAIN_ID] },
      includeDataQuality: false,
    });
    expect(report.indexer.ready).toBe(false);
    expect(report.candle.ready).toBe(true);
    expect(report.candle.stream).toEqual({ connections: 2, activeTopics: 1 });
    expect(report.ok).toBe(false);
  });

  it('resumes backfill from the last committed window checkpoint after an RPC outage', async () => {
    const blocks: BlockHeader[] = [];
    const timestamps: Array<[bigint, bigint]> = [
      [100n, 3600n],
      [101n, 3659n],
      [102n, 7200n],
      [103n, 7259n],
      [104n, 10800n],
      [105n, 10805n],
    ];
    let parent = hashOfNumber(99n);
    for (const [number, timestamp] of timestamps) {
      const block = makeBlock(number, timestamp, parent);
      blocks.push(block);
      parent = block.hash;
    }
    const byNumber = new Map(blocks.map((block) => [block.number, block]));
    const rpc = new FakeRpc(CHAIN_ID);
    rpc.setChain(blocks);
    const UNIT = 10n ** 18n;
    const mkSwap = (number: bigint, sqrtPriceX96: bigint, amount1: bigint) =>
      swapLog({
        poolId: POOL_ID,
        blockNumber: number,
        blockHash: byNumber.get(number)!.hash,
        logIndex: 0,
        amount0: -10n * UNIT,
        amount1: amount1 * UNIT,
        sqrtPriceX96,
        address: POOL_MANAGER,
      });
    rpc.logs = [
      poolInitializedLog({
        poolId: POOL_ID,
        liquidityToken: UASSET,
        currency0: MEMECOIN,
        currency1: UASSET,
        blockNumber: 100n,
        blockHash: byNumber.get(100n)!.hash,
        logIndex: 0,
        hook: HOOK,
      }),
      poolAuthorizedLog({
        poolId: POOL_ID,
        startPriceX96: Q96,
        blockNumber: 100n,
        blockHash: byNumber.get(100n)!.hash,
        logIndex: 1,
        hook: HOOK,
      }),
      mkSwap(101n, Q96 * 2n, 10n),
      mkSwap(103n, Q96 * 3n, 20n),
      mkSwap(105n, Q96 * 2n, 5n),
    ];
    rpc.failLogsFromBlock = 102n;
    await expect(
      runBackfill(
        {
          pool: getPool(),
          chain: chainConfig(),
          workerConfig: engineConfig,
          rpc,
          resolver,
        },
        { fromBlock: 100n, toBlock: 105n, dryRun: false, confirmBudget: true },
      ),
    ).rejects.toThrow(/injected RPC outage/);
    const partial = await getPool().query<{ checkpoint_block: string }>(
      'SELECT checkpoint_block::text AS checkpoint_block FROM candle_backfill_checkpoint WHERE chain_id = $1',
      [CHAIN_ID],
    );
    expect(partial.rows[0]?.checkpoint_block).toBe('101');
    const partialHours = await getPool().query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_candle_1h WHERE chain_id = $1',
      [CHAIN_ID],
    );
    expect(partialHours.rows[0]?.count).toBe('1');

    rpc.failLogsFromBlock = null;
    const resumed = await runBackfill(
      {
        pool: getPool(),
        chain: chainConfig(),
        workerConfig: engineConfig,
        rpc,
        resolver,
      },
      { dryRun: false, confirmBudget: true },
    );
    expect(resumed.checkpointBlock).toBe(105);
    const hours = await getPool().query<{ bucket_start: string }>(
      `SELECT EXTRACT(EPOCH FROM bucket_start)::bigint::text AS bucket_start
       FROM verse_candle_1h WHERE chain_id = $1 ORDER BY bucket_start`,
      [CHAIN_ID],
    );
    expect(hours.rows.map((row) => row.bucket_start)).toEqual(['3600', '7200']);
    const minutes = await getPool().query<{ bucket_start: string }>(
      `SELECT EXTRACT(EPOCH FROM bucket_start)::bigint::text AS bucket_start
       FROM verse_candle_1m WHERE chain_id = $1 ORDER BY bucket_start`,
      [CHAIN_ID],
    );
    expect(minutes.rows.map((row) => row.bucket_start)).toEqual(['3600', '7200']);
    const finalCheckpoint = await getPool().query<{ checkpoint_block: string }>(
      'SELECT checkpoint_block::text AS checkpoint_block FROM candle_backfill_checkpoint WHERE chain_id = $1',
      [CHAIN_ID],
    );
    expect(finalCheckpoint.rows[0]?.checkpoint_block).toBe('105');
  });

  it('resumes a mid-hour checkpoint from the hour start and rolls up the completed hour', async () => {
    const blocks: BlockHeader[] = [];
    const timestamps: Array<[bigint, bigint]> = [
      [100n, 3600n],
      [101n, 3610n],
      [102n, 3630n],
      [103n, 3650n],
      [104n, 7200n],
    ];
    let parent = hashOfNumber(99n);
    for (const [number, timestamp] of timestamps) {
      const block = makeBlock(number, timestamp, parent);
      blocks.push(block);
      parent = block.hash;
    }
    const byNumber = new Map(blocks.map((block) => [block.number, block]));
    const rpc = new FakeRpc(CHAIN_ID);
    rpc.setChain(blocks);
    const UNIT = 10n ** 18n;
    const mkSwap = (number: bigint, sqrtPriceX96: bigint, amount1: bigint) =>
      swapLog({
        poolId: POOL_ID,
        blockNumber: number,
        blockHash: byNumber.get(number)!.hash,
        logIndex: 0,
        amount0: -10n * UNIT,
        amount1: amount1 * UNIT,
        sqrtPriceX96,
        address: POOL_MANAGER,
      });
    rpc.logs = [
      poolInitializedLog({
        poolId: POOL_ID,
        liquidityToken: UASSET,
        currency0: MEMECOIN,
        currency1: UASSET,
        blockNumber: 100n,
        blockHash: byNumber.get(100n)!.hash,
        logIndex: 0,
        hook: HOOK,
      }),
      poolAuthorizedLog({
        poolId: POOL_ID,
        startPriceX96: Q96,
        blockNumber: 100n,
        blockHash: byNumber.get(100n)!.hash,
        logIndex: 1,
        hook: HOOK,
      }),
      mkSwap(101n, Q96 * 2n, 1n),
      mkSwap(102n, Q96 * 3n, 2n),
      mkSwap(103n, Q96 * 2n, 3n),
    ];
    await runBackfill(
      {
        pool: getPool(),
        chain: chainConfig(),
        workerConfig: engineConfig,
        rpc,
        resolver,
      },
      { fromBlock: 100n, toBlock: 103n, dryRun: false, confirmBudget: true },
    );
    const firstHours = await getPool().query<{ count: string }>(
      'SELECT count(*)::text AS count FROM verse_candle_1h WHERE chain_id = $1',
      [CHAIN_ID],
    );
    expect(firstHours.rows[0]?.count).toBe('0');

    const resumed = await runBackfill(
      {
        pool: getPool(),
        chain: chainConfig(),
        workerConfig: engineConfig,
        rpc,
        resolver,
      },
      { toBlock: 104n, dryRun: false, confirmBudget: true },
    );
    expect(resumed.checkpointBlock).toBe(104);
    const hours = await getPool().query<{ bucket_start: string; volume_uasset: string }>(
      `SELECT EXTRACT(EPOCH FROM bucket_start)::bigint::text AS bucket_start,
              volume_uasset::text AS volume_uasset
       FROM verse_candle_1h WHERE chain_id = $1 ORDER BY bucket_start`,
      [CHAIN_ID],
    );
    expect(hours.rows).toEqual([{ bucket_start: '3600', volume_uasset: (6n * UNIT).toString() }]);
    const minutes = await getPool().query<{ bucket_start: string; volume_uasset: string }>(
      `SELECT EXTRACT(EPOCH FROM bucket_start)::bigint::text AS bucket_start,
              volume_uasset::text AS volume_uasset
       FROM verse_candle_1m WHERE chain_id = $1 ORDER BY bucket_start`,
      [CHAIN_ID],
    );
    expect(minutes.rows).toEqual([{ bucket_start: '3600', volume_uasset: (6n * UNIT).toString() }]);
  });

  it('standby worker waits on the chain lease and takes over after the active worker stops', async () => {
    await seedState(getPool);
    const { rpc } = buildChain();
    const dir = mkdtempSync(join(tmpdir(), 'candle-worker-'));
    const workerConfig = {
      ...engineConfig,
      api: { ...engineConfig.api, port: 0 },
      ipc: { socketPath: join(dir, 'ipc.sock'), token: 'ipc-token' },
      leasePollMs: 100,
      heartbeatMs: 60_000,
      reconcileMs: 600_000,
      finalityPollMs: 600_000,
    };
    const makeWorker = (epoch: string) =>
      createCandleWorker({
        config: workerConfig,
        chains: [chainConfig()],
        pool: getPool(),
        databaseUrl,
        createRpc: () => rpc,
        resolverFactory: () => resolver,
        disableWs: true,
        epoch,
      });
    const active = makeWorker('active');
    const standby = makeWorker('standby');
    try {
      const activeStatus = await active.start();
      expect(activeStatus.activeChains).toEqual([CHAIN_ID]);
      expect(activeStatus.chains[0]?.ready).toBe(true);
      const standbyStatus = await standby.start();
      expect(standbyStatus.standby).toBe(true);
      expect(standbyStatus.activeChains).toEqual([]);
      await active.stop();
      let tookOver = false;
      for (let attempt = 0; attempt < 100; attempt += 1) {
        await new Promise((resolve) => setTimeout(resolve, 50));
        const status = standby.status();
        if (status.activeChains.includes(CHAIN_ID) && status.chains[0]?.ready === true) {
          tookOver = true;
          break;
        }
      }
      expect(tookOver).toBe(true);
      const after = standby.status();
      expect(after.standby).toBe(false);
      expect(after.chains[0]?.leaseHeld).toBe(true);
    } finally {
      await active.stop().catch(() => {});
      await standby.stop().catch(() => {});
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('waits for an in-flight lease poll that is starting servers before stopping', async () => {
    await seedState(getPool);
    const { rpc } = buildChain();
    const dir = mkdtempSync(join(tmpdir(), 'candle-stop-race-'));
    let locked = false;
    const fakeClient = {
      on: () => {},
      removeAllListeners: () => {},
      connect: async () => {},
      end: async () => {},
      query: async (sql: string) => {
        if (sql.includes('pg_try_advisory_lock')) return { rows: [{ locked }] };
        if (sql.includes('pg_advisory_unlock')) return { rows: [{}] };
        return { rows: [] };
      },
    };
    let markEntered!: () => void;
    const entered = new Promise<void>((resolve) => {
      markEntered = resolve;
    });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let historyClosed = false;
    const worker = createCandleWorker({
      config: {
        ...engineConfig,
        api: { ...engineConfig.api, port: 0 },
        ipc: { socketPath: join(dir, 'ipc.sock'), token: 'ipc-token' },
        leasePollMs: 20,
        heartbeatMs: 60_000,
        reconcileMs: 600_000,
        finalityPollMs: 600_000,
      },
      chains: [chainConfig()],
      pool: getPool(),
      createRpc: () => rpc,
      resolverFactory: () => resolver,
      createLockClient: () => fakeClient as unknown as Client,
      createHistoryServer: (historyDeps) => {
        const real = createCandleHistoryServer(historyDeps);
        return {
          start: async (port, host) => {
            markEntered();
            await gate;
            return real.start(port, host);
          },
          close: async () => {
            historyClosed = true;
            await real.close();
          },
          forceClose: () => real.forceClose(),
          address: () => real.address(),
        };
      },
      disableWs: true,
      epoch: 'stop-race',
    });
    try {
      const initial = await worker.start();
      expect(initial.standby).toBe(true);
      locked = true;
      await Promise.race([
        entered,
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error('lease poll did not reach servers')), 1_000),
        ),
      ]);
      const stopping = worker.stop();
      await new Promise((resolve) => setTimeout(resolve, 20));
      release();
      await stopping;
      expect(worker.status().activeChains).toEqual([]);
      expect(worker.status().ipcConnected).toBe(false);
      expect(worker.status().chains[0]?.leaseHeld).toBe(false);
      expect(historyClosed).toBe(true);
    } finally {
      await worker.stop().catch(() => {});
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('cancels an in-flight start when stop races it and cleans the lock client', async () => {
    await seedState(getPool);
    const { rpc } = buildChain();
    const dir = mkdtempSync(join(tmpdir(), 'candle-start-stop-race-'));
    let markConnectEntered!: () => void;
    const connectEntered = new Promise<void>((resolve) => {
      markConnectEntered = resolve;
    });
    let releaseConnect!: () => void;
    const connectGate = new Promise<void>((resolve) => {
      releaseConnect = resolve;
    });
    let endCalls = 0;
    const fakeClient = {
      on: () => {},
      removeAllListeners: () => {},
      connect: async () => {
        markConnectEntered();
        await connectGate;
      },
      end: async () => {
        endCalls += 1;
      },
      query: async () => ({ rows: [{ locked: true }] }),
    };
    const worker = createCandleWorker({
      config: {
        ...engineConfig,
        api: { ...engineConfig.api, port: 0 },
        ipc: { socketPath: join(dir, 'ipc.sock'), token: 'ipc-token' },
        leasePollMs: 60_000,
        heartbeatMs: 60_000,
        reconcileMs: 600_000,
        finalityPollMs: 600_000,
      },
      chains: [chainConfig()],
      pool: getPool(),
      createRpc: () => rpc,
      resolverFactory: () => resolver,
      createLockClient: () => fakeClient as unknown as Client,
      disableWs: true,
      epoch: 'start-stop-race',
    });
    try {
      const starting = worker.start();
      await connectEntered;
      const stopping = worker.stop();
      releaseConnect();
      const [startStatus] = await Promise.all([starting, stopping]);
      expect(startStatus.started).toBe(false);
      expect(worker.status().started).toBe(false);
      expect(worker.status().activeChains).toEqual([]);
      expect(worker.status().ipcConnected).toBe(false);
      expect(endCalls).toBe(1);
    } finally {
      await worker.stop().catch(() => {});
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('keeps finalized history readable without a tail engine while provisional reads require it', async () => {
    await seedPromoted();
    const config = {
      ...engineConfig.api,
      port: 0,
      token: 'history-token',
      rateLimit: { windowMs: 60_000, globalMax: 1000, perIpMax: 1000 },
    };
    const server = createCandleHistoryServer({
      pool: getPool(),
      config,
      allowedChainIds: [CHAIN_ID],
      isChainActive: () => true,
      canServeProvisional: () => false,
    });
    const port = await server.start(0, '127.0.0.1');
    const base = `http://127.0.0.1:${port}/v1/candles/history?chainId=${CHAIN_ID}&verseId=42&tf=1m`;
    const auth = { authorization: 'Bearer history-token' };
    const finalized = await fetch(base, { headers: auth });
    expect(finalized.status).toBe(200);
    const provisional = await fetch(`${base}&includeProvisional=1`, { headers: auth });
    expect(provisional.status).toBe(503);
    await server.close();
  });

  it('serves the private history API with auth, validation, cache headers and route isolation', async () => {
    await seedPromoted();
    const historyConfig = {
      ...engineConfig.api,
      port: 4182,
      token: 'history-token',
      rateLimit: { windowMs: 60_000, globalMax: 1000, perIpMax: 1000 },
    };
    const server = createCandleHistoryServer({
      pool: getPool(),
      config: historyConfig,
      allowedChainIds: [CHAIN_ID],
      isChainActive: () => true,
    });
    const port = await server.start(0, '127.0.0.1');
    const base = `http://127.0.0.1:${port}/v1/candles/history?chainId=${CHAIN_ID}&verseId=42&tf=1m`;
    const unauthorized = await fetch(base);
    expect(unauthorized.status).toBe(401);
    const wrong = await fetch(base, { headers: { authorization: 'Bearer wrong' } });
    expect(wrong.status).toBe(401);
    const ok = await fetch(base, { headers: { authorization: 'Bearer history-token' } });
    expect(ok.status).toBe(200);
    expect(ok.headers.get('cache-control')).toContain('public');
    expect(ok.headers.get('cache-control')).toContain('s-maxage=60');
    const body = (await ok.json()) as {
      cacheable: boolean;
      provisional: boolean;
      candles: Array<{ v: string }>;
    };
    expect(body.cacheable).toBe(true);
    expect(body.candles.map((c) => c.v)).toEqual(['200', '50']);

    const provisional = await fetch(`${base}&includeProvisional=1`, {
      headers: { authorization: 'Bearer history-token' },
    });
    expect(provisional.status).toBe(200);
    expect(provisional.headers.get('cache-control')).toBe('no-store');

    const badQuery = await fetch(`${base}&extra=1`, {
      headers: { authorization: 'Bearer history-token' },
    });
    expect(badQuery.status).toBe(400);
    const badVerse = await fetch(
      `http://127.0.0.1:${port}/v1/candles/history?chainId=${CHAIN_ID}&verseId=0x12&tf=1m`,
      { headers: { authorization: 'Bearer history-token' } },
    );
    expect(badVerse.status).toBe(400);
    const streamOnPrivate = await fetch(
      `http://127.0.0.1:${port}/v1/candles/stream?chainId=${CHAIN_ID}&verseId=42&tf=1m`,
      { headers: { authorization: 'Bearer history-token' } },
    );
    expect(streamOnPrivate.status).toBe(404);
    const inactive = createCandleHistoryServer({
      pool: getPool(),
      config: historyConfig,
      allowedChainIds: [CHAIN_ID],
      isChainActive: () => false,
    });
    await expect(inactive.start(port, '127.0.0.1')).rejects.toThrow();
    await server.close();

    const proxyConfig = {
      ...historyConfig,
      port: 0,
      trustProxy: true,
      rateLimit: { windowMs: 60_000, globalMax: 100, perIpMax: 1 },
    };
    const proxied = createCandleHistoryServer({
      pool: getPool(),
      config: proxyConfig,
      allowedChainIds: [CHAIN_ID],
      isChainActive: () => true,
    });
    const proxyPort = await proxied.start(0, '127.0.0.1');
    const proxyUrl = `http://127.0.0.1:${proxyPort}/v1/candles/history?chainId=${CHAIN_ID}&verseId=42&tf=1m`;
    const auth = { authorization: 'Bearer history-token' };
    const first = await fetch(proxyUrl, {
      headers: { ...auth, 'x-forwarded-for': '203.0.113.10' },
    });
    expect(first.status).toBe(200);
    const second = await fetch(proxyUrl, {
      headers: { ...auth, 'x-forwarded-for': '203.0.113.10' },
    });
    expect(second.status).toBe(429);
    expect(second.headers.get('retry-after')).toMatch(/^[1-9][0-9]*$/);
    const other = await fetch(proxyUrl, {
      headers: { ...auth, 'x-forwarded-for': '203.0.113.11' },
    });
    expect(other.status).toBe(200);
    await proxied.close();

    // Explicit empty token is rejected before comparing.
    expect(() =>
      createCandleHistoryServer({
        pool: getPool(),
        config: { ...historyConfig, token: '' },
        allowedChainIds: [CHAIN_ID],
      }),
    ).toThrow(/token/i);
  });
});

void ZERO_ADDRESS;
void afterAll;
void beforeAll;

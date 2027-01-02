import type { Client, Pool, PoolClient, QueryResult, QueryResultRow } from 'pg';

import { queryWithRetry } from '../db.ts';
import {
  readPreviousClosePrices,
  rollupHourCandles,
  upsertMinuteCandles,
  type CandleDb,
  type HourRollupTarget,
} from './rows.ts';
import type {
  CandleBackfillCheckpoint,
  CandleBucketRow,
  CandlePoolRecord,
  CandleStreamState,
} from './types.ts';

export type CandleStoreDb = Pool | PoolClient | Client;

function isPool(db: CandleStoreDb): db is Pool {
  return 'connect' in db && typeof db.connect === 'function' && !('release' in db);
}

function query<Row extends QueryResultRow = QueryResultRow>(
  db: CandleStoreDb,
  sql: string,
  params: readonly unknown[],
): Promise<QueryResult<Row>> {
  if (isPool(db)) return queryWithRetry<Row>(db, sql, params);
  return db.query<Row>(sql, params as unknown[]);
}

type PoolRow = {
  chain_id: number;
  pool_id: string;
  verse_id: string;
  currency0: string;
  currency1: string;
  u_asset: string;
  start_price_x96: string;
  memecoin_decimals: number;
  u_asset_decimals: number;
  init_block_number: string;
  init_block_hash: string;
  finalized: boolean;
};

export async function readCandlePools(
  db: CandleStoreDb,
  chainId: number,
  options: { finalizedOnly?: boolean } = {},
): Promise<CandlePoolRecord[]> {
  const { rows } = await query<PoolRow>(
    db,
    `SELECT chain_id, pool_id, verse_id::text AS verse_id, currency0, currency1,
            u_asset, start_price_x96::text AS start_price_x96,
            memecoin_decimals, u_asset_decimals,
            init_block_number::text AS init_block_number, init_block_hash, finalized
     FROM candle_pool
     WHERE chain_id = $1 ${options.finalizedOnly === true ? 'AND finalized' : ''}
     ORDER BY init_block_number ASC, pool_id ASC`,
    [chainId],
  );
  return rows.map((row) => {
    const uAsset = row.u_asset.toLowerCase();
    const currency0 = row.currency0.toLowerCase();
    const currency1 = row.currency1.toLowerCase();
    return {
      chainId: row.chain_id,
      poolId: row.pool_id.toLowerCase(),
      verseId: BigInt(row.verse_id),
      currency0,
      currency1,
      uAsset,
      memecoin: currency0 === uAsset ? currency1 : currency0,
      startPriceX96: BigInt(row.start_price_x96),
      memecoinDecimals: row.memecoin_decimals,
      uAssetDecimals: row.u_asset_decimals,
      initBlockNumber: BigInt(row.init_block_number),
      initBlockHash: row.init_block_hash.toLowerCase(),
      finalized: row.finalized,
    };
  });
}

export async function upsertCandlePools(
  db: CandleStoreDb,
  records: readonly CandlePoolRecord[],
): Promise<number> {
  let written = 0;
  for (const record of records) {
    const res = await query(
      db,
      `INSERT INTO candle_pool (
         chain_id, pool_id, verse_id, currency0, currency1, u_asset,
         start_price_x96, memecoin_decimals, u_asset_decimals,
         init_block_number, init_block_hash, finalized, updated_at
       )
       VALUES (
         $1, $2, $3::numeric, $4, $5, $6,
         $7::numeric, $8, $9,
         $10::bigint, $11, $12, now()
       )
       ON CONFLICT (chain_id, pool_id) DO UPDATE
       SET verse_id = EXCLUDED.verse_id,
           currency0 = EXCLUDED.currency0,
           currency1 = EXCLUDED.currency1,
           u_asset = EXCLUDED.u_asset,
           start_price_x96 = EXCLUDED.start_price_x96,
           memecoin_decimals = EXCLUDED.memecoin_decimals,
           u_asset_decimals = EXCLUDED.u_asset_decimals,
           init_block_number = EXCLUDED.init_block_number,
           init_block_hash = EXCLUDED.init_block_hash,
           finalized = candle_pool.finalized OR EXCLUDED.finalized,
           updated_at = now()`,
      [
        record.chainId,
        record.poolId.toLowerCase(),
        record.verseId.toString(),
        record.currency0.toLowerCase(),
        record.currency1.toLowerCase(),
        record.uAsset.toLowerCase(),
        record.startPriceX96.toString(),
        record.memecoinDecimals,
        record.uAssetDecimals,
        record.initBlockNumber.toString(),
        record.initBlockHash.toLowerCase(),
        record.finalized,
      ],
    );
    written += res.rowCount ?? 0;
  }
  return written;
}

type StateRow = {
  chain_id: number;
  finalized_block_number: string;
  finalized_block_hash: string;
  finalized_block_timestamp: string;
  promoted_through_ts: string;
  overlay_start_block: string;
  overlay_start_hash: string;
  registry_through_block: string;
  registry_through_hash: string;
};

export async function readCandleStreamState(
  db: CandleStoreDb,
  chainId: number,
): Promise<CandleStreamState | null> {
  const { rows } = await query<StateRow>(
    db,
    `SELECT chain_id,
            finalized_block_number::text AS finalized_block_number,
            finalized_block_hash,
            finalized_block_timestamp::text AS finalized_block_timestamp,
            promoted_through_ts::text AS promoted_through_ts,
            overlay_start_block::text AS overlay_start_block,
            overlay_start_hash,
            registry_through_block::text AS registry_through_block,
            registry_through_hash
     FROM candle_stream_state
     WHERE chain_id = $1`,
    [chainId],
  );
  const row = rows[0];
  if (row === undefined) return null;
  return {
    chainId: row.chain_id,
    finalizedBlockNumber: BigInt(row.finalized_block_number),
    finalizedBlockHash: row.finalized_block_hash.toLowerCase(),
    finalizedBlockTimestamp: BigInt(row.finalized_block_timestamp),
    promotedThroughTs: BigInt(row.promoted_through_ts),
    overlayStartBlock: BigInt(row.overlay_start_block),
    overlayStartHash: row.overlay_start_hash.toLowerCase(),
    registryThroughBlock: BigInt(row.registry_through_block),
    registryThroughHash: row.registry_through_hash.toLowerCase(),
  };
}

export async function writeCandleStreamState(
  db: CandleStoreDb,
  state: CandleStreamState,
): Promise<void> {
  await query(
    db,
    `INSERT INTO candle_stream_state (
       chain_id, finalized_block_number, finalized_block_hash,
       finalized_block_timestamp, promoted_through_ts,
       overlay_start_block, overlay_start_hash,
       registry_through_block, registry_through_hash, updated_at
     )
     VALUES (
       $1, $2::bigint, $3, $4::bigint, $5::bigint,
       $6::bigint, $7, $8::bigint, $9, now()
     )
     ON CONFLICT (chain_id) DO UPDATE
     SET finalized_block_number = EXCLUDED.finalized_block_number,
         finalized_block_hash = EXCLUDED.finalized_block_hash,
         finalized_block_timestamp = EXCLUDED.finalized_block_timestamp,
         promoted_through_ts = EXCLUDED.promoted_through_ts,
         overlay_start_block = EXCLUDED.overlay_start_block,
         overlay_start_hash = EXCLUDED.overlay_start_hash,
         registry_through_block = EXCLUDED.registry_through_block,
         registry_through_hash = EXCLUDED.registry_through_hash,
         updated_at = now()`,
    [
      state.chainId,
      state.finalizedBlockNumber.toString(),
      state.finalizedBlockHash.toLowerCase(),
      state.finalizedBlockTimestamp.toString(),
      state.promotedThroughTs.toString(),
      state.overlayStartBlock.toString(),
      state.overlayStartHash.toLowerCase(),
      state.registryThroughBlock.toString(),
      state.registryThroughHash.toLowerCase(),
    ],
  );
}

export async function readCandleBackfillCheckpoint(
  db: CandleStoreDb,
  chainId: number,
): Promise<CandleBackfillCheckpoint | null> {
  const { rows } = await query<{
    chain_id: number;
    checkpoint_block: string;
    checkpoint_hash: string | null;
    registry_scan_block: string;
  }>(
    db,
    `SELECT chain_id, checkpoint_block::text AS checkpoint_block,
            checkpoint_hash, registry_scan_block::text AS registry_scan_block
     FROM candle_backfill_checkpoint
     WHERE chain_id = $1`,
    [chainId],
  );
  const row = rows[0];
  if (row === undefined) return null;
  return {
    chainId: row.chain_id,
    checkpointBlock: BigInt(row.checkpoint_block),
    checkpointHash: row.checkpoint_hash === null ? null : row.checkpoint_hash.toLowerCase(),
    registryScanBlock: BigInt(row.registry_scan_block),
  };
}

export async function writeCandleBackfillCheckpoint(
  db: CandleStoreDb,
  checkpoint: CandleBackfillCheckpoint,
): Promise<void> {
  await query(
    db,
    `INSERT INTO candle_backfill_checkpoint (
       chain_id, checkpoint_block, checkpoint_hash, registry_scan_block, updated_at
     )
     VALUES ($1, $2::bigint, $3, $4::bigint, now())
     ON CONFLICT (chain_id) DO UPDATE
     SET checkpoint_block = EXCLUDED.checkpoint_block,
         checkpoint_hash = EXCLUDED.checkpoint_hash,
         registry_scan_block = EXCLUDED.registry_scan_block,
         updated_at = now()`,
    [
      checkpoint.chainId,
      checkpoint.checkpointBlock.toString(),
      checkpoint.checkpointHash === null ? null : checkpoint.checkpointHash.toLowerCase(),
      checkpoint.registryScanBlock.toString(),
    ],
  );
}

/** Read the latest finalized close strictly before `beforeSec` for each verse. */
export async function readPriorCloseForVerses(
  db: CandleStoreDb,
  chainId: number,
  verseIds: readonly bigint[],
  beforeSec: bigint,
): Promise<Map<string, number>> {
  const targets = new Map<string, bigint>();
  for (const verseId of verseIds) targets.set(verseId.toString(), beforeSec);
  return readPreviousClosePrices(db as unknown as CandleDb, chainId, targets);
}

export type PromoteInput = {
  chainId: number;
  /** Promoted boundary before this promotion; used to find newly complete hours. */
  fromPromotedThroughTs?: bigint;
  buckets: readonly CandleBucketRow[];
  finalizedPools: readonly CandlePoolRecord[];
  state: CandleStreamState;
  retentionCutoffUnixSeconds: bigint;
  pacer?: import('../pacing.ts').Pacer;
  signal?: AbortSignal;
};

export type PromoteResult = {
  minutesUpserted: number;
  hoursRolledUp: number;
  prunedMinutes: number;
  poolsUpserted: number;
};

async function listCompleteHourTargets(
  client: PoolClient,
  chainId: number,
  fromHourStart: bigint,
  throughTs: bigint,
): Promise<HourRollupTarget[]> {
  const { rows } = await client.query<{ verse_id: string; hour_start: string }>(
    `SELECT DISTINCT c.verse_id::text AS verse_id,
            (EXTRACT(EPOCH FROM date_trunc('hour', c.bucket_start))::bigint)::text AS hour_start
     FROM verse_candle_1m c
     WHERE c.chain_id = $1
       AND c.bucket_start >= TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second'
       AND date_trunc('hour', c.bucket_start) + INTERVAL '1 hour'
           <= TIMESTAMPTZ 'epoch' + $3::bigint * INTERVAL '1 second'`,
    [chainId, fromHourStart.toString(), throughTs.toString()],
  );
  return rows.map((row) => ({
    chainId,
    verseId: row.verse_id,
    hourStart: BigInt(row.hour_start),
  }));
}

/**
 * Finalize promoted minutes in one caller-managed transaction:
 * write finalized pools, upsert 1m rows, roll up only complete finalized
 * hours, update candle_stream_state and prune 1m rows beyond retention.
 */
export async function promoteFinalizedCandles(
  client: PoolClient,
  input: PromoteInput,
): Promise<PromoteResult> {
  input.signal?.throwIfAborted();
  const poolsUpserted = await upsertCandlePools(
    client,
    input.finalizedPools.map((pool) => ({ ...pool, finalized: true })),
  );
  const minutesUpserted = await upsertMinuteCandles(
    client,
    input.buckets,
    input.pacer,
    input.signal,
  );
  const fromHourStart =
    ((input.fromPromotedThroughTs ?? input.state.promotedThroughTs) / 3600n) * 3600n;
  const hourTargets = await listCompleteHourTargets(
    client,
    input.chainId,
    fromHourStart,
    input.state.promotedThroughTs,
  );
  const hoursRolledUp = await rollupHourCandles(client, hourTargets, input.pacer, input.signal);
  await writeCandleStreamState(client, input.state);
  const pruned = await client.query(
    `DELETE FROM verse_candle_1m
     WHERE bucket_start < TIMESTAMPTZ 'epoch' + $1::bigint * INTERVAL '1 second'`,
    [input.retentionCutoffUnixSeconds.toString()],
  );
  return {
    minutesUpserted,
    hoursRolledUp,
    prunedMinutes: pruned.rowCount ?? 0,
    poolsUpserted,
  };
}

export async function promoteFinalizedInTransaction(
  pool: Pool,
  input: PromoteInput,
): Promise<PromoteResult> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await promoteFinalizedCandles(client, input);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

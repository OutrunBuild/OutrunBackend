import type { Client, Pool, PoolClient, QueryResult, QueryResultRow } from 'pg';

import { chunked } from '../chunk.ts';
import { queryWithRetry } from '../db.ts';
import type { Pacer } from '../pacing.ts';

import { CANDLE_BATCH_ROWS } from './constants.ts';
import type { CandleBucketRow } from './types.ts';

export type CandleDb = Pool | PoolClient | Client;

function isPool(db: CandleDb): db is Pool {
  return 'connect' in db && typeof db.connect === 'function' && !('release' in db);
}

function query<Row extends QueryResultRow = QueryResultRow>(
  db: CandleDb,
  sql: string,
  params: readonly unknown[],
): Promise<QueryResult<Row>> {
  if (isPool(db)) return queryWithRetry<Row>(db, sql, params);
  return db.query<Row>(sql, params as unknown[]);
}

/** Verse id -> prior close price map. */
export type PriorCloseMap = Map<string, number>;

/**
 * Read the most recent persisted `close_price` strictly before each verse's earliest
 * incoming minute bucket so the first bucket in a batch opens seamlessly from prior close.
 */
export async function readPreviousClosePrices(
  db: CandleDb,
  chainId: number,
  earliestBucketByVerse: ReadonlyMap<string, bigint>,
): Promise<PriorCloseMap> {
  const out = new Map<string, number>();
  if (earliestBucketByVerse.size === 0) return out;

  const entries = [...earliestBucketByVerse.entries()];
  for (const batch of chunked(entries, CANDLE_BATCH_ROWS)) {
    const params: unknown[] = [chainId];
    const tuples = batch.map(([verseId, beforeSec]) => {
      params.push(verseId, beforeSec.toString());
      const last = params.length;
      return `($${last - 1}::numeric, TIMESTAMPTZ 'epoch' + $${last}::bigint * INTERVAL '1 second')`;
    });
    const { rows } = await query<{ verse_id: string; close_price: number }>(
      db,
      `WITH targets(verse_id, before_ts) AS (VALUES ${tuples.join(', ')})
       SELECT t.verse_id::text AS verse_id, prev.close_price
       FROM targets t
       CROSS JOIN LATERAL (
         SELECT c.close_price
         FROM verse_candle_1m c
         WHERE c.chain_id = $1 AND c.verse_id = t.verse_id AND c.bucket_start < t.before_ts
         ORDER BY c.bucket_start DESC
         LIMIT 1
       ) prev`,
      params,
    );
    for (const row of rows) {
      if (Number.isFinite(row.close_price) && row.close_price > 0) {
        out.set(row.verse_id, row.close_price);
      }
    }
  }
  return out;
}

export async function upsertMinuteCandles(
  db: CandleDb,
  buckets: readonly CandleBucketRow[],
  pacer?: Pacer,
  signal?: AbortSignal,
): Promise<number> {
  let written = 0;
  for (const batch of chunked(buckets, CANDLE_BATCH_ROWS)) {
    signal?.throwIfAborted();
    const params: unknown[] = [];
    const tuples = batch.map((row) => {
      params.push(
        row.chainId,
        row.verseId.toString(),
        row.bucketStart.toString(),
        row.openPrice,
        row.highPrice,
        row.lowPrice,
        row.closePrice,
        row.volumeUAsset.toString(),
        row.uAssetDecimals,
        row.swapCount,
        row.firstSwapKey.toString(),
        row.lastSwapKey.toString(),
      );
      const i = params.length;
      return `($${i - 11}::int, $${i - 10}::numeric, TIMESTAMPTZ 'epoch' + $${i - 9}::bigint * INTERVAL '1 second', $${i - 8}::double precision, $${i - 7}::double precision, $${i - 6}::double precision, $${i - 5}::double precision, $${i - 4}::numeric, $${i - 3}::smallint, $${i - 2}::int, $${i - 1}::bigint, $${i}::bigint)`;
    });
    const res = await query(
      db,
      `INSERT INTO verse_candle_1m (
         chain_id, verse_id, bucket_start,
         open_price, high_price, low_price, close_price,
         volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
       )
       VALUES ${tuples.join(', ')}
       ON CONFLICT (chain_id, verse_id, bucket_start) DO UPDATE
       SET open_price     = EXCLUDED.open_price,
           high_price     = EXCLUDED.high_price,
           low_price      = EXCLUDED.low_price,
           close_price    = EXCLUDED.close_price,
           volume_uasset  = EXCLUDED.volume_uasset,
           uasset_decimals = EXCLUDED.uasset_decimals,
           swap_count     = EXCLUDED.swap_count,
           first_swap_key = EXCLUDED.first_swap_key,
           last_swap_key  = EXCLUDED.last_swap_key
       WHERE verse_candle_1m.open_price     IS DISTINCT FROM EXCLUDED.open_price
          OR verse_candle_1m.high_price     IS DISTINCT FROM EXCLUDED.high_price
          OR verse_candle_1m.low_price      IS DISTINCT FROM EXCLUDED.low_price
          OR verse_candle_1m.close_price    IS DISTINCT FROM EXCLUDED.close_price
          OR verse_candle_1m.volume_uasset  IS DISTINCT FROM EXCLUDED.volume_uasset
          OR verse_candle_1m.uasset_decimals IS DISTINCT FROM EXCLUDED.uasset_decimals
          OR verse_candle_1m.swap_count     IS DISTINCT FROM EXCLUDED.swap_count
          OR verse_candle_1m.first_swap_key IS DISTINCT FROM EXCLUDED.first_swap_key
          OR verse_candle_1m.last_swap_key  IS DISTINCT FROM EXCLUDED.last_swap_key`,
      params,
    );
    const rowCount = res.rowCount ?? 0;
    written += rowCount;
    if (pacer !== undefined && rowCount > 0) await pacer.pace(rowCount, signal);
  }
  return written;
}

export type HourRollupTarget = {
  chainId: number;
  verseId: string;
  hourStart: bigint;
};

/**
 * Derive affected `verse_candle_1h` rows directly from `verse_candle_1m`.
 * Because 1m holds the full 30-day history, re-rolling any touched hour is
 * 100% reorg-safe and mathematically consistent with the minute table.
 */
export async function rollupHourCandles(
  db: CandleDb,
  targets: readonly HourRollupTarget[],
  pacer?: Pacer,
  signal?: AbortSignal,
  options?: { pruneEmptyHours?: boolean },
): Promise<number> {
  const pruneEmptyHours = options?.pruneEmptyHours ?? true;
  let written = 0;
  for (const batch of chunked(targets, CANDLE_BATCH_ROWS)) {
    signal?.throwIfAborted();
    const params: unknown[] = [];
    const tuples = batch.map((t) => {
      params.push(t.chainId, t.verseId, t.hourStart.toString());
      const i = params.length;
      return `($${i - 2}::int, $${i - 1}::numeric, TIMESTAMPTZ 'epoch' + $${i}::bigint * INTERVAL '1 second')`;
    });
    const deleteCte = pruneEmptyHours
      ? `,
       deleted AS (
         DELETE FROM verse_candle_1h h
         USING targets t
         WHERE h.chain_id = t.chain_id
           AND h.verse_id = t.verse_id
           AND h.bucket_start = t.hour_start
           AND NOT EXISTS (
             SELECT 1
             FROM verse_candle_1m c
             WHERE c.chain_id = t.chain_id
               AND c.verse_id = t.verse_id
               AND c.bucket_start >= t.hour_start
               AND c.bucket_start < t.hour_start + INTERVAL '1 hour'
           )
         RETURNING 1
       )`
      : '';
    const deletedCount = pruneEmptyHours ? '(SELECT count(*)::int FROM deleted)' : '0';
    const res = await query<{ upserted: number; deleted: number }>(
      db,
      `WITH targets(chain_id, verse_id, hour_start) AS (VALUES ${tuples.join(', ')}),
       rolled AS (
         SELECT
           t.chain_id,
           t.verse_id,
           t.hour_start AS bucket_start,
           (ARRAY_AGG(c.open_price ORDER BY c.bucket_start ASC))[1] AS open_price,
           MAX(c.high_price) AS high_price,
           MIN(c.low_price) AS low_price,
           (ARRAY_AGG(c.close_price ORDER BY c.bucket_start DESC))[1] AS close_price,
           SUM(c.volume_uasset) AS volume_uasset,
           MAX(c.uasset_decimals)::smallint AS uasset_decimals,
           SUM(c.swap_count)::integer AS swap_count,
           MIN(c.first_swap_key) AS first_swap_key,
           MAX(c.last_swap_key) AS last_swap_key
         FROM targets t
         JOIN verse_candle_1m c
           ON c.chain_id = t.chain_id
          AND c.verse_id = t.verse_id
          AND c.bucket_start >= t.hour_start
          AND c.bucket_start < t.hour_start + INTERVAL '1 hour'
         GROUP BY t.chain_id, t.verse_id, t.hour_start
       ),
       upserted AS (
         INSERT INTO verse_candle_1h (
           chain_id, verse_id, bucket_start,
           open_price, high_price, low_price, close_price,
           volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
         )
         SELECT chain_id, verse_id, bucket_start,
                open_price, high_price, low_price, close_price,
                volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
         FROM rolled
         ON CONFLICT (chain_id, verse_id, bucket_start) DO UPDATE
         SET open_price     = EXCLUDED.open_price,
             high_price     = EXCLUDED.high_price,
             low_price      = EXCLUDED.low_price,
             close_price    = EXCLUDED.close_price,
             volume_uasset  = EXCLUDED.volume_uasset,
             uasset_decimals = EXCLUDED.uasset_decimals,
             swap_count     = EXCLUDED.swap_count,
             first_swap_key = EXCLUDED.first_swap_key,
             last_swap_key  = EXCLUDED.last_swap_key
         WHERE verse_candle_1h.open_price     IS DISTINCT FROM EXCLUDED.open_price
            OR verse_candle_1h.high_price     IS DISTINCT FROM EXCLUDED.high_price
            OR verse_candle_1h.low_price      IS DISTINCT FROM EXCLUDED.low_price
            OR verse_candle_1h.close_price    IS DISTINCT FROM EXCLUDED.close_price
            OR verse_candle_1h.volume_uasset  IS DISTINCT FROM EXCLUDED.volume_uasset
            OR verse_candle_1h.uasset_decimals IS DISTINCT FROM EXCLUDED.uasset_decimals
            OR verse_candle_1h.swap_count     IS DISTINCT FROM EXCLUDED.swap_count
            OR verse_candle_1h.first_swap_key IS DISTINCT FROM EXCLUDED.first_swap_key
            OR verse_candle_1h.last_swap_key  IS DISTINCT FROM EXCLUDED.last_swap_key
         RETURNING 1
       )${deleteCte}
       SELECT (SELECT count(*)::int FROM upserted) AS upserted,
              ${deletedCount} AS deleted`,
      params,
    );
    const upsertCount = res.rows[0]?.upserted ?? 0;
    const deleteCount = res.rows[0]?.deleted ?? 0;
    written += upsertCount;
    const billed = upsertCount + deleteCount;
    if (pacer !== undefined && billed > 0) await pacer.pace(billed, signal);
  }
  return written;
}

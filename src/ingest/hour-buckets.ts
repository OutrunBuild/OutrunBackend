// VerseHourData hour buckets, shared by the lanes that write and verify
// `verse_volume_hour`: the price lane ingests the current window, the rollup
// lane fills a missing history/gap, and the daily reconcile re-reads the 25h
// retention window. One GraphQL document and one upsert keep the wire shape
// and the idempotent write in one place.
import type { Pool } from 'pg';

import type { Config } from '../config.ts';
import { queryWithRetry as query } from '../db.ts';
import { DIRTY_MAX_ATTEMPTS } from './dirty.ts';
import { GRAPH_PAGE_MAX, GraphError, executeRaw } from './graph.ts';

/** One hourly trade bucket as the subgraph exposes it. */
export type HourBucket = {
  verseId: bigint;
  chainId: number;
  hourStart: bigint;
  volumeUAsset: bigint;
};

const HOUR_BUCKETS_QUERY = `query HourBuckets($since: BigInt!, $afterId: ID!, $first: Int!) {
  verseHourDatas(
    where: { hourStart_gte: $since, id_gt: $afterId }
    first: $first
    orderBy: id
    orderDirection: asc
  ) {
    id
    chainId
    verseId
    hourStart
    volumeUAsset
  }
}`;

const HOUR_BUCKETS_UNTIL_QUERY = `query HourBucketsUntil($since: BigInt!, $until: BigInt!, $afterId: ID!, $first: Int!) {
  verseHourDatas(
    where: { hourStart_gte: $since, hourStart_lt: $until, id_gt: $afterId }
    first: $first
    orderBy: id
    orderDirection: asc
  ) {
    id
    chainId
    verseId
    hourStart
    volumeUAsset
  }
}`;

type HourPayload = {
  id: string;
  chainId: number;
  verseId: string;
  hourStart: string;
  volumeUAsset: string;
};

type HourData = { verseHourDatas: HourPayload[] };

async function execute(
  config: Config,
  chainId: number,
  query: string,
  variables: Record<string, unknown>,
  signal?: AbortSignal,
): Promise<HourData> {
  const data = await executeRaw(config, chainId, query, variables, undefined, signal);
  const page = (data as HourData | undefined)?.verseHourDatas;
  if (typeof data !== 'object' || data === null || !Array.isArray(page)) {
    // A response without the root field cannot prove the hour range is empty:
    // treating it as an empty page would advance the cursor past unread hours.
    throw new GraphError(`subgraph for chain ${chainId} answered without verseHourDatas`, chainId);
  }
  return { verseHourDatas: page };
}

/**
 * Every bucket with hourStart >= since, keyset-paged to exhaustion. A full
 * page whose last id does not move the cursor forward is a broken port, not an
 * empty result — throw instead of looping forever.
 */
async function fetchHourBuckets(
  config: Config,
  chainId: number,
  since: bigint,
  signal?: AbortSignal,
  until?: bigint,
): Promise<HourBucket[]> {
  const rows: HourBucket[] = [];
  let afterId = '';
  const document = until === undefined ? HOUR_BUCKETS_QUERY : HOUR_BUCKETS_UNTIL_QUERY;
  while (true) {
    const variables: Record<string, unknown> = {
      since: since.toString(),
      afterId,
      first: GRAPH_PAGE_MAX,
    };
    if (until !== undefined) variables.until = until.toString();
    const data = await execute(config, chainId, document, variables, signal);
    const page = data.verseHourDatas;
    if (page.length === 0) return rows;
    for (const row of page) {
      rows.push({
        verseId: BigInt(row.verseId),
        chainId: row.chainId,
        hourStart: BigInt(row.hourStart),
        volumeUAsset: BigInt(row.volumeUAsset),
      });
    }
    if (page.length < GRAPH_PAGE_MAX) return rows;
    const cursor = page[page.length - 1]!.id;
    if (cursor <= afterId) {
      throw new GraphError(
        `subgraph for chain ${chainId} returned an hour page that does not advance the keyset cursor`,
        chainId,
      );
    }
    afterId = cursor;
  }
}

/** Bind the reader once per Config; the lanes call the returned function. */
export function createHourBucketReader(config: Config): {
  fetchHourBuckets(
    chainId: number,
    since: bigint,
    signal?: AbortSignal,
    until?: bigint,
  ): Promise<HourBucket[]>;
} {
  return {
    fetchHourBuckets: (chainId, since, signal, until) =>
      fetchHourBuckets(config, chainId, since, signal, until),
  };
}

/** The last completed hour start already ingested into `verse_volume_hour`. */
export async function readHourBucketThrough(pool: Pool, chainId: number): Promise<bigint | null> {
  const { rows } = await query<{ through_hour: string }>(
    pool,
    'SELECT through_hour::text AS through_hour FROM hour_bucket_state WHERE chain_id = $1',
    [chainId],
  );
  const value = rows[0]?.through_hour;
  return value === undefined ? null : BigInt(value);
}

export async function readHourBucketThroughBatch(
  pool: Pool,
  chainIds: readonly number[],
): Promise<Map<number, bigint>> {
  const result = new Map<number, bigint>();
  if (chainIds.length === 0) return result;
  const { rows } = await query<{ chain_id: number; through_hour: string }>(
    pool,
    `SELECT chain_id, through_hour::text AS through_hour
     FROM hour_bucket_state
     WHERE chain_id = ANY($1::int[])`,
    [[...chainIds]],
  );
  for (const row of rows) result.set(row.chain_id, BigInt(row.through_hour));
  return result;
}

/**
 * Advance monotonically: a retried/replayed chunk must never move the cursor
 * backwards and re-open hours another round already covered.
 */
export async function advanceHourBucketThrough(
  pool: Pool,
  chainId: number,
  through: bigint,
): Promise<void> {
  await query(
    pool,
    `INSERT INTO hour_bucket_state (chain_id, through_hour, updated_at)
     VALUES ($1, $2::bigint, now())
     ON CONFLICT (chain_id) DO UPDATE
     SET through_hour = EXCLUDED.through_hour,
         updated_at = now()
     WHERE hour_bucket_state.through_hour < EXCLUDED.through_hour`,
    [chainId, through.toString()],
  );
}

/** 25 hourly buckets are retained; older ones are deleted by the rollup lane. */
export const HOUR_BUCKET_RETENTION_SECONDS = 25n * 3600n;

/** Rows per bucket upsert; also the unit of the shared write pacing. */
export const BUCKET_BATCH_ROWS = 500;

export type BucketWrite = {
  verseId: string;
  chainId: number;
  hourStart: string;
  volume: string;
};

/** One multi-row upsert per batch: replaying the same hour is value-idempotent. */
export function buildBucketUpsert(batch: readonly BucketWrite[]): {
  sql: string;
  params: unknown[];
} {
  const params: unknown[] = [];
  const tuples = batch.map((row) => {
    params.push(row.verseId, row.chainId, row.hourStart, row.volume);
    const last = params.length;
    return `($${last - 3}::numeric, $${last - 2}::int, TIMESTAMPTZ 'epoch' + $${last - 1}::bigint * INTERVAL '1 second', $${last}::numeric)`;
  });
  return {
    sql: `
      INSERT INTO verse_volume_hour (verse_id, chain_id, hour_start, volume_uasset)
      VALUES ${tuples.join(', ')}
      ON CONFLICT (verse_id, chain_id, hour_start)
      DO UPDATE SET volume_uasset = EXCLUDED.volume_uasset
      WHERE verse_volume_hour.volume_uasset IS DISTINCT FROM EXCLUDED.volume_uasset`,
    params,
  };
}

/**
 * The daily repair's upsert: the same value guard, plus the `dirty(price)`
 * requeue for every changed bucket in one statement (the requeue mirrors
 * `enqueueOrReviveDirty`: fresh invalidation, attempts reset only at the cap).
 * Splitting the value write and the requeue would lose the trigger if the
 * process died between them; the next diff-only pass sees no value change and
 * would never re-enqueue it.
 */
export function buildBucketRepairUpsert(batch: readonly BucketWrite[]): {
  sql: string;
  params: unknown[];
} {
  const params: unknown[] = [];
  const tuples = batch.map((row) => {
    params.push(row.verseId, row.chainId, row.hourStart, row.volume);
    const last = params.length;
    return `($${last - 3}::numeric, $${last - 2}::int, TIMESTAMPTZ 'epoch' + $${last - 1}::bigint * INTERVAL '1 second', $${last}::numeric)`;
  });
  return {
    sql: `
      WITH changed AS (
        INSERT INTO verse_volume_hour (verse_id, chain_id, hour_start, volume_uasset)
        VALUES ${tuples.join(', ')}
        ON CONFLICT (verse_id, chain_id, hour_start)
        DO UPDATE SET volume_uasset = EXCLUDED.volume_uasset
        WHERE verse_volume_hour.volume_uasset IS DISTINCT FROM EXCLUDED.volume_uasset
        RETURNING verse_id::text AS verse_id, chain_id,
                  EXTRACT(EPOCH FROM hour_start)::bigint::text AS hour_start
      ), queued AS (
        INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
        SELECT DISTINCT changed.chain_id, changed.verse_id::numeric, 'price', 0, now()
        FROM changed
        ON CONFLICT (chain_id, verse_id, lane) DO UPDATE
        SET invalidated_at = now(),
            attempts = CASE WHEN dirty.attempts >= ${DIRTY_MAX_ATTEMPTS} THEN 0 ELSE dirty.attempts END,
            next_attempt_at = CASE WHEN dirty.attempts >= ${DIRTY_MAX_ATTEMPTS} THEN now() ELSE dirty.next_attempt_at END
      )
      SELECT verse_id, chain_id, hour_start FROM changed`,
    params,
  };
}

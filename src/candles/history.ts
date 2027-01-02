import { formatUnits } from 'viem';

import type { Pool } from 'pg';

import { readCandleStreamState } from './store.ts';
import type { CandleBucketRow } from './types.ts';
import {
  CANDLE_TF_SECONDS,
  type CandleDto,
  type CandleHead,
  type CandleHistoryResponse,
  type CandleStreamState,
  type CandleTf,
} from './types.ts';

/** Canonical page-size ladder identical to the DApp's normalizeCandleLimit. */
const CANONICAL_LIMITS = [60, 120, 240, 300, 500] as const;
export const DEFAULT_CANDLE_LIMIT = 240;
export const MAX_CANDLE_LIMIT = 500;

export { isCandleTf } from './types.ts';

export function normalizeCandleLimit(raw?: number): number {
  if (raw === undefined || !Number.isFinite(raw)) return DEFAULT_CANDLE_LIMIT;
  const clamped = Math.max(1, Math.min(MAX_CANDLE_LIMIT, Math.floor(raw)));
  for (const tier of CANONICAL_LIMITS) {
    if (clamped <= tier) return tier;
  }
  return MAX_CANDLE_LIMIT;
}

export function alignBeforeToStep(before: number | undefined, tf: CandleTf): number | undefined {
  if (before === undefined || !Number.isFinite(before) || before <= 0) return undefined;
  const step = Number(CANDLE_TF_SECONDS[tf]);
  const aligned = Math.floor(Math.floor(before) / step) * step;
  return aligned > 0 ? aligned : undefined;
}

export function alignUnixSecondsToStep(seconds: bigint, tf: CandleTf): bigint {
  const step = CANDLE_TF_SECONDS[tf];
  return (seconds / step) * step;
}

/** Format a raw uAsset volume into an exact display-unit decimal string. */
export function formatUAssetVolume(volume: bigint, decimals: number): string {
  if (volume <= 0n) return '0';
  const text = formatUnits(volume, decimals);
  if (!text.includes('.')) return text;
  return text.replace(/0+$/, '').replace(/\.$/, '');
}

export function bucketRowToDto(row: CandleBucketRow): CandleDto {
  return {
    t: new Date(Number(row.bucketStart * 1000n)).toISOString(),
    o: row.openPrice,
    h: row.highPrice,
    l: row.lowPrice,
    c: row.closePrice,
    v: formatUAssetVolume(row.volumeUAsset, row.uAssetDecimals),
  };
}

function mergeBucketComponents(
  chainId: number,
  verseId: bigint,
  targetStart: bigint,
  components: readonly CandleBucketRow[],
): CandleBucketRow {
  const sorted = [...components].sort((a, b) =>
    a.bucketStart < b.bucketStart ? -1 : a.bucketStart > b.bucketStart ? 1 : 0,
  );
  const first = sorted[0]!;
  const last = sorted[sorted.length - 1]!;
  let high = first.highPrice;
  let low = first.lowPrice;
  let volume = 0n;
  let swaps = 0;
  let firstKey = first.firstSwapKey;
  let lastKey = first.lastSwapKey;
  let decimals = first.uAssetDecimals;
  for (const component of sorted) {
    if (component.highPrice > high) high = component.highPrice;
    if (component.lowPrice < low) low = component.lowPrice;
    volume += component.volumeUAsset;
    swaps += component.swapCount;
    if (component.firstSwapKey < firstKey) firstKey = component.firstSwapKey;
    if (component.lastSwapKey > lastKey) lastKey = component.lastSwapKey;
    if (component.uAssetDecimals > decimals) decimals = component.uAssetDecimals;
  }
  return {
    chainId,
    verseId,
    bucketStart: targetStart,
    openPrice: first.openPrice,
    highPrice: high,
    lowPrice: low,
    closePrice: last.closePrice,
    volumeUAsset: volume,
    uAssetDecimals: decimals,
    swapCount: swaps,
    firstSwapKey: firstKey,
    lastSwapKey: lastKey,
  };
}

/** Aggregate rows into step-aligned buckets (ascending). */
export function aggregateBucketsForTf(
  rows: readonly CandleBucketRow[],
  tf: CandleTf,
): CandleBucketRow[] {
  const step = CANDLE_TF_SECONDS[tf];
  const groups = new Map<string, CandleBucketRow[]>();
  for (const row of rows) {
    const target = (row.bucketStart / step) * step;
    const key = `${row.verseId.toString()}:${target.toString()}`;
    const list = groups.get(key);
    if (list === undefined) groups.set(key, [row]);
    else list.push(row);
  }
  const out: CandleBucketRow[] = [];
  for (const list of groups.values()) {
    const first = list[0]!;
    out.push(
      mergeBucketComponents(first.chainId, first.verseId, (first.bucketStart / step) * step, list),
    );
  }
  return out.sort((a, b) =>
    a.bucketStart < b.bucketStart ? -1 : a.bucketStart > b.bucketStart ? 1 : 0,
  );
}

type RawRow = {
  bucket_sec: string;
  open_price: number;
  high_price: number;
  low_price: number;
  close_price: number;
  volume_uasset: string;
  uasset_decimals: number;
  swap_count: number;
  first_swap_key: string;
  last_swap_key: string;
};

function mapRawRows(chainId: number, verseId: bigint, rows: readonly RawRow[]): CandleBucketRow[] {
  const out: CandleBucketRow[] = [];
  for (const row of rows) {
    const o = Number(row.open_price);
    const h = Number(row.high_price);
    const l = Number(row.low_price);
    const c = Number(row.close_price);
    if (![o, h, l, c].every((value) => Number.isFinite(value) && value > 0)) continue;
    out.push({
      chainId,
      verseId,
      bucketStart: BigInt(row.bucket_sec),
      openPrice: o,
      highPrice: h,
      lowPrice: l,
      closePrice: c,
      volumeUAsset: BigInt(row.volume_uasset),
      uAssetDecimals: Number(row.uasset_decimals),
      swapCount: Number(row.swap_count),
      firstSwapKey: BigInt(row.first_swap_key),
      lastSwapKey: BigInt(row.last_swap_key),
    });
  }
  return out;
}

const BIN_INTERVAL: Readonly<Record<CandleTf, { interval: string; factor: number }>> = {
  '1m': { interval: '1 minute', factor: 1 },
  '5m': { interval: '5 minutes', factor: 5 },
  '15m': { interval: '15 minutes', factor: 15 },
  '1h': { interval: '1 hour', factor: 1 },
  '4h': { interval: '4 hours', factor: 4 },
  '1d': { interval: '1 day', factor: 24 },
  '1w': { interval: '7 days', factor: 168 },
};

/** Fetch finalized base buckets strictly before `upperSecExclusive` (descending-limited). */
export async function readFinalizedBaseBuckets(
  pool: Pool,
  chainId: number,
  verseId: bigint,
  tf: CandleTf,
  upperSecExclusive: bigint,
  limit: number,
): Promise<{ rows: CandleBucketRow[]; truncated: boolean }> {
  if (upperSecExclusive <= 0n) return { rows: [], truncated: false };
  const fine = tf === '1m' || tf === '5m' || tf === '15m';
  const table = fine ? 'verse_candle_1m' : 'verse_candle_1h';
  const bin = BIN_INTERVAL[tf];
  const bucketLimit = limit + 1;
  const rawLimit = bucketLimit * bin.factor;
  const { rows } = await pool.query<RawRow>(
    `WITH slice AS (
       SELECT bucket_start, open_price, high_price, low_price, close_price,
              volume_uasset, uasset_decimals, swap_count, first_swap_key, last_swap_key
       FROM ${table}
       WHERE chain_id = $1
         AND verse_id = $2::numeric
         AND bucket_start < TIMESTAMPTZ 'epoch' + $3::bigint * INTERVAL '1 second'
       ORDER BY bucket_start DESC
       LIMIT $4
     )
     SELECT EXTRACT(EPOCH FROM date_bin(INTERVAL '${bin.interval}', bucket_start, TIMESTAMPTZ 'epoch'))::bigint::text AS bucket_sec,
            (ARRAY_AGG(open_price ORDER BY bucket_start ASC))[1] AS open_price,
            MAX(high_price) AS high_price,
            MIN(low_price) AS low_price,
            (ARRAY_AGG(close_price ORDER BY bucket_start DESC))[1] AS close_price,
            SUM(volume_uasset)::text AS volume_uasset,
            MAX(uasset_decimals)::int AS uasset_decimals,
            SUM(swap_count)::integer AS swap_count,
            MIN(first_swap_key)::text AS first_swap_key,
            MAX(last_swap_key)::text AS last_swap_key
     FROM slice
     GROUP BY 1
     ORDER BY 1 DESC
     LIMIT $5`,
    [chainId, verseId.toString(), upperSecExclusive.toString(), rawLimit, bucketLimit],
  );
  const mapped = mapRawRows(chainId, verseId, rows);
  return { rows: mapped.reverse(), truncated: mapped.length > limit };
}

export async function readMinuteRowsRange(
  pool: Pool,
  chainId: number,
  verseId: bigint,
  fromSec: bigint,
  toSecExclusive: bigint,
): Promise<CandleBucketRow[]> {
  if (toSecExclusive <= fromSec) return [];
  const { rows } = await pool.query<RawRow>(
    `SELECT EXTRACT(EPOCH FROM bucket_start)::bigint::text AS bucket_sec,
            open_price, high_price, low_price, close_price,
            volume_uasset::text AS volume_uasset, uasset_decimals::int AS uasset_decimals,
            swap_count, first_swap_key::text AS first_swap_key, last_swap_key::text AS last_swap_key
     FROM verse_candle_1m
     WHERE chain_id = $1 AND verse_id = $2::numeric
       AND bucket_start >= TIMESTAMPTZ 'epoch' + $3::bigint * INTERVAL '1 second'
       AND bucket_start < TIMESTAMPTZ 'epoch' + $4::bigint * INTERVAL '1 second'
     ORDER BY bucket_start ASC`,
    [chainId, verseId.toString(), fromSec.toString(), toSecExclusive.toString()],
  );
  return mapRawRows(chainId, verseId, rows);
}

export async function readHourRowsRange(
  pool: Pool,
  chainId: number,
  verseId: bigint,
  fromSec: bigint,
  toSecExclusive: bigint,
): Promise<CandleBucketRow[]> {
  if (toSecExclusive <= fromSec) return [];
  const { rows } = await pool.query<RawRow>(
    `SELECT EXTRACT(EPOCH FROM bucket_start)::bigint::text AS bucket_sec,
            open_price, high_price, low_price, close_price,
            volume_uasset::text AS volume_uasset, uasset_decimals::int AS uasset_decimals,
            swap_count, first_swap_key::text AS first_swap_key, last_swap_key::text AS last_swap_key
     FROM verse_candle_1h
     WHERE chain_id = $1 AND verse_id = $2::numeric
       AND bucket_start >= TIMESTAMPTZ 'epoch' + $3::bigint * INTERVAL '1 second'
       AND bucket_start < TIMESTAMPTZ 'epoch' + $4::bigint * INTERVAL '1 second'
     ORDER BY bucket_start ASC`,
    [chainId, verseId.toString(), fromSec.toString(), toSecExclusive.toString()],
  );
  return mapRawRows(chainId, verseId, rows);
}

export type CandleTailView = {
  buckets: readonly CandleBucketRow[];
  latestSwapTs: bigint | null;
  head: CandleHead | null;
  revision: string;
};

export type CandleTailProvider = (
  chainId: number,
  verseId: bigint,
) => CandleTailView | null | Promise<CandleTailView | null>;

/** Finalized components inside the provisional bucket window for one topic. */
export async function readProvisionalFinalizedComponents(
  pool: Pool,
  chainId: number,
  verseId: bigint,
  tf: CandleTf,
  promotedThroughTs: bigint,
): Promise<CandleBucketRow[]> {
  if (promotedThroughTs <= 0n) return [];
  const fine = tf === '1m' || tf === '5m' || tf === '15m';
  const tailFrom = alignUnixSecondsToStep(promotedThroughTs, tf);
  if (fine) {
    return readMinuteRowsRange(pool, chainId, verseId, tailFrom, promotedThroughTs);
  }
  const hourBoundary = (promotedThroughTs / 3600n) * 3600n;
  const out: CandleBucketRow[] = [];
  if (tailFrom < hourBoundary) {
    out.push(...(await readHourRowsRange(pool, chainId, verseId, tailFrom, hourBoundary)));
  }
  if (hourBoundary < promotedThroughTs) {
    out.push(
      ...(await readMinuteRowsRange(pool, chainId, verseId, hourBoundary, promotedThroughTs)),
    );
  }
  return out;
}

/** Combine cached finalized components with the in-memory tail into tf buckets. */
export function composeProvisionalBuckets(
  chainId: number,
  verseId: bigint,
  tf: CandleTf,
  promotedThroughTs: bigint,
  finalizedComponents: readonly CandleBucketRow[],
  tailBuckets: readonly CandleBucketRow[],
): CandleBucketRow[] {
  if (promotedThroughTs <= 0n) return [];
  const step = CANDLE_TF_SECONDS[tf];
  const tailFrom = alignUnixSecondsToStep(promotedThroughTs, tf);
  const components: CandleBucketRow[] = [];
  for (const component of finalizedComponents) {
    if (component.verseId === verseId) components.push(component);
  }
  for (const bucket of tailBuckets) {
    if (bucket.verseId === verseId && bucket.bucketStart >= promotedThroughTs) {
      components.push(bucket);
    }
  }
  const groups = new Map<bigint, CandleBucketRow[]>();
  for (const component of components) {
    const target = (component.bucketStart / step) * step;
    if (target < tailFrom) continue;
    const list = groups.get(target);
    if (list === undefined) groups.set(target, [component]);
    else list.push(component);
  }
  const out: CandleBucketRow[] = [];
  for (const [target, list] of groups) {
    out.push(mergeBucketComponents(chainId, verseId, target, list));
  }
  return out.sort((a, b) =>
    a.bucketStart < b.bucketStart ? -1 : a.bucketStart > b.bucketStart ? 1 : 0,
  );
}

export async function readProvisionalBuckets(
  pool: Pool,
  chainId: number,
  verseId: bigint,
  tf: CandleTf,
  promotedThroughTs: bigint,
  tail: CandleTailView | null,
): Promise<CandleBucketRow[]> {
  const finalized = await readProvisionalFinalizedComponents(
    pool,
    chainId,
    verseId,
    tf,
    promotedThroughTs,
  );
  return composeProvisionalBuckets(
    chainId,
    verseId,
    tf,
    promotedThroughTs,
    finalized,
    tail?.buckets ?? [],
  );
}

export type ComposeHistoryInput = {
  chainId: number;
  verseId: bigint;
  tf: CandleTf;
  before?: number;
  limit?: number;
  includeProvisional: boolean;
  state: CandleStreamState;
  baseRows: readonly CandleBucketRow[];
  provisionalRows: readonly CandleBucketRow[];
  indexedThroughTs: bigint | null;
  head: CandleHead;
  revision: string;
};

export function composeHistoryPage(input: ComposeHistoryInput): CandleHistoryResponse {
  const limit = normalizeCandleLimit(input.limit);
  const step = CANDLE_TF_SECONDS[input.tf];
  const alignedBefore = alignBeforeToStep(input.before, input.tf);
  const beforeSec = alignedBefore === undefined ? null : BigInt(alignedBefore);
  const promoted = input.state.promotedThroughTs;
  const merged = new Map<string, CandleBucketRow>();
  for (const row of input.baseRows) {
    merged.set(row.bucketStart.toString(), row);
  }
  if (input.includeProvisional) {
    for (const row of input.provisionalRows) {
      merged.set(row.bucketStart.toString(), row);
    }
  }
  let candidates = [...merged.values()].filter(
    (row) => beforeSec === null || row.bucketStart < beforeSec,
  );
  candidates.sort((a, b) =>
    a.bucketStart < b.bucketStart ? -1 : a.bucketStart > b.bucketStart ? 1 : 0,
  );
  const hasMore = candidates.length > limit;
  if (hasMore) candidates = candidates.slice(candidates.length - limit);
  const pageRows = candidates;
  const bucketClosed = (row: CandleBucketRow): boolean => row.bucketStart + step <= promoted;
  const provisional = pageRows.some((row) => !bucketClosed(row));
  const cacheable =
    !input.includeProvisional && pageRows.length > 0 && pageRows.every((row) => bucketClosed(row));
  const finalizedThroughTs = promoted > 0n ? Number(promoted) : null;
  const indexedThroughTs = cacheable
    ? finalizedThroughTs
    : input.indexedThroughTs !== null
      ? Number(input.indexedThroughTs)
      : finalizedThroughTs;
  const response: CandleHistoryResponse = {
    chainId: input.chainId,
    verseId: input.verseId.toString(),
    tf: input.tf,
    candles: pageRows.map(bucketRowToDto),
    hasMore,
    indexedThroughTs,
    finalizedThroughTs,
    provisional,
    cacheable,
  };
  if (!cacheable) {
    response.head = input.head;
    response.revision = input.revision;
  }
  return response;
}

export type CandleHistoryParams = {
  chainId: number;
  verseId: bigint;
  tf: CandleTf;
  before?: number;
  limit?: number;
  includeProvisional: boolean;
};

export type CandleHistoryDeps = {
  pool: Pool;
  tailProvider?: CandleTailProvider;
};

export async function queryCandleHistory(
  deps: CandleHistoryDeps,
  params: CandleHistoryParams,
): Promise<CandleHistoryResponse> {
  const limit = normalizeCandleLimit(params.limit);
  const state = await readCandleStreamState(deps.pool, params.chainId);
  if (state === null) {
    return {
      chainId: params.chainId,
      verseId: params.verseId.toString(),
      tf: params.tf,
      candles: [],
      hasMore: false,
      indexedThroughTs: null,
      finalizedThroughTs: null,
      provisional: false,
      cacheable: false,
    };
  }
  const tail = (await deps.tailProvider?.(params.chainId, params.verseId)) ?? null;
  const promoted = state.promotedThroughTs;
  const tailFrom = alignUnixSecondsToStep(promoted, params.tf);
  const alignedBefore = alignBeforeToStep(params.before, params.tf);
  const beforeCap = alignedBefore === undefined ? null : BigInt(alignedBefore);
  const upper = beforeCap !== null && beforeCap < tailFrom ? beforeCap : tailFrom;
  const base =
    upper > 0n
      ? await readFinalizedBaseBuckets(
          deps.pool,
          params.chainId,
          params.verseId,
          params.tf,
          upper,
          limit,
        )
      : { rows: [], truncated: false };
  const provisionalRows = params.includeProvisional
    ? await readProvisionalBuckets(
        deps.pool,
        params.chainId,
        params.verseId,
        params.tf,
        promoted,
        tail,
      )
    : [];
  const head: CandleHead = tail?.head ?? {
    number: Number(state.finalizedBlockNumber),
    hash: state.finalizedBlockHash,
  };
  const revision =
    tail?.revision ??
    `db:${state.finalizedBlockNumber.toString()}:${state.promotedThroughTs.toString()}`;
  return composeHistoryPage({
    chainId: params.chainId,
    verseId: params.verseId,
    tf: params.tf,
    ...(params.before === undefined ? {} : { before: params.before }),
    limit,
    includeProvisional: params.includeProvisional,
    state,
    baseRows: base.rows,
    provisionalRows,
    indexedThroughTs: tail?.latestSwapTs ?? null,
    head,
    revision,
  });
}

/**
 * Build the unfinalized tail snapshot for an SSE topic: all provisional
 * buckets from the earliest unfinalized bucket boundary onward, capped to the
 * newest `maxCandles` (oldest dropped, `truncated` set).
 */
export async function buildTopicSnapshot(
  deps: CandleHistoryDeps,
  params: {
    chainId: number;
    verseId: bigint;
    tf: CandleTf;
    finalizedThroughTs: bigint;
    head: CandleHead;
    revision: string;
    maxCandles: number;
  },
): Promise<{
  candles: CandleDto[];
  truncated: boolean;
  tailFromTs: number | null;
  finalizedThroughTs: number | null;
}> {
  const tail = (await deps.tailProvider?.(params.chainId, params.verseId)) ?? null;
  const provisional =
    params.finalizedThroughTs > 0n
      ? await readProvisionalBuckets(
          deps.pool,
          params.chainId,
          params.verseId,
          params.tf,
          params.finalizedThroughTs,
          tail,
        )
      : [];
  const step = CANDLE_TF_SECONDS[params.tf];
  const filtered = provisional.filter((row) => row.bucketStart + step > params.finalizedThroughTs);
  const truncated = filtered.length > params.maxCandles;
  const page = truncated ? filtered.slice(filtered.length - params.maxCandles) : filtered;
  return {
    candles: page.map(bucketRowToDto),
    truncated,
    tailFromTs:
      params.finalizedThroughTs > 0n
        ? Number(alignUnixSecondsToStep(params.finalizedThroughTs, params.tf))
        : null,
    finalizedThroughTs: params.finalizedThroughTs > 0n ? Number(params.finalizedThroughTs) : null,
  };
}

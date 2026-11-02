// Rollup lane: the hourly writer of the two time-window metrics
// (volume_uasset_24h, staking_apr).
//
// Volume (spec §3.2 "主池最近 25 个整点桶之和"): every round re-reads the
// VerseHourData buckets of the last 25 hours, upserts them into
// verse_volume_hour (ON CONFLICT, so replaying a round is a no-op), and sums
// the 25 aligned buckets ending at the current, still-filling hour. The
// current partial hour is deliberately part of that 25-bucket window: it is
// the newest whole-hour bucket the indexer exposes and is what makes the
// "trailing 24h + current hour" sum match the spec's 25-bucket wording. The
// verse-wide sum (all landed chains share one uAsset symbol by contract
// design) is written to EVERY verse_metrics row of the verse, matching spec
// §8.3's "verse 级量 ... WHERE verse_id = $1 一次写全 2–3 行".
//
// APR (spec §3.2 "(lastRate / startRate7d − 1) × 365 / 7"): built from the
// VaultRateDay samples, which are sparse (one row per accrual day). The window
// start is the latest daily close at or before `today - 7d`; a vault whose
// sample history does not reach back that far has no 7-day window and writes
// null. A flat rate across the window (the carried-rate case: no accrual
// inside it) writes exactly 0, never null. The ratio is computed with BigInt
// only — one exact division, truncated at 6 decimal places, no float.
//
// Order is load-bearing (spec §8.1): recompute and COMMIT first, THEN delete
// hour_start < now() - 25h. Pruning first would drop buckets that the
// recompute (and the decay-to-zero candidate set) still needs; the commit is
// what makes a bucket safe to forget. Both boundaries derive from the injected
// clock, so tests can advance 25 hours without touching the wall clock.
import { DatabaseError, type Pool, type QueryResult, type QueryResultRow } from 'pg';
import type { Logger } from 'pino';

import type { Config } from '../config.ts';
import { GraphError } from '../ingest/graph.ts';
import { logger as defaultLogger } from '../logger.ts';

/** The Graph hard cap on rows returned per query. */
const GRAPH_PAGE_MAX = 1000;

/** Spec §6/spec §8.1: 25 hourly buckets are retained; older ones are deleted. */
export const VOLUME_RETENTION_SECONDS = 25n * 3600n;
/** Spec §3.2: the sum covers the 24 full hours plus the current partial bucket. */
export const VOLUME_WINDOW_HOURS = 24n;
const HOUR_SECONDS = 3600n;
const DAY_SECONDS = 86_400n;
const APR_WINDOW_DAYS = 7n;
/** Extra daily samples read beyond the window so its start close is in range. */
const APR_LOOKBACK_DAYS = 7n;
const APR_SCALE = 1_000_000n;
const BUCKET_BATCH_ROWS = 500;

// ---------------------------------------------------------------------------
// Graph reader: the three rollup documents (hand-written GraphQL over fetch)
// ---------------------------------------------------------------------------

export type RollupHourBucket = {
  verseId: bigint;
  chainId: number;
  hourStart: bigint;
  volumeUAsset: bigint;
};

export type RollupVaultedVerse = { verseId: bigint; yieldVault: string };

export type RollupRateDay = { vault: string; day: bigint; rate: bigint };

export type RollupGraphReader = {
  /** Every VerseHourData bucket with hourStart >= since (keyset-paged on id). */
  fetchHourBuckets(chainId: number, since: bigint): Promise<RollupHourBucket[]>;
  /** Verses with a settlement yield vault on the chain (`Verse.yieldVault`). */
  fetchVaultedVerses(chainId: number): Promise<RollupVaultedVerse[]>;
  /** VaultRateDay samples with day >= sinceDay (keyset-paged on id). */
  fetchRateDays(chainId: number, sinceDay: bigint): Promise<RollupRateDay[]>;
};

const HOUR_BUCKETS_QUERY = `query RollupHourBuckets($since: BigInt!, $afterId: ID!, $first: Int!) {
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

const VAULTED_VERSES_QUERY = `query RollupVaultedVerses($afterId: ID!, $first: Int!) {
  verses(
    where: { yieldVault_not: null, id_gt: $afterId }
    first: $first
    orderBy: id
    orderDirection: asc
  ) {
    id
    verseId
    yieldVault
  }
}`;

const RATE_DAYS_QUERY = `query RollupRateDays($sinceDay: BigInt!, $afterId: ID!, $first: Int!) {
  vaultRateDays(
    where: { day_gte: $sinceDay, id_gt: $afterId }
    first: $first
    orderBy: id
    orderDirection: asc
  ) {
    id
    vault
    day
    rate
  }
}`;

type HourPayload = {
  id: string;
  chainId: number;
  verseId: string;
  hourStart: string;
  volumeUAsset: string;
};

type VaultedVersePayload = { id: string; verseId: string; yieldVault: string | null };

type RateDayPayload = { id: string; vault: string; day: string; rate: string };

type RollupGraphData = {
  verseHourDatas?: HourPayload[];
  verses?: VaultedVersePayload[];
  vaultRateDays?: RateDayPayload[];
};

type RollupGraphBody = {
  data?: RollupGraphData;
  errors?: { message: string }[];
};

async function execute(
  config: Config,
  chainId: number,
  query: string,
  variables: Record<string, unknown>,
): Promise<RollupGraphData> {
  const endpoint = config.subgraphUrls[chainId];
  if (endpoint === undefined) {
    throw new GraphError(`no subgraph endpoint configured for chain ${chainId}`, chainId);
  }
  let response: Response;
  try {
    response = await fetch(endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ query, variables }),
    });
  } catch (cause) {
    throw new GraphError(
      `subgraph request to chain ${chainId} failed: ${cause instanceof Error ? cause.message : String(cause)}`,
      chainId,
    );
  }
  let body: RollupGraphBody;
  try {
    body = (await response.json()) as RollupGraphBody;
  } catch {
    throw new GraphError(
      `subgraph for chain ${chainId} returned non-JSON (HTTP ${response.status})`,
      chainId,
    );
  }
  if (!response.ok) {
    throw new GraphError(`subgraph for chain ${chainId} answered HTTP ${response.status}`, chainId);
  }
  if (body.errors !== undefined && body.errors.length > 0) {
    throw new GraphError(
      `subgraph query errors on chain ${chainId}: ${body.errors.map((e) => e.message).join('; ')}`,
      chainId,
    );
  }
  return body.data ?? {};
}

function* chunkedBy<T>(items: readonly T[], size: number): Generator<T[]> {
  for (let offset = 0; offset < items.length; offset += size) {
    yield items.slice(offset, offset + size);
  }
}

/**
 * Walks an id-keyset document to exhaustion. A full page whose last id does not
 * move the cursor forward is a broken port, not an empty result — throw instead
 * of looping forever, mirroring the ingest reader.
 */
async function walk<T extends { id: string }>(
  config: Config,
  chainId: number,
  document: string,
  variables: (afterId: string) => Record<string, unknown>,
  pick: (data: RollupGraphData) => T[] | undefined,
): Promise<T[]> {
  const rows: T[] = [];
  let afterId = '';
  while (true) {
    const data = await execute(config, chainId, document, variables(afterId));
    const page = pick(data) ?? [];
    if (page.length === 0) return rows;
    rows.push(...page);
    if (page.length < GRAPH_PAGE_MAX) return rows;
    const cursor = page[page.length - 1]!.id;
    if (cursor <= afterId) {
      throw new GraphError(
        `subgraph for chain ${chainId} returned a page that does not advance the keyset cursor`,
        chainId,
      );
    }
    afterId = cursor;
  }
}

export function createRollupGraphReader(config: Config): RollupGraphReader {
  return {
    async fetchHourBuckets(chainId, since) {
      const rows = await walk<HourPayload>(
        config,
        chainId,
        HOUR_BUCKETS_QUERY,
        (afterId) => ({ since: since.toString(), afterId, first: GRAPH_PAGE_MAX }),
        (data) => data.verseHourDatas,
      );
      return rows.map((row) => ({
        verseId: BigInt(row.verseId),
        chainId: row.chainId,
        hourStart: BigInt(row.hourStart),
        volumeUAsset: BigInt(row.volumeUAsset),
      }));
    },

    async fetchVaultedVerses(chainId) {
      const rows = await walk<VaultedVersePayload>(
        config,
        chainId,
        VAULTED_VERSES_QUERY,
        (afterId) => ({ afterId, first: GRAPH_PAGE_MAX }),
        (data) => data.verses,
      );
      return rows
        .filter((row): row is VaultedVersePayload & { yieldVault: string } => row.yieldVault !== null)
        .map((row) => ({ verseId: BigInt(row.verseId), yieldVault: row.yieldVault }));
    },

    async fetchRateDays(chainId, sinceDay) {
      const rows = await walk<RateDayPayload>(
        config,
        chainId,
        RATE_DAYS_QUERY,
        (afterId) => ({ sinceDay: sinceDay.toString(), afterId, first: GRAPH_PAGE_MAX }),
        (data) => data.vaultRateDays,
      );
      return rows.map((row) => ({
        vault: row.vault,
        day: BigInt(row.day),
        rate: BigInt(row.rate),
      }));
    },
  };
}

// ---------------------------------------------------------------------------
// Lane
// ---------------------------------------------------------------------------

export type RollupLaneDeps = {
  pool: Pool;
  config: Config;
  reader: RollupGraphReader;
  logger?: Logger;
  /** Rows per second cap (spec §8.2); defaults to config.writeRate. */
  writeRate?: number;
  /** Epoch seconds. Tests advance it to move the 25h/7d windows. */
  clock?: () => bigint;
  /**
   * Test seam: runs after every recompute statement has committed and before
   * the retention DELETE. Pins the order spec §8.1 makes load-bearing.
   */
  hooks?: { beforePrune?: () => Promise<void> };
};

export type RollupLaneResult = {
  /** Distinct verses recomputed this round (volume ∪ APR candidates). */
  scanned: number;
  /** Verses with at least one committed verse_metrics update. */
  written: number;
  /** Hour buckets inserted or refreshed this round. */
  upsertedBuckets: number;
  /** Buckets older than the 25h retention cutoff deleted after the commit. */
  deletedBuckets: number;
};

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** Spec §8.3: retry a deadlock (40P01) exactly once. */
async function query<Row extends QueryResultRow>(
  pool: Pool,
  sql: string,
  params: readonly unknown[],
): Promise<QueryResult<Row>> {
  try {
    return await pool.query<Row>(sql, params as unknown[]);
  } catch (error) {
    if (error instanceof DatabaseError && error.code === '40P01') {
      return await pool.query<Row>(sql, params as unknown[]);
    }
    throw error;
  }
}

/** Spreads row writes across the round window: `rowsPerSecond` rows per second. */
function createPacer(rowsPerSecond: number): { pace(rows: number): Promise<void> } {
  const startedAt = Date.now();
  let rows = 0;
  return {
    async pace(count: number) {
      rows += count;
      if (!Number.isFinite(rowsPerSecond) || rowsPerSecond <= 0) return;
      const remaining = (rows * 1000) / rowsPerSecond - (Date.now() - startedAt);
      if (remaining > 1) await new Promise((resolve) => setTimeout(resolve, remaining));
    },
  };
}

function byBigint(a: bigint, b: bigint): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Exact fixed-point rendering of an integer scaled by `scale` (10^6 here). */
function formatScaled(scaled: bigint, scale: bigint): string {
  const negative = scaled < 0n;
  const magnitude = negative ? -scaled : scaled;
  const whole = magnitude / scale;
  const fraction = (magnitude % scale).toString().padStart(6, '0');
  return `${negative ? '-' : ''}${whole}.${fraction}`;
}

/**
 * Spec §3.2: `(lastRate / startRate7d − 1) × 365 / 7`, as a ratio kept in
 * numeric(20,6). The window start is the latest sample at or before the cutoff
 * day; no such sample means the history does not reach one window back
 * (age < 7d) and the metric is null. An unchanged rate is a real zero.
 */
export function computeApr(samples: readonly RollupRateDay[], currentDayIndex: bigint): string | null {
  if (samples.length === 0) return null;
  const cutoffDay = currentDayIndex - APR_WINDOW_DAYS;
  const sorted = [...samples].sort((a, b) => byBigint(a.day, b.day));
  let start: RollupRateDay | undefined;
  for (const sample of sorted) {
    if (sample.day <= cutoffDay) start = sample;
  }
  if (start === undefined) return null;
  const latest = sorted[sorted.length - 1]!;
  if (start.rate <= 0n || latest.rate <= 0n) return null;
  const change = latest.rate - start.rate;
  if (change === 0n) return '0.000000';
  // One exact division; truncation only at the final representable digit.
  return formatScaled((change * 365n * APR_SCALE) / (start.rate * APR_WINDOW_DAYS), APR_SCALE);
}

type BucketWrite = { verseId: string; chainId: number; hourStart: string; volume: string };

/** One multi-row upsert per batch: replaying the same hour is value-idempotent. */
function buildBucketUpsert(batch: readonly BucketWrite[]): { sql: string; params: unknown[] } {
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
      DO UPDATE SET volume_uasset = EXCLUDED.volume_uasset`,
    params,
  };
}

type CandidateRow = { verse_id: string };
type VolumeSumRow = { verse_id: string; volume: string | null };

/**
 * One rollup round:
 *  1. refresh the 25h bucket window from each chain's VerseHourData;
 *  2. recompute the verse-wide 24h volume from the table (candidates include
 *     verses whose only remaining rows are stale — they must decay to 0);
 *  3. recompute APR per verse from VaultRateDay, writing null / 0 / ratio;
 *  4. commit those writes, then prune buckets older than 25h.
 */
export async function runRollupLane(deps: RollupLaneDeps): Promise<RollupLaneResult> {
  const log = deps.logger ?? defaultLogger;
  const clock = deps.clock ?? (() => BigInt(Date.now()) / 1000n);
  const now = clock();
  const pacer = createPacer(deps.writeRate ?? deps.config.writeRate);

  // --- 1. Refresh the hour buckets (idempotent upsert). ----------------------
  const sinceHour = now - VOLUME_RETENTION_SECONDS;
  let upsertedBuckets = 0;
  for (const chainId of deps.config.chains) {
    try {
      const buckets = await deps.reader.fetchHourBuckets(chainId, sinceHour);
      const writes: BucketWrite[] = buckets.map((bucket) => ({
        verseId: bucket.verseId.toString(),
        chainId: bucket.chainId,
        hourStart: bucket.hourStart.toString(),
        volume: bucket.volumeUAsset.toString(),
      }));
      for (const batch of chunkedBy(writes, BUCKET_BATCH_ROWS)) {
        if (batch.length === 0) continue;
        const { sql, params } = buildBucketUpsert(batch);
        await query(deps.pool, sql, params);
        upsertedBuckets += batch.length;
        await pacer.pace(batch.length);
      }
    } catch (error) {
      // A failed chain read contributes no new buckets this round; the stored
      // rows still decay correctly, so the lane continues with the others.
      log.error(
        { chainId, error: errorMessage(error) },
        'rollup lane hour-bucket read failed; chain contributes no new buckets this round',
      );
    }
  }

  // --- 2. Volume: candidates and the aligned 25-bucket sum. -----------------
  const candidates = await deps.pool.query<CandidateRow>(
    `SELECT DISTINCT verse_id::text AS verse_id FROM verse_volume_hour
     UNION
     SELECT DISTINCT verse_id::text AS verse_id FROM verse_metrics
     WHERE volume_uasset_24h IS NOT NULL AND volume_uasset_24h <> 0`,
  );
  const candidateIds = new Set(candidates.rows.map((row) => row.verse_id));

  const windowStart = (now / HOUR_SECONDS) * HOUR_SECONDS - VOLUME_WINDOW_HOURS * HOUR_SECONDS;
  const sums = await deps.pool.query<VolumeSumRow>(
    `SELECT verse_id::text AS verse_id, SUM(volume_uasset)::text AS volume
     FROM verse_volume_hour
     WHERE hour_start >= TIMESTAMPTZ 'epoch' + $1::bigint * INTERVAL '1 second'
     GROUP BY verse_id`,
    [windowStart.toString()],
  );
  const volumeByVerse = new Map<string, string>();
  for (const row of sums.rows) {
    volumeByVerse.set(row.verse_id, row.volume ?? '0');
  }

  // --- 3. APR: verse -> vault -> daily samples. -----------------------------
  const currentDayIndex = now / DAY_SECONDS;
  const sinceDay = currentDayIndex - APR_WINDOW_DAYS - APR_LOOKBACK_DAYS;
  const aprByVerse = new Map<string, string | null>();
  let aprComplete = true;
  for (const chainId of deps.config.chains) {
    try {
      const vaulted = await deps.reader.fetchVaultedVerses(chainId);
      const samples = await deps.reader.fetchRateDays(chainId, sinceDay);
      const byVault = new Map<string, RollupRateDay[]>();
      for (const sample of samples) {
        const key = sample.vault.toLowerCase();
        const list = byVault.get(key) ?? [];
        list.push(sample);
        byVault.set(key, list);
      }
      for (const verse of vaulted) {
        const verseId = verse.verseId.toString();
        // A verse resolves once (product design: one settlement vault per
        // verse); a later chain only fills in when the first had no samples.
        if (aprByVerse.has(verseId)) continue;
        const verseSamples = byVault.get(verse.yieldVault.toLowerCase());
        if (verseSamples === undefined || verseSamples.length === 0) continue;
        aprByVerse.set(verseId, computeApr(verseSamples, currentDayIndex));
      }
    } catch (error) {
      // Fail closed: do not turn a transient read failure into a fabricated 0.
      aprComplete = false;
      log.error(
        { chainId, error: errorMessage(error) },
        'rollup lane APR read failed; APR is left unchanged this round',
      );
    }
  }
  if (aprComplete) {
    // A previously non-zero APR whose vault produced no sample in the read
    // window has been frozen for at least the window length: a real 0.
    const stale = await deps.pool.query<CandidateRow>(
      `SELECT DISTINCT verse_id::text AS verse_id FROM verse_metrics
       WHERE staking_apr IS NOT NULL AND staking_apr <> 0`,
    );
    for (const row of stale.rows) {
      if (!aprByVerse.has(row.verse_id)) aprByVerse.set(row.verse_id, '0.000000');
    }
  }

  // --- 4. Recompute + commit, THEN prune (spec §8.1 order is load-bearing). --
  const verseIds = [...new Set([...candidateIds, ...aprByVerse.keys()])]
    .map((id) => BigInt(id))
    .sort(byBigint);

  let written = 0;
  for (const verseId of verseIds) {
    const key = verseId.toString();
    let touched = false;
    try {
      if (candidateIds.has(key)) {
        const volume = volumeByVerse.get(key) ?? '0';
        const result = await query(
          deps.pool,
          `UPDATE verse_metrics
           SET volume_uasset_24h = $2::numeric, updated_at = now()
           WHERE verse_id = $1::numeric`,
          [key, volume],
        );
        if ((result.rowCount ?? 0) > 0) {
          touched = true;
          await pacer.pace(result.rowCount ?? 0);
        }
      }
      if (aprByVerse.has(key)) {
        const apr = aprByVerse.get(key) ?? null;
        const result = await query(
          deps.pool,
          `UPDATE verse_metrics
           SET staking_apr = $2::numeric, updated_at = now()
           WHERE verse_id = $1::numeric`,
          [key, apr],
        );
        if ((result.rowCount ?? 0) > 0) {
          touched = true;
          await pacer.pace(result.rowCount ?? 0);
        }
      }
    } catch (error) {
      log.error({ verseId: key, error: errorMessage(error) }, 'rollup lane verse write failed');
    }
    if (touched) written += 1;
  }

  await deps.hooks?.beforePrune?.();

  const pruned = await deps.pool.query(
    `DELETE FROM verse_volume_hour
     WHERE hour_start < TIMESTAMPTZ 'epoch' + $1::bigint * INTERVAL '1 second'`,
    [(now - VOLUME_RETENTION_SECONDS).toString()],
  );

  return {
    scanned: verseIds.length,
    written,
    upsertedBuckets,
    deletedBuckets: pruned.rowCount ?? 0,
  };
}

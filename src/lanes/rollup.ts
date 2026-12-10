// Rollup lane: the hourly writer of the two time-window metrics
// (volume_uasset_24h, staking_apr).
//
// Volume: the price lane ingests the current + previous hour's VerseHourData
// into verse_volume_hour and fills older history in bounded chunks; this lane
// sums the local table over the 24h window (the current partial bucket included
// via the 25-bucket retention). A normal round reads no buckets from the Graph,
// except a tick that lands before the price lane's post-boundary fill: it reads
// that one-hour gap itself. Only when a chain's ingestion cursor is behind the
// last complete hour (a fresh database or an outage longer than the incremental
// window) does it fetch the missing hours and fill them; a quiet hour with no
// trades is ingested and does not trigger a read. The daily reconcile repairs
// late value corrections; a bucket the subgraph no longer returns is left to
// the 25h prune. The verse-wide sum (all landed chains share one uAsset symbol
// by contract design) is written to the single verse_totals row (one verse,
// one row), never fanned out to verse_metrics.
//
// APR ((lastRate / startRate7d − 1) × 365 / 7): read from the subgraph's
// mapping-maintained `Vault` row, the same hot row the site reads. The lane is
// change-driven: a per-chain watermark selects the vaults whose lastRateAt
// moved since the previous round, and a bounded
// id-keyset sweep covers vaults older than the watermark. The stored
// `last_rate_at` is what lets a window with no accrual decay to 0 with a local
// UPDATE instead of re-reading every vault from the Graph. The ratio is
// computed with BigInt only — one exact division, truncated at 6 decimal
// places, no float.
//
// Order is load-bearing: recompute and COMMIT first, THEN delete
// hour_start < now() - 25h. Pruning first would drop buckets that the
// recompute (and the decay-to-zero candidate set) still needs; the commit is
// what makes a bucket safe to forget. Both boundaries derive from the injected
// clock, so tests can advance 25 hours without touching the wall clock.
import { DatabaseError, type Pool } from 'pg';
import type { Logger } from 'pino';

import type { Config } from '../config.ts';
import { chunked as chunkedBy } from '../chunk.ts';
import { canRetryPerRow, isConnectionFailure, queryWithRetry as query } from '../db.ts';
import { createSharedWritePacer } from '../pacing.ts';
import { GRAPH_PAGE_MAX, GraphError, executeRaw } from '../ingest/graph.ts';
import {
  BUCKET_BATCH_ROWS,
  HOUR_BUCKET_RETENTION_SECONDS,
  buildBucketUpsert,
  createHourBucketReader,
  readHourBucketThrough,
  type BucketWrite,
  type HourBucket,
} from '../ingest/hour-buckets.ts';
import { logger as defaultLogger } from '../logger.ts';
import { errorMessageOf } from '../redact.ts';

/** 25 hourly buckets are retained; older ones are deleted. */
export const VOLUME_RETENTION_SECONDS = HOUR_BUCKET_RETENTION_SECONDS;
/** The sum covers the 24 full hours plus the current partial bucket. */
export const VOLUME_WINDOW_HOURS = 24n;
const HOUR_SECONDS = 3600n;
/**
 * Verses per batched volume write. One statement per verse would pay a round
 * trip and a commit per candidate on every hourly round; this amortizes both
 * while keeping the statement inside the 5 s timeout.
 */
const VOLUME_WRITE_BATCH_VERSES = 100;
const DAY_SECONDS = 86_400n;
const APR_WINDOW_DAYS = 7n;
/** Re-read this much before the watermark so a boundary write is never lost. */
const APR_WATERMARK_OVERLAP_SECONDS = 600n;
const APR_SCALE = 1_000_000n;
/** One vault maps to at most one verse; keep each mapping request under the cap. */
const VERSE_MAP_BATCH = 500;
/**
 * APR rows per batched write. The weekly sweep can visit 50k vaults in one
 * round; one statement per vault would put 50k pool checkouts into a single
 * round, the same contention shape the volume writes had.
 */
const APR_WRITE_BATCH_VERSES = 100;
/** Sweep pages per round; the stored cursor resumes the rest next round. */
const SWEEP_PAGES_PER_ROUND = 50;
/** The first sweep gets a larger budget so a cold start is not a 20-round ramp. */
const BOOTSTRAP_SWEEP_PAGES_PER_ROUND = 200;
/**
 * Changed-vault pages per round. The loop has no persisted page cursor, so the
 * cap advances the APR watermark to the last processed page and the next round
 * re-reads from there (overlap); this bounds one round without losing progress.
 */
const CHANGED_PAGES_PER_ROUND = 50;
/** A completed sweep is redone weekly to heal vaults whose verse mapping arrived late. */
const SWEEP_INTERVAL_SECONDS = 7n * DAY_SECONDS;
/**
 * A chain whose last completed sweep is older than this does not prove its
 * APR anchors are fresh: its rows stop decaying (fail closed). The extra day
 * covers a weekly re-sweep, which keeps the previous completion time.
 */
const DECAY_FRESHNESS_SECONDS = SWEEP_INTERVAL_SECONDS + DAY_SECONDS;
/**
 * A completed sweep only proves the backlog walk ended; it does not prove the
 * indexer had caught up when it ended. The decay therefore also requires the
 * subgraph's indexed head at sweep time to be this close to the wall clock.
 * A stale head cannot prove the absence of a newer accrual, so the stored APR
 * is kept instead of being turned into a fabricated 0.
 */
const DECAY_HEAD_FRESHNESS_SECONDS = 3600n;
/** Consecutive degraded rounds before the lane reports a health error. */
const APR_FAILURE_THRESHOLD = 3;
/** Rows per decay UPDATE batch; each write batch is kept small. */
const DECAY_BATCH_ROWS = 1000;
/** Bound one round's decay work; the rest resumes next round. */
const DECAY_BATCHES_PER_ROUND = 50;

// ---------------------------------------------------------------------------
// Graph reader: the rollup documents (hand-written GraphQL over fetch)
// ---------------------------------------------------------------------------

export type RollupHourBucket = HourBucket;

/** The mapping-maintained hot row the APR is read from (`Vault`). */
export type RollupVault = {
  id: string;
  vault: string;
  deployedAt: bigint;
  lastRate: bigint;
  lastRateAt: bigint;
  startRate7d: bigint;
};

export type RollupVaultPage = {
  rows: RollupVault[];
  /** The subgraph's indexed block time; null when the response carries no head. */
  headTimestamp: bigint | null;
  /** The subgraph reports indexing errors: the page is not a complete view. */
  hasIndexingErrors: boolean;
};

export type RollupGraphReader = {
  /** Every VerseHourData bucket with since <= hourStart < until (keyset-paged on id). */
  fetchHourBuckets(
    chainId: number,
    since: bigint,
    signal?: AbortSignal,
    until?: bigint,
  ): Promise<RollupHourBucket[]>;
  /** One keyset page of vaults whose lastRateAt is at or after sinceSec. */
  fetchVaultsChangedPage(
    chainId: number,
    sinceSec: bigint,
    afterId: string,
    signal?: AbortSignal,
  ): Promise<RollupVaultPage>;
  /** One keyset page of every vault: the bounded backlog sweep. */
  fetchVaultsPage(chainId: number, afterId: string, signal?: AbortSignal): Promise<RollupVaultPage>;
  /** Verse id per yield-vault address (lowercase) for the batch. */
  fetchVerseIdsByVault(
    chainId: number,
    vaults: readonly string[],
    signal?: AbortSignal,
  ): Promise<Map<string, bigint>>;
};

// The client is change-driven; `Vault.lastRateAt` and `Verse.yieldVault` are not
// indexed in the current subgraph schema, so the indexer should add `@index` to
// both before production scale (indexing both keeps the request count flat; the
// server scan still grows with the data).
// The watermark is the subgraph's indexed head, not the worker's wall clock:
// an accrual written while the indexer lags is still ahead of the head, so the
// next round's `since` cannot have stepped over it.
const VAULTS_CHANGED_QUERY = `query RollupVaultsChanged($since: BigInt!, $afterId: ID!, $first: Int!) {
  vaults(
    where: { lastRateAt_gte: $since, id_gt: $afterId }
    first: $first
    orderBy: id
    orderDirection: asc
  ) {
    id
    vault
    deployedAt
    lastRate
    lastRateAt
    startRate7d
  }
  _meta { block { timestamp } hasIndexingErrors }
}`;

const VAULTS_PAGE_QUERY = `query RollupVaultsPage($afterId: ID!, $first: Int!) {
  vaults(
    where: { id_gt: $afterId }
    first: $first
    orderBy: id
    orderDirection: asc
  ) {
    id
    vault
    deployedAt
    lastRate
    lastRateAt
    startRate7d
  }
  _meta { block { timestamp } hasIndexingErrors }
}`;

const VERSE_IDS_BY_VAULT_QUERY = `query RollupVerseIdsByVault($vaults: [Bytes!]!, $first: Int!) {
  verses(where: { yieldVault_in: $vaults }, first: $first) {
    verseId
    yieldVault
  }
}`;

type VaultPayload = {
  id: string;
  vault: string;
  deployedAt: string;
  lastRate: string;
  lastRateAt: string;
  startRate7d: string;
};

type VerseIdPayload = { verseId: string; yieldVault: string | null };

type RollupGraphData = {
  vaults?: VaultPayload[];
  verses?: VerseIdPayload[];
  _meta?: { block?: { timestamp?: number | string }; hasIndexingErrors?: boolean };
};

function toVault(row: VaultPayload): RollupVault {
  return {
    id: row.id,
    vault: row.vault,
    deployedAt: BigInt(row.deployedAt),
    lastRate: BigInt(row.lastRate),
    lastRateAt: BigInt(row.lastRateAt),
    startRate7d: BigInt(row.startRate7d),
  };
}

async function execute(
  config: Config,
  chainId: number,
  query: string,
  variables: Record<string, unknown>,
  signal?: AbortSignal,
): Promise<RollupGraphData> {
  const data = await executeRaw(config, chainId, query, variables, undefined, signal);
  return (data ?? {}) as RollupGraphData;
}

function parseVaultPageMeta(
  meta: RollupGraphData['_meta'],
): Pick<RollupVaultPage, 'headTimestamp' | 'hasIndexingErrors'> {
  const head = meta?.block?.timestamp;
  // Accept both wire shapes: graph-node returns Int, but a self-hosted
  // indexer may serialize the same field as a BigInt string.
  const headSec =
    typeof head === 'number' ? head : typeof head === 'string' ? Number(head) : Number.NaN;
  return {
    headTimestamp: Number.isInteger(headSec) && headSec > 0 ? BigInt(headSec) : null,
    hasIndexingErrors: meta?.hasIndexingErrors === true,
  };
}

export function createRollupGraphReader(config: Config): RollupGraphReader {
  const buckets = createHourBucketReader(config);
  return {
    fetchHourBuckets: buckets.fetchHourBuckets,

    async fetchVaultsChangedPage(chainId, sinceSec, afterId, signal) {
      const data = await execute(
        config,
        chainId,
        VAULTS_CHANGED_QUERY,
        {
          since: sinceSec.toString(),
          afterId,
          first: GRAPH_PAGE_MAX,
        },
        signal,
      );
      return {
        rows: (data.vaults ?? []).map(toVault),
        ...parseVaultPageMeta(data._meta),
      };
    },

    async fetchVaultsPage(chainId, afterId, signal) {
      const data = await execute(
        config,
        chainId,
        VAULTS_PAGE_QUERY,
        {
          afterId,
          first: GRAPH_PAGE_MAX,
        },
        signal,
      );
      return {
        rows: (data.vaults ?? []).map(toVault),
        ...parseVaultPageMeta(data._meta),
      };
    },

    async fetchVerseIdsByVault(chainId, vaults, signal) {
      if (vaults.length === 0) return new Map();
      const data = await execute(
        config,
        chainId,
        VERSE_IDS_BY_VAULT_QUERY,
        {
          vaults: vaults.map((vault) => vault.toLowerCase()),
          first: GRAPH_PAGE_MAX,
        },
        signal,
      );
      const out = new Map<string, bigint>();
      for (const row of data.verses ?? []) {
        if (row.yieldVault === null) continue;
        out.set(row.yieldVault.toLowerCase(), BigInt(row.verseId));
      }
      return out;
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
  /** Rows per second cap; defaults to config.writeRate. */
  writeRate?: number;
  /** Epoch seconds. Tests advance it to move the 25h/7d windows. */
  clock?: () => bigint;
  /** Sweep pages per round; defaults to SWEEP_PAGES_PER_ROUND. */
  sweepPagesPerRound?: number;
  /** First-sweep pages per round; defaults to BOOTSTRAP_SWEEP_PAGES_PER_ROUND. */
  bootstrapPagesPerRound?: number;
  /** Weekly re-sweep interval in seconds; defaults to SWEEP_INTERVAL_SECONDS. */
  sweepIntervalSeconds?: bigint;
  /** Rows per decay UPDATE batch; defaults to DECAY_BATCH_ROWS. */
  decayBatchRows?: number;
  /**
   * The worker's shutdown signal. Once it aborts the round leaves at its next
   * loop boundary, before writing anything more; absent for callers that are
   * not the timed lane.
   */
  signal?: AbortSignal;
  hooks?: {
    /**
     * Test seam: runs after every recompute statement has committed and before
     * the retention DELETE. Pins the write-then-prune order.
     */
    beforePrune?: () => Promise<void>;
    /**
     * Test seam: force the named verse's APR write to fail, exercising the
     * degrade-and-rewind path (the row's anchor is nulled and the cursor or
     * watermark steps back onto it).
     */
    failVerseWrite?: (verseId: bigint) => boolean;
  };
};

export type RollupLaneResult = {
  /** Distinct verses recomputed this round (volume ∪ APR candidates). */
  scanned: number;
  /** Verses with at least one committed metric update (volume or APR). */
  written: number;
  /** Hour buckets whose stored value changed this round (inserts plus guarded updates). */
  upsertedBuckets: number;
  /** Buckets older than the 25h retention cutoff deleted after the commit. */
  deletedBuckets: number;
};

function errorMessage(error: unknown): string {
  return errorMessageOf(error);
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
 * `(lastRate / startRate7d − 1) × 365 / 7`, as a ratio kept in
 * numeric(20,6), from the mapping-maintained `Vault` row. The window is the one
 * ending at the latest accrual: a vault younger than the window has no value
 * (null), and an accrual older than the window means the share price did not
 * move inside it (a real 0). A zero rate is a malformed row, never a fabricated
 * 0.
 */
export function computeVaultApr(vault: RollupVault, nowSec: bigint): string | null {
  const windowSeconds = APR_WINDOW_DAYS * DAY_SECONDS;
  if (vault.deployedAt <= 0n || vault.lastRateAt < vault.deployedAt) return null;
  if (nowSec - vault.deployedAt < windowSeconds) return null;
  // A malformed rate is unknown, not a quiet window: validate before the
  // stale-window conclusion can turn it into a fabricated 0.
  if (vault.startRate7d <= 0n || vault.lastRate <= 0n) return null;
  if (vault.lastRateAt <= nowSec - windowSeconds) return '0.000000';
  const change = vault.lastRate - vault.startRate7d;
  if (change === 0n) return '0.000000';
  // One exact division; truncation only at the final representable digit.
  return formatScaled(
    (change * 365n * APR_SCALE) / (vault.startRate7d * APR_WINDOW_DAYS),
    APR_SCALE,
  );
}

type CandidateRow = { verse_id: string };
type VolumeSumRow = { verse_id: string; volume: string | null };

type AprState = {
  changedThrough: bigint | null;
  sweepCursor: string | null;
  sweptAt: bigint | null;
  /** The subgraph's indexed head when the last completed sweep ran. */
  sweptHead: bigint | null;
  failures: number;
  bootstrapped: boolean;
};

async function readAprState(pool: Pool, chainId: number): Promise<AprState | null> {
  const { rows } = await pool.query<{
    changed_through: string | null;
    sweep_cursor: string | null;
    swept_at: string | null;
    swept_head: string | null;
    failures: number;
    bootstrapped: boolean;
  }>(
    `SELECT changed_through::text AS changed_through, sweep_cursor, swept_at::text AS swept_at,
            swept_head::text AS swept_head, failures, bootstrapped
     FROM rollup_apr_state WHERE chain_id = $1`,
    [chainId],
  );
  const row = rows[0];
  if (row === undefined) return null;
  return {
    changedThrough: row.changed_through === null ? null : BigInt(row.changed_through),
    sweepCursor: row.sweep_cursor,
    sweptAt: row.swept_at === null ? null : BigInt(row.swept_at),
    sweptHead: row.swept_head === null ? null : BigInt(row.swept_head),
    failures: row.failures,
    bootstrapped: row.bootstrapped,
  };
}

/**
 * One rollup round:
 *  1. fill the bucket hours a chain's ingestion cursor has not covered;
 *  2. recompute the verse-wide 24h volume from the local table (candidates
 *     include verses whose only remaining rows are stale — they decay to 0);
 *  3. recompute APR per verse from the changed `Vault` rows, plus a bounded
 *     backlog sweep, writing null / 0 / ratio;
 *  4. commit those writes, then prune buckets older than 25h.
 */
export async function runRollupLane(deps: RollupLaneDeps): Promise<RollupLaneResult> {
  const log = deps.logger ?? defaultLogger;
  deps.signal?.throwIfAborted();
  const clock = deps.clock ?? (() => BigInt(Date.now()) / 1000n);
  const now = clock();
  const pacer = createSharedWritePacer(deps.writeRate ?? deps.config.writeRate);
  const sweepPagesPerRound = deps.sweepPagesPerRound ?? SWEEP_PAGES_PER_ROUND;
  const bootstrapPagesPerRound = deps.bootstrapPagesPerRound ?? BOOTSTRAP_SWEEP_PAGES_PER_ROUND;
  const sweepIntervalSeconds = deps.sweepIntervalSeconds ?? SWEEP_INTERVAL_SECONDS;
  const decayBatchRows = deps.decayBatchRows ?? DECAY_BATCH_ROWS;

  // --- 1. Fill the hour-bucket gap only when ingestion is behind. ----------
  // The price lane advances `hour_bucket_state.through_hour` after each
  // successful window read, so the cursor, not the presence of rows, is the
  // coverage signal: a quiet hour with no trades produces no rows but is fully
  // ingested. A fresh database (null cursor) or an outage leaves the cursor
  // behind the last completed hour; only then fetch the missing hours.
  const hourStart = (now / HOUR_SECONDS) * HOUR_SECONDS;
  const windowStart = hourStart - VOLUME_WINDOW_HOURS * HOUR_SECONDS;
  const lastCompletedHour = hourStart - HOUR_SECONDS;
  const sinceHour = now - VOLUME_RETENTION_SECONDS;
  let upsertedBuckets = 0;
  for (const chainId of deps.config.chains) {
    deps.signal?.throwIfAborted();
    let through: bigint | null;
    try {
      through = await readHourBucketThrough(deps.pool, chainId);
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      log.error(
        { chainId, error: errorMessage(error) },
        'rollup lane hour-bucket cursor read failed; chain is not filled this round',
      );
      continue;
    }
    if (through !== null && through >= lastCompletedHour) continue;
    // A null cursor is a fresh database: read the whole retention window. A
    // lagging cursor is a gap: read only the hours after it, clamped to the
    // retention floor so an outage longer than 25h cannot walk past it.
    const resumed = through === null ? sinceHour : through + HOUR_SECONDS;
    const from = resumed > sinceHour ? resumed : sinceHour;
    try {
      // Bound the read to complete hours: the current partial bucket belongs
      // to the price lane's window and must not extend the gap read.
      const buckets = await deps.reader.fetchHourBuckets(
        chainId,
        from,
        deps.signal,
        lastCompletedHour + HOUR_SECONDS,
      );
      const writes: BucketWrite[] = buckets.map((bucket) => ({
        verseId: bucket.verseId.toString(),
        chainId: bucket.chainId,
        hourStart: bucket.hourStart.toString(),
        volume: bucket.volumeUAsset.toString(),
      }));
      for (const batch of chunkedBy(writes, BUCKET_BATCH_ROWS)) {
        deps.signal?.throwIfAborted();
        if (batch.length === 0) continue;
        const { sql, params } = buildBucketUpsert(batch);
        const result = await query(deps.pool, sql, params);
        // The value guard suppresses unchanged rows, so only real writes bill
        // the shared pacer (same accounting as the verse_totals writes below).
        const changed = result.rowCount ?? 0;
        upsertedBuckets += changed;
        if (changed > 0) await pacer.pace(changed, deps.signal);
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // A database failure aborts the round: the local table is the sum's only
      // source, so continuing would publish a gapped 24h volume as healthy.
      // Only a Graph read failure is best-effort; the stored rows still decay.
      if (!(error instanceof GraphError)) throw error;
      log.error(
        { chainId, error: errorMessage(error) },
        'rollup lane hour-bucket fill failed; chain contributes no new buckets this round',
      );
    }
  }
  deps.signal?.throwIfAborted();

  // --- 2. Volume: candidates and the aligned 25-bucket sum. -----------------
  // Candidates the windowed sum cannot produce: verses holding a stored
  // nonzero volume that must decay even after their buckets leave the window.
  // A verse with no trades is a real zero from row creation
  // (volume_uasset_24h defaults to 0), so no bucket-table scan is needed to
  // publish it; in-window candidates come from the sums keys below.
  const candidates = await deps.pool.query<CandidateRow>(
    `SELECT DISTINCT verse_id::text AS verse_id FROM verse_totals
     WHERE volume_uasset_24h IS NOT NULL AND volume_uasset_24h <> 0`,
  );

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
  const candidateIds = new Set<string>([
    ...volumeByVerse.keys(),
    ...candidates.rows.map((row) => row.verse_id),
  ]);

  // --- 3. APR: change-driven Vault rows + a bounded backlog sweep. ----------
  const resolvedApr = new Set<string>();
  const aprTouched = new Set<string>();
  const writtenVerses = new Set<string>();
  // A chain read failure leaves last_rate_at older than reality, so its APR rows
  // must not enter the quiet-window decay. Freshness is tracked per chain in
  // rollup_apr_state (failures + last completed sweep), not by one global flag.
  let aprFailuresSeen = 0;
  let aprChainsOk = 0;
  // A chain whose state row could not be read this round has no proof that the
  // current source is fresh. Excluding it from the decay is fail-closed and does
  // not depend on a second write succeeding; the other chains still decay.
  const decayExcludedChains: number[] = [];

  type AprPageOutcome = {
    /** The mapping read failed: no row state on this page can be trusted. */
    readFailed: boolean;
    /** False when at least one row could not be settled (write failed or row missing). */
    ok: boolean;
    /** Verse ids whose guarded UPDATE matched nothing (values equal, or the row is missing). */
    noWrite: bigint[];
    /** Oldest accrual among unsettled rows, for the caller's rewind-to-retry. */
    minUnsettleAnchor: bigint | null;
  };

  async function writeAprPage(
    chainId: number,
    vaults: readonly RollupVault[],
    sourceFresh: boolean,
  ): Promise<AprPageOutcome> {
    const outcome: AprPageOutcome = {
      readFailed: false,
      ok: true,
      noWrite: [],
      minUnsettleAnchor: null,
    };
    const trackUnsettle = (anchor: bigint) => {
      if (outcome.minUnsettleAnchor === null || anchor < outcome.minUnsettleAnchor) {
        outcome.minUnsettleAnchor = anchor;
      }
    };
    if (vaults.length === 0) return outcome;
    const mapping = new Map<string, bigint>();
    for (const batch of chunkedBy(
      vaults.map((vault) => vault.vault),
      VERSE_MAP_BATCH,
    )) {
      try {
        const found = await deps.reader.fetchVerseIdsByVault(chainId, batch, deps.signal);
        for (const [vault, verseId] of found) mapping.set(vault, verseId);
      } catch (error) {
        if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
        log.error(
          { chainId, error: errorMessage(error) },
          'rollup lane verse mapping read failed; APR is not advanced this round',
        );
        outcome.readFailed = true;
        return outcome;
      }
    }

    const entries: Array<{ vault: RollupVault; verseId: bigint }> = [];
    for (const vault of vaults) {
      const verseId = mapping.get(vault.vault.toLowerCase());
      // The deploy handler writes the Verse row and its Vault in one block, so an
      // unmapped vault is an indexer inconsistency, not a transient read; the next
      // weekly sweep (or that vault's next accrual) maps it once the verse exists.
      if (verseId !== undefined) entries.push({ vault, verseId });
    }
    // Stable verse_id order keeps the batch statements and per-row fallbacks
    // deterministic; PostgreSQL may still acquire row locks in another order,
    // so a deadlock is retried once and aborts the round if it recurs.
    entries.sort((a, b) => byBigint(a.verseId, b.verseId));

    type AprWrite = {
      verseId: bigint;
      key: string;
      apr: string | null;
      lastRateAt: string | null;
      /** Raw accrual time: the caller rewinds the watermark onto it. */
      anchor: bigint;
    };
    const rows: AprWrite[] = [];
    for (const { vault, verseId } of entries) {
      const key = verseId.toString();
      // Product design: one settlement vault per verse, so the first chain wins.
      if (resolvedApr.has(key)) continue;
      resolvedApr.add(key);
      aprTouched.add(key);
      const degraded =
        vault.deployedAt <= 0n ||
        vault.lastRateAt < vault.deployedAt ||
        vault.lastRate <= 0n ||
        vault.startRate7d <= 0n;
      const apr = computeVaultApr(vault, now);
      // The stale-window 0 asserts the vault produced no accrual for a whole
      // window. That inference is only valid when the source head is fresh; a
      // stale head cannot distinguish "quiet" from "not indexed yet". Keep the
      // stored APR and anchor, and let the next round retry.
      if (!sourceFresh && vault.lastRateAt <= now - APR_WINDOW_DAYS * DAY_SECONDS) continue;
      // A degraded row keeps no accrual anchor: the quiet-window decay must not
      // turn a failed read into a fabricated 0.
      const lastRateAt = degraded ? null : vault.lastRateAt.toString();
      rows.push({ verseId, key, apr, lastRateAt, anchor: vault.lastRateAt });
    }

    /** One-row write: also the per-row fallback and the test seam's degrade path. */
    const writeAprRow = async (row: AprWrite): Promise<void> => {
      try {
        if (deps.hooks?.failVerseWrite?.(row.verseId) === true) {
          // A row-scoped numeric failure exercises the degrade path; any other
          // error class aborts the round instead of degrading one row.
          throw Object.assign(new Error('forced APR write failure (test seam)'), {
            code: '22003',
          });
        }
        const result = await query(
          deps.pool,
          `UPDATE verse_totals
           SET staking_apr = $2::numeric, last_rate_at = $3::bigint,
               apr_chain_id = $4::int, updated_at = now()
           WHERE verse_id = $1::numeric
             AND (staking_apr IS DISTINCT FROM $2::numeric
                  OR last_rate_at IS DISTINCT FROM $3::bigint
                  OR apr_chain_id IS DISTINCT FROM $4::int)`,
          [row.key, row.apr, row.lastRateAt, chainId],
        );
        if ((result.rowCount ?? 0) > 0) {
          writtenVerses.add(row.key);
          await pacer.pace(result.rowCount ?? 0, deps.signal);
        } else {
          // Equal values (idempotent replay) or the verse_totals row is missing;
          // the caller tells the two apart with one conditional dirty probe.
          outcome.noWrite.push(row.verseId);
          trackUnsettle(row.anchor);
        }
      } catch (error) {
        if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
        if (!canRetryPerRow(error)) throw error;
        outcome.ok = false;
        trackUnsettle(row.anchor);
        // A failed write must not leave a stale anchor for the decay to turn into
        // a fabricated 0: degrade the row (NULL anchor = decay skips it) and let
        // the caller's rewind retry it next round.
        try {
          await query(
            deps.pool,
            `UPDATE verse_totals SET last_rate_at = NULL WHERE verse_id = $1::numeric`,
            [row.key],
          );
        } catch (degradeError) {
          if (deps.signal?.aborted) throw degradeError;
          if (!canRetryPerRow(degradeError)) throw degradeError;
          log.error(
            { verseId: row.key, error: errorMessage(degradeError) },
            'rollup lane APR row degrade failed',
          );
        }
        log.error(
          { verseId: row.key, error: errorMessage(error) },
          'rollup lane APR write failed; row degraded and rewound for retry',
        );
      }
    };

    /** One statement per 100 rows; RETURNING separates written from no-write. */
    const writeAprBatch = async (batch: readonly AprWrite[]): Promise<void> => {
      const params: unknown[] = [];
      const tuples: string[] = [];
      for (const row of batch) {
        params.push(row.key, row.apr, row.lastRateAt, chainId);
        const first = params.length - 3;
        tuples.push(
          `($${first}::numeric, $${first + 1}::numeric, $${first + 2}::bigint, $${first + 3}::int)`,
        );
      }
      const result = await query<{ verse_id: string }>(
        deps.pool,
        `UPDATE verse_totals t
         SET staking_apr = v.apr, last_rate_at = v.last_rate_at,
             apr_chain_id = v.chain_id, updated_at = now()
         FROM (VALUES ${tuples.join(', ')}) AS v(verse_id, apr, last_rate_at, chain_id)
         WHERE t.verse_id = v.verse_id
           AND (t.staking_apr IS DISTINCT FROM v.apr
                OR t.last_rate_at IS DISTINCT FROM v.last_rate_at
                OR t.apr_chain_id IS DISTINCT FROM v.chain_id)
         RETURNING t.verse_id::text AS verse_id`,
        params,
      );
      const updated = new Set(result.rows.map((row) => row.verse_id));
      for (const row of batch) {
        if (updated.has(row.key)) {
          writtenVerses.add(row.key);
        } else {
          outcome.noWrite.push(row.verseId);
          trackUnsettle(row.anchor);
        }
      }
      await pacer.pace(result.rowCount ?? 0, deps.signal);
    };

    // The test seam forces one row's failure; those rows keep the single-row
    // path, so the batch writer never sees them.
    const soloRows: AprWrite[] = [];
    const batchedRows: AprWrite[] = [];
    for (const row of rows) {
      if (deps.hooks?.failVerseWrite?.(row.verseId) === true) soloRows.push(row);
      else batchedRows.push(row);
    }
    for (const row of soloRows) await writeAprRow(row);
    for (const batch of chunkedBy(batchedRows, APR_WRITE_BATCH_VERSES)) {
      deps.signal?.throwIfAborted();
      try {
        await writeAprBatch(batch);
      } catch (error) {
        if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
        if (!canRetryPerRow(error)) throw error;
        log.warn(
          { chainId, rows: batch.length, error: errorMessage(error) },
          'rollup lane APR batch write failed; retrying row by row',
        );
        for (const row of batch) await writeAprRow(row);
      }
    }
    return outcome;
  }

  /**
   * Hand verse ids whose verse_totals row is missing to the structure lane
   * (the cross-lane repair channel: the rollup lane cannot insert the row
   * itself — `raise_asset` is first-seen data it does not know). Rows that
   * exist are skipped here, so an idempotent replay never queues noise.
   */
  async function enqueueMissingVerseRows(
    chainId: number,
    verseIds: readonly bigint[],
  ): Promise<number> {
    if (verseIds.length === 0) return 0;
    const params: unknown[] = [chainId];
    const tuples = verseIds.map((verseId) => {
      params.push(verseId.toString());
      return `($${params.length}::numeric)`;
    });
    const result = await query(
      deps.pool,
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       SELECT $1, refs.verse_id, 'structure', 0, now()
       FROM (VALUES ${tuples.join(', ')}) AS refs(verse_id)
       WHERE NOT EXISTS (SELECT 1 FROM verse_totals t WHERE t.verse_id = refs.verse_id)
       ON CONFLICT (chain_id, verse_id, lane) DO NOTHING`,
      params,
    );
    if ((result.rowCount ?? 0) > 0) {
      log.warn(
        { chainId, count: result.rowCount ?? 0 },
        'rollup lane queued missing verse_totals rows for the structure lane',
      );
    }
    return result.rowCount ?? 0;
  }

  for (const chainId of deps.config.chains) {
    deps.signal?.throwIfAborted();
    let state: AprState | null;
    try {
      state = await readAprState(deps.pool, chainId);
      if (state === null) {
        await query(
          deps.pool,
          `INSERT INTO rollup_apr_state (chain_id, changed_through)
           VALUES ($1, $2::bigint) ON CONFLICT (chain_id) DO NOTHING`,
          [chainId, (now - APR_WATERMARK_OVERLAP_SECONDS).toString()],
        );
        state = await readAprState(deps.pool, chainId);
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      log.error({ chainId, error: errorMessage(error) }, 'rollup lane APR state read failed');
      decayExcludedChains.push(chainId);
      continue;
    }
    if (state === null) continue;

    let chainFailed = false;
    const since =
      (state.changedThrough ?? now - APR_WATERMARK_OVERLAP_SECONDS) - APR_WATERMARK_OVERLAP_SECONDS;
    let afterId = '';
    let incrementalOk = true;
    let pageSettled = true;
    let rewindWatermark: bigint | null = null;
    let headTimestamp: bigint | null = null;
    let changedPages = 0;
    let lastProcessedRateAt: bigint | null = null;
    try {
      while (true) {
        deps.signal?.throwIfAborted();
        const page = await deps.reader.fetchVaultsChangedPage(chainId, since, afterId, deps.signal);
        if (page.hasIndexingErrors) {
          incrementalOk = false;
          log.error(
            { chainId },
            'rollup lane subgraph reports indexing errors; watermark is not advanced',
          );
          break;
        }
        // The first page's head is the conservative watermark: later pages may
        // already see a newer block, but re-reading is idempotent.
        if (headTimestamp === null) headTimestamp = page.headTimestamp;
        const pageFresh =
          page.headTimestamp !== null && page.headTimestamp >= now - DECAY_HEAD_FRESHNESS_SECONDS;
        const outcome = await writeAprPage(chainId, page.rows, pageFresh);
        if (outcome.readFailed) {
          incrementalOk = false;
          break;
        }
        let settled = outcome.ok;
        if (outcome.noWrite.length > 0) {
          const queued = await enqueueMissingVerseRows(chainId, outcome.noWrite);
          if (queued > 0) settled = false;
        }
        if (!settled) {
          pageSettled = false;
          if (outcome.minUnsettleAnchor !== null) {
            const candidate = outcome.minUnsettleAnchor - 1n;
            if (candidate >= 0n && (rewindWatermark === null || candidate < rewindWatermark)) {
              rewindWatermark = candidate;
            }
          }
        }
        changedPages += 1;
        for (const row of page.rows) {
          if (lastProcessedRateAt === null || row.lastRateAt > lastProcessedRateAt) {
            lastProcessedRateAt = row.lastRateAt;
          }
        }
        if (changedPages >= CHANGED_PAGES_PER_ROUND) {
          // No page cursor is persisted for the changed feed. Move the
          // watermark to the last processed vault; the next round's overlap
          // re-reads from there, so the work advances without a long round.
          if (lastProcessedRateAt !== null) headTimestamp = lastProcessedRateAt;
          log.warn(
            {
              chainId,
              pages: changedPages,
              throughRateAt: lastProcessedRateAt?.toString() ?? null,
            },
            'rollup changed-vault page budget reached; continuing next round',
          );
          break;
        }
        if (page.rows.length < GRAPH_PAGE_MAX) break;
        const cursor = page.rows[page.rows.length - 1]!.id;
        if (cursor <= afterId) {
          throw new GraphError(
            `subgraph for chain ${chainId} returned a page that does not advance the keyset cursor`,
            chainId,
          );
        }
        afterId = cursor;
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // A database failure aborts the round; a Graph read failure only closes
      // this chain's watermark for the next round.
      if (error instanceof DatabaseError || isConnectionFailure(error)) throw error;
      incrementalOk = false;
      log.error(
        { chainId, error: errorMessage(error) },
        'rollup lane changed-vault read failed; watermark is not advanced',
      );
    }
    if (incrementalOk) {
      // Never step past the indexed head: an accrual that becomes visible while
      // the subgraph lags stays ahead of the next round's `since`. A null head
      // cannot prove coverage either, so it must not advance the watermark at
      // all — the next round re-reads the same window instead of skipping a
      // later-visible accrual.
      let nextWatermark =
        headTimestamp === null
          ? (state.changedThrough ?? now - APR_WATERMARK_OVERLAP_SECONDS)
          : headTimestamp > now
            ? now
            : headTimestamp;
      // A row this round could not settle rewinds the watermark onto it: the next
      // round re-reads and retries it instead of skipping it forever.
      if (rewindWatermark !== null && rewindWatermark < nextWatermark) {
        nextWatermark = rewindWatermark;
      }
      try {
        await query(
          deps.pool,
          `UPDATE rollup_apr_state SET changed_through = $2::bigint WHERE chain_id = $1`,
          [chainId, nextWatermark.toString()],
        );
      } catch (error) {
        log.error(
          { chainId, error: errorMessage(error) },
          'rollup lane APR watermark write failed; the next round re-reads the window',
        );
      }
      aprChainsOk += 1;
      if (headTimestamp === null) {
        log.warn(
          { chainId },
          'rollup lane subgraph exposed no indexed head; watermark is not advanced',
        );
      }
    }
    if (
      incrementalOk &&
      (headTimestamp === null || headTimestamp < now - DECAY_HEAD_FRESHNESS_SECONDS)
    ) {
      // The current round could not prove the source was fresh: `failures` is
      // the decay gate's current-freshness signal, so a stale head must count
      // as a failed round even though the read itself succeeded.
      chainFailed = true;
      if (headTimestamp !== null) {
        log.warn(
          { chainId, headTimestamp: headTimestamp.toString() },
          'rollup lane changed-vault read has a stale indexed head; decay gate stays closed',
        );
      }
    }
    if (!incrementalOk || !pageSettled) chainFailed = true;

    // Backlog: vaults older than the watermark, in bounded pages. The first
    // sweep runs with a larger budget so a cold start is not a 20-round ramp; a
    // completed sweep keeps its completion time while the weekly re-sweep runs,
    // so the decay gate never goes dark just because a re-sweep is in flight.
    try {
      let sweepCursor = state.sweepCursor;
      const sweptAt = state.sweptAt;
      const sweptHead = state.sweptHead;
      // A NULL swept_head (no recorded head) forces a fresh sweep: the decay
      // gate has no source-freshness proof yet.
      if (
        sweepCursor === null &&
        (sweptAt === null || sweptHead === null || now - sweptAt >= sweepIntervalSeconds)
      ) {
        sweepCursor = '';
        await query(
          deps.pool,
          `UPDATE rollup_apr_state SET sweep_cursor = '' WHERE chain_id = $1`,
          [chainId],
        );
      }
      if (sweepCursor !== null) {
        let cursor = sweepCursor;
        let sweepHead: bigint | null = null;
        const pages = state.bootstrapped ? sweepPagesPerRound : bootstrapPagesPerRound;
        for (let page = 0; page < pages; page += 1) {
          deps.signal?.throwIfAborted();
          const vaultPage = await deps.reader.fetchVaultsPage(chainId, cursor, deps.signal);
          if (vaultPage.hasIndexingErrors) {
            chainFailed = true;
            log.error(
              { chainId },
              'rollup lane sweep saw subgraph indexing errors; sweep is not completed',
            );
            break;
          }
          if (vaultPage.headTimestamp !== null) sweepHead = vaultPage.headTimestamp;
          const pageFresh =
            vaultPage.headTimestamp !== null &&
            vaultPage.headTimestamp >= now - DECAY_HEAD_FRESHNESS_SECONDS;
          const rows = vaultPage.rows;
          const outcome = await writeAprPage(chainId, rows, pageFresh);
          if (outcome.readFailed) {
            chainFailed = true;
            break;
          }
          let settled = outcome.ok;
          if (outcome.noWrite.length > 0) {
            const queued = await enqueueMissingVerseRows(chainId, outcome.noWrite);
            if (queued > 0) settled = false;
          }
          if (!settled) {
            // Retry this page from its start next round: rows already written are
            // idempotent, and the degraded row is excluded from the decay.
            chainFailed = true;
            await query(
              deps.pool,
              `UPDATE rollup_apr_state SET sweep_cursor = $2 WHERE chain_id = $1`,
              [chainId, cursor],
            );
            break;
          }
          if (rows.length < GRAPH_PAGE_MAX) {
            if (sweepHead !== null && sweepHead >= now - DECAY_HEAD_FRESHNESS_SECONDS) {
              await query(
                deps.pool,
                `UPDATE rollup_apr_state
                 SET sweep_cursor = NULL, swept_at = $2::bigint, swept_head = $3::bigint,
                     bootstrapped = true
                 WHERE chain_id = $1`,
                [chainId, now.toString(), sweepHead.toString()],
              );
            } else {
              // A short page against a stale/absent head is not proof the
              // backlog is complete. Keep the decay gate closed and let the
              // next round re-sweep.
              chainFailed = true;
              await query(
                deps.pool,
                `UPDATE rollup_apr_state SET sweep_cursor = NULL WHERE chain_id = $1`,
                [chainId],
              );
              log.warn(
                { chainId, headTimestamp: sweepHead?.toString() ?? null },
                'rollup lane sweep finished without a fresh indexed head; decay stays closed',
              );
            }
            break;
          }
          const next = rows[rows.length - 1]!.id;
          if (next <= cursor) {
            throw new GraphError(
              `subgraph for chain ${chainId} returned a page that does not advance the keyset cursor`,
              chainId,
            );
          }
          cursor = next;
          await query(
            deps.pool,
            `UPDATE rollup_apr_state SET sweep_cursor = $2 WHERE chain_id = $1`,
            [chainId, cursor],
          );
        }
      }
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // Same split as the changed feed: database failures abort, Graph ones
      // resume from the stored sweep cursor next round.
      if (error instanceof DatabaseError || isConnectionFailure(error)) throw error;
      chainFailed = true;
      log.error(
        { chainId, error: errorMessage(error) },
        'rollup lane APR sweep failed; the cursor resumes next round',
      );
    }

    // Persist the consecutive-failure count per chain: 0 means this round proved
    // the chain's anchors fresh; the decay gate reads it.
    const nextFailures = chainFailed ? state.failures + 1 : 0;
    try {
      await query(deps.pool, `UPDATE rollup_apr_state SET failures = $2::int WHERE chain_id = $1`, [
        chainId,
        nextFailures,
      ]);
    } catch (error) {
      log.error(
        { chainId, error: errorMessage(error) },
        'rollup lane APR failure counter write failed',
      );
    }
    if (nextFailures > aprFailuresSeen) aprFailuresSeen = nextFailures;
  }

  // A stored value whose accrual is older than the whole window is a real 0.
  // The per-chain gate: a completed sweep within the freshness window, no
  // consecutive failed rounds, and a stored sweep head. The completion path
  // already proved that head was fresh when the sweep ran, so this query must
  // not re-test it against the current wall clock: the weekly re-sweep would
  // otherwise close the decay for most of the week. The current round's head
  // freshness is carried by `failures` (a stale changed-page head sets it);
  // chains whose state row could not be read this round are excluded entirely.
  try {
    const decayCutoff = (now - APR_WINDOW_DAYS * DAY_SECONDS).toString();
    const freshnessCutoff = (now - DECAY_FRESHNESS_SECONDS).toString();
    for (let batch = 0; batch < DECAY_BATCHES_PER_ROUND; batch += 1) {
      deps.signal?.throwIfAborted();
      const decayed = await query<{ verse_id: string }>(
        deps.pool,
        `WITH due AS (
           SELECT t.verse_id
           FROM verse_totals t
           JOIN rollup_apr_state s ON s.chain_id = t.apr_chain_id
           WHERE (t.staking_apr <> 0::numeric OR t.staking_apr IS NULL)
             AND t.last_rate_at IS NOT NULL
             AND t.last_rate_at <= $1::bigint
             AND s.failures = 0
             AND s.swept_at IS NOT NULL
             AND s.swept_at >= $3::bigint
             AND s.swept_head IS NOT NULL
             AND NOT (s.chain_id = ANY($4::int[]))
           ORDER BY t.last_rate_at
           LIMIT $2::int
         ), batch AS (
           SELECT verse_id FROM due ORDER BY verse_id
         )
         UPDATE verse_totals t
         SET staking_apr = 0, updated_at = now()
         FROM batch
         WHERE t.verse_id = batch.verse_id
         RETURNING t.verse_id::text AS verse_id`,
        [decayCutoff, decayBatchRows, freshnessCutoff, decayExcludedChains],
      );
      for (const row of decayed.rows) {
        aprTouched.add(row.verse_id);
        writtenVerses.add(row.verse_id);
      }
      if (decayed.rows.length > 0) await pacer.pace(decayed.rows.length, deps.signal);
      if (decayed.rows.length < decayBatchRows) break;
    }
  } catch (error) {
    if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
    log.error({ error: errorMessage(error) }, 'rollup lane APR decay failed');
  }

  // --- 4. Recompute + commit, THEN prune (the order is load-bearing). -------
  const sortedCandidates = [...candidateIds].map((id) => BigInt(id)).sort(byBigint);
  const writeVolumeBatch = async (ids: readonly bigint[]): Promise<void> => {
    const params: unknown[] = [];
    const tuples: string[] = [];
    for (const verseId of ids) {
      params.push(verseId.toString(), volumeByVerse.get(verseId.toString()) ?? '0');
      const first = params.length - 1;
      tuples.push(`($${first}::numeric, $${first + 1}::numeric)`);
    }
    const result = await query<{ verse_id: string }>(
      deps.pool,
      `UPDATE verse_totals t
       SET volume_uasset_24h = v.volume, updated_at = now()
       FROM (VALUES ${tuples.join(', ')}) AS v(verse_id, volume)
       WHERE t.verse_id = v.verse_id
         AND t.volume_uasset_24h IS DISTINCT FROM v.volume
       RETURNING t.verse_id::text AS verse_id`,
      params,
    );
    for (const row of result.rows) writtenVerses.add(row.verse_id);
    await pacer.pace(result.rowCount ?? 0, deps.signal);
  };
  for (let start = 0; start < sortedCandidates.length; start += VOLUME_WRITE_BATCH_VERSES) {
    deps.signal?.throwIfAborted();
    const batch = sortedCandidates.slice(start, start + VOLUME_WRITE_BATCH_VERSES);
    try {
      await writeVolumeBatch(batch);
    } catch (error) {
      if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
      // An unreachable pool cannot be fixed by smaller statements: fall back
      // only for failures a single row can avoid (data/integrity errors).
      if (!canRetryPerRow(error)) throw error;
      log.warn(
        { verses: batch.length, error: errorMessage(error) },
        'rollup lane volume batch write failed; retrying verse by verse',
      );
      // A bad row must not park the rest of its batch: retry one verse at a
      // time so the failure is attributed to the row that caused it.
      for (const verseId of batch) {
        try {
          await writeVolumeBatch([verseId]);
        } catch (inner) {
          if (deps.signal?.aborted) throw inner;
          if (!canRetryPerRow(inner)) throw inner;
          log.error(
            { verseId: verseId.toString(), error: errorMessage(inner) },
            'rollup lane volume write failed',
          );
        }
      }
    }
  }

  await deps.hooks?.beforePrune?.();
  deps.signal?.throwIfAborted();

  const pruned = await deps.pool.query(
    `DELETE FROM verse_volume_hour
     WHERE hour_start < TIMESTAMPTZ 'epoch' + $1::bigint * INTERVAL '1 second'`,
    [(now - VOLUME_RETENTION_SECONDS).toString()],
  );

  // Every-chain APR failure must surface as a lane error (health's lastError),
  // not as a successful no-op; the volume write above is independent and has
  // already committed.
  if (deps.config.chains.length > 0 && aprChainsOk === 0) {
    throw new Error('rollup lane APR read failed on every chain');
  }
  // A single chain that stays degraded must surface too: its decay gate is
  // closed, so a green lane would silently freeze that chain's APR column.
  if (aprFailuresSeen >= APR_FAILURE_THRESHOLD) {
    throw new Error(`rollup lane APR read degraded for ${aprFailuresSeen} consecutive rounds`);
  }

  return {
    scanned: new Set([...candidateIds, ...aprTouched]).size,
    written: writtenVerses.size,
    upsertedBuckets,
    deletedBuckets: pruned.rowCount ?? 0,
  };
}

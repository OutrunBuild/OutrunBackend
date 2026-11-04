// Health snapshot (spec §8.3, §14, §15): one machine-readable JSON report for
// ops and the site. It surfaces the per-chain watermark, heartbeat age, the
// chains that lag the newest one, sort keys whose null ratio exceeds 5%, the
// unpriced-treasury tally the treasury lane counted, and the worker's
// "indexer not ready" state. It is strictly read-only: the only writes are the
// explicit record*() helpers the worker/backfill call to persist lane results
// the report then reads.
//
// The two worker-owned state records live in service_heartbeat (id, beat_at,
// note) — the schema's generic liveness row. Their notes are JSON so the
// report stays machine-readable without a schema change:
//   indexer-readiness: { ready, reason, chainId, checkedAt }
//   treasury-lane:     { unpricedAssets: { UETH: 2, ... }, checkedAt }
import { pathToFileURL } from 'node:url';

import type { Pool } from 'pg';

import { loadConfig, type Config } from './config.ts';
import { createDatabasePool } from './db.ts';
import { beatHeartbeat } from './ingest/watermark.ts';
import type { TreasuryRefreshResult } from './lanes/treasury.ts';
import { logger } from './logger.ts';
import { errorMessageOf } from './redact.ts';
import { WHITELIST, type TreasurySymbol } from './metrics/treasury-assets.ts';

export const WORKER_HEARTBEAT_ID = 'worker';
export const INDEXER_READINESS_ID = 'indexer-readiness';
export const TREASURY_LANE_ID = 'treasury-lane';
/** The daily reconcile lane's diff report (written by src/lanes/reconcile.ts). */
export const RECONCILE_LANE_ID = 'reconcile-lane';

/** Spec §3.3/§15: "可用行占比 <95%" — a sort key that is null on >5% of rows is a data problem. */
export const NULL_RATIO_THRESHOLD = 0.05;

/** A chain whose watermark trails the newest configured chain by more than this is lagging. */
export const DEFAULT_LAG_SECONDS = 3_600;

/** The site falls back to live after an hour without a beat (spec §9); health uses the same line. */
export const DEFAULT_HEARTBEAT_STALE_SECONDS = 3_600;

/** Per-chain ranking keys that stayed on verse_metrics (spec §14). */
export const SORT_KEY_COLUMNS = [
  'progress_sort',
  'created_at',
  'ends_at',
  'unlocks_at',
] as const;

/** Verse-level ranking keys now stored once per verse in verse_totals. */
export const VERSE_SORT_KEY_COLUMNS = [
  'market_cap_uasset',
  'size_uasset',
  'volume_uasset_24h',
  'omni_holders',
  'staking_apr',
  'treasury_usd',
] as const;

export type SortKeyColumn = (typeof SORT_KEY_COLUMNS)[number];
export type VerseSortKeyColumn = (typeof VERSE_SORT_KEY_COLUMNS)[number];

export type HealthDeps = {
  pool: Pool;
  config: Pick<Config, 'chains'>;
  /** Relative watermark lag window, seconds. */
  lagSeconds?: number;
  /** Heartbeat age at which the worker is considered dead, seconds. */
  heartbeatStaleSeconds?: number;
  /** Null-ratio alarm line, 0..1. */
  nullRatioThreshold?: number;
  now?: () => Date;
};

export type IndexerState = {
  /** null = no worker ever recorded a state. */
  ready: boolean | null;
  reason: string | null;
  chainId: number | null;
  checkedAt: string | null;
};

/** Last reconcile diff the worker persisted, or zeroed before the first run. */
export type ReconcileState = {
  lastRunAt: string | null;
  fixed: number;
  mismatched: number;
  missing: number;
  /** Examined rows whose updated_at was older than the 7-day dormant line. */
  dormantCandidates: number;
  /** Whole-table rotation period (max over chains); null when unknown. */
  coverageDays: number | null;
  /** Verses whose landed_chain_ids != the stored-row set; null = probe failed. */
  landedDivergent: number | null;
  /** Swallowed failures in the last round. */
  errors: number;
  /** True when the last round did not complete on every configured chain. */
  partial: boolean;
  /** Chains whose last round did not complete. */
  partialChains: number[];
};

export type ChainHealth = {
  chainId: number;
  backfillDone: boolean;
  lastActivityTs: string | null;
  lastActivityVerse: string | null;
  scannedThroughTs: string | null;
  updatedAt: string | null;
  /** Age of the newest indexed activity, seconds; null before the first scan. */
  watermarkAgeSeconds: number | null;
  lagging: boolean;
};

export type NullRatioEntry = {
  chainId: number;
  column: SortKeyColumn;
  rows: number;
  nulls: number;
  nullRatio: number;
};

/** Same alarm for the verse-level keys now stored in verse_totals. */
export type VerseNullRatioEntry = {
  column: VerseSortKeyColumn;
  rows: number;
  nulls: number;
  nullRatio: number;
};

export type HealthReport = {
  /** Indexer ready, heartbeat fresh, no lagging chain. Data-quality warnings do not flip it. */
  ok: boolean;
  generatedAt: string;
  heartbeat: {
    id: string;
    beatAt: string | null;
    ageSeconds: number | null;
    stale: boolean;
  };
  indexer: IndexerState;
  reconcile: ReconcileState;
  /** Treasury lane cadence/freshness, from its heartbeat note. */
  treasury: TreasuryState;
  chains: ChainHealth[];
  laggingChains: number[];
  /** Only sort keys above the threshold (nulls > 0 and ratio > threshold). */
  sortKeyNullRatios: NullRatioEntry[];
  /** Verse-level sort keys (verse_totals) above the same threshold. */
  verseSortKeyNullRatios: VerseNullRatioEntry[];
  unpricedTreasuryAssets: Partial<Record<TreasurySymbol, number>>;
  unpricedTreasuryAssetTotal: number;
};

/** The treasury lane's self-reported pacing: effective interval and freshness. */
export type TreasuryState = {
  /** max(configured interval, 2 × lastDurationMs). */
  intervalMs: number | null;
  /** Duration of the last real revaluation pass. */
  lastDurationMs: number | null;
  /** Age of the last treasury lane beat (a skipped pass still counts). */
  freshnessSeconds: number | null;
  /** Target period for one full pass over verse_totals, seconds. */
  targetCycleSeconds: number | null;
  /** ceil(rows / budgetPerSecond): the measured full-cycle period, seconds. */
  measuredCycleSeconds: number | null;
  /** Verses refreshed per second by the rolling window. */
  budgetPerSecond: number | null;
  /** Decimal string of the rotation cursor (0 = wrapped to the start). */
  cursor: string | null;
};

type HeartbeatRow = { id: string; beat_at: Date; note: string | null; age_seconds: string | number };

type SyncStateRow = {
  chain_id: number;
  backfill_done: boolean;
  last_activity_ts: string;
  last_activity_verse: string | null;
  scanned_through_ts: string;
  updated_at: Date;
};

function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

/** Persist the worker's startup self-check outcome for health to report. */
export async function recordIndexerReadiness(
  pool: Pool,
  state: { ready: boolean; reason: string | null; chainId: number | null },
): Promise<void> {
  await beatHeartbeat(pool, {
    id: INDEXER_READINESS_ID,
    note: JSON.stringify({ ...state, checkedAt: new Date().toISOString() }),
  });
}

/** The pass summary the lane persists; older callers may supply only the tally. */
export type TreasurySummaryInput = Pick<TreasuryRefreshResult, 'unpricedAssets'> &
  Partial<
    Pick<
      TreasuryRefreshResult,
      | 'candidates'
      | 'written'
      | 'skippedStable'
      | 'skippedUnchangedPrices'
      | 'durationMs'
      | 'priceHash'
      | 'intervalMs'
      | 'lastDurationMs'
      | 'targetCycleSeconds'
      | 'budgetPerSecond'
      | 'measuredCycleSeconds'
      | 'cursor'
    >
  >;

/** Persist the treasury lane's last pass: the tally health reads plus pacing. */
export async function recordTreasurySummary(
  pool: Pool,
  result: TreasurySummaryInput,
): Promise<void> {
  await beatHeartbeat(pool, {
    id: TREASURY_LANE_ID,
    note: JSON.stringify({
      unpricedAssets: result.unpricedAssets,
      ...(result.priceHash === undefined ? {} : { priceHash: result.priceHash }),
      ...(result.candidates === undefined ? {} : { candidates: result.candidates }),
      ...(result.written === undefined ? {} : { written: result.written }),
      ...(result.skippedStable === undefined ? {} : { skippedStable: result.skippedStable }),
      ...(result.skippedUnchangedPrices === undefined
        ? {}
        : { skippedUnchangedPrices: result.skippedUnchangedPrices }),
      ...(result.durationMs === undefined ? {} : { durationMs: result.durationMs }),
      ...(result.intervalMs === undefined ? {} : { intervalMs: result.intervalMs }),
      ...(result.lastDurationMs === undefined ? {} : { lastDurationMs: result.lastDurationMs }),
      ...(result.targetCycleSeconds === undefined
        ? {}
        : { targetCycleSeconds: result.targetCycleSeconds }),
      ...(result.budgetPerSecond === undefined
        ? {}
        : { budgetPerSecond: result.budgetPerSecond }),
      ...(result.measuredCycleSeconds === undefined
        ? {}
        : { measuredCycleSeconds: result.measuredCycleSeconds }),
      ...(result.cursor === undefined ? {} : { cursor: result.cursor }),
      checkedAt: new Date().toISOString(),
    }),
  });
}

function parseReadiness(note: string | null): IndexerState {
  if (note === null) return { ready: null, reason: null, chainId: null, checkedAt: null };
  try {
    const parsed: unknown = JSON.parse(note);
    if (typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)) {
      const record = parsed as Record<string, unknown>;
      if (typeof record.ready === 'boolean') {
        return {
          ready: record.ready,
          reason: typeof record.reason === 'string' ? record.reason : null,
          chainId: typeof record.chainId === 'number' ? record.chainId : null,
          checkedAt: typeof record.checkedAt === 'string' ? record.checkedAt : null,
        };
      }
    }
  } catch {
    // Unreadable note: report it as unknown instead of guessing a state.
  }
  return { ready: null, reason: 'unreadable readiness record', chainId: null, checkedAt: null };
}

const KNOWN_SYMBOLS: ReadonlySet<string> = new Set<string>(WHITELIST);

function isTreasurySymbol(value: string): value is TreasurySymbol {
  return KNOWN_SYMBOLS.has(value);
}

function safeCount(value: unknown): number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

function nullableCount(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : null;
}

function chainIdList(value: unknown): number[] {
  if (!Array.isArray(value)) return [];
  const out: number[] = [];
  for (const entry of value) {
    if (typeof entry === 'number' && Number.isSafeInteger(entry) && entry > 0) out.push(entry);
  }
  return out;
}

/**
 * Reconcile diff note -> health field. A missing note is the pre-first-run
 * state (zeros); an unreadable note is reported as partial so corruption is
 * visible instead of silently looking clean. Counts are exact integers;
 * anything else falls back to zero rather than guessing.
 */
function parseReconcile(note: string | null, beatAt: Date | null): ReconcileState {
  const empty: ReconcileState = {
    lastRunAt: beatAt === null ? null : beatAt.toISOString(),
    fixed: 0,
    mismatched: 0,
    missing: 0,
    dormantCandidates: 0,
    coverageDays: null,
    landedDivergent: null,
    errors: 0,
    partial: false,
    partialChains: [],
  };
  if (note === null) return empty;
  const corrupt = { ...empty, errors: 1, partial: true, partialChains: [] };
  let parsed: unknown;
  try {
    parsed = JSON.parse(note);
  } catch {
    return corrupt;
  }
  // Valid JSON of the wrong shape (array, scalar, null) is corruption, not a
  // clean zero report: a consumer must not read it as "nothing wrong".
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return corrupt;
  const record = parsed as Record<string, unknown>;
  return {
    lastRunAt: typeof record.generatedAt === 'string' ? record.generatedAt : empty.lastRunAt,
    fixed: safeCount(record.fixed),
    mismatched: safeCount(record.mismatched),
    missing: safeCount(record.missing),
    dormantCandidates: safeCount(record.dormantCandidates),
    coverageDays: nullableCount(record.coverageDays),
    landedDivergent: nullableCount(record.landedDivergent),
    errors: safeCount(record.errors),
    partial: record.partial === true,
    partialChains: chainIdList(record.partialChains),
  };
}

type ParsedTreasuryNote = {
  unpricedAssets: Partial<Record<TreasurySymbol, number>>;
  intervalMs: number | null;
  lastDurationMs: number | null;
  targetCycleSeconds: number | null;
  measuredCycleSeconds: number | null;
  budgetPerSecond: number | null;
  cursor: string | null;
};

function decimalCursor(value: unknown): string | null {
  return typeof value === 'string' && /^\d+$/.test(value) ? value : null;
}

function parseTreasurySummary(note: string | null): ParsedTreasuryNote {
  const empty: ParsedTreasuryNote = {
    unpricedAssets: {},
    intervalMs: null,
    lastDurationMs: null,
    targetCycleSeconds: null,
    measuredCycleSeconds: null,
    budgetPerSecond: null,
    cursor: null,
  };
  if (note === null) return empty;
  try {
    const parsed: unknown = JSON.parse(note);
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return empty;
    const record = parsed as Record<string, unknown>;
    const assets = record.unpricedAssets;
    const unpricedAssets: Partial<Record<TreasurySymbol, number>> = {};
    if (typeof assets === 'object' && assets !== null && !Array.isArray(assets)) {
      for (const [symbol, count] of Object.entries(assets)) {
        if (!isTreasurySymbol(symbol)) continue;
        if (typeof count !== 'number' || !Number.isSafeInteger(count) || count <= 0) continue;
        unpricedAssets[symbol] = count;
      }
    }
    return {
      unpricedAssets,
      intervalMs: nullableCount(record.intervalMs),
      lastDurationMs: nullableCount(record.lastDurationMs),
      targetCycleSeconds: nullableCount(record.targetCycleSeconds),
      measuredCycleSeconds: nullableCount(record.measuredCycleSeconds),
      budgetPerSecond: nullableCount(record.budgetPerSecond),
      cursor: decimalCursor(record.cursor),
    };
  } catch {
    return empty;
  }
}

/**
 * One read-only snapshot. Ages come from Postgres' now() (same clock as the
 * rows) and counts are exact integers; money-path columns are never read as
 * numbers here — only their null-ness is.
 */
export async function health(deps: HealthDeps): Promise<HealthReport> {
  const lagSeconds = deps.lagSeconds ?? DEFAULT_LAG_SECONDS;
  const staleSeconds = deps.heartbeatStaleSeconds ?? DEFAULT_HEARTBEAT_STALE_SECONDS;
  const nullThreshold = deps.nullRatioThreshold ?? NULL_RATIO_THRESHOLD;
  const now = deps.now ?? (() => new Date());
  const generatedAt = now();

  const heartbeats = await deps.pool.query<HeartbeatRow>(
    `SELECT id, beat_at, note, EXTRACT(EPOCH FROM (now() - beat_at)) AS age_seconds
     FROM service_heartbeat`,
  );
  const beatRow = heartbeats.rows.find((row) => row.id === WORKER_HEARTBEAT_ID);
  const beatAge = beatRow === undefined ? null : Number(beatRow.age_seconds);
  const beatAt = beatRow === undefined ? null : beatRow.beat_at.toISOString();
  const heartbeat = {
    id: WORKER_HEARTBEAT_ID,
    beatAt,
    ageSeconds: beatAge,
    stale: beatAge === null || beatAge > staleSeconds,
  };

  const readinessRow = heartbeats.rows.find((row) => row.id === INDEXER_READINESS_ID);
  const indexer = parseReadiness(readinessRow?.note ?? null);

  const reconcileRow = heartbeats.rows.find((row) => row.id === RECONCILE_LANE_ID);
  const reconcile = parseReconcile(
    reconcileRow?.note ?? null,
    reconcileRow?.beat_at ?? null,
  );

  const treasuryRow = heartbeats.rows.find((row) => row.id === TREASURY_LANE_ID);
  const treasuryNote = parseTreasurySummary(treasuryRow?.note ?? null);
  const unpricedTreasuryAssets = treasuryNote.unpricedAssets;
  const unpricedTreasuryAssetTotal = Object.values(unpricedTreasuryAssets).reduce(
    (sum, count) => sum + (count ?? 0),
    0,
  );
  const treasury: TreasuryState = {
    intervalMs: treasuryNote.intervalMs,
    lastDurationMs: treasuryNote.lastDurationMs,
    freshnessSeconds: treasuryRow === undefined ? null : Number(treasuryRow.age_seconds),
    targetCycleSeconds: treasuryNote.targetCycleSeconds,
    measuredCycleSeconds: treasuryNote.measuredCycleSeconds,
    budgetPerSecond: treasuryNote.budgetPerSecond,
    cursor: treasuryNote.cursor,
  };

  const syncRows = await deps.pool.query<SyncStateRow>(
    `SELECT chain_id, backfill_done, last_activity_ts::text AS last_activity_ts,
            last_activity_verse::text AS last_activity_verse,
            scanned_through_ts::text AS scanned_through_ts, updated_at
     FROM sync_state`,
  );
  const byChain = new Map(syncRows.rows.map((row) => [row.chain_id, row]));
  let maxTs = 0n;
  for (const row of syncRows.rows) {
    const ts = BigInt(row.last_activity_ts);
    if (ts > maxTs) maxTs = ts;
  }
  const nowSeconds = BigInt(Math.floor(generatedAt.getTime() / 1000));

  const laggingChains: number[] = [];
  const chains: ChainHealth[] = deps.config.chains.map((chainId) => {
    const row = byChain.get(chainId);
    if (row === undefined) {
      // A configured chain with no watermark has never been scanned: it is
      // behind every chain that has (spec §8.3 "落后链").
      laggingChains.push(chainId);
      return {
        chainId,
        backfillDone: false,
        lastActivityTs: null,
        lastActivityVerse: null,
        scannedThroughTs: null,
        updatedAt: null,
        watermarkAgeSeconds: null,
        lagging: true,
      };
    }
    const ts = BigInt(row.last_activity_ts);
    // Relative lag: a chain whose watermark trails the newest configured chain
    // by more than the window has not ingested the same activity. An idle chain
    // (no new verses for a long time) can look lagging this way — the signal is
    // deliberately conservative; watermarkAgeSeconds carries the raw age.
    const lagging = maxTs > 0n && maxTs - ts > BigInt(lagSeconds);
    if (lagging) laggingChains.push(chainId);
    return {
      chainId,
      backfillDone: row.backfill_done,
      lastActivityTs: row.last_activity_ts,
      lastActivityVerse: row.last_activity_verse,
      scannedThroughTs: row.scanned_through_ts,
      updatedAt: row.updated_at.toISOString(),
      // How long ago the newest indexed activity happened (information only:
      // an idle chain legitimately has an old watermark).
      watermarkAgeSeconds: nowSeconds > ts ? Number(nowSeconds - ts) : 0,
      lagging,
    };
  });

  const nullColumns = SORT_KEY_COLUMNS.map(
    (column) => `count(*) FILTER (WHERE ${column} IS NULL)::text AS "null_${column}"`,
  ).join(', ');
  const ratioRows = await deps.pool.query<Record<string, string | number>>(
    `SELECT chain_id, count(*)::text AS total, ${nullColumns}
     FROM verse_metrics GROUP BY chain_id ORDER BY chain_id`,
  );
  const sortKeyNullRatios: NullRatioEntry[] = [];
  for (const row of ratioRows.rows) {
    const rows = Number(row.total);
    if (rows <= 0) continue;
    for (const column of SORT_KEY_COLUMNS) {
      const nulls = Number(row[`null_${column}`] ?? 0);
      const nullRatio = nulls / rows;
      if (nulls > 0 && nullRatio > nullThreshold) {
        sortKeyNullRatios.push({ chainId: Number(row.chain_id), column, rows, nulls, nullRatio });
      }
    }
  }

  const verseNullColumns = VERSE_SORT_KEY_COLUMNS.map(
    (column) => `count(*) FILTER (WHERE ${column} IS NULL)::text AS "null_${column}"`,
  ).join(', ');
  const verseRatioRows = await deps.pool.query<Record<string, string | number>>(
    `SELECT count(*)::text AS total, ${verseNullColumns} FROM verse_totals`,
  );
  const verseSortKeyNullRatios: VerseNullRatioEntry[] = [];
  const verseRows = Number(verseRatioRows.rows[0]?.total ?? 0);
  if (verseRows > 0) {
    for (const column of VERSE_SORT_KEY_COLUMNS) {
      const nulls = Number(verseRatioRows.rows[0]?.[`null_${column}`] ?? 0);
      const nullRatio = nulls / verseRows;
      if (nulls > 0 && nullRatio > nullThreshold) {
        verseSortKeyNullRatios.push({ column, rows: verseRows, nulls, nullRatio });
      }
    }
  }

  return {
    ok: indexer.ready === true && !heartbeat.stale && laggingChains.length === 0,
    generatedAt: generatedAt.toISOString(),
    heartbeat,
    indexer,
    reconcile,
    treasury,
    chains,
    laggingChains,
    sortKeyNullRatios,
    verseSortKeyNullRatios,
    unpricedTreasuryAssets,
    unpricedTreasuryAssetTotal,
  };
}

/** The CLI's single serialization path; the reconcile block is part of it. */
export function renderHealthReport(report: HealthReport): string {
  return JSON.stringify(report);
}

async function main(): Promise<void> {
  const config = loadConfig();
  const pool = createDatabasePool(config.databaseUrl);
  try {
    const report = await health({ pool, config });
    process.stdout.write(`${renderHealthReport(report)}\n`);
  } finally {
    await pool.end();
  }
}

if (process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error: unknown) => {
    logger.error({ error: errorMessage(error) }, 'health probe failed');
    process.exitCode = 1;
  });
}

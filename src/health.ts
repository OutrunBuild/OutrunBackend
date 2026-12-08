// Health snapshot: one machine-readable JSON report for
// ops and the site. It surfaces the per-chain watermark, heartbeat age, the
// chains that lag the newest one, sort keys whose null ratio exceeds 5%, the
// unpriced-treasury tally the treasury lane counted, and the worker's
// "indexer not ready" state. It is strictly read-only: the only writes are the
// explicit record*() helpers the worker/backfill call to persist lane results
// the report then reads.
//
// The worker-owned state records live in service_heartbeat (id, beat_at,
// note) — the schema's generic liveness row. Their notes are JSON so the
// report stays machine-readable without a schema change:
//   indexer-readiness: { ready, reason, chainId, checkedAt }
//   treasury-lane:     { unpricedAssets: { UETH: 2, ... }, checkedAt }
//   structure-lane / price-lane / rollup-lane:
//                      { intervalMs, runs, skipped, lastError, lastStartedAt, lastFinishedAt }
import { pathToFileURL } from 'node:url';

import type { Pool } from 'pg';

import { loadConfig, type Config } from './config.ts';
import { createDatabasePool } from './db.ts';
import { DIRTY_MAX_ATTEMPTS, type DirtyLane } from './ingest/dirty.ts';
import { beatHeartbeat } from './ingest/watermark.ts';
import type { TreasuryRefreshResult } from './lanes/treasury.ts';
import { logger } from './logger.ts';
import { errorMessageOf } from './redact.ts';
import { WHITELIST, type TreasurySymbol } from './metrics/treasury-assets.ts';

export const WORKER_HEARTBEAT_ID = 'worker';
/** Written once when a worker acquires the lock; lets health distinguish "lane
 *  has not run yet" from "lane never ran while the process aged". */
export const WORKER_START_ID = 'worker-start';
export const INDEXER_READINESS_ID = 'indexer-readiness';
export const TREASURY_LANE_ID = 'treasury-lane';
/** The governance-event feed's cursor row (written by src/lanes/treasury.ts). */
export const TREASURY_EVENTS_LANE_ID = 'treasury-events';
/** The daily reconcile lane's diff report (written by src/lanes/reconcile.ts). */
export const RECONCILE_LANE_ID = 'reconcile-lane';
/** Per-round lane heartbeat rows; treasury/reconcile persist their own notes. */
export const STRUCTURE_LANE_ID = 'structure-lane';
export const PRICE_LANE_ID = 'price-lane';
export const ROLLUP_LANE_ID = 'rollup-lane';

/**
 * Lanes whose liveness health reports. `fallbackMs` is the default cadence,
 * used when a note does not carry its own interval (the reconcile report is
 * such a note). A lane is stale at 2x cadence.
 */
export const LANE_HEARTBEATS = [
  { lane: 'structure', id: STRUCTURE_LANE_ID, fallbackMs: 5 * 60_000 },
  { lane: 'price', id: PRICE_LANE_ID, fallbackMs: 10 * 60_000 },
  { lane: 'rollup', id: ROLLUP_LANE_ID, fallbackMs: 60 * 60_000 },
  { lane: 'treasury', id: TREASURY_LANE_ID, fallbackMs: 20 * 60_000 },
  // Matches RECONCILE_LANE_MS (1 day).
  { lane: 'reconcile', id: RECONCILE_LANE_ID, fallbackMs: 24 * 60 * 60_000 },
] as const;

export type LaneHeartbeatName = (typeof LANE_HEARTBEATS)[number]['lane'];

/** A sort key that is null on >5% of rows is a data problem. */
export const NULL_RATIO_THRESHOLD = 0.05;

/** A chain whose watermark trails the newest configured chain by more than this is lagging. */
export const DEFAULT_LAG_SECONDS = 3_600;

/** The site falls back to live after an hour without a beat; health uses the same line. */
export const DEFAULT_HEARTBEAT_STALE_SECONDS = 3_600;

/** Per-chain ranking keys stored on verse_metrics. */
export const SORT_KEY_COLUMNS = [
  'progress_sort',
  'created_at',
  'ends_at',
  'unlocks_at',
] as const;

/** Verse-level ranking keys stored once per verse in verse_totals. */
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
  /** Rotation-window rows older than the 7-day dormant line (includes Graph-missing rows). */
  dormantCandidates: number;
  /** Whole-table rotation period (max over chains); null when unknown. */
  coverageDays: number | null;
  /**
   * Verses whose landed_chain_ids != the stored-row set; null = the probe
   * failed or was skipped by a shutdown.
   */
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

/** Same alarm for the verse-level keys stored in verse_totals. */
export type VerseNullRatioEntry = {
  column: VerseSortKeyColumn;
  rows: number;
  nulls: number;
  nullRatio: number;
};

/** One dirty lane's queue depth, split at the retry cap. */
export type DirtyRetryState = {
  lane: DirtyLane;
  /** Rows still under DIRTY_MAX_ATTEMPTS; the timed lane will take these. */
  pending: number;
  /** Rows parked at DIRTY_MAX_ATTEMPTS; they need reconcile or a manual clear. */
  exhausted: number;
};

/** One lane's liveness, assembled from its service_heartbeat row. */
export type LaneHealth = {
  lane: LaneHeartbeatName;
  beatAt: string | null;
  ageSeconds: number | null;
  /** Cadence reported by the lane (fallback: the default one). */
  intervalMs: number;
  /** Age above 2x the cadence. A missing row is not stale: the lane may not have run yet. */
  stale: boolean;
  /** Last round's error: generic lanes from the note, treasury from its event feed,
   *  reconcile from a partial round. */
  lastError: string | null;
  runs: number | null;
  skipped: number | null;
};

/** Shared ops message for a failed governance-event feed (worker status + health). */
export function treasuryEventFeedError(chains: readonly number[]): string {
  return `treasury event feed failed on chain(s) ${chains.join(', ')}`;
}

export type HealthReport = {
  /** Indexer ready, worker heartbeat fresh, no lagging chain, no stale/failed lane.
   *  Data-quality counts (null ratios, unpriced assets, reconcile mismatches) do not flip it. */
  ok: boolean;
  generatedAt: string;
  heartbeat: {
    id: string;
    beatAt: string | null;
    ageSeconds: number | null;
    stale: boolean;
  };
  indexer: IndexerState;
  /** Per-lane liveness: age, cadence, stale flag, last error. */
  lanes: LaneHealth[];
  reconcile: ReconcileState;
  /** Retry queue depth per lane; exhausted rows are the ones lanes stopped taking. */
  dirty: DirtyRetryState[];
  /** Treasury lane cadence/freshness, from its heartbeat note. */
  treasury: TreasuryState;
  /** Governance-event feed cursor health, from the `treasury-events` note. */
  treasuryEvents: TreasuryEventFeedState;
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
  /** Full-cycle period: the measured spacing of the last two real passes times
   *  the passes one rotation takes, seconds; null before two passes. */
  measuredCycleSeconds: number | null;
  /** Verses refreshed per second by the rolling window. */
  budgetPerSecond: number | null;
  /** Decimal string of the rotation cursor (0 = wrapped to the start). */
  cursor: string | null;
  /** Age of the price snapshot the last pass valued with, seconds (null = never read). */
  priceSnapshotAgeSeconds: number | null;
};

/**
 * Treasury governance-event feed state. `errorChains` is written by the lane's
 * last poll; a non-empty list means those chains' income/spend/claim
 * invalidations are not flowing (the DB snapshots will go stale).
 */
export type TreasuryEventFeedState = {
  errorChains: number[];
  /** ISO timestamp of the last cursor write (null = never polled). */
  checkedAt: string | null;
  /** Age of the cursor row, seconds (null = never polled). */
  ageSeconds: number | null;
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

/** The pass summary the lane persists; only the tally is required. */
export type TreasurySummaryInput = Pick<TreasuryRefreshResult, 'unpricedAssets'> &
  Partial<
    Pick<
      TreasuryRefreshResult,
      | 'candidates'
      | 'written'
      | 'skippedStable'
      | 'skippedUnchangedPrices'
      | 'durationMs'
      | 'intervalMs'
      | 'lastDurationMs'
      | 'skipped'
      | 'targetCycleSeconds'
      | 'budgetPerSecond'
      | 'measuredCycleSeconds'
      | 'cursor'
    >
  > & {
    priceHash?: string | null;
    previousRoundAt?: number | null;
    priceSnapshotAgeSeconds?: number | null;
  };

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
      ...(result.skipped === undefined ? {} : { skipped: result.skipped }),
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
      // Lane state, not a health field: the start time the next pass measures its cycle from.
      ...(result.previousRoundAt === undefined ? {} : { previousRoundAt: result.previousRoundAt }),
      ...(result.priceSnapshotAgeSeconds === undefined
        ? {}
        : { priceSnapshotAgeSeconds: result.priceSnapshotAgeSeconds }),
      checkedAt: new Date().toISOString(),
    }),
  });
}

/**
 * Lane errors carried by the worker heartbeat note. The generic lanes persist
 * their own note; treasury and reconcile keep worker-level failures in memory,
 * so this is the only durable copy of those. A malformed note is ignored (the
 * lane rows remain authoritative); a string value is a lane error.
 */
function parseWorkerLaneErrors(note: string | null): Map<string, string> {
  const out = new Map<string, string>();
  if (note === null) return out;
  let parsed: unknown;
  try {
    parsed = JSON.parse(note);
  } catch {
    return out;
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return out;
  const lanes = (parsed as Record<string, unknown>).lanes;
  if (typeof lanes !== 'object' || lanes === null || Array.isArray(lanes)) return out;
  for (const [lane, value] of Object.entries(lanes)) {
    if (typeof value === 'string' && value.length > 0) out.set(lane, value);
  }
  return out;
}

function parseReadiness(note: string | null): IndexerState {  if (note === null) return { ready: null, reason: null, chainId: null, checkedAt: null };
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
  priceSnapshotAgeSeconds: number | null;
  /** True when a note exists but cannot be read; a missing note is not corruption. */
  corrupt: boolean;
};

function decimalCursor(value: unknown): string | null {
  return typeof value === 'string' && /^\d+$/.test(value) ? value : null;
}

/** The event feed state plus whether its note could be read at all. */
type ParsedTreasuryEventFeed = TreasuryEventFeedState & { corrupt: boolean };

function parseTreasuryEventFeed(
  note: string | null,
  ageSeconds: number | null,
): ParsedTreasuryEventFeed {
  const empty: ParsedTreasuryEventFeed = {
    errorChains: [],
    checkedAt: null,
    ageSeconds,
    corrupt: false,
  };
  if (note === null) return empty;
  // An unreadable note is corruption, not a clean "no chain failed".
  const corrupt: ParsedTreasuryEventFeed = { ...empty, corrupt: true };
  try {
    const parsed = JSON.parse(note) as unknown;
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return corrupt;
    const record = parsed as Record<string, unknown>;
    const errorChains = Array.isArray(record.errorChains)
      ? record.errorChains.filter(
          (value): value is number => typeof value === 'number' && Number.isSafeInteger(value),
        )
      : [];
    const checkedAt = typeof record.checkedAt === 'string' ? record.checkedAt : null;
    return { errorChains: [...new Set(errorChains)], checkedAt, ageSeconds, corrupt: false };
  } catch {
    return corrupt;
  }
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
    priceSnapshotAgeSeconds: null,
    corrupt: false,
  };
  if (note === null) return empty;
  // An unreadable note is corruption — the unpriced tally is unknown, not a
  // clean zero — by the same rule as parseReconcile.
  const corrupt: ParsedTreasuryNote = { ...empty, corrupt: true };
  try {
    const parsed: unknown = JSON.parse(note);
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return corrupt;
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
      priceSnapshotAgeSeconds: nullableCount(record.priceSnapshotAgeSeconds),
      corrupt: false,
    };
  } catch {
    return corrupt;
  }
}

type ParsedLaneNote = {
  intervalMs: number | null;
  lastError: string | null;
  runs: number | null;
  skipped: number | null;
  /** True when a note exists but cannot be read; a missing note is not corruption. */
  corrupt: boolean;
};

/**
 * Generic per-lane note written by the worker's tick(). Unknown fields read as
 * null; an unreadable note is flagged instead of reading as a clean round.
 */
function parseLaneNote(note: string | null): ParsedLaneNote {
  const empty: ParsedLaneNote = {
    intervalMs: null,
    lastError: null,
    runs: null,
    skipped: null,
    corrupt: false,
  };
  if (note === null) return empty;
  const corrupt: ParsedLaneNote = { ...empty, corrupt: true };
  try {
    const parsed: unknown = JSON.parse(note);
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return corrupt;
    const record = parsed as Record<string, unknown>;
    return {
      intervalMs: nullableCount(record.intervalMs),
      lastError:
        typeof record.lastError === 'string' && record.lastError.length > 0
          ? record.lastError
          : null,
      runs: nullableCount(record.runs),
      skipped: nullableCount(record.skipped),
      corrupt: false,
    };
  } catch {
    return corrupt;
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
  const workerLaneErrors = parseWorkerLaneErrors(beatRow?.note ?? null);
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
    priceSnapshotAgeSeconds: treasuryNote.priceSnapshotAgeSeconds,
  };

  const eventsRow = heartbeats.rows.find((row) => row.id === TREASURY_EVENTS_LANE_ID);
  // `corrupt` stays internal: the report's treasuryEvents block keeps its shape.
  const { corrupt: treasuryEventsCorrupt, ...treasuryEvents } = parseTreasuryEventFeed(
    eventsRow?.note ?? null,
    eventsRow === undefined ? null : Number(eventsRow.age_seconds),
  );

  const laneRows = new Map(heartbeats.rows.map((row) => [row.id, row]));
  // Without a worker-start row, a lane with no heartbeat is not stale: it may
  // not have run yet. With a start row, a lane that has never beaten while
  // the process is already past 2x its cadence is stale.
  const startRow = heartbeats.rows.find((row) => row.id === WORKER_START_ID);
  const processAgeSeconds = startRow === undefined ? null : Number(startRow.age_seconds);
  const lanes: LaneHealth[] = LANE_HEARTBEATS.map((spec) => {
    const row = laneRows.get(spec.id);
    const note = parseLaneNote(row?.note ?? null);
    const intervalMs = note.intervalMs ?? spec.fallbackMs;
    const ageSeconds = row === undefined ? null : Number(row.age_seconds);
    const stale =
      row === undefined
        ? processAgeSeconds !== null && processAgeSeconds * 1000 > intervalMs * 2
        : (ageSeconds ?? 0) * 1000 > intervalMs * 2;
    // The generic lanes carry the last round's error in the heartbeat note;
    // treasury's event feed contributes its own error (or a stale poll), and a
    // partial reconcile round is a lane failure too. The next clean round clears
    // each of them.
    let lastError: string | null = null;
    if (spec.lane === 'structure' || spec.lane === 'price' || spec.lane === 'rollup') {
      // An unreadable note is a failed round, not a clean one.
      lastError = note.corrupt ? 'lane heartbeat note is corrupt' : note.lastError;
    } else if (spec.lane === 'treasury') {
      const pollMs = treasuryNote.intervalMs ?? 20 * 60_000;
      if (treasuryNote.corrupt) {
        lastError = 'treasury summary note is corrupt';
      } else if (treasuryEventsCorrupt) {
        lastError = 'treasury event feed note is corrupt';
      } else if (treasuryEvents.errorChains.length > 0) {
        lastError = treasuryEventFeedError(treasuryEvents.errorChains);
      } else if (
        treasuryEvents.ageSeconds !== null &&
        treasuryEvents.ageSeconds * 1000 > pollMs * 2
      ) {
        lastError = 'treasury event feed has not polled for over 2x its cadence';
      }
    } else if (spec.lane === 'reconcile' && reconcile.partial) {
      lastError = `reconcile partial: ${reconcile.errors} error(s)`;
    }
    if (lastError === null) {
      lastError = workerLaneErrors.get(spec.lane) ?? null;
    }
    return {
      lane: spec.lane,
      beatAt: row === undefined ? null : row.beat_at.toISOString(),
      ageSeconds,
      intervalMs,
      stale,
      lastError,
      runs: note.runs,
      skipped: note.skipped,
    };
  });

  const syncRows = await deps.pool.query<SyncStateRow>(
    `SELECT chain_id, backfill_done, last_activity_ts::text AS last_activity_ts,
            last_activity_verse::text AS last_activity_verse,
            scanned_through_ts::text AS scanned_through_ts, updated_at
     FROM sync_state`,
  );
  const byChain = new Map(syncRows.rows.map((row) => [row.chain_id, row]));
  let maxTs = 0n;
  for (const row of syncRows.rows) {
    if (!deps.config.chains.includes(row.chain_id)) continue;
    const ts = BigInt(row.last_activity_ts);
    if (ts > maxTs) maxTs = ts;
  }
  const nowSeconds = BigInt(Math.floor(generatedAt.getTime() / 1000));

  const laggingChains: number[] = [];
  const chains: ChainHealth[] = deps.config.chains.map((chainId) => {
    const row = byChain.get(chainId);
    if (row === undefined) {
      // A configured chain with no watermark has never been scanned: it is
      // behind every chain that has one.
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
      // an idle chain legitimately has a stale watermark).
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

  const dirtyRows = await deps.pool.query<{
    lane: DirtyLane;
    pending: string;
    exhausted: string;
  }>(
    `SELECT lane,
            count(*) FILTER (WHERE attempts < $1)::text AS pending,
            count(*) FILTER (WHERE attempts >= $1)::text AS exhausted
     FROM dirty
     GROUP BY lane
     ORDER BY lane`,
    [DIRTY_MAX_ATTEMPTS],
  );
  const dirty: DirtyRetryState[] = dirtyRows.rows.map((row) => ({
    lane: row.lane,
    pending: Number(row.pending),
    exhausted: Number(row.exhausted),
  }));

  return {
    ok:
      indexer.ready === true &&
      !heartbeat.stale &&
      laggingChains.length === 0 &&
      // A lane that keeps failing or stops completing rounds is not "ok" even
      // while the worker-level beat stays fresh.
      lanes.every((lane) => !lane.stale && lane.lastError === null),
    generatedAt: generatedAt.toISOString(),
    heartbeat,
    indexer,
    lanes,
    reconcile,
    dirty,
    treasury,
    treasuryEvents,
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
    // A probe can parse JSON, but cron/supervisors also get a meaningful code:
    // 0 healthy, 2 unhealthy (1 stays reserved for the probe itself failing).
    if (!report.ok) process.exitCode = 2;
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

import { DIRTY_MAX_ATTEMPTS, type DirtyLane } from '../ingest/dirty.ts';

import {
  parseCandleWorker,
  parseLaneNote,
  parseReconcile,
  parseReadiness,
  parseTreasuryEventFeed,
  parseTreasurySummary,
  parseWorkerLaneErrors,
} from './parse.ts';
import {
  CANDLE_WORKER_HEARTBEAT_ID,
  INDEXER_READINESS_ID,
  LANE_HEARTBEATS,
  RECONCILE_LANE_ID,
  TREASURY_EVENTS_LANE_ID,
  TREASURY_LANE_ID,
  WORKER_HEARTBEAT_ID,
  WORKER_START_ID,
  treasuryEventFeedError,
} from './records.ts';
import type {
  ChainHealth,
  DirtyRetryState,
  HealthDeps,
  HealthReport,
  HeartbeatRow,
  LaneHealth,
  NullRatioEntry,
  SyncStateRow,
  TreasuryState,
  VerseNullRatioEntry,
} from './types.ts';

/** A sort key that is null on >5% of rows is a data problem. */
const NULL_RATIO_THRESHOLD = 0.05;

/** A chain whose watermark trails the newest configured chain by more than this is lagging. */
const DEFAULT_LAG_SECONDS = 3_600;

/** The site falls back to live after an hour without a beat; health uses the same line. */
const DEFAULT_HEARTBEAT_STALE_SECONDS = 3_600;

/** Per-chain ranking keys stored on verse_metrics. */
const SORT_KEY_COLUMNS = ['progress_sort', 'created_at', 'ends_at', 'unlocks_at'] as const;

/** Verse-level ranking keys stored once per verse in verse_totals. */
const VERSE_SORT_KEY_COLUMNS = [
  'market_cap_uasset',
  'size_uasset',
  'volume_uasset_24h',
  'omni_holders',
  'staking_apr',
  'treasury_usd',
] as const;

export type SortKeyColumn = (typeof SORT_KEY_COLUMNS)[number];
export type VerseSortKeyColumn = (typeof VERSE_SORT_KEY_COLUMNS)[number];

/**
 * One read-only snapshot. Ages come from Postgres' now() (same clock as the
 * rows) and counts are exact integers; money-path columns are never read as
 * numbers here — only their null-ness is.
 */
export async function health(deps: HealthDeps): Promise<HealthReport> {
  const generatedAt = new Date();
  const includeDataQuality = deps.includeDataQuality ?? true;

  const nullColumns = includeDataQuality
    ? SORT_KEY_COLUMNS.map(
        (column) => `count(*) FILTER (WHERE ${column} IS NULL)::text AS "null_${column}"`,
      ).join(', ')
    : null;
  const verseNullColumns = includeDataQuality
    ? VERSE_SORT_KEY_COLUMNS.map(
        (column) => `count(*) FILTER (WHERE ${column} IS NULL)::text AS "null_${column}"`,
      ).join(', ')
    : null;
  const [heartbeats, syncRows, ratioRows, verseRatioRows, dirtyRows] = await Promise.all([
    deps.pool.query<HeartbeatRow>(
      `SELECT id, beat_at, note, EXTRACT(EPOCH FROM (now() - beat_at)) AS age_seconds
       FROM service_heartbeat`,
    ),
    deps.pool.query<SyncStateRow>(
      `SELECT chain_id, backfill_done, last_activity_ts::text AS last_activity_ts,
              last_activity_verse::text AS last_activity_verse,
              scanned_through_ts::text AS scanned_through_ts, updated_at
       FROM sync_state`,
    ),
    nullColumns === null
      ? null
      : deps.pool.query<Record<string, string | number>>(
          `SELECT chain_id, count(*)::text AS total, ${nullColumns}
           FROM verse_metrics GROUP BY chain_id ORDER BY chain_id`,
        ),
    verseNullColumns === null
      ? null
      : deps.pool.query<Record<string, string | number>>(
          `SELECT count(*)::text AS total, ${verseNullColumns} FROM verse_totals`,
        ),
    deps.pool.query<{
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
    ),
  ]);

  const beatRow = heartbeats.rows.find((row) => row.id === WORKER_HEARTBEAT_ID);
  const beatAge = beatRow === undefined ? null : Number(beatRow.age_seconds);
  const beatAt = beatRow === undefined ? null : beatRow.beat_at.toISOString();
  const workerLaneErrors = parseWorkerLaneErrors(beatRow?.note ?? null);
  const heartbeat = {
    id: WORKER_HEARTBEAT_ID,
    beatAt,
    ageSeconds: beatAge,
    stale: beatAge === null || beatAge > DEFAULT_HEARTBEAT_STALE_SECONDS,
  };

  const readinessRow = heartbeats.rows.find((row) => row.id === INDEXER_READINESS_ID);
  const indexer = parseReadiness(readinessRow?.note ?? null);
  const candleRow = heartbeats.rows.find((row) => row.id === CANDLE_WORKER_HEARTBEAT_ID);
  const candle = parseCandleWorker(
    candleRow?.note ?? null,
    candleRow === undefined ? null : Number(candleRow.age_seconds),
  );

  const reconcileRow = heartbeats.rows.find((row) => row.id === RECONCILE_LANE_ID);
  const reconcile = parseReconcile(reconcileRow?.note ?? null, reconcileRow?.beat_at ?? null);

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
    const lagging = maxTs > 0n && maxTs - ts > BigInt(DEFAULT_LAG_SECONDS);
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

  const sortKeyNullRatios: NullRatioEntry[] = [];
  const verseSortKeyNullRatios: VerseNullRatioEntry[] = [];
  if (ratioRows !== null) {
    for (const row of ratioRows.rows) {
      const rows = Number(row.total);
      if (rows <= 0) continue;
      for (const column of SORT_KEY_COLUMNS) {
        const nulls = Number(row[`null_${column}`] ?? 0);
        const nullRatio = nulls / rows;
        if (nulls > 0 && nullRatio > NULL_RATIO_THRESHOLD) {
          sortKeyNullRatios.push({ chainId: Number(row.chain_id), column, rows, nulls, nullRatio });
        }
      }
    }
  }
  if (verseRatioRows !== null) {
    const verseRows = Number(verseRatioRows.rows[0]?.total ?? 0);
    if (verseRows > 0) {
      for (const column of VERSE_SORT_KEY_COLUMNS) {
        const nulls = Number(verseRatioRows.rows[0]?.[`null_${column}`] ?? 0);
        const nullRatio = nulls / verseRows;
        if (nulls > 0 && nullRatio > NULL_RATIO_THRESHOLD) {
          verseSortKeyNullRatios.push({ column, rows: verseRows, nulls, nullRatio });
        }
      }
    }
  }

  const dirty: DirtyRetryState[] = dirtyRows.rows.map((row) => ({
    lane: row.lane,
    pending: Number(row.pending),
    exhausted: Number(row.exhausted),
  }));

  return {
    ok:
      indexer.ready === true &&
      candle.ready !== false &&
      !heartbeat.stale &&
      laggingChains.length === 0 &&
      // A lane that keeps failing or stops completing rounds is not "ok" even
      // while the worker-level beat stays fresh.
      lanes.every((lane) => !lane.stale && lane.lastError === null),
    generatedAt: generatedAt.toISOString(),
    heartbeat,
    indexer,
    candle,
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

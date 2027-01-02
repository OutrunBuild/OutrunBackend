import type { Pool } from 'pg';

import type { Config } from '../config.ts';
import type { DirtyLane } from '../ingest/dirty.ts';
import type { TreasurySymbol } from '../metrics/treasury-assets.ts';

import type { LaneHeartbeatName } from './records.ts';
import type { SortKeyColumn, VerseSortKeyColumn } from './snapshot.ts';

export type HealthDeps = {
  pool: Pool;
  config: Pick<Config, 'chains'>;
  /** Run the full-table null-ratio scans; set false for liveness/alerting only. Default true. */
  includeDataQuality?: boolean;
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
  /** Age above 2x the cadence. A missing row is stale only after the worker has started and passed 2x the cadence. */
  stale: boolean;
  /** Last round's error: generic lanes from the note, treasury from its event feed,
   *  reconcile from a partial round. */
  lastError: string | null;
  runs: number | null;
  skipped: number | null;
};

export type CandleChainHealth = {
  chainId: number;
  leaseHeld: boolean;
  ready: boolean;
  reason: string | null;
  finalizedBlockNumber: string | null;
  finalizedBlockHash: string | null;
  finalizedBlockTimestamp: string | null;
  promotedThroughTs: string;
  overlayStartBlock: string;
  coveredThroughBlock: string | null;
  tailBlocks: string;
  maxTailBlocks: string | null;
  tailExceeded: boolean;
  barrierBlock: string | null;
  wsConnected: boolean;
  lastReconcileAt: number | null;
  lastReconcileError: string | null;
  lastFinalizeError: string | null;
  finalizationMode: string | null;
  tagReliable: boolean | null;
  rpcRequests: number;
  rpcGetLogsCalls: number;
};

/** Independent candle-worker readiness; null = no candle heartbeat recorded yet. */
export type CandleHealth = {
  ready: boolean | null;
  reason: string | null;
  checkedAt: string | null;
  ageSeconds: number | null;
  stale: boolean;
  chains: CandleChainHealth[];
  stream: { connections: number; activeTopics: number } | null;
};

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
  /** Candle RPC stream readiness, reported separately from the indexer probe. */
  candle: CandleHealth;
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
type TreasuryEventFeedState = {
  errorChains: number[];
  /** ISO timestamp of the last cursor write (null = never polled). */
  checkedAt: string | null;
  /** Age of the cursor row, seconds (null = never polled). */
  ageSeconds: number | null;
};

export type HeartbeatRow = {
  id: string;
  beat_at: Date;
  note: string | null;
  age_seconds: string | number;
};

export type SyncStateRow = {
  chain_id: number;
  backfill_done: boolean;
  last_activity_ts: string;
  last_activity_verse: string | null;
  scanned_through_ts: string;
  updated_at: Date;
};

export type ParsedTreasuryNote = {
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

/** The event feed state plus whether its note could be read at all. */
export type ParsedTreasuryEventFeed = TreasuryEventFeedState & { corrupt: boolean };

export type ParsedLaneNote = {
  intervalMs: number | null;
  lastError: string | null;
  runs: number | null;
  skipped: number | null;
  /** True when a note exists but cannot be read; a missing note is not corruption. */
  corrupt: boolean;
};

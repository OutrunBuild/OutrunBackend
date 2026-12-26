import { type Pool } from 'pg';
import type { Logger } from 'pino';

import type { Config } from '../../config.ts';
import type { DirtyStore } from '../../ingest/dirty.ts';
import type { GraphReader } from '../../ingest/graph.ts';
import type { HourBucket } from '../../ingest/hour-buckets.ts';
import type { RaiseAssetResolver } from '../../metrics/treasury-assets.ts';
import type { StructureLanePorts } from '../structure.ts';
import type { TreasuryGovernorReader } from '../treasury.ts';

export type ReconcileDeps = {
  pool: Pool;
  config: Pick<Config, 'chains' | 'treasuryWhitelist' | 'writeRate'> & {
    /** Target days for one full-table cycle (defaults to 30). */
    reconcileCoverageDays?: number;
  };
  reader: GraphReader;
  /**
   * The 25h VerseHourData reader. The daily pass re-reads the retention window
   * and repairs `verse_volume_hour`; the price lane and the rollup consume the
   * local table, so this is the late-index/reorg safety net.
   */
  hourBuckets: {
    fetchHourBuckets(chainId: number, since: bigint, signal?: AbortSignal): Promise<HourBucket[]>;
  };
  /** The structure lane's RPC port (totalSupply + threshold reads). */
  ports: Pick<StructureLanePorts, 'readThresholds' | 'readTotalSupplies'>;
  dirty: Pick<DirtyStore, 'enqueueDirty' | 'invalidateDirty' | 'enqueueOrReviveDirty'>;
  /** `Verse.governor` from the subgraph — decides whether a treasury exists. */
  governors: TreasuryGovernorReader;
  logger?: Logger;
  /**
   * Minimum rows sampled per chain per round (default 100). The effective
   * sample grows to ceil(rows / coverageDays) so a large table still completes
   * a full cycle on the target cadence.
   */
  sampleSize?: number;
  /** Label threshold for the informational `dormantCandidates` count (default 7 days). */
  staleAfterMs?: number;
  /** Floor for omni-incomplete rows queued per chain per round (default 1000). */
  omniLimit?: number;
  /** Minimum age of the previous round before this one runs (default 1 day). */
  runIntervalMs?: number;
  /** Row-based read budget per second (defaults to config.writeRate). */
  readRate?: number;
  /**
   * The worker's shutdown signal. Once it aborts the round leaves at its next
   * loop boundary: it rejects with the abort and writes no report. The one
   * exception is the end of the last chain, past its last checkpoint: the
   * chains are done there, so the round is finished instead of thrown away,
   * and the optional landed-set probe is skipped unless it is already running.
   */
  signal?: AbortSignal;
};

/** The persisted diff plus the outcome the worker needs to surface failures. */
export type ReconcileResult = {
  fixed: number;
  mismatched: number;
  errors: number;
  partial: boolean;
  /**
   * Verses whose landed_chain_ids != the stored-row set; null = the probe
   * failed or was skipped by a shutdown.
   */
  landedDivergent: number | null;
  /** True when the self-gate found the previous round too recent. */
  skipped?: boolean;
};

export type ReconcileChainReport = {
  chainId: number;
  /** Verses the Graph returned during the missing-row walk. */
  graphRows: number;
  /** Rows stored on this chain at round start (coverage denominator). */
  rows: number | null;
  /** ceil(rows / sampleSize); null when rows is unknown or sampling is off. */
  coverageDays: number | null;
  missing: number;
  /** Rotation-window rows this round; `graphMissing` is the unverified subset. */
  sampled: number;
  /** Window rows the Graph did not return; >0 marks the round partial (cursor held up to the cap). */
  graphMissing: number;
  /** Window rows whose updated_at was older than staleAfterMs (includes graphMissing). */
  dormantCandidates: number;
  mismatched: number;
  supplyUpdated: number;
  treasuryQueued: number;
  omniQueued: number;
  /** Hour-bucket rows whose stored volume was repaired and re-queued for price. */
  bucketsRepaired: number;
  errors: number;
  partial: boolean;
  /** Keyset cursor for the next rotation window (0 = wrapped to the start). */
  nextSampleVerseId: string;
  /** Consecutive Graph-incomplete holds carried into the next round (0 = none). */
  nextSampleHoldRounds: number;
  /** Keyset cursor for the next omni-incomplete scan (0 = wrapped). */
  nextOmniVerseId: string;
};

export type ReconcileMismatch = {
  chainId: number;
  verseId: string;
  fields: string[];
  /** The examined row had not been touched by any lane for staleAfterMs. */
  dormant: boolean;
};

/** Per-chain cursors persisted in the heartbeat note between rounds. */
export type ReconcileCursors = Record<
  string,
  { sampleVerseId: string; omniVerseId: string; sampleHoldRounds: number }
>;

export type ReconcileDiffReport = {
  generatedAt: string;
  /** Rows this lane repaired directly: missing inserts + local_supply updates. */
  fixed: number;
  /** Rows handed to dirty(structure); never written by this lane. */
  mismatched: number;
  missing: number;
  /** Rotation-window rows untouched by any lane for staleAfterMs (includes Graph-missing rows). */
  dormantCandidates: number;
  supplyUpdated: number;
  treasuryQueued: number;
  omniQueued: number;
  /**
   * Verses whose landed_chain_ids != the stored-row set; null = the probe
   * failed or was skipped by a shutdown.
   */
  landedDivergent: number | null;
  /** Rotation-window rows this round; rows the Graph did not return are in each chain's graphMissing. */
  sampled: number;
  /**
   * Whole-table rotation period at this chain's sampleSize, max over chains:
   * ceil(rows / sampleSize), null when no chain could be counted.
   */
  coverageDays: number | null;
  /** Swallowed failures this round; `partial` is true when any occurred. */
  errors: number;
  partial: boolean;
  /** Chains whose round did not complete; health surfaces this list. */
  partialChains: number[];
  chains: ReconcileChainReport[];
  mismatches: ReconcileMismatch[];
  cursors: ReconcileCursors;
};

export type CandidateRow = {
  verse_id: string;
  chain_id: number;
  stage: string;
  /** Verse-level identity from verse_totals; null when the row is missing. */
  raise_asset: string | null;
  landed_chain_ids: number[] | null;
  genesis_raised: string;
  leverage_interest: string;
  credit_interest: string;
  /** NULL means the value is unknown; a diff against the Graph value re-queues the row. */
  leverage_debt: string | null;
  preorder_raised: string;
  local_holders: number | null;
  local_supply: string | null;
  progress_sort: string | null;
  ends_at_epoch: string | null;
  unlocks_at_epoch: string | null;
  treasury_assets: unknown;
  treasury_usd: string | null;
  dormant: boolean;
};

export type ChainReportState = ReconcileChainReport & { mismatches: ReconcileMismatch[] };

export type PreviousState = {
  recent: boolean;
  cursors: Map<number, { sample: bigint; omni: bigint; sampleHoldRounds: number }>;
};

export type SupplyPageRow = { verse_id: string; local_supply: string | null };

export type InsertOutcome = 'inserted' | 'present' | 'failed';

/**
 * Daily 25h bucket reconciliation. The price lane ingests the current 1h
 * window and the rollup sums the local table; a bucket that arrives late
 * (indexer lag/reorg) beyond that window would stay missing or wrong. This
 * pass re-reads the retention window, repairs only changed rows, and queues
 * the changed verses for price because a late bucket means a late trade.
 */
export type BucketAgeBand = 'lt2h' | '2to6h' | '6to12h' | '12to24h' | 'gte24h';

/** What the self-gate settled for the round now under way. */
export type ReconcileRound = {
  sampleSize: number;
  coverageDays: number;
  staleAfterMs: number;
  omniLimit: number;
  raiseAssetOf: RaiseAssetResolver;
  /** Per-chain cursors the previous completed round left. */
  cursors: PreviousState['cursors'];
};

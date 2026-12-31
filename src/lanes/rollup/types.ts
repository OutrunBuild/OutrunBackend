import { type Pool } from 'pg';
import type { Logger } from 'pino';

import type { Config } from '../../config.ts';
import type { HourBucket } from '../../ingest/hour-buckets.ts';
import type { Pacer } from '../../pacing.ts';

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

export type VaultPayload = {
  id: string;
  vault: string;
  deployedAt: string;
  lastRate: string;
  lastRateAt: string;
  startRate7d: string;
};

type VerseIdPayload = { verseId: string; yieldVault: string | null };

export type RollupGraphData = {
  vaults?: VaultPayload[];
  verses?: VerseIdPayload[];
  _meta?: { block?: { timestamp?: number | string }; hasIndexingErrors?: boolean };
};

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
  /** Test seam: a fake pacer; production creates the shared limiter. */
  pacer?: Pacer;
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

export type CandidateRow = { verse_id: string; volume_uasset_24h: string };
export type VolumeSumRow = { verse_id: string; volume: string | null };

/** Shared state of one rollup round; the Sets and the array mutate by reference. */
export type RollupRoundContext = {
  deps: RollupLaneDeps;
  log: Logger;
  now: bigint;
  pacer: Pacer;
  resolvedApr: Set<string>;
  aprTouched: Set<string>;
  writtenVerses: Set<string>;
  decayExcludedChains: number[];
};

export type AprState = {
  changedThrough: bigint | null;
  sweepCursor: string | null;
  sweptAt: bigint | null;
  /** The subgraph's indexed head when the last completed sweep ran. */
  sweptHead: bigint | null;
  failures: number;
  bootstrapped: boolean;
};

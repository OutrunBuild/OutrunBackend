import { type Pool } from 'pg';
import type { Logger } from 'pino';

import type { Config } from '../../config.ts';
import type { DirtyStore } from '../../ingest/dirty.ts';
import type { HourBucket } from '../../ingest/hour-buckets.ts';
import type { Pacer } from '../../pacing.ts';

/** One main pool as the lane needs it: token sides + last swap price. */
export type PricePool = {
  currency0: string;
  currency1: string;
  /** Null until the pool reports a price (initialized from startPriceX96). */
  sqrtPriceX96: bigint | null;
};

export type PriceGraphReader = {
  /**
   * VerseHourData buckets at/after `since` on the chain (keyset-paged on id,
   * The Graph row cap respected). The same rows are the candidate source and
   * the local `verse_volume_hour` write. `signal` is the caller's shutdown: the
   * request in flight is cancelled and the read rejects with the abort itself.
   */
  fetchHourBuckets(
    chainId: number,
    since: bigint,
    signal?: AbortSignal,
    until?: bigint,
  ): Promise<HourBucket[]>;
  /** Main pools by verse id on the chain (`Pool.verseId` is main-pool-only). */
  fetchMainPools(
    chainId: number,
    verseIds: readonly bigint[],
    signal?: AbortSignal,
  ): Promise<Map<string, PricePool>>;
};

type PoolPayload = {
  verseId: string;
  currency0: string;
  currency1: string;
  lastSqrtPriceX96: string | null;
};

export type PriceGraphBody = {
  data?: { pools?: PoolPayload[] };
  errors?: { message: string }[];
};

export type PriceLaneDeps = {
  pool: Pool;
  config: Config;
  reader: PriceGraphReader;
  dirty: DirtyStore;
  logger?: Logger;
  /** Rows per second cap; defaults to config.writeRate. */
  writeRate?: number;
  /** Verses per batched write statement; defaults to 100. */
  writeBatchSize?: number;
  /** Write pacer override (tests); defaults to the process-wide shared limiter. */
  pacer?: Pacer;
  /** Override the 500-verse DB read batch (tests). */
  batchSize?: number;
  /**
   * False for the /recompute path: a verse-scoped lane must not ingest the
   * hour window or advance the shared cursor. Defaults to true.
   */
  ingestHourBuckets?: boolean;
  /**
   * Wall-clock budget for draining dirty(price) this round (the worker passes
   * half the lane period). Absent or 0 keeps the single-batch behaviour for
   * callers that are not the timed lane (the /recompute request path).
   */
  drainBudgetMs?: number;
  /**
   * The worker's shutdown signal. Once it aborts the round leaves at its next
   * loop boundary, before writing anything more; absent for callers that are
   * not the timed lane (the /recompute request path).
   */
  signal?: AbortSignal;
};

/**
 * Candidate verses processed and written across this round's batches, plus the
 * verses kept at their stored value because no chain was readable at all
 * (`staleKept` — the stored columns are kept untouched; the write site states
 * the rule). A verse can be counted once per batch it appears in; the worker
 * only logs these counters.
 */
export type PriceLaneResult = { scanned: number; written: number; staleKept: number };

export type VerseChainRow = {
  verse_id: string;
  chain_id: number;
  stage: string;
  /** Verse-level identity from verse_totals; null if that row is missing. */
  raise_asset: string | null;
  genesis_raised: string;
  leverage_interest: string;
  /** Borrowed principal behind the leveraged leg; NULL means the value is unknown
   *  and is resolved by storedLeverageDebt. */
  leverage_debt: string | null;
  preorder_raised: string;
  local_supply: string | null;
  local_market_value_uasset: string | null;
  chain_market_cap_uasset: string | null;
  /** Verse-level market cap from verse_totals; null if unset or the row is missing. */
  market_cap_uasset: string | null;
  landed_chain_ids: number[];
};

export type VerseWriteRow = { chainId: number; localValue: string | null; chainCap: string | null };

export type VerseWrite = {
  verseId: bigint;
  /** Verse-level identity needed to create a missing totals row. */
  raiseAsset: string | null;
  marketCap: string;
  rows: VerseWriteRow[];
  /** Landed chains this round could not read (they contribute nothing). */
  unreadableChains: number[];
  /** Chains whose contribution was computable; 0 = nothing to publish. */
  readableChains: number;
  /**
   * True when at least one unreadable chain failed for a reason that can heal:
   * an indexer lag, a failed pool read, or a supply read that has not landed.
   * A one-shot dirty row is settled by an actual write, or by a deterministic
   * conclusion (poison price, whitelist gap); a transient failure must keep it
   * for a retry.
   */
  transient: boolean;
};

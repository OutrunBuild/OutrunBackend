import type { Pool } from 'pg';
import type { Logger } from 'pino';
import type { Address } from 'viem';

import type { DirtyStore } from '../../ingest/dirty.ts';
import type { TreasuryEventCursors, TreasuryEventReader } from '../../ingest/graph.ts';
import type { Pacer } from '../../pacing.ts';
import type {
  TreasuryAsset,
  TreasuryPriceSnapshot,
  TreasurySymbol,
} from '../../metrics/treasury-assets.ts';

// ---------------------------------------------------------------------------
// Ports: the only RPC read (balances) + governor resolution (subgraph)
// ---------------------------------------------------------------------------

export type BalanceReadMap = Map<string, bigint | null>;

export type TreasuryBalanceReader = {
  /**
   * Optional cross-verse batch form: reads multiple holders' token balances in
   * chunked multicalls on one chain, returning one map per request in order.
   */
  readBalancesBatch?(
    chainId: number,
    requests: readonly { holder: Address; tokens: readonly TreasuryAsset[] }[],
  ): Promise<BalanceReadMap[]>;
  /**
   * One multicall for the whole whitelist subset: address (lowercase) ->
   * base-unit balance, or null when that token's read failed this call.
   */
  readBalances(
    chainId: number,
    holder: Address,
    tokens: readonly TreasuryAsset[],
  ): Promise<Map<string, bigint | null>>;
};

/** One batch governor read: every requested id is present in `resolved`. */
export type TreasuryGovernorResolution = {
  /** null means no governor, a failed page, or a malformed row. */
  resolved: Map<string, Address | null>;
  /** Pages (or malformed rows) the subgraph failed to answer; non-zero makes the caller's round partial. */
  failed: number;
  /** First failure reason, for the caller's partial-round log. */
  failure?: string;
};

/**
 * The verse's governor custody address on that chain (`Verse.governor` in the
 * subgraph), null while the verse has not settled / no governor is deployed.
 * Left as a port so the worker wiring decides where it reads from; it is not
 * an RPC call.
 */
export type TreasuryGovernorReader = {
  resolveGovernor(chainId: number, verseId: bigint, signal?: AbortSignal): Promise<Address | null>;
  /**
   * Batch form of `resolveGovernor`: one subgraph request per page of verse ids
   * (the implementation chunks at the Graph page cap). Every requested id is
   * present in `resolved`; null means the verse has no governor (absent from
   * the subgraph, the zero address, or a failed page/row). A failed page does
   * not discard the pages that already resolved: `failed` counts the failures
   * so the caller can report a partial round. `signal` is the caller's
   * shutdown: it cancels the request in flight, and the read then rejects with
   * the abort itself instead of counting a failed page.
   */
  resolveGovernors(
    chainId: number,
    verseIds: readonly bigint[],
    signal?: AbortSignal,
  ): Promise<TreasuryGovernorResolution>;
};

export type TreasuryLaneDeps = {
  pool: Pool;
  /** Per-chain whitelist subset resolved from config/chains.json. */
  whitelist: Readonly<Record<number, readonly TreasuryAsset[] | undefined>>;
  /** The only RPC surface of the lane. */
  balances: TreasuryBalanceReader;
  governors: TreasuryGovernorReader;
  /** Current ETH/BNB feed snapshot per chain, from the service's price cache. */
  prices: () => TreasuryPriceSnapshot;
  /** Age of that snapshot, seconds, for health; absent = not reported. */
  priceSnapshotAgeSeconds?: () => number | null;
  /** Relative change inside which a revaluation keeps the stored row (default 300 bps). */
  thresholdBps?: number;
  /** Configured lane cadence; the reported effective interval is never below it. */
  intervalMs?: number;
  /** Target period for one full table pass, seconds (default 3600). */
  targetCycleSeconds?: number;
  /**
   * Seconds one round is sized to cover (defaults to intervalMs rounded down
   * to whole seconds, at least 1). The window is budgetPerSecond × this.
   */
  roundSeconds?: number;
  /**
   * Ceiling on one statement's window in rows (default
   * TREASURY_MAX_WINDOW_ROWS); a larger round runs as committed sub-batches.
   */
  maxWindowRows?: number;
  /** Clock seam for the pass-duration measurement (milliseconds). */
  now?: () => number;
  /**
   * The worker's shutdown signal. Once it aborts a pass leaves at its next
   * loop boundary (never inside a committed sub-batch) instead of running on.
   */
  signal?: AbortSignal;
  /** Worker-wide write pacer; CLI callers bill their own `billed` rows instead. */
  pacer?: Pacer;
  /**
   * Governance-event feed: income / spend / sync / reward
   * payout are the only changes that must re-read a snapshot already written.
   * Optional so tests that exercise the rotation alone need no feed.
   */
  events?: {
    reader: TreasuryEventReader;
    chains: readonly number[];
    /** Rows per chain per poll (default GRAPH_PAGE_MAX in the reader). */
    pageSize?: number;
  };
  /**
   * Required by `pollEvents`; omitted by tests that never poll. The batch
   * upsert is preferred (one statement, no 9k round-trips); `enqueueDirty` is
   * the fallback for test doubles and stores without the batch method.
   */
  dirty?: Pick<DirtyStore, 'enqueueDirty'> & {
    enqueueOrReviveDirty?: DirtyStore['enqueueOrReviveDirty'];
  };
  logger?: Logger;
};

/** Resolved constant settings of one lane instance, shared by the lane's methods. */
export type TreasuryLaneConfig = {
  log: Logger;
  thresholdBps: number;
  configuredIntervalMs: number;
  targetCycleSeconds: number;
  roundSeconds: number;
  maxWindowRows: number;
  now: () => number;
};

export type TreasurySyncOptions = {
  /**
   * A sealed verse (locked/unlocked) with no resolver governor is normally a
   * governor the subgraph has not indexed yet (deploy event in a later block,
   * or a governance chain that lags). Return written:false so the dirty row
   * retries instead of persisting the empty/NULL placeholder and clearing the
   * only retry. Backfill leaves this off: its completion gate counts treasury
   * failures, and a governance-chain verse can legitimately have no governor.
   */
  retrySealedWithoutGovernor?: boolean;
};

export type TreasuryEventPollResult = {
  /** Verses enqueued for a balance re-read. */
  queued: number;
  /** Chains the feed was queried for. */
  chains: number;
  /** Chains whose feed read or enqueue failed (cursor kept for next tick). */
  errors: number;
  /** Those chains, for the worker's lane.lastError (health visibility). */
  errorChains: number[];
};

export type TreasurySyncResult = {
  verseId: string;
  /** Chain whose governor custodies the treasury; null when none is deployed. */
  treasuryChainId: number | null;
  /**
   * True when the stored treasury state now reflects a read at least as fresh
   * as this one: either this write landed, or a newer snapshot was already
   * stored and this write was skipped as superseded. False only when there is
   * nothing to settle against (row missing, partial read, preserved state) and
   * the caller should retry.
   */
  written: boolean;
  /** This read was older than the stored snapshot; the write was skipped. */
  superseded: boolean;
  /** Whitelisted tokens whose balance read failed (empty on a complete read). */
  failedTokens: TreasurySymbol[];
};

export type TreasuryRefreshResult = {
  /** Verses in this round's window with a stored (non-empty) snapshot. */
  candidates: number;
  written: number;
  /** Candidates whose revaluation moved less than the threshold; no row version. */
  skippedStable: number;
  /** True when the price vector matched the previous pass; no row was read. */
  skippedUnchangedPrices: boolean;
  durationMs: number;
  /**
   * Held whitelisted assets that had no price this pass, counted by symbol
   * (one per verse carrying it). A non-empty tally means the verse's
   * treasury_usd is NULL; health reads this to report unpriced assets.
   */
  unpricedAssets: Partial<Record<TreasurySymbol, number>>;
  /** Hash of the price vector this pass used; the next pass compares it. */
  priceHash: string;
  /** max(configured interval, 2 × lastDurationMs). */
  intervalMs: number;
  /** Duration of the last real pass; preserved across skipped passes. */
  lastDurationMs: number;
  /** True when the pass examined no rows because the price vector was unchanged. */
  skipped?: boolean;
  /** Target period for one full cycle, seconds. */
  targetCycleSeconds: number;
  /** Verses refreshed per second (ceil(rows / targetCycleSeconds), min 10). */
  budgetPerSecond: number;
  /** Full-cycle period: the measured spacing of the last two real passes times
   *  the passes one rotation takes, seconds; null before two passes. */
  measuredCycleSeconds: number | null;
  /** Decimal string of the rotation cursor after this pass (0 = wrapped). */
  cursor: string;
};

export type TreasuryLane = {
  /**
   * Balance reader for the read triggers: first row, settlement, and a
   * governance event (the worker's dirty drain). Revalue is always separate.
   */
  syncBalances(verseId: bigint, options?: TreasurySyncOptions): Promise<TreasurySyncResult>;
  /**
   * Batch form for the dirty drain: ONE governor query per whitelisted chain
   * for the whole set (instead of one per verse), then one balance multicall
   * per affected verse. Results are keyed by the decimal verse id.
   */
  syncBalancesBatch(
    verseIds: readonly bigint[],
    options?: TreasurySyncOptions,
  ): Promise<Map<string, TreasurySyncResult>>;
  /**
   * Governance-event feed: map every income / spend / sync / reward payout
   * since the persisted per-feed cursor to its verse and enqueue
   * dirty(treasury). Revives only rows that exhausted their attempts; healthy
   * rows keep their backoff (the plain enqueue is a no-op for them).
   */
  pollEvents(): Promise<TreasuryEventPollResult>;
  /** 20-minute pass: revalue a rolling window of stored balances only. Never calls RPC. */
  refreshValuation(): Promise<TreasuryRefreshResult>;
};

export type BalanceRow = {
  chain_id: number;
  stage: string;
  landed_chain_ids: number[] | null;
  treasury_assets: unknown;
};

export type BatchBalanceRow = BalanceRow & { verse_id: string };

export type TreasuryLaneNote = {
  priceHash: string | null;
  intervalMs: number | null;
  lastDurationMs: number | null;
  unpricedAssets: Partial<Record<TreasurySymbol, number>>;
  cursor: bigint | null;
  targetCycleSeconds: number | null;
  budgetPerSecond: number | null;
  measuredCycleSeconds: number | null;
  /** Start time (epoch ms) of the last real pass: what the measured cycle is computed from. */
  previousRoundAt: number | null;
};

export type TreasuryEventEntry = {
  /** Subgraph deployment id the cursors belong to. */
  deployment: string;
  cursors: TreasuryEventCursors;
};
export type TreasuryEventCursor = Map<number, TreasuryEventEntry>;

export type ViemTreasuryBalanceOptions = {
  chains: ReadonlyArray<{ chainId: number; rpcUrls: readonly string[] }>;
};

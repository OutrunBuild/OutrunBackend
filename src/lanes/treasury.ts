// Treasury lane: treasury is verse-level data, so it lives in verse_totals
// (one row per verse) instead of being copied onto every landed-chain row of
// verse_metrics. The revaluation pass is SQL-only — it revalues the balances
// already stored in verse_totals at the current price snapshot with ZERO RPC —
// while syncBalances is the single RPC surface (one multicall per verse against
// the whitelisted tokens held by that verse's governor). Each statement touches
// exactly one row per verse.
//
// The pass is a rolling window, not a full-table scan: each round reads a
// contiguous verse_id range after a persisted cursor, sized as
// budget-per-second × round-seconds with budget = ceil(rows / targetCycle).
// One full cycle therefore covers every verse once at a constant rate, whatever
// the table size; the cursor lives in the lane's heartbeat note. Rounds larger
// than TREASURY_MAX_WINDOW_ROWS run as committed sub-batches, so no single
// statement's cost grows with the table.
//
// treasury_assets stores base-unit integer strings, e.g. {"USDC":"123"}.
// USD math is BigInt end to end; no value passes through Number.
import { createHash } from 'node:crypto';

import { type Pool } from 'pg';
import type { Logger } from 'pino';
import { erc20Abi, type Address, type PublicClient } from 'viem';

import { TREASURY_EVENTS_LANE_ID, TREASURY_LANE_ID, recordTreasurySummary } from '../health.ts';
import {
  queryLongWithRetry as queryLongOnce,
  queryWithRetry as query,
  readDatabaseNowPrecise as readDatabaseNow,
} from '../db.ts';
import { createOutrunClient } from '../rpc.ts';
import type { DirtyRef, DirtyStore } from '../ingest/dirty.ts';
import {
  emptyTreasuryEventCursors,
  type TreasuryEventCursors,
  type TreasuryEventReader,
} from '../ingest/graph.ts';
import { beatHeartbeat } from '../ingest/watermark.ts';
import type { Pacer } from '../pacing.ts';
import { logger as defaultLogger } from '../logger.ts';
import { errorMessageOf } from '../redact.ts';
import {
  createTreasuryPriceResolver,
  formatUsdMicros,
  parseTreasuryAssets,
  treasuryUsdMicros,
  type TreasuryAsset,
  type TreasuryAssetSpec,
  type TreasuryPriceSnapshot,
  type TreasurySymbol,
} from '../metrics/treasury-assets.ts';

/** The treasury lane ticks every 20 minutes. */
const DEFAULT_TREASURY_INTERVAL_MS = 20 * 60_000;
/** 300 bps = 3%: smaller relative moves do not justify a new row version. */
const DEFAULT_REVALUE_THRESHOLD_BPS = 300;
/** One full pass over the table per hour by default. */
const DEFAULT_TARGET_CYCLE_SECONDS = 3600;
/** Floor for the per-second budget: small tables still get a workable window. */
const MIN_BUDGET_PER_SECOND = 10;
/**
 * Ceiling on one statement's window, in rows. A round sized above this runs as
 * multiple committed sub-batches (cursor advancing per sub-batch), so a single
 * statement's cost never grows with the table: the statement budget in db.ts
 * is a fixed 120 s, while the window formula alone would hand the statement a
 * rows/3-row window at any table size. Measured on the million-verse design
 * scale, a 50k-row window values + writes in ~20 s.
 */
export const TREASURY_MAX_WINDOW_ROWS = 50_000;
/**
 * Cursor-schema epoch. Bump when a treasury feed handler is added or its
 * semantics change: the stored cursor is then ignored and the feed restarts at
 * the current head block instead of trusting a cursor written under
 * different handler semantics. Snapshots for rows outside the live window belong
 * to backfill; a newly added handler's earlier events need that one-off backfill,
 * not a full event replay.
 * Subgraph deploys must FULLY reindex (no graft): a graft does not replay the
 * handler rows, so existing verses would keep a null `verseId` and
 * their events could never be mapped back to a verse.
 */
export const TREASURY_EVENT_EPOCH = 1;

// ---------------------------------------------------------------------------
// Ports: the only RPC read (balances) + governor resolution (subgraph)
// ---------------------------------------------------------------------------

export type TreasuryBalanceReader = {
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
  resolveGovernor(chainId: number, verseId: bigint): Promise<Address | null>;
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

type BalanceRow = {
  chain_id: number;
  stage: string;
  landed_chain_ids: number[] | null;
  treasury_assets: unknown;
};

type BatchBalanceRow = BalanceRow & { verse_id: string };

function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

/**
 * One statement, one row: the verse's treasury values are written to its single
 * verse_totals row. The row itself is created by the structure/backfill identity
 * upsert (raise_asset is NOT NULL and only they know it), so a missing row
 * degrades to a no-op and is reported as not-written for a retry.
 *
 * `readAt` is the DB clock captured before the balance read it produced. The
 * stored `treasury_as_of` is the write-side version guard: a snapshot may only
 * overwrite one whose read was older, so a slow backfill can never clobber a
 * fresher live read. A skipped write is reported
 * as `superseded` — the stored state is at least as fresh as this read, so the
 * caller's settle still counts as done. The guard and the existence probe share
 * one statement snapshot, so `written`/`superseded`/`no-row` are attributed
 * atomically even when the identity row lands mid-flight.
 */
async function writeTreasury(
  pool: Pool,
  verseId: bigint,
  assets: Record<string, string>,
  usd: string | null,
  readAt: string,
): Promise<{ written: boolean; superseded: boolean }> {
  const result = await query<{ present: boolean; written: boolean }>(
    pool,
    `WITH settle AS (
       UPDATE verse_totals
       SET treasury_assets = $2::jsonb,
           treasury_usd = $3::numeric,
           treasury_as_of = $4::timestamptz,
           updated_at = now()
       WHERE verse_id = $1::numeric
         AND (treasury_as_of IS NULL OR treasury_as_of < $4::timestamptz)
       RETURNING 1 AS settled
     )
     SELECT EXISTS (SELECT 1 FROM settle) AS written,
            EXISTS (SELECT 1 FROM verse_totals WHERE verse_id = $1::numeric) AS present`,
    [verseId.toString(), JSON.stringify(assets), usd, readAt],
  );
  const written = result.rows[0]?.written === true;
  const present = result.rows[0]?.present === true;
  if (written) return { written: true, superseded: false };
  // Nothing settled: the identity row either does not exist yet (retry once the
  // structure lane creates it) or holds a newer snapshot than this read. The
  // probe reads the same statement snapshot, so the two outcomes are exact —
  // no window for a concurrent identity insert to be misread as superseded.
  return present ? { written: true, superseded: true } : { written: false, superseded: false };
}

/**
 * Stable identity of the price snapshot: every chain's two feed values in a
 * fixed order. Hashing the raw snapshot (not each verse's resolved price) keeps
 * the check independent of which verses were landed when the pass ran.
 */
export function treasuryPriceHash(prices: TreasuryPriceSnapshot): string {
  const chains = Object.keys(prices)
    .map(Number)
    .sort((a, b) => a - b);
  const canonical = chains
    .map((chainId) => {
      const feeds = prices[chainId];
      return `${chainId}:${feeds?.ETH?.toString() ?? '-'}:${feeds?.BNB?.toString() ?? '-'}`;
    })
    .join('|');
  return createHash('sha256').update(canonical).digest('hex');
}

/**
 * Verses refreshed per second so one full table pass takes the target cycle.
 * The floor keeps small tables cheap; the result is exact for large tables
 * (ceil, so the cycle is never longer than the target).
 */
export function treasuryBudgetPerSecond(rows: number, targetCycleSeconds: number): number {
  const cycle = Math.max(1, Math.floor(targetCycleSeconds));
  if (!Number.isFinite(rows) || rows <= 0) return MIN_BUDGET_PER_SECOND;
  return Math.max(MIN_BUDGET_PER_SECOND, Math.ceil(rows / cycle));
}

type TreasuryLaneNote = {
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

const EMPTY_NOTE: TreasuryLaneNote = {
  priceHash: null,
  intervalMs: null,
  lastDurationMs: null,
  unpricedAssets: {},
  cursor: null,
  targetCycleSeconds: null,
  budgetPerSecond: null,
  measuredCycleSeconds: null,
  previousRoundAt: null,
};

function optionalCount(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : null;
}

function optionalCursor(value: unknown): bigint | null {
  if (typeof value !== 'string' || !/^\d+$/.test(value)) return null;
  return BigInt(value);
}

function parseLaneNote(note: string | null): TreasuryLaneNote {
  if (note === null) return EMPTY_NOTE;
  let parsed: unknown;
  try {
    parsed = JSON.parse(note);
  } catch {
    return EMPTY_NOTE;
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return EMPTY_NOTE;
  const record = parsed as Record<string, unknown>;
  const unpricedAssets: Partial<Record<TreasurySymbol, number>> = {};
  if (typeof record.unpricedAssets === 'object' && record.unpricedAssets !== null) {
    for (const [symbol, count] of Object.entries(record.unpricedAssets)) {
      const value = optionalCount(count);
      if (value !== null && value > 0) unpricedAssets[symbol as TreasurySymbol] = value;
    }
  }
  return {
    priceHash: typeof record.priceHash === 'string' ? record.priceHash : null,
    intervalMs: optionalCount(record.intervalMs),
    lastDurationMs: optionalCount(record.lastDurationMs),
    unpricedAssets,
    cursor: optionalCursor(record.cursor),
    targetCycleSeconds: optionalCount(record.targetCycleSeconds),
    budgetPerSecond: optionalCount(record.budgetPerSecond),
    measuredCycleSeconds: optionalCount(record.measuredCycleSeconds),
    previousRoundAt: optionalCount(record.previousRoundAt),
  };
}

async function readLaneNote(pool: Pool): Promise<TreasuryLaneNote> {
  const { rows } = await query<{ note: string | null }>(
    pool,
    'SELECT note FROM service_heartbeat WHERE id = $1',
    [TREASURY_LANE_ID],
  );
  return parseLaneNote(rows[0]?.note ?? null);
}

type TreasuryEventEntry = {
  /** Subgraph deployment id the cursors belong to. */
  deployment: string;
  cursors: TreasuryEventCursors;
};
type TreasuryEventCursor = Map<number, TreasuryEventEntry>;

function parseEntry(value: unknown): TreasuryEventEntry | null {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return null;
  const record = value as Record<string, unknown>;
  const deployment = record.deployment;
  const deployments = optionalCursor(record.deployments);
  const activities = optionalCursor(record.activities);
  const claims = optionalCursor(record.claims);
  if (typeof deployment !== 'string' || deployment.length === 0) return null;
  if (deployments === null || activities === null || claims === null) return null;
  return { deployment, cursors: { deployments, activities, claims } };
}

/**
 * Parse the feed cursor row. A malformed note, an unknown/missing epoch, or a
 * shape mismatch resets the map, so the lane starts a fresh cursor at the
 * current head (safe: enqueueing again is idempotent).
 */
function parseEventCursor(note: string | null): TreasuryEventCursor {
  const out: TreasuryEventCursor = new Map();
  if (note === null) return out;
  let parsed: unknown;
  try {
    parsed = JSON.parse(note);
  } catch {
    return out;
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return out;
  const payload = parsed as Record<string, unknown>;
  if (payload.epoch !== TREASURY_EVENT_EPOCH) return out;
  const record = payload.cursor;
  if (typeof record !== 'object' || record === null || Array.isArray(record)) return out;
  for (const [key, value] of Object.entries(record)) {
    const chainId = Number(key);
    if (!Number.isSafeInteger(chainId) || chainId <= 0) continue;
    const entry = parseEntry(value);
    if (entry !== null) out.set(chainId, entry);
  }
  return out;
}

async function readEventCursor(pool: Pool): Promise<TreasuryEventCursor> {
  const { rows } = await query<{ note: string | null }>(
    pool,
    'SELECT note FROM service_heartbeat WHERE id = $1',
    [TREASURY_EVENTS_LANE_ID],
  );
  return parseEventCursor(rows[0]?.note ?? null);
}

function encodeEntry(entry: TreasuryEventEntry): {
  deployment: string;
  deployments: string;
  activities: string;
  claims: string;
} {
  return {
    deployment: entry.deployment,
    deployments: entry.cursors.deployments.toString(),
    activities: entry.cursors.activities.toString(),
    claims: entry.cursors.claims.toString(),
  };
}

async function writeEventCursor(
  pool: Pool,
  cursor: TreasuryEventCursor,
  errorChains: readonly number[],
): Promise<void> {
  const encoded: Record<string, unknown> = {};
  for (const [chainId, entry] of [...cursor.entries()].sort((a, b) => a[0] - b[0])) {
    encoded[String(chainId)] = encodeEntry(entry);
  }
  await beatHeartbeat(pool, {
    id: TREASURY_EVENTS_LANE_ID,
    note: JSON.stringify({
      epoch: TREASURY_EVENT_EPOCH,
      cursor: encoded,
      errorChains: [...errorChains],
      checkedAt: new Date().toISOString(),
    }),
  });
}

// ---------------------------------------------------------------------------
// Lane
// ---------------------------------------------------------------------------

/**
 * The verse's landed chain set, from its stored rows only (no Graph sibling
 * query, mirroring the other lanes). A chain with a row but not in any
 * landed_chain_ids still counts: that row exists and may hold the governor.
 */
function landedChains(rows: readonly BalanceRow[]): number[] {
  const chains = new Set<number>();
  for (const row of rows) {
    chains.add(row.chain_id);
    for (const chainId of row.landed_chain_ids ?? []) chains.add(chainId);
  }
  return [...chains].sort((a, b) => a - b);
}

/** Prices as JSON, BigInt rendered as decimal strings so no precision is lost. */
function pricesJson(prices: TreasuryPriceSnapshot): string {
  const out: Record<string, { ETH: string | null; BNB: string | null }> = {};
  for (const [chainId, feeds] of Object.entries(prices)) {
    out[chainId] = {
      ETH: feeds?.ETH?.toString() ?? null,
      BNB: feeds?.BNB?.toString() ?? null,
    };
  }
  return JSON.stringify(out);
}

/** Per-chain whitelist facts the SQL valuation needs (decimals + price family). */
function whitelistJson(whitelist: TreasuryLaneDeps['whitelist']): string {
  const out: Record<
    string,
    Array<{ symbol: string; decimals: number | null; family: string }>
  > = {};
  for (const [chainId, assets] of Object.entries(whitelist)) {
    out[chainId] = (assets ?? []).map((asset) => ({
      symbol: asset.symbol,
      decimals: Number.isInteger(asset.decimals) ? asset.decimals : null,
      family: asset.priceFamily,
    }));
  }
  return JSON.stringify(out);
}

function parseUnpricedAssets(value: unknown): Partial<Record<TreasurySymbol, number>> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return {};
  const out: Partial<Record<TreasurySymbol, number>> = {};
  for (const [symbol, count] of Object.entries(value)) {
    if (typeof count !== 'number' || !Number.isSafeInteger(count) || count <= 0) continue;
    out[symbol as TreasurySymbol] = count;
  }
  return out;
}

/**
 * The valuation over one rolling window, as SQL. `page` is the cursor window
 * plus one probe row so "window exhausted" is distinguishable from "exactly
 * full"; only `window_page` (at most the budget) is valued. Every money value
 * is numeric: balances are base-unit integers, prices are the ×1e8 feed value,
 * and `div()` truncates each asset's contribution to whole micros before the
 * SUM — exactly the BigInt `(balance * price) / (10^decimals * 100)` per-asset
 * truncation in treasuryUsdMicros. Never float.
 *
 * A held (balance > 0) whitelisted asset whose family has no positive price
 * makes the whole verse NULL; it is never silently dropped from the sum.
 */
const VALUATION_WINDOW_CTES = `
  WITH page AS (
    SELECT verse_id, treasury_assets, treasury_as_of
    FROM verse_totals
    WHERE verse_id >= $3::numeric
    ORDER BY verse_id
    LIMIT ($4::bigint + 1)
  ),
  window_page AS (
    SELECT verse_id, treasury_assets, treasury_as_of FROM page ORDER BY verse_id LIMIT $4::bigint
  ),
  candidate_verses AS (
    SELECT w.verse_id, w.treasury_assets, w.treasury_as_of
    FROM window_page w
    WHERE w.treasury_assets <> '{}'::jsonb
      AND EXISTS (SELECT 1 FROM verse_metrics m WHERE m.verse_id = w.verse_id)
  ),
  verse_rows AS (
    SELECT DISTINCT ON (m.verse_id) m.verse_id, m.chain_id, t.landed_chain_ids
    FROM verse_metrics m
    JOIN candidate_verses c ON c.verse_id = m.verse_id
    JOIN verse_totals t ON t.verse_id = m.verse_id
    ORDER BY m.verse_id, m.chain_id
  ),
  whitelist AS (
    SELECT (chain.key)::int AS chain_id,
           (entry.value ->> 'symbol') AS symbol,
           (entry.value ->> 'decimals')::int AS decimals,
           (entry.value ->> 'family') AS family
    FROM jsonb_each($2::jsonb) AS chain(key, value)
    CROSS JOIN LATERAL jsonb_array_elements(chain.value) AS entry(value)
  ),
  prices AS (
    SELECT (chain.key)::int AS chain_id,
           (chain.value ->> 'ETH')::numeric AS eth,
           (chain.value ->> 'BNB')::numeric AS bnb
    FROM jsonb_each($1::jsonb) AS chain(key, value)
  ),
  verse_chains AS (
    SELECT DISTINCT vr.verse_id, landed.chain_id
    FROM verse_rows vr
    CROSS JOIN LATERAL unnest(ARRAY[vr.chain_id] || vr.landed_chain_ids) AS landed(chain_id)
  ),
  verse_assets AS (
    SELECT DISTINCT vc.verse_id, w.symbol, w.decimals, w.family
    FROM verse_chains vc
    JOIN whitelist w ON w.chain_id = vc.chain_id
  ),
  symbol_prices AS (
    SELECT va.verse_id, va.symbol, va.decimals,
           CASE
             WHEN va.family IN ('uusd', 'stable') THEN 100000000::numeric
             WHEN va.decimals IS NULL THEN NULL
             ELSE (
               SELECT CASE WHEN va.family = 'native' THEN p.eth ELSE p.bnb END
               FROM verse_chains vc
               JOIN whitelist w2 ON w2.chain_id = vc.chain_id AND w2.symbol = va.symbol
               JOIN prices p ON p.chain_id = vc.chain_id
               WHERE vc.verse_id = va.verse_id
                 AND COALESCE(CASE WHEN va.family = 'native' THEN p.eth ELSE p.bnb END, 0) > 0
               ORDER BY vc.chain_id
               LIMIT 1
             )
           END AS price8
    FROM verse_assets va
  ),
  -- A stored symbol absent from every landed chain's whitelist is not counted;
  -- it remains in treasury_assets for audit. Only a whitelisted asset without
  -- a positive price makes the verse value NULL.
  holdings AS (
    SELECT c.verse_id, e.key AS symbol, (e.value #>> '{}') AS raw,
           (jsonb_typeof(e.value) = 'string' AND (e.value #>> '{}') ~ '^[0-9]+$') AS valid
    FROM candidate_verses c
    CROSS JOIN LATERAL jsonb_each(
      CASE WHEN jsonb_typeof(c.treasury_assets) = 'object'
           THEN c.treasury_assets ELSE '{}'::jsonb END
    ) AS e
  ),
  corrupt AS (
    SELECT DISTINCT verse_id FROM holdings WHERE NOT valid
    UNION
    SELECT verse_id FROM candidate_verses WHERE jsonb_typeof(treasury_assets) <> 'object'
  ),
  valued AS (
    SELECT h.verse_id,
           SUM(div((h.raw)::numeric * sp.price8,
                   power(10::numeric, sp.decimals) * 100)) AS usd_micros,
           count(*) FILTER (
             WHERE sp.price8 IS NULL OR sp.decimals IS NULL
           ) AS unpriced
    FROM holdings h
    JOIN symbol_prices sp ON sp.verse_id = h.verse_id AND sp.symbol = h.symbol
    WHERE h.valid AND (h.raw)::numeric > 0
    GROUP BY h.verse_id
  )`;

/**
 * The whole pass over one window: value, threshold, write, and the stats the
 * caller needs, from one CTE set in one statement. A separate stats statement
 * would re-plan, re-execute the whole valuation prefix (page scan, candidate
 * probing, price expansion, holdings unpacking) and pay its own JIT
 * compilation just to read five aggregates back.
 *
 * A verse that already holds the exact value (including NULL) is not rewritten;
 * a NULL transition (unpriced asset appeared/disappeared) always is.
 * `candidates` counts verses with a stored snapshot in the window, and
 * `has_more` tells the caller whether the cursor advances or wraps. `written`
 * is the write's RETURNING count: the top level is a SELECT, so the driver's
 * rowCount does not carry it.
 */
const TREASURY_PASS_SQL = `${VALUATION_WINDOW_CTES},
  valuation AS (
    SELECT c.verse_id,
           c.treasury_as_of AS assets_as_of,
           CASE
             WHEN corrupt_verses.verse_id IS NOT NULL THEN NULL
             WHEN COALESCE(v.unpriced, 0) > 0 THEN NULL
             ELSE COALESCE(v.usd_micros, 0) / 1000000
           END AS usd,
           (corrupt_verses.verse_id IS NOT NULL) AS corrupt
    FROM candidate_verses c
    LEFT JOIN valued v ON v.verse_id = c.verse_id
    LEFT JOIN corrupt corrupt_verses ON corrupt_verses.verse_id = c.verse_id
  ),
  upd AS (
    UPDATE verse_totals t
    SET treasury_usd = v.usd,
        updated_at = now()
    FROM valuation v
    WHERE t.verse_id = v.verse_id
      AND NOT v.corrupt
      -- The valuation used the assets snapshot this statement reads. Re-check
      -- the row's snapshot version at write time: a balance read that committed
      -- after the snapshot (even one that started before it) must win, so the
      -- new assets are never paired with this pass's older valuation. The
      -- $6 stamp additionally leaves a snapshot read after this pass started
      -- to the next pass.
      AND t.treasury_as_of IS NOT DISTINCT FROM v.assets_as_of
      AND (t.treasury_as_of IS NULL OR t.treasury_as_of < $6::timestamptz)
      AND (
        (v.usd IS NULL AND t.treasury_usd IS NOT NULL)
        OR (
          v.usd IS NOT NULL
          AND (
            t.treasury_usd IS NULL
            OR abs(v.usd - t.treasury_usd) * 10000 > t.treasury_usd * $5::numeric
          )
        )
      )
    RETURNING 1
  )
  SELECT
    (SELECT count(*)::text FROM window_page) AS window_rows,
    (SELECT max(verse_id)::text FROM window_page) AS last_verse_id,
    ((SELECT count(*) FROM page) > $4::bigint) AS has_more,
    (SELECT count(*)::text FROM candidate_verses) AS candidates,
    COALESCE((
      SELECT jsonb_object_agg(held.symbol, held.n)
      FROM (
        SELECT h.symbol, count(*) AS n
        FROM holdings h
        JOIN symbol_prices sp ON sp.verse_id = h.verse_id AND sp.symbol = h.symbol
        WHERE h.valid AND (h.raw)::numeric > 0
          AND (sp.price8 IS NULL OR sp.decimals IS NULL)
        GROUP BY h.symbol
      ) AS held
    ), '{}'::jsonb) AS unpriced,
    (SELECT count(*)::text FROM upd) AS written`;

export function createTreasuryLane(deps: TreasuryLaneDeps): TreasuryLane {
  const log = deps.logger ?? defaultLogger;
  const thresholdBps = deps.thresholdBps ?? DEFAULT_REVALUE_THRESHOLD_BPS;
  const configuredIntervalMs = deps.intervalMs ?? DEFAULT_TREASURY_INTERVAL_MS;
  const targetCycleSeconds = Math.max(
    1,
    Math.floor(deps.targetCycleSeconds ?? DEFAULT_TARGET_CYCLE_SECONDS),
  );
  const roundSeconds = Math.max(1, Math.floor(deps.roundSeconds ?? configuredIntervalMs / 1000));
  const maxWindowRows = Math.max(1, Math.floor(deps.maxWindowRows ?? TREASURY_MAX_WINDOW_ROWS));
  const now = deps.now ?? (() => Date.now());

  // The note is this lane's own state: the price hash decides whether the next
  // pass scans at all, the cursor is the rolling window position, the duration
  // drives the effective interval health reports, and the last real pass's
  // start time is what the measured cycle is computed from. A read/write failure
  // is logged and never blocks a pass.
  // Intermediate sub-batch notes persist progress with a null price hash (an
  // interrupted round must not arm the skip); the round-completing note and
  // every returned result carry the real hash.
  async function recordPass(
    result: Omit<TreasuryRefreshResult, 'priceHash'> & { priceHash: string | null },
    previousRoundAt: number | null,
    priceSnapshotAgeSeconds: number | null,
  ): Promise<void> {
    try {
      await recordTreasurySummary(deps.pool, {
        ...result,
        skipped: result.skipped === true,
        previousRoundAt,
        priceSnapshotAgeSeconds,
      });
    } catch (error) {
      log.warn({ error: errorMessage(error) }, 'could not record the treasury lane pass');
    }
  }

  function logIntervalGrowth(
    previousIntervalMs: number | null,
    intervalMs: number,
    lastDurationMs: number,
  ): void {
    if (intervalMs <= configuredIntervalMs) return;
    // Log only when the effective interval actually grows: a steady overrun
    // would otherwise print one line per tick forever.
    const previous = previousIntervalMs ?? configuredIntervalMs;
    if (intervalMs <= previous) return;
    log.info(
      { configuredIntervalMs, intervalMs, lastDurationMs },
      'treasury lane interval grew to fit the last pass duration',
    );
  }

  // Symbol -> pricing facts, independent of traversal order: every chain
  // listing a symbol must agree on decimals and price family (addresses may
  // differ per chain). A disagreement is a config bug, not a pricing input.
  const catalog = new Map<TreasurySymbol, TreasuryAssetSpec>();
  for (const chainId of Object.keys(deps.whitelist)
    .map(Number)
    .sort((a, b) => a - b)) {
    for (const asset of deps.whitelist[chainId] ?? []) {
      const existing = catalog.get(asset.symbol);
      if (existing === undefined) {
        catalog.set(asset.symbol, {
          symbol: asset.symbol,
          decimals: asset.decimals,
          priceFamily: asset.priceFamily,
        });
        continue;
      }
      if (existing.decimals !== asset.decimals || existing.priceFamily !== asset.priceFamily) {
        throw new Error(
          `treasury whitelist for ${asset.symbol} disagrees across chains (decimals/priceFamily)`,
        );
      }
    }
  }

  async function syncWithoutGovernor(
    verseId: bigint,
    rows: readonly BalanceRow[],
    options?: TreasurySyncOptions,
  ): Promise<TreasurySyncResult> {
    // No governor yet is "treasury not verifiable", not a real zero: writing 0
    // would remove the verse from reconcile's missing-treasury repair channel,
    // which requires treasury_usd IS NULL. A stored non-empty snapshot may
    // simply be a momentarily-null subgraph answer, so it is preserved.
    const stored = parseTreasuryAssets(rows[0]!.treasury_assets);
    const hasSnapshot = stored !== null && stored.size > 0;
    if (hasSnapshot) {
      log.warn(
        { verseId: verseId.toString() },
        'no governor resolved but a treasury snapshot exists; preserving it',
      );
      return {
        verseId: verseId.toString(),
        treasuryChainId: null,
        written: false,
        superseded: false,
        failedTokens: [],
      };
    }
    const sealed = rows.some((row) => row.stage === 'locked' || row.stage === 'unlocked');
    // With no whitelisted chain among the landed set there is no governor to
    // wait for; the empty placeholder is the correct answer, not a retry.
    const hasWhitelistedChain = landedChains(rows).some(
      (chainId) => (deps.whitelist[chainId]?.length ?? 0) > 0,
    );
    if (sealed && hasWhitelistedChain && options?.retrySealedWithoutGovernor === true) {
      // The verse settled but the governor is not visible yet (a deploy event
      // indexed a block later, or a lagging governance chain). Keep the dirty
      // row retryable instead of writing the placeholder and clearing retry.
      log.warn(
        { verseId: verseId.toString() },
        'sealed verse has no resolver governor yet; keeping the dirty retry',
      );
      return {
        verseId: verseId.toString(),
        treasuryChainId: null,
        written: false,
        superseded: false,
        failedTokens: [],
      };
    }
    const readAt = await readDatabaseNow(deps.pool);
    const outcome = await writeTreasury(deps.pool, verseId, {}, null, readAt);
    if (outcome.written && !outcome.superseded) await deps.pacer?.pace(1, deps.signal);
    return {
      verseId: verseId.toString(),
      treasuryChainId: null,
      written: outcome.written,
      superseded: outcome.superseded,
      failedTokens: [],
    };
  }

  async function syncWithGovernor(
    verseId: bigint,
    treasuryChainId: number,
    governor: Address,
    previousAssets: unknown,
  ): Promise<TreasurySyncResult> {
    const tokens = deps.whitelist[treasuryChainId] ?? [];
    // Stamp the read before the RPC: everything this snapshot could have seen
    // happened at or after this moment, so it is the write-side version.
    const readAt = await readDatabaseNow(deps.pool);
    // The lane's ONE RPC call: all whitelisted tokens for this verse at once.
    const reads = await deps.balances.readBalances(treasuryChainId, governor, tokens);

    // Keep symbols outside this chain's whitelist for audit; only a symbol
    // whose balance was actually read is replaced or removed below.
    const assets: Record<string, string> = {};
    const stored = parseTreasuryAssets(previousAssets);
    if (stored !== null) {
      for (const [symbol, amount] of stored) assets[symbol] = amount.toString();
    }
    const balances = new Map<string, bigint>();
    const failedTokens: TreasurySymbol[] = [];
    for (const token of tokens) {
      const amount = reads.get(token.address.toLowerCase());
      if (amount === undefined || amount === null) {
        failedTokens.push(token.symbol);
        continue;
      }
      if (amount > 0n) {
        assets[token.symbol] = amount.toString();
        balances.set(token.symbol, amount);
      } else {
        delete assets[token.symbol];
      }
    }

    if (failedTokens.length > 0) {
      // A failed read is not zero: keep the last complete snapshot and let the
      // caller's dirty retry try again.
      log.warn(
        { verseId: verseId.toString(), chainId: treasuryChainId, failedTokens },
        'treasury balance read incomplete; stored snapshot preserved',
      );
      return {
        verseId: verseId.toString(),
        treasuryChainId,
        written: false,
        superseded: false,
        failedTokens,
      };
    }

    const priceOf = createTreasuryPriceResolver([treasuryChainId], deps.whitelist, deps.prices());
    const valuation = treasuryUsdMicros(tokens, balances, priceOf);
    // An unpriced held asset leaves the verse unvalued as a whole: publish
    // NULL, never a partial sum — the SQL revaluation applies the same
    // `unpriced > 0` rule. `treasury_assets` still carries every balance read.
    const usd = valuation.unpriced.length > 0 ? null : formatUsdMicros(valuation.usdMicros);
    const outcome = await writeTreasury(deps.pool, verseId, assets, usd, readAt);
    if (outcome.written && !outcome.superseded) await deps.pacer?.pace(1, deps.signal);
    return {
      verseId: verseId.toString(),
      treasuryChainId,
      written: outcome.written,
      superseded: outcome.superseded,
      failedTokens: [],
    };
  }

  return {
    async pollEvents() {
      const feed = deps.events;
      const dirty = deps.dirty;
      if (feed === undefined || dirty === undefined) {
        return { queued: 0, chains: 0, errors: 0, errorChains: [] };
      }
      deps.signal?.throwIfAborted();
      let cursor: TreasuryEventCursor;
      try {
        cursor = await readEventCursor(deps.pool);
      } catch (error) {
        log.warn(
          { error: errorMessage(error) },
          'treasury event cursor read failed; poll skipped this tick',
        );
        return {
          queued: 0,
          chains: feed.chains.length,
          errors: 1,
          errorChains: [...feed.chains],
        };
      }

      const refs: DirtyRef[] = [];
      const errorChains: number[] = [];
      for (const chainId of [...feed.chains].sort((a, b) => a - b)) {
        deps.signal?.throwIfAborted();
        try {
          const head = await feed.reader.fetchTreasuryHead(chainId, deps.signal);
          let entry = cursor.get(chainId);
          if (entry === undefined || entry.deployment !== head.deployment) {
            // A fresh cursor (first poll) or a new subgraph deployment id
            // (full reindex/graft) starts at the current head block. Older
            // snapshots belong to backfill; trusting a cursor from another
            // deployment would skip the re-indexed rows' older events.
            const start = head.block * 1_000_000n - 1n;
            if (entry !== undefined) {
              log.warn(
                { chainId, from: entry.deployment, to: head.deployment },
                'treasury event feed deployment changed; cursor reset to the head block',
              );
            }
            entry = {
              deployment: head.deployment,
              cursors: emptyTreasuryEventCursors(start < 0n ? 0n : start),
            };
          }
          const page = await feed.reader.fetchTreasuryEvents(
            chainId,
            entry.cursors,
            feed.pageSize,
            deps.signal,
          );
          for (const verseId of page.verseIds) {
            refs.push({ chainId, verseId, lane: 'treasury' });
          }
          cursor.set(chainId, { deployment: head.deployment, cursors: page.cursors });
        } catch (error) {
          if (deps.signal?.aborted) throw error; // the shutdown is not a failure to absorb
          errorChains.push(chainId);
          log.warn(
            { chainId, error: errorMessage(error) },
            'treasury event head/feed read failed; cursor kept for the next tick',
          );
        }
      }

      if (refs.length > 0) {
        try {
          // One atomic upsert (chunked inside the store): a new row starts at
          // attempts 0, an exhausted row is revived, and a healthy row keeps
          // its backoff. A per-row enqueue loop would be 9k round-trips at the
          // page cap; a plain enqueue would leave exhausted rows dead.
          if (dirty.enqueueOrReviveDirty !== undefined) {
            await dirty.enqueueOrReviveDirty(refs);
          } else {
            for (const ref of refs) {
              await dirty.enqueueDirty(ref.chainId, ref.verseId, 'treasury');
            }
          }
        } catch (error) {
          errorChains.push(...feed.chains);
          log.warn(
            { error: errorMessage(error), queued: refs.length },
            'treasury event enqueue failed; cursor kept for the next tick',
          );
          return {
            queued: 0,
            chains: feed.chains.length,
            errors: errorChains.length,
            errorChains,
          };
        }
      }

      try {
        await writeEventCursor(deps.pool, cursor, errorChains);
      } catch (error) {
        errorChains.push(...feed.chains);
        log.warn(
          { error: errorMessage(error) },
          'treasury event cursor write failed; events re-read next tick',
        );
      }
      if (refs.length > 0) {
        log.info(
          { queued: refs.length, chains: feed.chains.length, errors: errorChains.length },
          'treasury event feed enqueued verse re-reads',
        );
      }
      return {
        queued: refs.length,
        chains: feed.chains.length,
        errors: errorChains.length,
        errorChains: [...new Set(errorChains)],
      };
    },

    async refreshValuation() {
      deps.signal?.throwIfAborted();
      const startedAt = now();
      const prices = deps.prices();
      // Sampled where the valuation reads the snapshot, not when the note is
      // written: the note must say how old the price was when it was used, and a
      // long pass would otherwise under-report its age by the pass duration.
      const priceSnapshotAgeSeconds = deps.priceSnapshotAgeSeconds?.() ?? null;
      const priceHash = treasuryPriceHash(prices);
      let previous = EMPTY_NOTE;
      try {
        previous = await readLaneNote(deps.pool);
      } catch (error) {
        // A missing/unreadable note only loses the skip opportunity; the pass
        // itself must still run.
        log.warn(
          { error: errorMessage(error) },
          'treasury lane note read failed; revaluing every candidate this pass',
        );
      }

      if (previous.priceHash !== null && previous.priceHash === priceHash) {
        const lastDurationMs = previous.lastDurationMs ?? 0;
        const intervalMs = Math.max(configuredIntervalMs, lastDurationMs * 2);
        logIntervalGrowth(previous.intervalMs, intervalMs, lastDurationMs);
        const skipped: TreasuryRefreshResult = {
          candidates: 0,
          written: 0,
          skippedStable: 0,
          skippedUnchangedPrices: true,
          durationMs: Math.max(0, now() - startedAt),
          unpricedAssets: previous.unpricedAssets,
          priceHash,
          intervalMs,
          lastDurationMs,
          skipped: true,
          targetCycleSeconds,
          budgetPerSecond: previous.budgetPerSecond ?? 0,
          measuredCycleSeconds: previous.measuredCycleSeconds,
          cursor: (previous.cursor ?? 0n).toString(),
        };
        // The rotation did not advance: the last measurement and its reference
        // point both stand.
        await recordPass(skipped, previous.previousRoundAt, priceSnapshotAgeSeconds);
        return skipped;
      }

      const pricesParam = pricesJson(prices);
      const whitelistParam = whitelistJson(deps.whitelist);

      // The budget is derived from the table size once per pass; the round
      // covers budget × round seconds, so the rate stays constant as rows grow.
      const counted = await queryLongOnce<{ rows: string }>(
        deps.pool,
        'SELECT count(*)::text AS rows FROM verse_totals',
        [],
      );
      const rows = Number(counted.rows[0]?.rows ?? 0);
      const budgetPerSecond = treasuryBudgetPerSecond(rows, targetCycleSeconds);
      const roundRows = Math.max(1, budgetPerSecond * roundSeconds);
      // One statement never spans more than maxWindowRows: a bigger round runs
      // as committed sub-batches, so statement cost stays bounded whatever the
      // table size (the 120 s statement budget in db.ts does not scale with it).
      const windowSize = Math.min(roundRows, maxWindowRows);

      let cursor = previous.cursor ?? 0n;
      let remaining = roundRows;
      let candidates = 0;
      let written = 0;
      let elapsedMs = 0;
      let measuredCycleSeconds = previous.measuredCycleSeconds;
      const unpricedAssets: Partial<Record<TreasurySymbol, number>> = {};

      while (remaining > 0) {
        deps.signal?.throwIfAborted();
        const win = Math.min(windowSize, remaining);
        // One statement per window: value, threshold, write and stats together,
        // so the valuation prefix is evaluated once and no per-verse row
        // reaches Node.
        // The write guard compares the stored snapshot version with the one the
        // statement read (a concurrent balance write wins) and with this stamp
        // (a snapshot read after the pass started waits for the next pass).
        const readAt = await readDatabaseNow(deps.pool);
        const pass = await queryLongOnce<{
          window_rows: string;
          last_verse_id: string | null;
          has_more: boolean;
          candidates: string;
          unpriced: unknown;
          written: string;
        }>(deps.pool, TREASURY_PASS_SQL, [
          pricesParam,
          whitelistParam,
          cursor.toString(),
          win.toString(),
          thresholdBps,
          readAt,
        ]);
        const passRow = pass.rows[0];
        candidates += Number(passRow?.candidates ?? 0);
        for (const [symbol, count] of Object.entries(parseUnpricedAssets(passRow?.unpriced))) {
          unpricedAssets[symbol as TreasurySymbol] =
            (unpricedAssets[symbol as TreasurySymbol] ?? 0) + count;
        }
        // The top level is a SELECT, so the write count comes from the statement
        // itself instead of the driver's rowCount.
        const passWritten = Number(passRow?.written ?? 0);
        written += passWritten;
        if (passWritten > 0) await deps.pacer?.pace(passWritten, deps.signal);

        const windowRows = Number(passRow?.window_rows ?? 0);
        const lastVerseId = passRow?.last_verse_id ?? null;
        cursor =
          passRow?.has_more === true && windowRows > 0 && lastVerseId !== null
            ? BigInt(lastVerseId) + 1n
            : 0n;
        remaining -= windowRows;

        // The note is persisted per committed sub-batch: the cursor never runs
        // ahead of committed work, a mid-round crash resumes at the boundary,
        // and replaying a committed sub-batch is a threshold no-op.
        elapsedMs = Math.max(0, now() - startedAt);
        const roundComplete = remaining <= 0 || cursor === 0n;
        // Measured, not derived: the cycle is the spacing of the last two real
        // pass starts times the passes one rotation takes, so a skipped tick
        // shows up as a longer cycle. The pass count comes from the window
        // size, never from what the wrapping pass happened to process: its tail
        // can be a single row. Before two passes there is nothing to measure.
        if (roundComplete && previous.previousRoundAt !== null && rows > 0) {
          const passesPerCycle = Math.ceil(rows / Math.min(roundRows, rows));
          measuredCycleSeconds = Math.max(
            1,
            Math.round(((startedAt - previous.previousRoundAt) / 1000) * passesPerCycle),
          );
        }
        await recordPass(
          {
            candidates,
            written,
            // Same unit on both sides: candidates counts verses, written is the
            // pass statement's RETURNING count, so the remainder is
            // stable/corrupt/NULL-skip.
            skippedStable: Math.max(0, candidates - written),
            skippedUnchangedPrices: false,
            durationMs: elapsedMs,
            unpricedAssets,
            // An interrupted round must never arm the whole-pass skip: only the
            // sub-batch that completes (or wraps) the round records this round's
            // price vector, so a mid-round crash — or a swallowed note write —
            // leaves a null hash and the next tick re-runs from the committed
            // boundary instead of freezing the unvalued tail at stale prices.
            priceHash: roundComplete ? priceHash : null,
            intervalMs: Math.max(configuredIntervalMs, elapsedMs * 2),
            lastDurationMs: elapsedMs,
            targetCycleSeconds,
            budgetPerSecond,
            measuredCycleSeconds,
            cursor: cursor.toString(),
          },
          startedAt,
          priceSnapshotAgeSeconds,
        );
        if (cursor === 0n) break; // wrapped past the end of the table
      }

      const durationMs = elapsedMs;
      const intervalMs = Math.max(configuredIntervalMs, durationMs * 2);
      logIntervalGrowth(previous.intervalMs, intervalMs, durationMs);
      return {
        candidates,
        written,
        skippedStable: Math.max(0, candidates - written),
        skippedUnchangedPrices: false,
        durationMs,
        unpricedAssets,
        priceHash,
        intervalMs,
        lastDurationMs: durationMs,
        targetCycleSeconds,
        budgetPerSecond,
        measuredCycleSeconds,
        cursor: cursor.toString(),
      };
    },

    async syncBalances(verseId, options) {
      // Structural columns (landed chains, stage) come from verse_metrics; the
      // stored snapshot is verse-level and comes from verse_totals.
      const rows = await query<BalanceRow>(
        deps.pool,
        `SELECT m.chain_id, m.stage, t.landed_chain_ids, t.treasury_assets
         FROM verse_metrics m
         LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
         WHERE m.verse_id = $1::numeric ORDER BY m.chain_id`,
        [verseId.toString()],
      );
      if (rows.rows.length === 0) {
        return {
          verseId: verseId.toString(),
          treasuryChainId: null,
          written: false,
          superseded: false,
          failedTokens: [],
        };
      }

      const candidates = landedChains(rows.rows).filter(
        (chainId) => (deps.whitelist[chainId]?.length ?? 0) > 0,
      );
      let treasuryChainId: number | null = null;
      let governor: Address | null = null;
      for (const chainId of candidates) {
        const resolved = await deps.governors.resolveGovernor(chainId, verseId);
        if (resolved !== null) {
          treasuryChainId = chainId;
          governor = resolved;
          break;
        }
      }

      if (governor === null || treasuryChainId === null) {
        return syncWithoutGovernor(verseId, rows.rows, options);
      }
      return syncWithGovernor(verseId, treasuryChainId, governor, rows.rows[0]?.treasury_assets);
    },

    async syncBalancesBatch(verseIds, options) {
      const unique = [...new Map(verseIds.map((id) => [id.toString(), id])).values()];
      if (unique.length === 0) return new Map<string, TreasurySyncResult>();

      const result = await query<BatchBalanceRow>(
        deps.pool,
        `SELECT m.verse_id::text AS verse_id, m.chain_id, m.stage,
                t.landed_chain_ids, t.treasury_assets
         FROM verse_metrics m
         LEFT JOIN verse_totals t ON t.verse_id = m.verse_id
         WHERE m.verse_id = ANY($1::numeric[])
         ORDER BY m.verse_id::numeric, m.chain_id`,
        [unique.map((id) => id.toString())],
      );
      const byVerse = new Map<string, BalanceRow[]>();
      for (const row of result.rows) {
        const list = byVerse.get(row.verse_id) ?? [];
        list.push(row);
        byVerse.set(row.verse_id, list);
      }

      // One governor query per chain that actually has a candidate verse in
      // this batch (usually one or two), instead of one per verse: three HTTP
      // requests for a 500-verse batch become ~1–3, not 500.
      const neededChains = new Set<number>();
      for (const rows of byVerse.values()) {
        for (const chainId of landedChains(rows)) {
          if ((deps.whitelist[chainId]?.length ?? 0) > 0) neededChains.add(chainId);
        }
      }
      const governed = new Map<number, Map<string, Address | null>>();
      for (const chainId of [...neededChains].sort((a, b) => a - b)) {
        const batch = await deps.governors.resolveGovernors(chainId, unique);
        if (batch.failed > 0) {
          throw new Error(
            `treasury governor batch on chain ${chainId} failed (${batch.failed} page/row failure(s))${
              batch.failure === undefined ? '' : `: ${batch.failure}`
            }`,
          );
        }
        governed.set(chainId, batch.resolved);
      }

      const out = new Map<string, TreasurySyncResult>();
      for (const verseId of unique) {
        const key = verseId.toString();
        const rows = byVerse.get(key);
        if (rows === undefined || rows.length === 0) {
          out.set(key, {
            verseId: key,
            treasuryChainId: null,
            written: false,
            superseded: false,
            failedTokens: [],
          });
          continue;
        }
        const candidates = landedChains(rows).filter(
          (chainId) => (deps.whitelist[chainId]?.length ?? 0) > 0,
        );
        let treasuryChainId: number | null = null;
        let governor: Address | null = null;
        for (const chainId of candidates) {
          const resolved = governed.get(chainId)?.get(key) ?? null;
          if (resolved !== null) {
            treasuryChainId = chainId;
            governor = resolved;
            break;
          }
        }
        if (governor === null || treasuryChainId === null) {
          out.set(key, await syncWithoutGovernor(verseId, rows, options));
        } else {
          out.set(
            key,
            await syncWithGovernor(verseId, treasuryChainId, governor, rows[0]?.treasury_assets),
          );
        }
      }
      return out;
    },
  };
}

// ---------------------------------------------------------------------------
// viem implementation of the balance port
// ---------------------------------------------------------------------------

export type ViemTreasuryBalanceOptions = {
  chains: ReadonlyArray<{ chainId: number; rpcUrls: readonly string[] }>;
};

/** Build the lane's RPC port from viem public clients over per-chain HTTP RPC. */
export function createViemTreasuryBalanceReader(
  options: ViemTreasuryBalanceOptions,
): TreasuryBalanceReader {
  const clients = new Map<number, PublicClient>();
  for (const { chainId, rpcUrls } of options.chains) {
    clients.set(chainId, createOutrunClient(chainId, rpcUrls));
  }
  const clientFor = (chainId: number): PublicClient => {
    const client = clients.get(chainId);
    if (client === undefined) throw new Error(`no RPC client configured for chain ${chainId}`);
    return client;
  };

  return {
    async readBalances(chainId, holder, tokens) {
      const out = new Map<string, bigint | null>();
      if (tokens.length === 0) return out;
      // One multicall for the whole subset; per-token failures stay isolated.
      const results = (await clientFor(chainId).multicall({
        contracts: tokens.map((token) => ({
          address: token.address,
          abi: erc20Abi,
          functionName: 'balanceOf',
          args: [holder],
        })),
        allowFailure: true,
      })) as unknown as Array<
        { status: 'success'; result: bigint } | { status: 'failure'; result: null }
      >;
      tokens.forEach((token, index) => {
        const entry = results[index]!;
        out.set(token.address.toLowerCase(), entry.status === 'success' ? entry.result : null);
      });
      return out;
    },
  };
}

// Treasury lane (spec §8.1 line 429, §8.3 line 461): the 20-minute pass is
// SQL-only — it revalues the balances already stored in verse_metrics at the
// current price snapshot with ZERO RPC — while syncBalances is the single RPC
// surface (one multicall per verse against the whitelisted tokens held by that
// verse's governor). Both write verse-level values to every landed-chain row
// with one `WHERE verse_id = $1` statement, and this lane writes only
// treasury_assets / treasury_usd (the sole USD column in the schema).
//
// treasury_assets stores base-unit integer strings, e.g. {"USDC":"123"}.
// USD math is BigInt end to end; no value passes through Number.
import { createHash } from 'node:crypto';

import { DatabaseError, type Pool, type QueryResult, type QueryResultRow } from 'pg';
import type { Logger } from 'pino';
import { createPublicClient, defineChain, erc20Abi, http, type Address, type PublicClient } from 'viem';

import { TREASURY_LANE_ID } from '../health.ts';
import { beatHeartbeat } from '../ingest/watermark.ts';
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

/** Spec §8.3: verse-level writes are sorted and keep batches at 500. */
const REFRESH_PAGE = 500;
const CANONICAL_MULTICALL3 = '0xca11bde05977b3631167028862be2a173976ca11';
/** Spec §8.1: the treasury lane ticks every 20 minutes. */
const DEFAULT_TREASURY_INTERVAL_MS = 20 * 60_000;
/** 50 bps = 0.5%: smaller relative moves do not justify a new row version. */
const DEFAULT_REVALUE_THRESHOLD_BPS = 50;
const MICROS_PER_USD = 1_000_000n;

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

/**
 * The verse's governor custody address on that chain (`Verse.governor` in the
 * subgraph), null while the verse has not settled / no governor is deployed.
 * Left as a port so the worker wiring decides where it reads from; it is not
 * an RPC call.
 */
export type TreasuryGovernorReader = {
  resolveGovernor(chainId: number, verseId: bigint): Promise<Address | null>;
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
  /** Relative change inside which a revaluation keeps the stored row (default 50 bps). */
  thresholdBps?: number;
  /** Configured lane cadence; the reported effective interval is never below it. */
  intervalMs?: number;
  /** Clock seam for the pass-duration measurement (milliseconds). */
  now?: () => number;
  logger?: Logger;
};

export type TreasurySyncResult = {
  verseId: string;
  /** Chain whose governor custodies the treasury; null when none is deployed. */
  treasuryChainId: number | null;
  /** False when the stored snapshot was preserved (row missing or partial read). */
  written: boolean;
  /** Whitelisted tokens whose balance read failed (empty on a complete read). */
  failedTokens: TreasurySymbol[];
};

export type TreasuryRefreshResult = {
  /** Verses selected by the pass (distinct verse ids holding a snapshot). */
  candidates: number;
  written: number;
  /** Candidates whose revaluation moved less than the threshold; no row version. */
  skippedStable: number;
  /** True when the price vector matched the previous pass; no row was read. */
  skippedUnchangedPrices: boolean;
  durationMs: number;
  /**
   * Held whitelisted assets that had no price this pass, counted by symbol
   * (one per verse carrying it). Excluded from the sum; Task 11 health reads
   * this to report unpriced treasury assets (spec §14).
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
};

export type TreasuryLane = {
  /** Event / first-row path: read the whitelist balances once, then revalue. */
  syncBalances(verseId: bigint): Promise<TreasurySyncResult>;
  /** 20-minute pass: revalue stored balances only. Never calls RPC. */
  refreshValuation(): Promise<TreasuryRefreshResult>;
};

type BalanceRow = {
  chain_id: number;
  landed_chain_ids: number[];
  treasury_assets: unknown;
  treasury_usd: string | null;
};

type RefreshRow = {
  verse_id: string;
  treasury_assets: unknown;
  treasury_usd: string | null;
  chain_id: number;
  landed_chain_ids: number[];
};

function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

/** Spec §8.3: retry a deadlock (40P01) exactly once. */
async function query<Row extends QueryResultRow>(
  pool: Pool,
  sql: string,
  params: readonly unknown[],
): Promise<QueryResult<Row>> {
  try {
    return await pool.query<Row>(sql, params as unknown[]);
  } catch (error) {
    if (error instanceof DatabaseError && error.code === '40P01') {
      return await pool.query<Row>(sql, params as unknown[]);
    }
    throw error;
  }
}

/**
 * One statement, one transaction: every landed row of the verse gets the same
 * verse-level treasury values (spec §8.3).
 */
async function writeTreasury(
  pool: Pool,
  verseId: bigint,
  assets: Record<string, string>,
  usd: string | null,
): Promise<boolean> {
  const result = await query(
    pool,
    `UPDATE verse_metrics
     SET treasury_assets = $2::jsonb,
         treasury_usd = $3::numeric,
         updated_at = now()
     WHERE verse_id = $1::numeric`,
    [verseId.toString(), JSON.stringify(assets), usd],
  );
  return (result.rowCount ?? 0) > 0;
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

/** numeric(38,6) text -> USD micros; null for an absent or unexpected value. */
function parseUsdMicros(value: string | null): bigint | null {
  if (value === null) return null;
  const match = /^(\d+)(?:\.(\d{1,6}))?$/.exec(value.trim());
  if (match === null) return null;
  const whole = BigInt(match[1]!);
  const fraction = BigInt((match[2] ?? '').padEnd(6, '0'));
  return whole * MICROS_PER_USD + fraction;
}

/**
 * Whether `next` may keep the stored row: exact equality always may, and any
 * move up to `thresholdBps` of the previous value counts as stable. A zero
 * previous value has no meaningful relative change, so it is only stable when
 * exactly equal.
 */
function isStableValue(next: bigint, previous: bigint, thresholdBps: number): boolean {
  if (next === previous) return true;
  if (previous <= 0n || thresholdBps <= 0) return false;
  const delta = next > previous ? next - previous : previous - next;
  return delta * 10_000n <= previous * BigInt(thresholdBps);
}

type TreasuryLaneNote = {
  priceHash: string | null;
  intervalMs: number | null;
  lastDurationMs: number | null;
  unpricedAssets: Partial<Record<TreasurySymbol, number>>;
};

const EMPTY_NOTE: TreasuryLaneNote = {
  priceHash: null,
  intervalMs: null,
  lastDurationMs: null,
  unpricedAssets: {},
};

function optionalCount(value: unknown): number | null {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : null;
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
    for (const chainId of row.landed_chain_ids) chains.add(chainId);
  }
  return [...chains].sort((a, b) => a - b);
}

/**
 * Refresh candidates: verses that already hold a non-empty balance snapshot.
 * The stored snapshot is verse-level, so the revaluation context is the
 * verse's own landed chain set (row chain ids + landed_chain_ids); which chain
 * contributed a row never decides an asset's price — the asset's priceFamily
 * and the feed availability of that chain set do.
 */
const REFRESH_PAGE_SQL = `
  SELECT DISTINCT ON (verse_id) verse_id::text AS verse_id, treasury_assets,
         treasury_usd::text AS treasury_usd, chain_id, landed_chain_ids
  FROM verse_metrics
  WHERE treasury_assets <> '{}'::jsonb
    AND ($1::numeric IS NULL OR verse_id > $1::numeric)
  ORDER BY verse_id, chain_id
  LIMIT $2`;

export function createTreasuryLane(deps: TreasuryLaneDeps): TreasuryLane {
  const log = deps.logger ?? defaultLogger;
  const thresholdBps = deps.thresholdBps ?? DEFAULT_REVALUE_THRESHOLD_BPS;
  const configuredIntervalMs = deps.intervalMs ?? DEFAULT_TREASURY_INTERVAL_MS;
  const now = deps.now ?? (() => Date.now());

  // The note is this lane's own state: the price hash decides whether the next
  // pass scans at all, and the duration drives the effective interval health
  // reports. A read/write failure is logged and never blocks a pass.
  async function recordPass(result: TreasuryRefreshResult): Promise<void> {
    try {
      await beatHeartbeat(deps.pool, {
        id: TREASURY_LANE_ID,
        note: JSON.stringify({
          unpricedAssets: result.unpricedAssets,
          priceHash: result.priceHash,
          candidates: result.candidates,
          written: result.written,
          skippedStable: result.skippedStable,
          skippedUnchangedPrices: result.skippedUnchangedPrices,
          durationMs: result.durationMs,
          intervalMs: result.intervalMs,
          lastDurationMs: result.lastDurationMs,
          skipped: result.skipped === true,
          checkedAt: new Date().toISOString(),
        }),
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
  const catalogSpecs = [...catalog.values()];

  return {
    async refreshValuation() {
      const startedAt = now();
      const prices = deps.prices();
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
        };
        await recordPass(skipped);
        return skipped;
      }

      let candidates = 0;
      let written = 0;
      let skippedStable = 0;
      const unpriced = new Map<TreasurySymbol, number>();
      let cursor: string | null = null;

      while (true) {
        const page: QueryResult<RefreshRow> = await query<RefreshRow>(deps.pool, REFRESH_PAGE_SQL, [
          cursor,
          REFRESH_PAGE,
        ]);
        if (page.rows.length === 0) break;
        for (const row of page.rows) {
          candidates += 1;
          const balances = parseTreasuryAssets(row.treasury_assets);
          if (balances === null) {
            // Corrupt snapshot: keep the previous USD value rather than
            // over/under-state it from a value that already lost precision.
            log.error({ verseId: row.verse_id }, 'treasury_assets is not a base-unit string map');
            continue;
          }
          const verseChains = [...new Set([row.chain_id, ...row.landed_chain_ids])].sort(
            (a, b) => a - b,
          );
          // Whitelist discipline: an asset counts only if at least one of the
          // verse's landed chains lists it (each chain counts its own subset).
          const assets = catalogSpecs.filter((asset) =>
            verseChains.some((chainId) =>
              (deps.whitelist[chainId] ?? []).some((entry) => entry.symbol === asset.symbol),
            ),
          );
          const priceOf = createTreasuryPriceResolver(verseChains, deps.whitelist, prices);
          const valuation = treasuryUsdMicros(assets, balances, priceOf);
          for (const symbol of valuation.unpriced) {
            unpriced.set(symbol, (unpriced.get(symbol) ?? 0) + 1);
          }
          const stored = parseUsdMicros(row.treasury_usd);
          if (stored !== null && isStableValue(valuation.usdMicros, stored, thresholdBps)) {
            // A sub-threshold move is not worth a new row version: the stored
            // value and updated_at stay as they are (spec: refreshed_at is a
            // change marker, not a liveness marker).
            skippedStable += 1;
            continue;
          }
          try {
            await query(
              deps.pool,
              `UPDATE verse_metrics SET treasury_usd = $2::numeric, updated_at = now()
               WHERE verse_id = $1::numeric`,
              [row.verse_id, formatUsdMicros(valuation.usdMicros)],
            );
            written += 1;
          } catch (error) {
            log.error({ verseId: row.verse_id, error: errorMessage(error) }, 'treasury revaluation failed');
          }
        }
        cursor = page.rows[page.rows.length - 1]!.verse_id;
        if (page.rows.length < REFRESH_PAGE) break;
      }

      const durationMs = Math.max(0, now() - startedAt);
      const intervalMs = Math.max(configuredIntervalMs, durationMs * 2);
      logIntervalGrowth(previous.intervalMs, intervalMs, durationMs);
      const result: TreasuryRefreshResult = {
        candidates,
        written,
        skippedStable,
        skippedUnchangedPrices: false,
        durationMs,
        unpricedAssets: Object.fromEntries(unpriced),
        priceHash,
        intervalMs,
        lastDurationMs: durationMs,
      };
      await recordPass(result);
      return result;
    },

    async syncBalances(verseId) {
      const rows = await query<BalanceRow>(
        deps.pool,
        `SELECT chain_id, landed_chain_ids, treasury_assets, treasury_usd::text AS treasury_usd
         FROM verse_metrics WHERE verse_id = $1::numeric ORDER BY chain_id`,
        [verseId.toString()],
      );
      if (rows.rows.length === 0) {
        return {
          verseId: verseId.toString(),
          treasuryChainId: null,
          written: false,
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
        // No governor yet is "treasury not verifiable", not a real zero:
        // writing 0 would remove the row from reconcile's missing-treasury
        // repair channel, which requires treasury_usd IS NULL. A stored
        // non-empty snapshot may simply be a momentarily-null subgraph answer,
        // so it is preserved instead of overwritten.
        const stored = parseTreasuryAssets(rows.rows[0]!.treasury_assets);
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
            failedTokens: [],
          };
        }
        const written = await writeTreasury(deps.pool, verseId, {}, null);
        return {
          verseId: verseId.toString(),
          treasuryChainId: null,
          written,
          failedTokens: [],
        };
      }

      const tokens = deps.whitelist[treasuryChainId] ?? [];
      // The lane's ONE RPC call: all whitelisted tokens for this verse at once.
      const reads = await deps.balances.readBalances(treasuryChainId, governor, tokens);

      const assets: Record<string, string> = {};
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
        }
      }

      if (failedTokens.length > 0) {
        // A failed read is not zero: keep the last complete snapshot and let
        // the caller's dirty retry try again.
        log.warn(
          { verseId: verseId.toString(), chainId: treasuryChainId, failedTokens },
          'treasury balance read incomplete; stored snapshot preserved',
        );
        return {
          verseId: verseId.toString(),
          treasuryChainId,
          written: false,
          failedTokens,
        };
      }

      const priceOf = createTreasuryPriceResolver([treasuryChainId], deps.whitelist, deps.prices());
      const valuation = treasuryUsdMicros(tokens, balances, priceOf);
      const written = await writeTreasury(
        deps.pool,
        verseId,
        assets,
        formatUsdMicros(valuation.usdMicros),
      );
      return {
        verseId: verseId.toString(),
        treasuryChainId,
        written,
        failedTokens: [],
      };
    },
  };
}

/** Convenience entry point for the 20-minute worker timer (Task 11 wiring). */
export function runTreasuryLane(deps: TreasuryLaneDeps): Promise<TreasuryRefreshResult> {
  return createTreasuryLane(deps).refreshValuation();
}

// ---------------------------------------------------------------------------
// viem implementation of the balance port
// ---------------------------------------------------------------------------

export type ViemTreasuryBalanceOptions = {
  chains: ReadonlyArray<{ chainId: number; rpcUrl: string }>;
};

/** Build the lane's RPC port from viem public clients over per-chain HTTP RPC. */
export function createViemTreasuryBalanceReader(
  options: ViemTreasuryBalanceOptions,
): TreasuryBalanceReader {
  const clients = new Map<number, PublicClient>();
  for (const { chainId, rpcUrl } of options.chains) {
    clients.set(
      chainId,
      createPublicClient({
        chain: defineChain({
          id: chainId,
          name: `outrun-${chainId}`,
          nativeCurrency: { name: 'Ether', symbol: 'ETH', decimals: 18 },
          rpcUrls: { default: { http: [rpcUrl] } },
          contracts: { multicall3: { address: CANONICAL_MULTICALL3 } },
        }),
        transport: http(rpcUrl),
      }),
    );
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
        out.set(
          token.address.toLowerCase(),
          entry.status === 'success' ? entry.result : null,
        );
      });
      return out;
    },
  };
}

import type { Pool } from 'pg';

import { TREASURY_EVENTS_LANE_ID, TREASURY_LANE_ID } from '../../health/records.ts';
import { queryWithRetry as query } from '../../db.ts';
import { beatHeartbeat } from '../../ingest/watermark.ts';
import { errorMessageOf } from '../../redact.ts';
import type { TreasuryPriceSnapshot, TreasurySymbol } from '../../metrics/treasury-assets.ts';

import { TREASURY_EVENT_EPOCH } from './constants.ts';
import type {
  BalanceRow,
  TreasuryEventCursor,
  TreasuryEventEntry,
  TreasuryLaneDeps,
  TreasuryLaneNote,
} from './types.ts';

export function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

export const EMPTY_NOTE: TreasuryLaneNote = {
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
  if (
    typeof record.unpricedAssets === 'object' &&
    record.unpricedAssets !== null &&
    !Array.isArray(record.unpricedAssets)
  ) {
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

export async function readLaneNote(pool: Pool): Promise<TreasuryLaneNote> {
  const { rows } = await query<{ note: string | null }>(
    pool,
    'SELECT note FROM service_heartbeat WHERE id = $1',
    [TREASURY_LANE_ID],
  );
  return parseLaneNote(rows[0]?.note ?? null);
}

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

export async function readEventCursor(pool: Pool): Promise<TreasuryEventCursor> {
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

export async function writeEventCursor(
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
export function landedChains(rows: readonly BalanceRow[]): number[] {
  const chains = new Set<number>();
  for (const row of rows) {
    chains.add(row.chain_id);
    for (const chainId of row.landed_chain_ids ?? []) chains.add(chainId);
  }
  return [...chains].sort((a, b) => a - b);
}

/** Prices as JSON, BigInt rendered as decimal strings so no precision is lost. */
export function pricesJson(prices: TreasuryPriceSnapshot): string {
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
export function whitelistJson(whitelist: TreasuryLaneDeps['whitelist']): string {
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

export function parseUnpricedAssets(value: unknown): Partial<Record<TreasurySymbol, number>> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return {};
  const out: Partial<Record<TreasurySymbol, number>> = {};
  for (const [symbol, count] of Object.entries(value)) {
    if (typeof count !== 'number' || !Number.isSafeInteger(count) || count <= 0) continue;
    out[symbol as TreasurySymbol] = count;
  }
  return out;
}

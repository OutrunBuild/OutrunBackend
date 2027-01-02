import { WHITELIST, type TreasurySymbol } from '../metrics/treasury-assets.ts';

import type {
  CandleChainHealth,
  CandleHealth,
  IndexerState,
  ParsedLaneNote,
  ParsedTreasuryEventFeed,
  ParsedTreasuryNote,
  ReconcileState,
} from './types.ts';

/**
 * Lane errors carried by the worker heartbeat note. The generic lanes persist
 * their own note; treasury and reconcile keep worker-level failures in memory,
 * so this is the only durable copy of those. A malformed note is ignored (the
 * lane rows remain authoritative); a string value is a lane error.
 */
export function parseWorkerLaneErrors(note: string | null): Map<string, string> {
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

function stringOrNull(value: unknown): string | null {
  return typeof value === 'string' ? value : null;
}

function numberOrNull(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

export function parseCandleWorker(note: string | null, ageSeconds: number | null): CandleHealth {
  const empty: CandleHealth = {
    ready: null,
    reason: null,
    checkedAt: null,
    ageSeconds,
    stale: false,
    chains: [],
    stream: null,
  };
  if (note === null) return empty;
  const stale = ageSeconds !== null && ageSeconds > 120;
  try {
    const parsed: unknown = JSON.parse(note);
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      return { ...empty, ready: false, reason: 'candle heartbeat note is corrupt', stale };
    }
    const record = parsed as Record<string, unknown>;
    const chains: CandleChainHealth[] = [];
    if (Array.isArray(record.chains)) {
      for (const entry of record.chains) {
        if (typeof entry !== 'object' || entry === null || Array.isArray(entry)) continue;
        const item = entry as Record<string, unknown>;
        if (typeof item.chainId !== 'number' || !Number.isSafeInteger(item.chainId)) continue;
        chains.push({
          chainId: item.chainId,
          leaseHeld: item.leaseHeld === true,
          ready: item.ready === true,
          reason: stringOrNull(item.reason),
          finalizedBlockNumber: stringOrNull(item.finalizedBlockNumber),
          finalizedBlockHash: stringOrNull(item.finalizedBlockHash),
          finalizedBlockTimestamp: stringOrNull(item.finalizedBlockTimestamp),
          promotedThroughTs: stringOrNull(item.promotedThroughTs) ?? '0',
          overlayStartBlock: stringOrNull(item.overlayStartBlock) ?? '0',
          coveredThroughBlock: stringOrNull(item.coveredThroughBlock),
          tailBlocks: stringOrNull(item.tailBlocks) ?? '0',
          maxTailBlocks: stringOrNull(item.maxTailBlocks),
          tailExceeded: item.tailExceeded === true,
          barrierBlock: stringOrNull(item.barrierBlock),
          wsConnected: item.wsConnected === true,
          lastReconcileAt: numberOrNull(item.lastReconcileAt),
          lastReconcileError: stringOrNull(item.lastReconcileError),
          lastFinalizeError: stringOrNull(item.lastFinalizeError),
          finalizationMode: stringOrNull(item.finalizationMode),
          tagReliable: typeof item.tagReliable === 'boolean' ? item.tagReliable : null,
          rpcRequests: typeof item.rpcRequests === 'number' ? item.rpcRequests : 0,
          rpcGetLogsCalls: typeof item.rpcGetLogsCalls === 'number' ? item.rpcGetLogsCalls : 0,
        });
      }
    }
    const streamRaw = record.stream;
    const stream =
      typeof streamRaw === 'object' && streamRaw !== null && !Array.isArray(streamRaw)
        ? {
            connections: safeCount((streamRaw as Record<string, unknown>).connections),
            activeTopics: safeCount((streamRaw as Record<string, unknown>).activeTopics),
          }
        : null;
    const ready = record.ready === true && !stale;
    return {
      ready,
      reason: ready
        ? null
        : (stringOrNull(record.reason) ?? (stale ? 'candle heartbeat stale' : null)),
      checkedAt: stringOrNull(record.checkedAt),
      ageSeconds,
      stale,
      chains,
      stream,
    };
  } catch {
    return { ...empty, ready: false, reason: 'candle heartbeat note is corrupt', stale };
  }
}

export function parseReadiness(note: string | null): IndexerState {
  if (note === null) return { ready: null, reason: null, chainId: null, checkedAt: null };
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
export function parseReconcile(note: string | null, beatAt: Date | null): ReconcileState {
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

function decimalCursor(value: unknown): string | null {
  return typeof value === 'string' && /^\d+$/.test(value) ? value : null;
}

export function parseTreasuryEventFeed(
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

export function parseTreasurySummary(note: string | null): ParsedTreasuryNote {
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

/**
 * Generic per-lane note written by the worker's tick(). Unknown fields read as
 * null; an unreadable note is flagged instead of reading as a clean round.
 */
export function parseLaneNote(note: string | null): ParsedLaneNote {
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

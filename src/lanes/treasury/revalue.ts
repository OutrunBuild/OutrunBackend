// The 20-minute revaluation pass: SQL-only over the balances already stored in
// verse_totals, at the current price snapshot, with ZERO RPC.
import { queryLongWithRetry as queryLongOnce } from '../../db.ts';
import { recordTreasurySummary } from '../../health/records.ts';

import { MIN_BUDGET_PER_SECOND } from './constants.ts';
import { EMPTY_NOTE, pricesJson, readLaneNote, whitelistJson } from './notes.ts';
import { errorMessageOf as errorMessage } from '../../redact.ts';
import { runRotation } from './rotation.ts';
import type { TreasuryLaneConfig, TreasuryLaneDeps, TreasuryRefreshResult } from './types.ts';
import { treasuryBudgetPerSecond, treasuryPriceHash } from './valuation.ts';

/**
 * Persist one pass record. The note is this lane's own state: the price hash
 * decides whether the next pass scans at all, the cursor is the rolling window
 * position, the duration drives the effective interval health reports, and the
 * last real pass's start time is what the measured cycle is computed from. A
 * read/write failure is logged and never blocks a pass.
 */
export async function recordPass(
  deps: TreasuryLaneDeps,
  config: TreasuryLaneConfig,
  result: Omit<TreasuryRefreshResult, 'priceHash'> & { priceHash: string | null },
  previousRoundAt: number | null,
  priceSnapshotAgeSeconds: number | null,
): Promise<void> {
  try {
    await recordTreasurySummary(deps.pool, {
      ...result,
      previousRoundAt,
      priceSnapshotAgeSeconds,
    });
  } catch (error) {
    config.log.warn({ error: errorMessage(error) }, 'could not record the treasury lane pass');
  }
}

function logIntervalGrowth(
  config: TreasuryLaneConfig,
  previousIntervalMs: number | null,
  intervalMs: number,
  lastDurationMs: number,
): void {
  if (intervalMs <= config.configuredIntervalMs) return;
  // Log only when the effective interval actually grows: a steady overrun
  // would otherwise print one line per tick forever.
  const previous = previousIntervalMs ?? config.configuredIntervalMs;
  if (intervalMs <= previous) return;
  config.log.info(
    { configuredIntervalMs: config.configuredIntervalMs, intervalMs, lastDurationMs },
    'treasury lane interval grew to fit the last pass duration',
  );
}

async function countTotalsRows(deps: TreasuryLaneDeps): Promise<number> {
  const counted = await queryLongOnce<{ rows: string }>(
    deps.pool,
    'SELECT count(*)::text AS rows FROM verse_totals',
    [],
  );
  return Number(counted.rows[0]?.rows ?? 0);
}

export async function refreshValuation(
  deps: TreasuryLaneDeps,
  config: TreasuryLaneConfig,
): Promise<TreasuryRefreshResult> {
  deps.signal?.throwIfAborted();
  const startedAt = config.now();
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
    config.log.warn(
      { error: errorMessage(error) },
      'treasury lane note read failed; revaluing every candidate this pass',
    );
  }

  if (previous.priceHash !== null && previous.priceHash === priceHash) {
    const lastDurationMs = previous.lastDurationMs ?? 0;
    const intervalMs = Math.max(config.configuredIntervalMs, lastDurationMs * 2);
    logIntervalGrowth(config, previous.intervalMs, intervalMs, lastDurationMs);
    // The budget is a derived contract value, never a placeholder: a note
    // without it (or below the floor persisted by an older/broken note)
    // recomputes it from the current row count.
    const budgetPerSecond =
      previous.budgetPerSecond === null || previous.budgetPerSecond < MIN_BUDGET_PER_SECOND
        ? treasuryBudgetPerSecond(await countTotalsRows(deps), config.targetCycleSeconds)
        : previous.budgetPerSecond;
    const skipped: TreasuryRefreshResult = {
      candidates: 0,
      written: 0,
      skippedStable: 0,
      skippedUnchangedPrices: true,
      durationMs: Math.max(0, config.now() - startedAt),
      unpricedAssets: previous.unpricedAssets,
      priceHash,
      intervalMs,
      lastDurationMs,
      skipped: true,
      targetCycleSeconds: config.targetCycleSeconds,
      budgetPerSecond,
      measuredCycleSeconds: previous.measuredCycleSeconds,
      cursor: (previous.cursor ?? 0n).toString(),
    };
    // The rotation did not advance: the last measurement and its reference
    // point both stand.
    await recordPass(deps, config, skipped, previous.previousRoundAt, priceSnapshotAgeSeconds);
    return skipped;
  }

  const pricesParam = pricesJson(prices);
  const whitelistParam = whitelistJson(deps.whitelist);

  // The budget is derived from the table size once per pass; the round
  // covers budget × round seconds, so the rate stays constant as rows grow.
  const rows = await countTotalsRows(deps);
  const budgetPerSecond = treasuryBudgetPerSecond(rows, config.targetCycleSeconds);
  const roundRows = Math.max(1, budgetPerSecond * config.roundSeconds);
  // One statement never spans more than maxWindowRows: a bigger round runs
  // as committed sub-batches, so statement cost stays bounded whatever the
  // table size (the 120 s statement budget in db.ts does not scale with it).
  const windowSize = Math.min(roundRows, config.maxWindowRows);

  const state = await runRotation(deps, config, {
    pricesParam,
    whitelistParam,
    rows,
    budgetPerSecond,
    roundRows,
    windowSize,
    startedAt,
    priceHash,
    previous,
    priceSnapshotAgeSeconds,
  });

  const durationMs = state.elapsedMs;
  const intervalMs = Math.max(config.configuredIntervalMs, durationMs * 2);
  logIntervalGrowth(config, previous.intervalMs, intervalMs, durationMs);
  return {
    candidates: state.candidates,
    written: state.written,
    skippedStable: Math.max(0, state.candidates - state.written),
    skippedUnchangedPrices: false,
    durationMs,
    unpricedAssets: state.unpricedAssets,
    priceHash,
    intervalMs,
    lastDurationMs: durationMs,
    targetCycleSeconds: config.targetCycleSeconds,
    budgetPerSecond,
    measuredCycleSeconds: state.measuredCycleSeconds,
    cursor: state.cursor.toString(),
  };
}

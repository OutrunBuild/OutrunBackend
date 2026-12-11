// The rolling-window rotation inside refreshValuation: one committed
// sub-batch per window, advancing a persisted cursor, so one full cycle covers
// every verse once at a constant rate whatever the table size.
import {
  queryLongWithRetry as queryLongOnce,
  readDatabaseNowPrecise as readDatabaseNow,
} from '../../db.ts';
import type { TreasurySymbol } from '../../metrics/treasury-assets.ts';

import { parseUnpricedAssets } from './notes.ts';
import { recordPass } from './revalue.ts';
import type { TreasuryLaneConfig, TreasuryLaneDeps, TreasuryLaneNote } from './types.ts';
import { TREASURY_PASS_SQL } from './valuation.ts';

type RotationStart = {
  pricesParam: string;
  whitelistParam: string;
  rows: number;
  budgetPerSecond: number;
  roundRows: number;
  windowSize: number;
  startedAt: number;
  priceHash: string;
  previous: TreasuryLaneNote;
  priceSnapshotAgeSeconds: number | null;
};

type TreasuryRotationState = {
  cursor: bigint;
  candidates: number;
  written: number;
  elapsedMs: number;
  measuredCycleSeconds: number | null;
  unpricedAssets: Partial<Record<TreasurySymbol, number>>;
};

export async function runRotation(
  deps: TreasuryLaneDeps,
  config: TreasuryLaneConfig,
  start: RotationStart,
): Promise<TreasuryRotationState> {
  let cursor = start.previous.cursor ?? 0n;
  let remaining = start.roundRows;
  let candidates = 0;
  let written = 0;
  let elapsedMs = 0;
  let measuredCycleSeconds = start.previous.measuredCycleSeconds;
  const unpricedAssets: Partial<Record<TreasurySymbol, number>> = {};

  while (remaining > 0) {
    deps.signal?.throwIfAborted();
    const win = Math.min(start.windowSize, remaining);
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
      start.pricesParam,
      start.whitelistParam,
      cursor.toString(),
      win.toString(),
      config.thresholdBps,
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
    elapsedMs = Math.max(0, config.now() - start.startedAt);
    const roundComplete = remaining <= 0 || cursor === 0n;
    // Measured, not derived: the cycle is the spacing of the last two real
    // pass starts times the passes one rotation takes, so a skipped tick
    // shows up as a longer cycle. The pass count comes from the window
    // size, never from what the wrapping pass happened to process: its tail
    // can be a single row. Before two passes there is nothing to measure.
    if (roundComplete && start.previous.previousRoundAt !== null && start.rows > 0) {
      const passesPerCycle = Math.ceil(start.rows / Math.min(start.roundRows, start.rows));
      measuredCycleSeconds = Math.max(
        1,
        Math.round(((start.startedAt - start.previous.previousRoundAt) / 1000) * passesPerCycle),
      );
    }
    await recordPass(
      deps,
      config,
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
        priceHash: roundComplete ? start.priceHash : null,
        intervalMs: Math.max(config.configuredIntervalMs, elapsedMs * 2),
        lastDurationMs: elapsedMs,
        targetCycleSeconds: config.targetCycleSeconds,
        budgetPerSecond: start.budgetPerSecond,
        measuredCycleSeconds,
        cursor: cursor.toString(),
      },
      start.startedAt,
      start.priceSnapshotAgeSeconds,
    );
    if (cursor === 0n) break; // wrapped past the end of the table
  }

  return { cursor, candidates, written, elapsedMs, measuredCycleSeconds, unpricedAssets };
}

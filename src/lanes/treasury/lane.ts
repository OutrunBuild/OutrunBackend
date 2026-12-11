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
import { logger as defaultLogger } from '../../logger.ts';
import type { TreasuryAssetSpec, TreasurySymbol } from '../../metrics/treasury-assets.ts';

import {
  DEFAULT_REVALUE_THRESHOLD_BPS,
  DEFAULT_TARGET_CYCLE_SECONDS,
  DEFAULT_TREASURY_INTERVAL_MS,
  TREASURY_MAX_WINDOW_ROWS,
} from './constants.ts';
import { pollEvents } from './events.ts';
import { refreshValuation } from './revalue.ts';
import { syncBalances, syncBalancesBatch } from './sync.ts';
import type { TreasuryLane, TreasuryLaneConfig, TreasuryLaneDeps } from './types.ts';

export function createTreasuryLane(deps: TreasuryLaneDeps): TreasuryLane {
  const configuredIntervalMs = deps.intervalMs ?? DEFAULT_TREASURY_INTERVAL_MS;
  const config: TreasuryLaneConfig = {
    log: deps.logger ?? defaultLogger,
    thresholdBps: deps.thresholdBps ?? DEFAULT_REVALUE_THRESHOLD_BPS,
    configuredIntervalMs,
    targetCycleSeconds: Math.max(
      1,
      Math.floor(deps.targetCycleSeconds ?? DEFAULT_TARGET_CYCLE_SECONDS),
    ),
    roundSeconds: Math.max(1, Math.floor(deps.roundSeconds ?? configuredIntervalMs / 1000)),
    maxWindowRows: Math.max(1, Math.floor(deps.maxWindowRows ?? TREASURY_MAX_WINDOW_ROWS)),
    now: deps.now ?? (() => Date.now()),
  };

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

  return {
    pollEvents: () => pollEvents(deps, config),
    refreshValuation: () => refreshValuation(deps, config),
    syncBalances: (verseId, options) => syncBalances(deps, config, verseId, options),
    syncBalancesBatch: (verseIds, options) => syncBalancesBatch(deps, config, verseIds, options),
  };
}

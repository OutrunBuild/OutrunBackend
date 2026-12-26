import type { Logger } from 'pino';

import type { VerseRow } from '../../ingest/graph.ts';
import { progressOf, type FundraisingLegs } from '../../metrics/derive.ts';
import type { RaiseAssetResolver } from '../../metrics/treasury-assets.ts';

import { fail } from './state.ts';
import type { CandidateRow, ChainReportState, ReconcileDeps } from './types.ts';

export function treasuryMissing(row: CandidateRow): boolean {
  if (row.treasury_usd !== null) return false;
  // No verse_totals row at all is the strongest missing signal.
  if (row.treasury_assets === null) return true;
  const assets = row.treasury_assets;
  if (typeof assets !== 'object' || Array.isArray(assets)) return false;
  return Object.keys(assets).length === 0;
}

/**
 * Structural diff between the stored row and the Graph row. Only fields the
 * structure lane owns are compared; progress is skipped when no threshold is
 * known (a failed read must not manufacture a mismatch) and when the computed
 * value is null — the structure lane's COALESCE keeps the stored value then.
 */
export function diffStructure(
  row: CandidateRow,
  graphRow: VerseRow,
  thresholds: ReadonlyMap<string, bigint | null>,
  raiseAssetOf: RaiseAssetResolver,
): string[] {
  const fields: string[] = [];
  if (row.stage !== graphRow.stage) fields.push('stage');

  const raiseAsset =
    raiseAssetOf(graphRow.chainId, graphRow.uAsset) ?? graphRow.uAsset.toLowerCase();
  // raise_asset is normally first-seen; an address-shaped value (or NULL) is
  // resolved through the whitelist instead of being treated as a symbol. A
  // stored symbol is never treated as drift.
  if (
    (row.raise_asset === null || /^0x[0-9a-fA-F]{40}$/.test(row.raise_asset)) &&
    row.raise_asset !== raiseAsset
  ) {
    fields.push('raise_asset');
  }
  if (row.genesis_raised !== graphRow.genesisRaised.toString()) fields.push('genesis_raised');
  if (row.leverage_interest !== graphRow.leverageInterest.toString()) {
    fields.push('leverage_interest');
  }
  if (row.credit_interest !== graphRow.creditInterest.toString()) {
    fields.push('credit_interest');
  }
  // A stored NULL (unknown value, or a re-read the queue gave up on) differs
  // from every Graph value, so the daily rotation keeps re-queueing it.
  if (row.leverage_debt !== graphRow.leveragedDebt.toString()) fields.push('leverage_debt');
  if (row.preorder_raised !== graphRow.preorderRaised.toString()) fields.push('preorder_raised');
  if (row.local_holders !== graphRow.participantCount) fields.push('local_holders');
  // The supply is not a Graph field, but a row without one is the same kind of
  // drift: the structure lane reads it at any stage (the memecoin exists from
  // registration), so a missing value is a failed or not-yet-landed read.
  if (row.local_supply === null) fields.push('local_supply');

  const legs: FundraisingLegs = {
    normal: graphRow.genesisRaised,
    leverage: graphRow.leverageInterest,
    leverageDebt: graphRow.leveragedDebt,
    preorder: graphRow.preorderRaised,
  };

  const threshold = thresholds.get(raiseAsset);
  if (threshold !== undefined && threshold !== null) {
    const progress = progressOf(legs, threshold, graphRow.creditInterest);
    if (progress !== null && row.progress_sort !== progress) {
      fields.push('progress_sort');
    }
  }

  if (row.ends_at_epoch !== graphRow.endTime.toString()) fields.push('ends_at');
  if (row.unlocks_at_epoch !== graphRow.unlockTime.toString()) fields.push('unlocks_at');
  return fields;
}

/** Thresholds in the symbol domain the stored `raise_asset` column uses. */
export async function readThresholds(
  deps: ReconcileDeps,
  log: Logger,
  chainId: number,
  raiseAssetOf: RaiseAssetResolver,
  state: ChainReportState,
): Promise<{ thresholds: Map<string, bigint | null>; ok: boolean }> {
  const out = new Map<string, bigint | null>();
  try {
    const byAddress = await deps.ports.readThresholds(chainId);
    for (const [address, value] of byAddress) {
      const symbol = raiseAssetOf(chainId, address);
      if (symbol !== null) out.set(symbol, value);
    }
    return { thresholds: out, ok: true };
  } catch (error) {
    // A failed threshold read is not a zero: the whole progress comparison
    // would be skipped, so the round is partial and the window is NOT advanced.
    fail(
      state,
      log,
      'reconcile threshold read failed; progress comparisons skipped and window not advanced',
      error,
    );
    return { thresholds: out, ok: false };
  }
}

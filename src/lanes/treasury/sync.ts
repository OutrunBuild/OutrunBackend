// Balance reads: the lane's only RPC surface. One multicall per verse against
// the whitelisted tokens held by that verse's governor, plus the batch form the
// dirty drain uses (one governor query per chain for the whole set).
import type { Address } from 'viem';

import { queryWithRetry as query, readDatabaseNowPrecise as readDatabaseNow } from '../../db.ts';
import {
  createTreasuryPriceResolver,
  formatUsdMicros,
  parseTreasuryAssets,
  treasuryUsdMicros,
  type TreasurySymbol,
} from '../../metrics/treasury-assets.ts';

import { landedChains } from './notes.ts';
import type {
  BalanceRow,
  BatchBalanceRow,
  TreasuryLaneConfig,
  TreasuryLaneDeps,
  TreasurySyncOptions,
  TreasurySyncResult,
} from './types.ts';
import { writeTreasury } from './valuation.ts';

export async function syncWithoutGovernor(
  deps: TreasuryLaneDeps,
  config: TreasuryLaneConfig,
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
    config.log.warn(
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
    config.log.warn(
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

export async function syncWithGovernor(
  deps: TreasuryLaneDeps,
  config: TreasuryLaneConfig,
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
    config.log.warn(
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

export async function syncBalances(
  deps: TreasuryLaneDeps,
  config: TreasuryLaneConfig,
  verseId: bigint,
  options?: TreasurySyncOptions,
): Promise<TreasurySyncResult> {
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
    return syncWithoutGovernor(deps, config, verseId, rows.rows, options);
  }
  return syncWithGovernor(
    deps,
    config,
    verseId,
    treasuryChainId,
    governor,
    rows.rows[0]?.treasury_assets,
  );
}

export async function syncBalancesBatch(
  deps: TreasuryLaneDeps,
  config: TreasuryLaneConfig,
  verseIds: readonly bigint[],
  options?: TreasurySyncOptions,
): Promise<Map<string, TreasurySyncResult>> {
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
      out.set(key, await syncWithoutGovernor(deps, config, verseId, rows, options));
    } else {
      out.set(
        key,
        await syncWithGovernor(
          deps,
          config,
          verseId,
          treasuryChainId,
          governor,
          rows[0]?.treasury_assets,
        ),
      );
    }
  }
  return out;
}

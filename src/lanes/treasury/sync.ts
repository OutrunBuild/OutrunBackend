// Balance reads: the lane's only RPC surface. One multicall per verse against
// the whitelisted tokens held by that verse's governor, plus the batch form the
// dirty drain uses (one governor query per chain scoped to verses landed on it).
import type { Address } from 'viem';

import { chunked } from '../../chunk.ts';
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
  BalanceReadMap,
  BatchBalanceRow,
  TreasuryLaneConfig,
  TreasuryLaneDeps,
  TreasurySyncOptions,
  TreasurySyncResult,
} from './types.ts';
import {
  TREASURY_WRITE_BATCH_ROWS,
  writeTreasury,
  writeTreasuryBatch,
  type TreasuryWriteItem,
} from './valuation.ts';

const FALLBACK_RPC_CONCURRENCY = 8;

async function syncWithoutGovernor(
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

async function syncWithGovernor(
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
    deps.signal?.throwIfAborted();
    const resolved = await deps.governors.resolveGovernor(chainId, verseId, deps.signal);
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

  // One governor query per chain that actually has a candidate verse in this
  // batch, passing only the verses landed on that chain in `unique` order.
  const idsByChain = new Map<number, bigint[]>();
  for (const verseId of unique) {
    const rows = byVerse.get(verseId.toString());
    if (rows === undefined || rows.length === 0) continue;
    for (const chainId of landedChains(rows)) {
      if ((deps.whitelist[chainId]?.length ?? 0) === 0) continue;
      let ids = idsByChain.get(chainId);
      if (ids === undefined) {
        ids = [];
        idsByChain.set(chainId, ids);
      }
      ids.push(verseId);
    }
  }
  const governed = new Map<number, Map<string, Address | null>>();
  for (const [chainId, ids] of [...idsByChain.entries()].sort((a, b) => a[0] - b[0])) {
    deps.signal?.throwIfAborted();
    const batch = await deps.governors.resolveGovernors(chainId, ids, deps.signal);
    if (batch.failed > 0) {
      throw new Error(
        `treasury governor batch on chain ${chainId} failed (${batch.failed} page/row failure(s))${
          batch.failure === undefined ? '' : `: ${batch.failure}`
        }`,
      );
    }
    governed.set(chainId, batch.resolved);
  }
  deps.signal?.throwIfAborted();

  const out = new Map<string, TreasurySyncResult>();
  type PendingGovernorRead = {
    verseId: bigint;
    key: string;
    treasuryChainId: number;
    governor: Address;
    previousAssets: unknown;
  };
  const pendingGovernorByChain = new Map<number, PendingGovernorRead[]>();
  const pendingPlaceholderIds: bigint[] = [];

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
      const stored = parseTreasuryAssets(rows[0]!.treasury_assets);
      const hasSnapshot = stored !== null && stored.size > 0;
      if (hasSnapshot) {
        config.log.warn(
          { verseId: key },
          'no governor resolved but a treasury snapshot exists; preserving it',
        );
        out.set(key, {
          verseId: key,
          treasuryChainId: null,
          written: false,
          superseded: false,
          failedTokens: [],
        });
        continue;
      }
      const sealed = rows.some((row) => row.stage === 'locked' || row.stage === 'unlocked');
      const hasWhitelistedChain = landedChains(rows).some(
        (chainId) => (deps.whitelist[chainId]?.length ?? 0) > 0,
      );
      if (sealed && hasWhitelistedChain && options?.retrySealedWithoutGovernor === true) {
        config.log.warn(
          { verseId: key },
          'sealed verse has no resolver governor yet; keeping the dirty retry',
        );
        out.set(key, {
          verseId: key,
          treasuryChainId: null,
          written: false,
          superseded: false,
          failedTokens: [],
        });
        continue;
      }
      pendingPlaceholderIds.push(verseId);
    } else {
      const list = pendingGovernorByChain.get(treasuryChainId) ?? [];
      list.push({
        verseId,
        key,
        treasuryChainId,
        governor,
        previousAssets: rows[0]?.treasury_assets,
      });
      pendingGovernorByChain.set(treasuryChainId, list);
    }
  }

  if (pendingPlaceholderIds.length === 0 && pendingGovernorByChain.size === 0) {
    return out;
  }

  const pendingWrites: { item: TreasuryWriteItem; treasuryChainId: number | null }[] = [];

  if (pendingPlaceholderIds.length > 0) {
    const placeholderReadAt = await readDatabaseNow(deps.pool);
    for (const verseId of pendingPlaceholderIds) {
      pendingWrites.push({
        item: { verseId, assets: {}, usd: null, readAt: placeholderReadAt },
        treasuryChainId: null,
      });
    }
  }

  const pricesSnapshot = deps.prices();
  for (const [treasuryChainId, entries] of [...pendingGovernorByChain.entries()].sort(
    (a, b) => a[0] - b[0],
  )) {
    deps.signal?.throwIfAborted();
    const tokens = deps.whitelist[treasuryChainId] ?? [];
    const chainReadAt = await readDatabaseNow(deps.pool);
    let readMaps: BalanceReadMap[];
    if (deps.balances.readBalancesBatch !== undefined) {
      readMaps = await deps.balances.readBalancesBatch(
        treasuryChainId,
        entries.map((entry) => ({ holder: entry.governor, tokens })),
      );
    } else {
      readMaps = new Array<BalanceReadMap>(entries.length);
      let cursor = 0;
      const workerCount = Math.min(FALLBACK_RPC_CONCURRENCY, entries.length);
      await Promise.all(
        Array.from({ length: workerCount }, async () => {
          while (cursor < entries.length) {
            const index = cursor;
            cursor += 1;
            deps.signal?.throwIfAborted();
            const entry = entries[index]!;
            try {
              readMaps[index] = await deps.balances.readBalances(
                treasuryChainId,
                entry.governor,
                tokens,
              );
            } catch (error) {
              if (deps.signal?.aborted) throw error;
              const failed: BalanceReadMap = new Map();
              for (const token of tokens) failed.set(token.address.toLowerCase(), null);
              readMaps[index] = failed;
            }
          }
        }),
      );
    }

    const priceOf = createTreasuryPriceResolver([treasuryChainId], deps.whitelist, pricesSnapshot);
    entries.forEach((entry, index) => {
      const reads: BalanceReadMap = readMaps[index] ?? new Map();
      const assets: Record<string, string> = {};
      const stored = parseTreasuryAssets(entry.previousAssets);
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
        config.log.warn(
          { verseId: entry.key, chainId: treasuryChainId, failedTokens },
          'treasury balance read incomplete; stored snapshot preserved',
        );
        out.set(entry.key, {
          verseId: entry.key,
          treasuryChainId,
          written: false,
          superseded: false,
          failedTokens,
        });
        return;
      }

      const valuation = treasuryUsdMicros(tokens, balances, priceOf);
      const usd = valuation.unpriced.length > 0 ? null : formatUsdMicros(valuation.usdMicros);
      pendingWrites.push({
        item: { verseId: entry.verseId, assets, usd, readAt: chainReadAt },
        treasuryChainId,
      });
    });
  }

  for (const writeChunk of chunked(pendingWrites, TREASURY_WRITE_BATCH_ROWS)) {
    deps.signal?.throwIfAborted();
    const writeOutcomes = await writeTreasuryBatch(
      deps.pool,
      writeChunk.map((entry) => entry.item),
    );
    let billed = 0;
    for (const entry of writeChunk) {
      const key = entry.item.verseId.toString();
      const outcome = writeOutcomes.get(key) ?? { written: false, superseded: false };
      if (outcome.written && !outcome.superseded) billed += 1;
      out.set(key, {
        verseId: key,
        treasuryChainId: entry.treasuryChainId,
        written: outcome.written,
        superseded: outcome.superseded,
        failedTokens: [],
      });
    }
    if (billed > 0) await deps.pacer?.pace(billed, deps.signal);
  }

  return out;
}

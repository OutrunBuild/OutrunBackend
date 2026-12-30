import type { Config } from '../../config.ts';
import {
  chainMarketCap,
  marketValueUasset,
  storedLeverageDebt,
  sumMarketCap,
  type ChainContributionRow,
  type ChainStage,
  type FundraisingLegs,
  type MemecoinTokenOrder,
} from '../../metrics/derive.ts';
import { errorMessageOf } from '../../redact.ts';

import { MEMECOIN_DECIMALS } from './constants.ts';
import type { PricePool, VerseChainRow, VerseWrite, VerseWriteRow } from './types.ts';

export function errorMessage(error: unknown): string {
  return errorMessageOf(error);
}

export function byBigint(a: bigint, b: bigint): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function parseStage(stage: string): ChainStage | null {
  return stage === 'genesis' || stage === 'locked' || stage === 'unlocked' || stage === 'refund'
    ? stage
    : null;
}

/**
 * Which side of the pool the memecoin occupies: the uAsset is the other side,
 * so exactly one currency must equal the raise asset. Neither (or a corrupt
 * both) means the token order is unresolvable -> the chain prices as missing.
 */
function memecoinOrderOf(pool: PricePool, raiseAsset: string): MemecoinTokenOrder | null {
  const c0 = pool.currency0.toLowerCase();
  const c1 = pool.currency1.toLowerCase();
  const asset = raiseAsset.toLowerCase();
  if (c0 === asset && c1 !== asset) return 'currency1';
  if (c1 === asset && c0 !== asset) return 'currency0';
  return null;
}

/**
 * The uAsset's configured decimal scale. `raise_asset` is normally the
 * whitelist symbol; an address-shaped value is resolved through the same
 * whitelist instead of treating the row as unpriceable. Missing entry = unknown
 * scale (never a silent 18).
 */
export function uAssetDecimals(
  whitelist: Config['treasuryWhitelist'],
  chainId: number,
  raiseAsset: string,
): number | null {
  const entries = whitelist[chainId] ?? [];
  const bySymbol = entries.find((asset) => asset.symbol === raiseAsset);
  if (bySymbol !== undefined) return bySymbol.decimals;
  if (!/^0x[0-9a-fA-F]{40}$/.test(raiseAsset)) return null;
  const address = raiseAsset.toLowerCase();
  return entries.find((asset) => asset.address.toLowerCase() === address)?.decimals ?? null;
}

/**
 * Per-chain contributions and the verse-level total live in different rows:
 * local_market_value_uasset / chain_market_cap_uasset stay on verse_metrics,
 * while market_cap_uasset is one row in verse_totals. No verse-level value is
 * fanned out to N chain rows.
 */
export function buildVerseUpdate(write: VerseWrite): {
  sql: string;
  params: unknown[];
  totals: { sql: string; params: unknown[] } | null;
} {
  const params: unknown[] = [write.verseId.toString()];
  const tuples = write.rows.map((row) => {
    params.push(row.chainId, row.localValue, row.chainCap);
    const first = params.length - 2; // 1-based placeholder of this tuple's chain_id
    return `($${first}::int, $${first + 1}::numeric, $${first + 2}::numeric)`;
  });
  const totals =
    write.raiseAsset === null
      ? null
      : {
          sql: `
            INSERT INTO verse_totals (verse_id, raise_asset, market_cap_uasset, updated_at)
            VALUES ($1::numeric, $2, $3::numeric, now())
            ON CONFLICT (verse_id) DO UPDATE
            SET market_cap_uasset = EXCLUDED.market_cap_uasset,
                updated_at = now()
            WHERE verse_totals.market_cap_uasset IS DISTINCT FROM EXCLUDED.market_cap_uasset`,
          params: [write.verseId.toString(), write.raiseAsset, write.marketCap],
        };
  return {
    sql: `
      UPDATE verse_metrics m
      SET local_market_value_uasset = v.local_value,
          chain_market_cap_uasset = v.chain_cap,
          updated_at = now()
      FROM (VALUES ${tuples.join(', ')}) AS v(chain_id, local_value, chain_cap)
      WHERE m.verse_id = $1::numeric AND m.chain_id = v.chain_id
        AND (m.local_market_value_uasset IS DISTINCT FROM v.local_value
             OR m.chain_market_cap_uasset IS DISTINCT FROM v.chain_cap)`,
    params,
    totals,
  };
}

/**
 * The same two writes for a batch of verses: every verse's chain rows become
 * tuples of one UPDATE, and every verse with a raise asset becomes a row of one
 * verse_totals upsert. One statement per table per batch replaces one per
 * verse, which is where the commit and round-trip cost is paid.
 */
export function buildBatchUpdate(writes: readonly VerseWrite[]): {
  sql: string;
  params: unknown[];
  totals: { sql: string; params: unknown[] } | null;
} {
  const params: unknown[] = [];
  const tuples: string[] = [];
  const totalsParams: unknown[] = [];
  const totalsTuples: string[] = [];
  for (const write of writes) {
    for (const row of write.rows) {
      params.push(write.verseId.toString(), row.chainId, row.localValue, row.chainCap);
      const first = params.length - 3;
      tuples.push(
        `($${first}::numeric, $${first + 1}::int, $${first + 2}::numeric, $${first + 3}::numeric)`,
      );
    }
    if (write.raiseAsset !== null) {
      totalsParams.push(write.verseId.toString(), write.raiseAsset, write.marketCap);
      const first = totalsParams.length - 2;
      totalsTuples.push(`($${first}::numeric, $${first + 1}, $${first + 2}::numeric, now())`);
    }
  }
  return {
    sql: `
      UPDATE verse_metrics m
      SET local_market_value_uasset = v.local_value,
          chain_market_cap_uasset = v.chain_cap,
          updated_at = now()
      FROM (VALUES ${tuples.join(', ')}) AS v(verse_id, chain_id, local_value, chain_cap)
      WHERE m.verse_id = v.verse_id AND m.chain_id = v.chain_id
        AND (m.local_market_value_uasset IS DISTINCT FROM v.local_value
             OR m.chain_market_cap_uasset IS DISTINCT FROM v.chain_cap)`,
    params,
    totals:
      totalsTuples.length === 0
        ? null
        : {
            sql: `
              INSERT INTO verse_totals (verse_id, raise_asset, market_cap_uasset, updated_at)
              VALUES ${totalsTuples.join(', ')}
              ON CONFLICT (verse_id) DO UPDATE
              SET market_cap_uasset = EXCLUDED.market_cap_uasset,
                  updated_at = now()
              WHERE verse_totals.market_cap_uasset IS DISTINCT FROM EXCLUDED.market_cap_uasset`,
            params: totalsParams,
          },
  };
}

/**
 * Recompute one verse from its stored rows plus the round's pool reads. The
 * landed set is the UNION of the verse rows' landed_chain_ids — later
 * landings carry the fresher list. A chain in that union without a row, or
 * whose pool/supply/stage read failed, contributes nothing: a missing chain
 * never nulls the whole value; the published value is the readable chains'
 * sum. `raise_asset` is stored as the whitelist symbol; `uAssetOf` resolves it
 * back to the chain's uAsset address for the pool token-order comparison.
 */
export function computeVerse(
  verseId: bigint,
  rows: readonly VerseChainRow[],
  poolsByChain: ReadonlyMap<number, ReadonlyMap<string, PricePool>>,
  configuredChains: readonly number[],
  uAssetOf: (chainId: number, raiseAsset: string) => string | null,
  uAssetDecimalsOf: (chainId: number, raiseAsset: string) => number | null,
): VerseWrite {
  const landed = new Set<number>();
  for (const row of rows) {
    for (const chain of row.landed_chain_ids) landed.add(chain);
  }
  const byChain = new Map(rows.map((row) => [row.chain_id, row]));

  const contributions: ChainContributionRow[] = [];
  const writeRows: VerseWriteRow[] = [];
  const unreadableChains: number[] = [];
  let readableChains = 0;
  let transient = false;
  for (const chainId of [...landed].sort((a, b) => a - b)) {
    const row = byChain.get(chainId);
    if (row === undefined) {
      // Landed chain without a row: indexer lag or a repair in flight.
      unreadableChains.push(chainId);
      transient = true;
      continue;
    }
    const legs: FundraisingLegs = {
      normal: BigInt(row.genesis_raised),
      leverage: BigInt(row.leverage_interest),
      leverageDebt: storedLeverageDebt(
        row.leverage_debt === null ? null : BigInt(row.leverage_debt),
        BigInt(row.leverage_interest),
      ),
      preorder: BigInt(row.preorder_raised),
    };
    const stage = parseStage(row.stage);
    let localValue: bigint | null = null;
    if (stage === 'locked' || stage === 'unlocked') {
      const configured = configuredChains.includes(chainId);
      const pool = configured ? poolsByChain.get(chainId)?.get(verseId.toString()) : undefined;
      const assetAddress = row.raise_asset === null ? null : uAssetOf(chainId, row.raise_asset);
      const uAssetDecimals =
        row.raise_asset === null ? null : uAssetDecimalsOf(chainId, row.raise_asset);
      const order =
        pool === undefined || assetAddress === null ? null : memecoinOrderOf(pool, assetAddress);
      // Classify the missing value: only a deterministic conclusion may settle
      // a one-shot dirty nudge; a read that can heal must keep it for a retry.
      let chainTransient = false;
      if (!configured) {
        // A chain this worker is not configured for can never be priced: a
        // deployment conclusion, not a transient read.
      } else if (pool === undefined) {
        // A failed pool read and a pool the indexer has not published yet are
        // indistinguishable here; both can heal on a later round.
        chainTransient = true;
      } else if (pool.sqrtPriceX96 === null) {
        chainTransient = true; // no swap yet
      } else if (pool.sqrtPriceX96 === 0n) {
        chainTransient = false; // poison price, a conclusion
      } else if (assetAddress === null || uAssetDecimals === null || order === null) {
        chainTransient = false; // whitelist / pool-side config, a conclusion
      } else if (row.local_supply === null) {
        chainTransient = true; // the supply read has not landed yet
      }
      transient = transient || chainTransient;
      if (
        pool !== undefined &&
        order !== null &&
        // A zero sqrt price is a poison row, not a price: the reciprocal
        // branch divides by sqrtPriceX96² and would throw every round.
        pool.sqrtPriceX96 !== null &&
        pool.sqrtPriceX96 > 0n &&
        row.local_supply !== null &&
        // An asset missing from the whitelist has no decimal scale; assuming
        // 18 would silently mis-scale the value by 10^(18-decimals).
        uAssetDecimals !== null
      ) {
        localValue = marketValueUasset(BigInt(row.local_supply), pool.sqrtPriceX96, order, {
          uAssetDecimals,
          memecoinDecimals: MEMECOIN_DECIMALS,
        });
      }
    }
    if (stage === null) {
      // unknown stage: no contribution conclusion may be drawn
      unreadableChains.push(chainId);
      transient = true;
      writeRows.push({ chainId, localValue: null, chainCap: null });
      continue;
    }
    const chainCap = chainMarketCap(stage, legs, localValue);
    // locked/unlocked: price or supply missing; genesis: leveraged principal still unknown
    if (chainCap === null) {
      unreadableChains.push(chainId);
      // An unknown genesis/refund principal is re-read by the structure lane;
      // a deterministic locked-chain gap already left `transient` untouched.
      if (stage === 'genesis' || stage === 'refund') transient = true;
    } else readableChains += 1;
    contributions.push({ stage, legs, valueOrNull: localValue });
    writeRows.push({
      chainId,
      localValue: localValue === null ? null : localValue.toString(),
      chainCap: chainCap === null ? null : chainCap.toString(),
    });
  }
  const marketCap = sumMarketCap(contributions);
  return {
    verseId,
    raiseAsset: rows.find((row) => row.raise_asset !== null)?.raise_asset ?? null,
    marketCap: marketCap.toString(),
    rows: writeRows,
    unreadableChains,
    readableChains,
    transient,
  };
}

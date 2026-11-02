// Treasury whitelist + USD valuation (spec §3.2 "国库 = Σ 白名单 7 种资产余额 ×
// 美元价；白名单：UUSD、UETH、UBNB、USDC、USDT、WETH、WBNB（按链取子集）；
// 白名单外不计入"). The whitelist is the fixed 7-asset universe; a chain's
// subset is "only the assets that actually exist there and whose address is
// verifiable" (config/chains.json). Balances are base-unit integer strings in
// verse_metrics.treasury_assets; the USD total is exact BigInt
// (balance × price ÷ 10^decimals), never Number.
import { isAddress, type Address } from 'viem';

/** Spec §3.2 whitelist universe, in display order. The per-chain subset is smaller. */
export const WHITELIST = ['UUSD', 'UETH', 'UBNB', 'USDC', 'USDT', 'WETH', 'WBNB'] as const;

export type TreasurySymbol = (typeof WHITELIST)[number];

/** `uusd`: fixed 1 (PSM face value); `stable`: fixed 1; `native`: the chain's USD feed. */
export type TreasuryPriceFamily = 'uusd' | 'native' | 'stable';

const PRICE_FAMILIES: ReadonlySet<string> = new Set<TreasuryPriceFamily>(['uusd', 'native', 'stable']);
const KNOWN_SYMBOLS: ReadonlySet<string> = new Set<string>(WHITELIST);

/** One raw whitelist entry as it arrives from config/chains.json. */
export type TreasuryAssetEntry = {
  symbol: string;
  address: string;
  decimals: number;
  priceFamily: string;
};

/** A whitelist entry resolved for one chain. */
export type TreasuryAsset = {
  symbol: TreasurySymbol;
  address: Address;
  decimals: number;
  priceFamily: TreasuryPriceFamily;
  /** Chain whose whitelist this entry belongs to (selects the native USD feed). */
  chainId: number;
};

function isKnownSymbol(symbol: string): symbol is TreasurySymbol {
  return KNOWN_SYMBOLS.has(symbol);
}

function isPriceFamily(family: string): family is TreasuryPriceFamily {
  return PRICE_FAMILIES.has(family);
}

/**
 * Resolve one chain's whitelist subset. Only entries present for that chain
 * exist in the subset — a missing asset is simply not part of the chain, never
 * a zero-balance pseudo-entry. Malformed entries throw: reading a balance from
 * an unverified address would silently corrupt the treasury total.
 */
export function buildWhitelist(
  chainId: number,
  entries: readonly TreasuryAssetEntry[],
): TreasuryAsset[] {
  const out: TreasuryAsset[] = [];
  const seen = new Set<string>();
  for (const entry of entries) {
    if (!isKnownSymbol(entry.symbol)) {
      throw new Error(`treasury whitelist symbol is not part of the 7-asset universe: ${entry.symbol}`);
    }
    if (seen.has(entry.symbol)) {
      throw new Error(`duplicate treasury whitelist symbol on chain ${chainId}: ${entry.symbol}`);
    }
    seen.add(entry.symbol);
    if (!isPriceFamily(entry.priceFamily)) {
      throw new Error(
        `treasury whitelist priceFamily for ${entry.symbol} must be uusd|native|stable: ${entry.priceFamily}`,
      );
    }
    if (!Number.isInteger(entry.decimals) || entry.decimals < 0 || entry.decimals > 36) {
      throw new Error(`treasury whitelist decimals for ${entry.symbol} is not an integer 0..36`);
    }
    if (!isAddress(entry.address)) {
      throw new Error(`treasury whitelist address for ${entry.symbol} is not a hex address: ${entry.address}`);
    }
    out.push({
      symbol: entry.symbol,
      address: entry.address.toLowerCase() as Address,
      decimals: entry.decimals,
      priceFamily: entry.priceFamily,
      chainId,
    });
  }
  return out;
}

/** Chainlink USD feeds quote 8 decimals; the fixed-par families use the same scale. */
export const USD_SCALE = 100_000_000n;

/** 1e8 price scale -> 1e6 USD micros (the numeric(38,6) output scale). */
const MICRO_PER_PRICE_UNIT = USD_SCALE / 1_000_000n;

/**
 * Current native-USD price per chain (×1e8), supplied by the service's existing
 * price cache. The lane consumes it as data: the 20-minute pass must issue no
 * RPC. `null` / absent means "no price right now" (no feed, stale, failed).
 */
export type TreasuryPriceSnapshot = Readonly<Record<number, bigint | null>>;

export type TreasuryValuation = {
  /** Σ price × balance, 6-decimal USD micros (the treasury_usd scale). */
  usdMicros: bigint;
  /** Held whitelisted assets with no price this pass; excluded from the sum. */
  unpriced: TreasurySymbol[];
};

function priceOf(asset: TreasuryAsset, prices: TreasuryPriceSnapshot): bigint | null {
  switch (asset.priceFamily) {
    case 'uusd':
    case 'stable':
      return USD_SCALE;
    case 'native':
      return prices[asset.chainId] ?? null;
  }
}

/**
 * Σ whitelisted balances × USD price. Only assets named by `assets` are read,
 * so keys outside the whitelist can never contribute. A held asset with no
 * price is reported and skipped (deliberate low estimate, spec §14), while a
 * missing or zero balance contributes nothing (a real zero, not a null).
 */
export function treasuryUsdMicros(
  assets: readonly TreasuryAsset[],
  balances: ReadonlyMap<string, bigint>,
  prices: TreasuryPriceSnapshot,
): TreasuryValuation {
  let usdMicros = 0n;
  const unpriced: TreasurySymbol[] = [];
  for (const asset of assets) {
    const balance = balances.get(asset.symbol);
    if (balance === undefined || balance === 0n) continue;
    const price = priceOf(asset, prices);
    if (price === null || price <= 0n) {
      unpriced.push(asset.symbol);
      continue;
    }
    const denominator = 10n ** BigInt(asset.decimals) * MICRO_PER_PRICE_UNIT;
    usdMicros += (balance * price) / denominator;
  }
  return { usdMicros, unpriced };
}

/** Render USD micros as a fixed 6-decimal string for the numeric column. */
export function formatUsdMicros(usdMicros: bigint): string {
  const whole = usdMicros / 1_000_000n;
  const fraction = usdMicros % 1_000_000n;
  return `${whole.toString()}.${fraction.toString().padStart(6, '0')}`;
}

/**
 * Parse a stored treasury_assets jsonb value. Base units must be decimal
 * strings (jsonb numbers could already have lost precision); any other shape
 * returns null so the caller keeps the previous value instead of writing a
 * silently truncated total.
 */
export function parseTreasuryAssets(value: unknown): Map<string, bigint> | null {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return null;
  const out = new Map<string, bigint>();
  for (const [symbol, raw] of Object.entries(value as Record<string, unknown>)) {
    if (typeof raw !== 'string' || !/^\d+$/.test(raw)) return null;
    out.set(symbol, BigInt(raw));
  }
  return out;
}

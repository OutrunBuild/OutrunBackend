// Treasury whitelist + USD valuation: the treasury is the sum of whitelisted
// asset balances × USD price. The whitelist is the fixed 7-asset universe
// (UUSD, UETH, UBNB, USDC, USDT, WETH, WBNB); a chain's subset is "only the
// assets that actually exist there and whose address is verifiable"
// (config/chains.json), and an asset outside the whitelist never counts.
// Balances are base-unit integer strings in verse_totals.treasury_assets; the
// USD total is exact BigInt (balance × price ÷ 10^decimals), never Number.
//
// Price families: uusd/stable are fixed at par; native is the ETH-family feed
// (UETH/WETH); bnb is the BNB-family feed (UBNB/WBNB). A native/bnb asset is
// only priced on a chain that lists it AND has that family's feed — otherwise
// it stays in treasury_assets and the verse's treasury_usd is NULL (the value
// is unverified), with the asset reported as unpriced. Never substitute a
// different feed for a missing one (an ETH price for a BNB asset can be off by
// an order of magnitude).
import { isAddress, type Address } from 'viem';

import type { Config } from '../config.ts';

/** The fixed 7-asset whitelist universe, in display order. The per-chain subset is smaller. */
export const WHITELIST = ['UUSD', 'UETH', 'UBNB', 'USDC', 'USDT', 'WETH', 'WBNB'] as const;

export type TreasurySymbol = (typeof WHITELIST)[number];

/** `uusd`/`stable`: fixed 1; `native`: ETH-family feed; `bnb`: BNB-family feed. */
export type TreasuryPriceFamily = 'uusd' | 'native' | 'stable' | 'bnb';

const PRICE_FAMILIES: ReadonlySet<string> = new Set<TreasuryPriceFamily>([
  'uusd',
  'native',
  'stable',
  'bnb',
]);
const KNOWN_SYMBOLS: ReadonlySet<string> = new Set<string>(WHITELIST);

/**
 * The family each symbol must declare. A UBNB entry mislabelled `native` would
 * silently borrow the ETH feed — precisely the substitution the treasury
 * contract forbids — so the mapping is validated with the rest of the entry.
 */
export const REQUIRED_FAMILY: Readonly<Record<TreasurySymbol, TreasuryPriceFamily>> = {
  UUSD: 'uusd',
  UETH: 'native',
  UBNB: 'bnb',
  USDC: 'stable',
  USDT: 'stable',
  WETH: 'native',
  WBNB: 'bnb',
};

/** One raw whitelist entry as it arrives from config/chains.json. */
export type TreasuryAssetEntry = {
  symbol: string;
  address: string;
  decimals: number;
  priceFamily: string;
};

/** The pricing-relevant facts of one whitelist asset. */
export type TreasuryAssetSpec = {
  symbol: TreasurySymbol;
  decimals: number;
  priceFamily: TreasuryPriceFamily;
};

/** A whitelist entry resolved for one chain. */
export type TreasuryAsset = TreasuryAssetSpec & {
  address: Address;
  /** Chain whose whitelist this entry belongs to (selects the feed context). */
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
      throw new Error(
        `treasury whitelist symbol is not part of the 7-asset universe: ${entry.symbol}`,
      );
    }
    if (seen.has(entry.symbol)) {
      throw new Error(`duplicate treasury whitelist symbol on chain ${chainId}: ${entry.symbol}`);
    }
    seen.add(entry.symbol);
    if (!isPriceFamily(entry.priceFamily)) {
      throw new Error(
        `treasury whitelist priceFamily for ${entry.symbol} must be uusd|native|stable|bnb: ${entry.priceFamily}`,
      );
    }
    if (REQUIRED_FAMILY[entry.symbol] !== entry.priceFamily) {
      throw new Error(
        `treasury whitelist priceFamily for ${entry.symbol} must be ${REQUIRED_FAMILY[entry.symbol]}: ${entry.priceFamily}`,
      );
    }
    if (!Number.isInteger(entry.decimals) || entry.decimals < 0 || entry.decimals > 36) {
      throw new Error(`treasury whitelist decimals for ${entry.symbol} is not an integer 0..36`);
    }
    if (!isAddress(entry.address)) {
      throw new Error(
        `treasury whitelist address for ${entry.symbol} is not a hex address: ${entry.address}`,
      );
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

/** The subset of a whitelist entry the raise-asset resolution needs. */
export type RaiseAssetEntry = { symbol: string; address: string };

/** Resolves the Graph/pool uAsset address of one chain to its `raise_asset` symbol. */
export type RaiseAssetResolver = (chainId: number, uAsset: string) => string | null;

/**
 * `verse_totals.raise_asset` is the whitelist symbol (`UUSD|UETH|UBNB`),
 * while the Graph and the pool reads return the uAsset address. This is the
 * single address -> symbol table, built from config/chains.json's treasury
 * whitelist — never a second hard-coded address list.
 */
export function createRaiseAssetResolver(
  whitelist: Readonly<Record<number, readonly RaiseAssetEntry[] | undefined>>,
): RaiseAssetResolver {
  const byChain = new Map<number, Map<string, string>>();
  for (const [key, entries] of Object.entries(whitelist)) {
    const map = new Map<string, string>();
    for (const entry of entries ?? []) map.set(entry.address.toLowerCase(), entry.symbol);
    byChain.set(Number(key), map);
  }
  return (chainId, uAsset) => byChain.get(chainId)?.get(uAsset.toLowerCase()) ?? null;
}

/**
 * Reverse direction for the price lane, which compares the stored
 * `raise_asset` against the pool's currency addresses. A stored value that is
 * already an address resolves to itself.
 */
export function raiseAssetAddress(
  whitelist: Readonly<Record<number, readonly RaiseAssetEntry[] | undefined>>,
  chainId: number,
  raiseAsset: string,
): string | null {
  for (const entry of whitelist[chainId] ?? []) {
    if (entry.symbol === raiseAsset) return entry.address.toLowerCase();
  }
  return /^0x[0-9a-f]{40}$/i.test(raiseAsset) ? raiseAsset.toLowerCase() : null;
}

/** 1e8 price scale -> 1e6 USD micros (the numeric(38,6) output scale). */
const MICRO_PER_PRICE_UNIT = USD_SCALE / 1_000_000n;

/** The two native-family feeds a chain may expose. Missing/stale reads are null. */
export type TreasuryFeedPrices = {
  ETH: bigint | null;
  BNB: bigint | null;
};

/**
 * Current USD prices per chain (×1e8), supplied by the service's existing
 * price cache. The lane consumes it as data: the 20-minute pass must issue no
 * RPC. A chain or family absent/null means "no price right now".
 */
export type TreasuryPriceSnapshot = Readonly<Record<number, TreasuryFeedPrices | undefined>>;

export type TreasuryValuation = {
  /** Σ price × balance, 6-decimal USD micros (the treasury_usd scale). */
  usdMicros: bigint;
  /** Held whitelisted assets with no price this pass; excluded from the sum. */
  unpriced: TreasurySymbol[];
};

const FEED_OF: Record<'native' | 'bnb', keyof TreasuryFeedPrices> = {
  native: 'ETH',
  bnb: 'BNB',
};

/** Resolves the current USD price of one asset, or null when it has none. */
export type TreasuryPriceResolver = (asset: TreasuryAssetSpec) => bigint | null;

/**
 * Build the price resolver for one valuation context (a verse's landed chains
 * for the 20-minute pass, the governor chain for a balance sync). Feed choice
 * is per asset family and per chain availability, on a sorted chain set — it
 * never depends on config traversal order, and a missing BNB feed can never
 * borrow the ETH feed.
 */
export function createTreasuryPriceResolver(
  chainIds: readonly number[],
  whitelist: Readonly<Record<number, readonly TreasuryAsset[] | undefined>>,
  prices: TreasuryPriceSnapshot,
): TreasuryPriceResolver {
  const chains = [...new Set(chainIds)].sort((a, b) => a - b);
  return (asset) => {
    if (asset.priceFamily === 'uusd' || asset.priceFamily === 'stable') return USD_SCALE;
    const feed = FEED_OF[asset.priceFamily];
    for (const chainId of chains) {
      const listed = (whitelist[chainId] ?? []).some((entry) => entry.symbol === asset.symbol);
      if (!listed) continue;
      const price = prices[chainId]?.[feed] ?? null;
      if (price !== null && price > 0n) return price;
    }
    return null;
  };
}

/**
 * Σ whitelisted balances × USD price. Only assets named by `assets` are read,
 * so keys outside the whitelist can never contribute. A held asset with no
 * price is reported in `unpriced`; the caller must not publish the partial sum
 * when it is non-empty (the lane stores NULL, matching the SQL revaluation),
 * while a missing or zero balance contributes nothing (a real zero, not null).
 */
export function treasuryUsdMicros(
  assets: readonly TreasuryAssetSpec[],
  balances: ReadonlyMap<string, bigint>,
  priceOf: TreasuryPriceResolver,
): TreasuryValuation {
  let usdMicros = 0n;
  const unpriced: TreasurySymbol[] = [];
  for (const asset of assets) {
    const balance = balances.get(asset.symbol);
    if (balance === undefined || balance === 0n) continue;
    const price = priceOf(asset);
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
/** Whitelist per chain for the treasury lane, built once per process/run. */
export function buildWhitelistByChain(config: Config): Record<number, readonly TreasuryAsset[]> {
  const out: Record<number, readonly TreasuryAsset[]> = {};
  for (const chainId of config.chains) {
    out[chainId] = buildWhitelist(chainId, config.treasuryWhitelist[chainId] ?? []);
  }
  return out;
}

export function parseTreasuryAssets(value: unknown): Map<string, bigint> | null {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return null;
  const out = new Map<string, bigint>();
  for (const [symbol, raw] of Object.entries(value as Record<string, unknown>)) {
    if (typeof raw !== 'string' || !/^\d+$/.test(raw)) return null;
    out.set(symbol, BigInt(raw));
  }
  return out;
}

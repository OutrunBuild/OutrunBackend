// Treasury whitelist + USD valuation (spec §3.2 "国库 = Σ 白名单 7 种资产余额 ×
// 美元价；白名单外不计入"). Balances are base-unit integers held as decimal
// strings in verse_metrics.treasury_assets; the USD total is exact BigInt
// (balance × price8 ÷ 10^decimals, one truncating division per asset), never
// Number. Prices mirror the site's existing source: stablecoins at par (UUSD is
// PSM face value 1:1) and the native Chainlink USD feeds for the ETH family;
// the BNB family has no feed in this chain set, so those assets stay unpriced
// until a snapshot supplies one (spec §14: 有意低报, health reports unpriced).
import { isAddress, type Address } from 'viem';

/** Spec §3.2 whitelist, in display order. Addresses are per chain (config). */
export const WHITELIST = ['UUSD', 'UETH', 'UBNB', 'USDC', 'USDT', 'WETH', 'WBNB'] as const;

export type TreasuryAssetSymbol = (typeof WHITELIST)[number];

/** Price family: stablecoins at par, native assets through the shared USD feed. */
export type TreasuryPriceFamily = 'stable' | 'ETH' | 'BNB';

export type TreasuryAssetSpec = {
  symbol: TreasuryAssetSymbol;
  decimals: number;
  family: TreasuryPriceFamily;
};

/** A whitelist entry as resolved for one chain. */
export type TreasuryAsset = TreasuryAssetSpec & { address: Address };

const ASSET_SPEC: Record<TreasuryAssetSymbol, { decimals: number; family: TreasuryPriceFamily }> = {
  // Spec §3.2 unit assumption: the three uAssets are 18 decimals on every chain.
  UUSD: { decimals: 18, family: 'stable' },
  UETH: { decimals: 18, family: 'ETH' },
  UBNB: { decimals: 18, family: 'BNB' },
  USDC: { decimals: 6, family: 'stable' },
  USDT: { decimals: 6, family: 'stable' },
  WETH: { decimals: 18, family: 'ETH' },
  WBNB: { decimals: 18, family: 'BNB' },
};

/** The whitelist universe with its pricing facts; used by the SQL-only pass. */
export const WHITELIST_SPECS: readonly TreasuryAssetSpec[] = WHITELIST.map((symbol) => ({
  symbol,
  ...ASSET_SPEC[symbol],
}));

/**
 * Resolve one chain's whitelist subset from the addresses configured for that
 * chain (config/chains.json). Symbols without an address are not part of the
 * subset — the "按链取子集" rule — and invalid addresses fail startup loudly
 * instead of silently reading a zero balance from a wrong account.
 */
export function buildWhitelist(
  addresses: Partial<Record<TreasuryAssetSymbol, string>>,
): TreasuryAsset[] {
  const out: TreasuryAsset[] = [];
  for (const symbol of WHITELIST) {
    const address = addresses[symbol];
    if (address === undefined || address.trim().length === 0) continue;
    if (!isAddress(address)) {
      throw new Error(`treasury whitelist address for ${symbol} is not a hex address: ${address}`);
    }
    out.push({ symbol, ...ASSET_SPEC[symbol], address: address.toLowerCase() as Address });
  }
  return out;
}

/** Chainlink USD feeds quote 8 decimals; stablecoin par is expressed in the same scale. */
export const USD_SCALE = 100_000_000n;

/** 1e8 price scale -> 1e6 USD micros (the numeric(38,6) output scale). */
const MICRO_PER_PRICE_UNIT = USD_SCALE / 1_000_000n;

/**
 * The current native-USD snapshot, supplied by the service's existing price
 * cache. The lane consumes it as data: the 20-minute pass must issue no RPC.
 * `null` means "no price right now" (no feed on the chain set, stale, failed).
 */
export type TreasuryPriceSnapshot = {
  /** ETH/USD × 1e8 (covers UETH and WETH). */
  ETH: bigint | null;
  /** BNB/USD × 1e8 (covers UBNB and WBNB). */
  BNB: bigint | null;
};

export type TreasuryValuation = {
  /** Σ price × balance, 6-decimal USD micros (the treasury_usd scale). */
  usdMicros: bigint;
  /** Held whitelisted assets with no price this pass; excluded from the sum. */
  unpriced: TreasuryAssetSymbol[];
};

function priceOf(asset: TreasuryAssetSpec, prices: TreasuryPriceSnapshot): bigint | null {
  if (asset.family === 'stable') return USD_SCALE;
  if (asset.family === 'ETH') return prices.ETH;
  return prices.BNB;
}

/**
 * Σ whitelisted balances × USD price. Only assets named by `assets` are read,
 * so keys outside the whitelist can never contribute. A held asset with no
 * price is reported and skipped (deliberate low estimate, spec §14), while a
 * missing or zero balance contributes nothing (a real zero, not a null).
 */
export function treasuryUsdMicros(
  assets: readonly TreasuryAssetSpec[],
  balances: ReadonlyMap<string, bigint>,
  prices: TreasuryPriceSnapshot,
): TreasuryValuation {
  let usdMicros = 0n;
  const unpriced: TreasuryAssetSymbol[] = [];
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

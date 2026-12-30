// Metric derivation for verse_metrics (per-chain columns) and verse_totals
// (verse aggregates): pure bigint functions, no I/O.
// All fundraising legs are uAsset base-unit integers. Money-path math is BigInt
// end to end — multiply first, one final integer division, never through Number
// (sqrtPriceX96 carries ~160 bits; a double detour drops digits).
/** A chain's own lifecycle stage (per-row; no cross-chain stage reduction). */
export type ChainStage = 'genesis' | 'locked' | 'unlocked' | 'refund';

/** Which side of the pool the memecoin occupies (v4 currency0/currency1); the
 *  uAsset is the other side. */
export type MemecoinTokenOrder = 'currency0' | 'currency1';

/** The fundraising legs, all uAsset base-unit integers (uAsset is assumed
 *  18 decimals across chains, so legs and market values add up directly). */
export type FundraisingLegs = {
  /** Normal genesis leg (genesis_raised). */
  normal: bigint;
  /** Leveraged interest leg (leverage_interest): the interest the user paid. */
  leverage: bigint;
  /** Leveraged principal (leverage_debt = POLend `getTotalLeveragedDebt`): what the
   *  launcher actually borrows into genesis. Only the genesis market cap reads it — raised
   *  size and progress stay on the interest the user committed. null = unknown: a genesis
   *  chain then has no computable contribution, never an interest-based stand-in. */
  leverageDebt: bigint | null;
  /** Preorder leg (preorder_raised) — its own display slot, never in size/progress;
   *  the genesis market cap adds it once, unscaled: the linear `U + R` form of the
   *  post-settlement FDV (preorder is swapped into the main pool with k unchanged, so
   *  the exact form is `(U + R)² / U`). */
  preorder: bigint;
};

export type PoolTokenDecimals = {
  uAssetDecimals: number;
  memecoinDecimals: number;
};

/** One landed chain's inputs to the verse-wide market cap. */
export type ChainContributionRow = {
  stage: ChainStage;
  legs: FundraisingLegs;
  /** This chain's marketValueUasset; used by locked/unlocked rows, null = unresolvable. */
  valueOrNull: bigint | null;
};

const Q96 = 1n << 96n;
const Q192 = Q96 * Q96; // 2^192, the fixed-point denominator of sqrtPriceX96²

// progress_sort persists as numeric(18,6): compute the percentage in integer space
// scaled by 10^6 and format the decimal text directly — never through Number, whose
// 53-bit mantissa cannot hold the 6th decimal above 2^33.
const PROGRESS_SCALE = 1_000_000n;

// numeric(18,6) tops out at 999999999999.999999. A larger value aborts the whole
// verse_metrics write (PostgreSQL 22003) and, in the threshold batch, the whole
// page — so progress saturates at the column bound instead of overflowing.
const PROGRESS_MAX_SCALED = 999_999_999_999_999_999n;

/** Raised (cumulative funding) = normal + leverage. Preorder is its own slot and
 *  never enters size or progress. */
export function sizeOf(legs: FundraisingLegs): bigint {
  return legs.normal + legs.leverage;
}

/** Real uAsset raised toward the Genesis success threshold = normal + (leverage - credit).
 *  `credit` is the GenesisCredit-funded slice included in `leverage`; preorder and
 *  borrowed principal never enter the threshold. */
export function realFundsOf(legs: FundraisingLegs, credit: bigint): bigint {
  return legs.normal + (legs.leverage - credit);
}

/** Genesis progress = realFunds / threshold × 100, unclamped (>100 and negative
 *  real funds both stay). Threshold missing or ≤ 0 → null; a real zero (no real
 *  funds) is 0, not null. Truncates at 6 decimals via the single integer division,
 *  saturates at numeric(18,6)'s maximum magnitude, and returns the exact decimal
 *  text the column expects (six fractional digits, one leading minus sign). */
export function progressOf(
  legs: FundraisingLegs,
  threshold: bigint | null,
  credit: bigint,
): string | null {
  if (threshold === null || threshold <= 0n) return null;
  const real = realFundsOf(legs, credit);
  const scaled = (real * 100n * PROGRESS_SCALE) / threshold;
  const bounded =
    scaled > PROGRESS_MAX_SCALED
      ? PROGRESS_MAX_SCALED
      : scaled < -PROGRESS_MAX_SCALED
        ? -PROGRESS_MAX_SCALED
        : scaled;
  const negative = bounded < 0n;
  const magnitude = negative ? -bounded : bounded;
  const whole = magnitude / PROGRESS_SCALE;
  const fraction = (magnitude % PROGRESS_SCALE).toString().padStart(6, '0');
  return `${negative ? '-' : ''}${whole}.${fraction}`;
}

/** The leverageDebt leg of a stored verse_metrics row. `leverage_debt` is NULL when the
 *  debt has not been read: a row without leveraged interest borrowed nothing, so its debt
 *  is exactly 0; a row with interest is unknown and yields null — the genesis chain then
 *  has no computable contribution, never an interest-based stand-in. */
export function storedLeverageDebt(stored: bigint | null, leverageInterest: bigint): bigint | null {
  if (stored !== null) return stored;
  return leverageInterest === 0n ? 0n : null;
}

/** Value in E18 base units of `supplyBase` memecoin base units at a v4 pool price.
 *  Raw price (token1 per token0) = (sqrtPriceX96 / 2^96)². Multiplying memecoin
 *  base units by that raw price already yields uAsset base units, independent of
 *  either token's decimals; only the uAsset base is then normalized to the E18
 *  column contract (`10^(18-decU)`, or divided when a token reports >18). With
 *  the memecoin on currency1 the sqrtPrice quotes the memecoin side, so take the
 *  reciprocal — same shape, still exactly one final integer division. */
export function marketValueUasset(
  supplyBase: bigint,
  sqrtPriceX96: bigint,
  tokenOrder: MemecoinTokenOrder,
  decimals: PoolTokenDecimals,
): bigint {
  const uAssetDecimals = decimals.uAssetDecimals;
  const scaleNum = uAssetDecimals <= 18 ? 10n ** BigInt(18 - uAssetDecimals) : 1n;
  const scaleDen = uAssetDecimals > 18 ? 10n ** BigInt(uAssetDecimals - 18) : 1n;
  if (tokenOrder === 'currency0') {
    return (supplyBase * sqrtPriceX96 * sqrtPriceX96 * scaleNum) / (Q192 * scaleDen);
  }
  return (supplyBase * Q192 * scaleNum) / (sqrtPriceX96 * sqrtPriceX96 * scaleDen);
}

/** One chain's contribution to the verse-wide market cap, by that chain's own stage:
 *  genesis = 0.7 × (normal + leveraged principal) + preorder; locked/unlocked = its
 *  marketValueUasset (null when the price/supply read is missing — the chain then
 *  contributes nothing); refund = 0.
 *
 *  Genesis FDV comes from the pool bootstrap, not an estimate. At lock the main pool
 *  is funded with `mainPoolUAssetBudget = totalGenesisFunds × 7 / 10` uAsset and
 *  `mainPoolMemecoinBudget = mainPoolUAssetBudget × fundBasedAmount` memecoin
 *  (MemeverseLiquidityImpl.sol:57,69-70), so the initial pool price is exactly
 *  `fundBasedAmount` memecoin per uAsset (InitialPriceCalculator). The memecoin
 *  supply behind that pool is `mainPoolMemecoinBudget / fundBasedAmount =
 *  mainPoolUAssetBudget`, hence FDV = supply / fundBasedAmount = 0.7 ×
 *  totalGenesisFunds when preorder is zero. `totalGenesisFunds` is the genesis
 *  participation capital = normal funds + leveraged DEBT
 *  (`MemeverseLauncherLib.checkedTotalGenesisFunds`, fed from
 *  `IPOLend.getTotalLeveragedDebt` = interest × 1e18 ÷ rate) — not the interest,
 *  which is only the slice the user paid for borrowing that principal. Preorder is
 *  swapped into this same pool at settlement (k unchanged) and is added once,
 *  unscaled — the linear `U + R` approximation of the exact post-swap FDV
 *  `(U + R)² / U`. An unknown debt (null) makes the genesis contribution null. */
export function chainMarketCap(
  chainStage: ChainStage,
  legs: FundraisingLegs,
  valueOrNull: bigint | null,
): bigint | null {
  switch (chainStage) {
    case 'genesis':
      if (legs.leverageDebt === null) return null;
      return ((legs.normal + legs.leverageDebt) * 7n) / 10n + legs.preorder;
    case 'locked':
    case 'unlocked':
      return valueOrNull;
    case 'refund':
      return 0n;
  }
}

/** Σ per-chain contributions over the readable chains. A chain whose own
 *  inputs are unreadable (missing row, pool/supply/stage) contributes
 *  nothing instead of nulling the aggregate: a missing chain must never null
 *  the whole value; publish the readable chains' sum. An empty readable set
 *  yields 0n; the caller skips the write in that case so a locked verse is
 *  never mistaken for a refund verse at 0. */
export function sumMarketCap(rows: readonly ChainContributionRow[]): bigint {
  let sum = 0n;
  for (const row of rows) {
    const contribution = chainMarketCap(row.stage, row.legs, row.valueOrNull);
    if (contribution === null) continue;
    sum += contribution;
  }
  return sum;
}

import type { CandleBucketRow, CandlePoolMeta, RawCandleSwap } from './types.ts';

const Q96 = 1n << 96n;
const Q192 = Q96 * Q96;
/** Fixed-point scaling digits for converting Q192 ratio to IEEE 754 without dropping low-price precision. */
const PRICE_SCALE_DIGITS = 36;
const PRICE_SCALE = 10n ** BigInt(PRICE_SCALE_DIGITS);
const LOG_INDEX_STRIDE = 1_000_000n;

/** Monotonic intra-chain swap ordering key: blockNumber * 1e6 + logIndex. */
export function swapOrderKey(blockNumber: bigint, logIndex: number): bigint {
  return blockNumber * LOG_INDEX_STRIDE + BigInt(logIndex);
}

/**
 * Convert Uniswap V4 `sqrtPriceX96` into `1 Memecoin = P uAsset` as a finite positive float.
 * Uses BigInt Q192 arithmetic scaled by 10^36 before formatting, preserving precision even
 * for ultra-low-unit-price memecoins (down to ~1e-30).
 */
export function sqrtPriceToUAssetPrice(
  sqrtPriceX96: bigint,
  memecoinIsCurrency0: boolean,
  memecoinDecimals = 18,
  uAssetDecimals = 18,
): number | null {
  if (sqrtPriceX96 <= 0n) return null;
  const sq = sqrtPriceX96 * sqrtPriceX96;
  const decDiff = memecoinDecimals - uAssetDecimals;
  const decNum = decDiff >= 0 ? 10n ** BigInt(decDiff) : 1n;
  const decDen = decDiff < 0 ? 10n ** BigInt(-decDiff) : 1n;

  const scaledRatio = memecoinIsCurrency0
    ? (sq * decNum * PRICE_SCALE) / (Q192 * decDen)
    : (Q192 * decNum * PRICE_SCALE) / (sq * decDen);

  if (scaledRatio <= 0n) return null;
  const whole = scaledRatio / PRICE_SCALE;
  const frac = (scaledRatio % PRICE_SCALE).toString().padStart(PRICE_SCALE_DIGITS, '0');
  const parsed = Number.parseFloat(`${whole.toString()}.${frac}`);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : null;
}

function absBigInt(value: bigint): bigint {
  return value < 0n ? -value : value;
}

/**
 * Aggregate chronologically ordered swaps into 1-minute OHLCV buckets with
 * open continuity (each bucket opens at the prior close, or Pool.startPriceX96
 * for the first bucket of a pool).
 */
export function aggregateSwapsToMinuteBuckets(
  swaps: readonly RawCandleSwap[],
  poolMetas: ReadonlyMap<string, CandlePoolMeta>,
  priorCloseByVerse: ReadonlyMap<string, number>,
): CandleBucketRow[] {
  if (swaps.length === 0) return [];

  const sorted = [...swaps].sort((a, b) => {
    if (a.blockNumber !== b.blockNumber) return a.blockNumber < b.blockNumber ? -1 : 1;
    return a.logIndex - b.logIndex;
  });

  const runningClose = new Map<string, number>(priorCloseByVerse);
  const buckets = new Map<string, CandleBucketRow>();

  for (const swap of sorted) {
    const meta = poolMetas.get(swap.poolId.toLowerCase());
    if (meta === undefined) continue;

    const uAssetLower = meta.uAsset.toLowerCase();
    const currency0Lower = meta.currency0.toLowerCase();
    const currency1Lower = meta.currency1.toLowerCase();
    const uAssetIsCurrency0 = currency0Lower === uAssetLower;
    const uAssetIsCurrency1 = currency1Lower === uAssetLower;
    if (!uAssetIsCurrency0 && !uAssetIsCurrency1) continue;

    const memecoinIsCurrency0 = uAssetIsCurrency1;
    const swapPrice = sqrtPriceToUAssetPrice(
      swap.sqrtPriceX96,
      memecoinIsCurrency0,
      meta.memecoinDecimals,
      meta.uAssetDecimals,
    );
    if (swapPrice === null) continue;

    const uAssetDelta = absBigInt(uAssetIsCurrency0 ? swap.amount0 : swap.amount1);
    const verseKey = swap.verseId.toString();
    const minuteStart = (swap.blockTimestamp / 60n) * 60n;
    const bucketKey = `${verseKey}:${minuteStart.toString()}`;
    const orderKey = swapOrderKey(swap.blockNumber, swap.logIndex);

    const existing = buckets.get(bucketKey);
    if (existing === undefined) {
      let openPrice = runningClose.get(verseKey);
      if (openPrice === undefined && meta.startPriceX96 !== null && meta.startPriceX96 > 0n) {
        openPrice =
          sqrtPriceToUAssetPrice(
            meta.startPriceX96,
            memecoinIsCurrency0,
            meta.memecoinDecimals,
            meta.uAssetDecimals,
          ) ?? undefined;
      }
      const effectiveOpen = openPrice ?? swapPrice;
      buckets.set(bucketKey, {
        chainId: swap.chainId,
        verseId: swap.verseId,
        bucketStart: minuteStart,
        openPrice: effectiveOpen,
        highPrice: Math.max(effectiveOpen, swapPrice),
        lowPrice: Math.min(effectiveOpen, swapPrice),
        closePrice: swapPrice,
        volumeUAsset: uAssetDelta,
        uAssetDecimals: meta.uAssetDecimals,
        swapCount: 1,
        firstSwapKey: orderKey,
        lastSwapKey: orderKey,
      });
    } else {
      if (swapPrice > existing.highPrice) existing.highPrice = swapPrice;
      if (swapPrice < existing.lowPrice) existing.lowPrice = swapPrice;
      existing.closePrice = swapPrice;
      existing.volumeUAsset += uAssetDelta;
      existing.swapCount += 1;
      if (orderKey < existing.firstSwapKey) existing.firstSwapKey = orderKey;
      if (orderKey > existing.lastSwapKey) existing.lastSwapKey = orderKey;
    }

    runningClose.set(verseKey, swapPrice);
  }

  return [...buckets.values()].sort((a, b) => {
    if (a.verseId !== b.verseId) return a.verseId < b.verseId ? -1 : 1;
    if (a.bucketStart !== b.bucketStart) return a.bucketStart < b.bucketStart ? -1 : 1;
    return 0;
  });
}

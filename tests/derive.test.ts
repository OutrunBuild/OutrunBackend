import { describe, expect, it } from 'vitest';

import {
  chainMarketCap,
  marketValueUasset,
  progressOf,
  sizeOf,
  sumMarketCap,
  type ChainContributionRow,
  type FundraisingLegs,
} from '../src/metrics/derive.ts';

const E18 = 10n ** 18n;

// A realistic 18-decimal leg set: preorder is deliberately the largest leg so any
// leakage into size / progress fails the assertion loudly; the genesis market cap
// adds it unscaled, so its expectations below spell out the split explicitly.
const legs: FundraisingLegs = {
  normal: 100n * E18,
  leverage: 40n * E18,
  preorder: 999n * E18,
};

const Q96 = 1n << 96n;

describe('sizeOf', () => {
  it('sums normal + leverage and excludes preorder', () => {
    expect(sizeOf(legs)).toBe(140n * E18);
  });

  it('returns 0n for all-zero legs', () => {
    expect(sizeOf({ normal: 0n, leverage: 0n, preorder: 0n })).toBe(0n);
  });
});

describe('progressOf', () => {
  it('divides max(normal, leverage) — not the sum — by threshold × 100', () => {
    // max(30, 10) / 20 × 100 = 150 (a sum would give 200)
    const mix: FundraisingLegs = { normal: 30n * E18, leverage: 10n * E18, preorder: 0n };
    expect(progressOf(mix, 20n * E18)).toBe(150);
  });

  it('takes the leverage leg when it is the larger one', () => {
    const mix: FundraisingLegs = { normal: 10n * E18, leverage: 30n * E18, preorder: 0n };
    expect(progressOf(mix, 20n * E18)).toBe(150);
  });

  it('does not clamp above 100%', () => {
    expect(progressOf(legs, 50n * E18)).toBe(200); // max(100, 40) / 50 × 100
  });

  it('returns 0 for zero legs over a positive threshold (real zero, not null)', () => {
    expect(progressOf({ normal: 0n, leverage: 0n, preorder: 0n }, E18)).toBe(0);
  });

  it('returns null when threshold is 0, negative, or missing', () => {
    expect(progressOf(legs, 0n)).toBeNull();
    expect(progressOf(legs, -1n)).toBeNull();
    expect(progressOf(legs, null)).toBeNull();
  });

  it('truncates to the numeric(18,6) persisted precision, integer math first', () => {
    // 1 / 3 × 100 = 33.333333… → truncates at 6 decimals, never through a float sum
    const one: FundraisingLegs = { normal: 1n, leverage: 0n, preorder: 0n };
    expect(progressOf(one, 3n)).toBe(33.333333);
  });
});

describe('marketValueUasset', () => {
  it('at a 1:1 price (sqrtPriceX96 = 2^96) returns supply × 10^uAssetDec / 10^memecoinDec', () => {
    // memecoin = currency0: price raw = (2^96 / 2^96)^2 = 1 uAsset per memecoin
    const supply = 123_456_789n;
    const decimals = { uAssetDecimals: 18, memecoinDecimals: 6 };
    const value = marketValueUasset(supply, Q96, 'currency0', decimals);
    expect(value).toBe((supply * 10n ** 18n) / 10n ** 6n);
    expect(value).toBe(supply * 10n ** 12n);
  });

  it('is digit-exact at sqrtPriceX96 = 2^96 with equal decimals', () => {
    const supply = 987_654_321_098_765_432n;
    const value = marketValueUasset(supply, Q96, 'currency0', {
      uAssetDecimals: 18,
      memecoinDecimals: 18,
    });
    expect(value).toBe(supply);
  });

  it('stays exact for a 160-bit sqrtPriceX96 where any float detour would drop digits', () => {
    // sqrtPriceX96 = 2^96 × 10^32 (~160 bits) → raw price 10^64
    const supply = 555_555_555_555_555_555n;
    const sqrt = Q96 * 10n ** 32n;
    const value = marketValueUasset(supply, sqrt, 'currency0', {
      uAssetDecimals: 18,
      memecoinDecimals: 18,
    });
    expect(value).toBe(supply * 10n ** 64n);
  });

  it('takes the reciprocal when the memecoin sits on currency1', () => {
    const supply = 1_000_000n;
    const decimals = { uAssetDecimals: 18, memecoinDecimals: 6 };
    // currency1 + sqrtPrice 2^97 → raw price 4 memecoin per uAsset → value × 1/4
    const reversed = marketValueUasset(supply, 2n ** 97n, 'currency1', decimals);
    expect(reversed).toBe((supply * 10n ** 18n) / (4n * 10n ** 6n));
    // Reciprocal cross-check: direct order at price 1/4 (sqrt 2^95) must match exactly.
    expect(reversed).toBe(marketValueUasset(supply, 2n ** 95n, 'currency0', decimals));
  });

  it('multiplies first and divides exactly once at the end', () => {
    const supply = 10n ** 24n;
    const sqrt = Q96 * 7n; // price 49
    const direct = marketValueUasset(supply, sqrt, 'currency0', {
      uAssetDecimals: 18,
      memecoinDecimals: 18,
    });
    expect(direct).toBe((supply * sqrt * sqrt) / (Q96 * Q96));
    expect(direct).toBe(supply * 49n);
  });
});

describe('chainMarketCap', () => {
  const noPreorder: FundraisingLegs = { normal: 20_000n * E18, leverage: 1_000n * E18, preorder: 0n };

  it('genesis chain contributes 0.7 × (normal + leverage) — the pool bootstrap ratio', () => {
    expect(chainMarketCap('genesis', noPreorder, null)).toBe(14_700n * E18); // 0.7 × 21,000
  });

  it('adds preorder unscaled on top of 0.7 × (normal + leverage)', () => {
    const withPreorder: FundraisingLegs = { ...noPreorder, preorder: 5_000n * E18 };
    expect(chainMarketCap('genesis', withPreorder, null)).toBe(19_700n * E18); // 14,700 + 5,000
  });

  it('floors after multiplying by 7, never rounds the ratio first', () => {
    const tiny: FundraisingLegs = { normal: 3n, leverage: 0n, preorder: 0n };
    expect(chainMarketCap('genesis', tiny, null)).toBe(2n); // 3 × 7 / 10 = 2.1 → 2
  });

  it('adds a preorder-only genesis chain as-is', () => {
    const preorderOnly: FundraisingLegs = { normal: 0n, leverage: 0n, preorder: 123n };
    expect(chainMarketCap('genesis', preorderOnly, null)).toBe(123n);
  });

  it('locked and unlocked chains contribute their marketValueUasset as-is', () => {
    expect(chainMarketCap('locked', legs, 42n * E18)).toBe(42n * E18);
    expect(chainMarketCap('unlocked', legs, 7n)).toBe(7n);
  });

  it('a locked/unlocked chain with a missing value yields null (not a partial sum)', () => {
    expect(chainMarketCap('locked', legs, null)).toBeNull();
    expect(chainMarketCap('unlocked', legs, null)).toBeNull();
  });

  it('refund chains contribute 0', () => {
    expect(chainMarketCap('refund', legs, 1_000n * E18)).toBe(0n);
    expect(chainMarketCap('refund', legs, null)).toBe(0n);
  });
});

describe('sumMarketCap', () => {
  const genesisRow: ChainContributionRow = { stage: 'genesis', legs, valueOrNull: null };
  const lockedRow: ChainContributionRow = { stage: 'locked', legs, valueOrNull: 1_234_567_890n };

  it('sums a genesis chain and a locked chain correctly', () => {
    // genesis (140 × 7/10 = 98, plus 999 preorder = 1097 E18) + locked 1234567890
    expect(sumMarketCap([genesisRow, lockedRow])).toBe(1_097n * E18 + 1_234_567_890n);
  });

  it('counts a mixed genesis + locked + refund verse with the refund chain at 0', () => {
    const refundRow: ChainContributionRow = { stage: 'refund', legs, valueOrNull: null };
    expect(sumMarketCap([genesisRow, lockedRow, refundRow])).toBe(1_097n * E18 + 1_234_567_890n);
  });

  it('skips a chain whose value is missing — the sum stays partial', () => {
    const missing: ChainContributionRow = { stage: 'locked', legs, valueOrNull: null };
    expect(sumMarketCap([genesisRow, missing])).toBe(1_097n * E18);
    // No readable contribution at all: the empty sum is 0n and the caller skips
    // the write (a locked verse must not publish a fabricated 0).
    expect(sumMarketCap([missing])).toBe(0n);
  });

  it('returns 0n for an empty row set', () => {
    expect(sumMarketCap([])).toBe(0n);
  });
});

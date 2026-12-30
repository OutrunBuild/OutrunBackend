import { describe, expect, it } from 'vitest';

import {
  chainMarketCap,
  marketValueUasset,
  progressOf,
  realFundsOf,
  sizeOf,
  storedLeverageDebt,
  sumMarketCap,
  type ChainContributionRow,
  type FundraisingLegs,
} from '../src/metrics/derive.ts';

const E18 = 10n ** 18n;

// A realistic 18-decimal leg set: preorder is deliberately the largest leg so any
// leakage into size / progress fails the assertion loudly; the genesis market cap
// adds it unscaled, so its expectations below spell out the split explicitly.
// leverageDebt is the principal borrowed behind the 40 of interest (a 10% rate), a
// third distinct number so a formula that reads either other leg fails too.
const legs: FundraisingLegs = {
  normal: 100n * E18,
  leverage: 40n * E18,
  leverageDebt: 400n * E18,
  preorder: 999n * E18,
};

const Q96 = 1n << 96n;

describe('sizeOf', () => {
  it('sums normal + leverage and excludes preorder', () => {
    expect(sizeOf(legs)).toBe(140n * E18);
  });

  it('returns 0n for all-zero legs', () => {
    expect(sizeOf({ normal: 0n, leverage: 0n, leverageDebt: 0n, preorder: 0n })).toBe(0n);
  });
});

describe('realFundsOf', () => {
  it('sums normal + leverage - credit and excludes preorder/borrowed principal', () => {
    expect(realFundsOf(legs, 10n * E18)).toBe(130n * E18);
    expect(
      realFundsOf(
        { normal: 0n, leverage: 30n * E18, leverageDebt: 300n * E18, preorder: 999n * E18 },
        30n * E18,
      ),
    ).toBe(0n);
  });
});

describe('progressOf', () => {
  it('divides normal + leverage - credit by threshold × 100', () => {
    // 30 + 10 = 40 / 20 × 100 = 200 (max would give 150; old max semantics are gone)
    const mix: FundraisingLegs = {
      normal: 30n * E18,
      leverage: 10n * E18,
      leverageDebt: 0n,
      preorder: 0n,
    };
    expect(progressOf(mix, 20n * E18, 0n)).toBe('200.000000');
  });

  it('excludes the GenesisCredit slice from the threshold numerator', () => {
    const creditOnly: FundraisingLegs = {
      normal: 0n,
      leverage: 30n * E18,
      leverageDebt: 300n * E18,
      preorder: 0n,
    };
    expect(progressOf(creditOnly, 20n * E18, 30n * E18)).toBe('0.000000');
    const mixed: FundraisingLegs = {
      normal: 30n * E18,
      leverage: 30n * E18,
      leverageDebt: 300n * E18,
      preorder: 0n,
    };
    // Real funds = 30 + (30 - 10) = 50; 50 / 25 × 100 = 200.
    expect(progressOf(mixed, 25n * E18, 10n * E18)).toBe('200.000000');
  });

  it('does not clamp above 100%', () => {
    expect(progressOf(legs, 50n * E18, 0n)).toBe('280.000000'); // (100 + 40) / 50 × 100
  });

  it('returns 0 for zero real funds over a positive threshold (real zero, not null)', () => {
    expect(progressOf({ normal: 0n, leverage: 0n, leverageDebt: 0n, preorder: 0n }, E18, 0n)).toBe(
      '0.000000',
    );
  });

  it('keeps negative real funds as a legal negative decimal and saturates symmetrically', () => {
    // credit > leverage makes real funds negative: (0 + 1 - 2) / 3 × 100.
    const negative: FundraisingLegs = { normal: 0n, leverage: 1n, leverageDebt: 0n, preorder: 0n };
    expect(progressOf(negative, 3n, 2n)).toBe('-33.333333');
    // A negative magnitude past numeric(18,6) clamps to the symmetric bound.
    expect(progressOf({ ...negative, leverage: 0n }, 1n, 10_000_000_000n)).toBe(
      '-999999999999.999999',
    );
  });

  it('returns null when threshold is 0, negative, or missing', () => {
    expect(progressOf(legs, 0n, 0n)).toBeNull();
    expect(progressOf(legs, -1n, 0n)).toBeNull();
    expect(progressOf(legs, null, 0n)).toBeNull();
  });

  it('truncates to the numeric(18,6) persisted precision, integer math first', () => {
    // 1 / 3 × 100 = 33.333333… → truncates at 6 decimals, never through a float sum
    const one: FundraisingLegs = { normal: 1n, leverage: 0n, leverageDebt: 0n, preorder: 0n };
    expect(progressOf(one, 3n, 0n)).toBe('33.333333');
  });

  it('keeps the 6th decimal exact above a 2^33 quotient (Number division would round it)', () => {
    // scaled = 8_589_934_592_000_001 (< 2^53, so Number(scaled) is exact); the
    // quotient 8_589_934_592.000001 is where Number(scaled)/1e6 rounds to …000002.
    const extreme: FundraisingLegs = {
      normal: 8_589_934_592_000_001n,
      leverage: 0n,
      leverageDebt: 0n,
      preorder: 0n,
    };
    expect(progressOf(extreme, 100_000_000n, 0n)).toBe('8589934592.000001');
  });

  it('saturates at numeric(18,6) max instead of returning an unstorable value', () => {
    // threshold 1 raw unit: 1e10 raised is 1e12% — one past the column max.
    const dust: FundraisingLegs = {
      normal: 10_000_000_000n,
      leverage: 0n,
      leverageDebt: 0n,
      preorder: 0n,
    };
    expect(progressOf(dust, 1n, 0n)).toBe('999999999999.999999');
    // One raw unit less still fits the column exactly.
    expect(progressOf({ ...dust, normal: 9_999_999_999n }, 1n, 0n)).toBe('999999999900.000000');
  });
});

describe('marketValueUasset', () => {
  it('at raw price 1 (sqrtPriceX96 = 2^96) returns the uAsset base units normalized to E18', () => {
    // memecoin = currency0: raw price = 1 uAsset base per memecoin base. The
    // memecoin's own decimals do not enter; only the uAsset's 18-decimal scale
    // does, so an 18-decimal uAsset keeps the base-unit value unchanged.
    const supply = 123_456_789n;
    const decimals = { uAssetDecimals: 18, memecoinDecimals: 6 };
    const value = marketValueUasset(supply, Q96, 'currency0', decimals);
    expect(value).toBe(supply);
  });

  it('normalizes a 6-decimal uAsset to the E18 column scale', () => {
    // raw price 1 → supplyBase uAsset base units; a 6-decimal uAsset has 1e6
    // base per whole token, so its E18 value is supplyBase × 1e12.
    const supply = 123_456_789n;
    const value = marketValueUasset(supply, Q96, 'currency0', {
      uAssetDecimals: 6,
      memecoinDecimals: 18,
    });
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
    expect(reversed).toBe(supply / 4n);
    // Reciprocal cross-check: direct order at raw price 1/4 (sqrt 2^95) must match exactly.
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
  // 1,000 of interest borrows 10,000 of principal (a 10% rate).
  const noPreorder: FundraisingLegs = {
    normal: 20_000n * E18,
    leverage: 1_000n * E18,
    leverageDebt: 10_000n * E18,
    preorder: 0n,
  };

  it('genesis chain contributes 0.7 × (normal + leveraged principal) — the pool bootstrap ratio', () => {
    expect(chainMarketCap('genesis', noPreorder, null)).toBe(21_000n * E18); // 0.7 × 30,000
  });

  it('never funds the genesis market cap from the interest the user paid', () => {
    // An interest-based formula would publish 0.7 × 21,000 = 14,700.
    expect(chainMarketCap('genesis', noPreorder, null)).not.toBe(14_700n * E18);
    // Same debt, ten times the interest: the borrowed principal is what the pool gets.
    const pricier: FundraisingLegs = { ...noPreorder, leverage: 10_000n * E18 };
    expect(chainMarketCap('genesis', pricier, null)).toBe(21_000n * E18);
  });

  it('reproduces the on-chain FDV of a deployed verse (base-sepolia read, 2026-11-29)', () => {
    // getLeveragedDebtInfo: interest 2e21, debt 2e22 (rate 1e17); normal funds 2e22;
    // fundBasedAmount 1e5 and a post-lock supply of 2.799e27 → traded FDV 27,990 uAsset.
    // The pool budget 0.7 × (2e22 + 2e22) = 28,000 uAsset matches it within 0.04%;
    // funding it from the interest instead gives 0.7 × (2e22 + 2e21) = 15,400.
    const U = 10n ** 18n;
    const deployed: FundraisingLegs = {
      normal: 2n * 10n ** 22n,
      leverage: 2n * 10n ** 21n,
      leverageDebt: 2n * 10n ** 22n,
      preorder: 0n,
    };
    const cap = chainMarketCap('genesis', deployed, null);
    expect(cap).toBe(28_000n * U);
    expect(Math.abs(Number(cap) / Number(U) - 27_990)).toBeLessThan(12);
    const interestBased = chainMarketCap(
      'genesis',
      { ...deployed, leverageDebt: 2n * 10n ** 21n },
      null,
    );
    expect(interestBased).toBe(15_400n * U);
  });

  it('adds preorder unscaled on top of 0.7 × (normal + leveraged principal)', () => {
    const withPreorder: FundraisingLegs = { ...noPreorder, preorder: 5_000n * E18 };
    expect(chainMarketCap('genesis', withPreorder, null)).toBe(26_000n * E18); // 21,000 + 5,000
  });

  it('floors after multiplying by 7, never rounds the ratio first', () => {
    const tiny: FundraisingLegs = { normal: 3n, leverage: 0n, leverageDebt: 0n, preorder: 0n };
    expect(chainMarketCap('genesis', tiny, null)).toBe(2n); // 3 × 7 / 10 = 2.1 → 2
  });

  it('adds a preorder-only genesis chain as-is', () => {
    const preorderOnly: FundraisingLegs = {
      normal: 0n,
      leverage: 0n,
      leverageDebt: 0n,
      preorder: 123n,
    };
    expect(chainMarketCap('genesis', preorderOnly, null)).toBe(123n);
  });

  it('a genesis chain whose leveraged principal is unknown yields null, not an interest stand-in', () => {
    expect(chainMarketCap('genesis', { ...noPreorder, leverageDebt: null }, null)).toBeNull();
    // Only genesis reads the debt: the other stages never look at the legs.
    expect(chainMarketCap('locked', { ...noPreorder, leverageDebt: null }, 7n)).toBe(7n);
    expect(chainMarketCap('refund', { ...noPreorder, leverageDebt: null }, null)).toBe(0n);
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

describe('storedLeverageDebt', () => {
  it('returns the stored value whenever the row carries one', () => {
    expect(storedLeverageDebt(400n * E18, 40n * E18)).toBe(400n * E18);
    expect(storedLeverageDebt(0n, 40n * E18)).toBe(0n);
  });

  it('resolves an unwritten debt to 0 when nothing was leveraged', () => {
    expect(storedLeverageDebt(null, 0n)).toBe(0n);
  });

  it('keeps an unwritten debt unknown when there is leveraged interest', () => {
    expect(storedLeverageDebt(null, 40n * E18)).toBeNull();
  });
});

describe('sumMarketCap', () => {
  const genesisRow: ChainContributionRow = { stage: 'genesis', legs, valueOrNull: null };
  const lockedRow: ChainContributionRow = { stage: 'locked', legs, valueOrNull: 1_234_567_890n };

  it('sums a genesis chain and a locked chain correctly', () => {
    // genesis ((100 + 400) × 7/10 = 350, plus 999 preorder = 1349 E18) + locked 1234567890
    expect(sumMarketCap([genesisRow, lockedRow])).toBe(1_349n * E18 + 1_234_567_890n);
  });

  it('counts a mixed genesis + locked + refund verse with the refund chain at 0', () => {
    const refundRow: ChainContributionRow = { stage: 'refund', legs, valueOrNull: null };
    expect(sumMarketCap([genesisRow, lockedRow, refundRow])).toBe(1_349n * E18 + 1_234_567_890n);
  });

  it('skips a chain whose value is missing — the sum stays partial', () => {
    const missing: ChainContributionRow = { stage: 'locked', legs, valueOrNull: null };
    expect(sumMarketCap([genesisRow, missing])).toBe(1_349n * E18);
    // No readable contribution at all: the empty sum is 0n and the caller skips
    // the write (a locked verse must not publish a fabricated 0).
    expect(sumMarketCap([missing])).toBe(0n);
    // A genesis chain with an unknown principal is one more unreadable chain.
    const unknownDebt: ChainContributionRow = {
      stage: 'genesis',
      legs: { ...legs, leverageDebt: null },
      valueOrNull: null,
    };
    expect(sumMarketCap([unknownDebt, missing])).toBe(0n);
    expect(sumMarketCap([unknownDebt, lockedRow])).toBe(1_234_567_890n);
  });

  it('returns 0n for an empty row set', () => {
    expect(sumMarketCap([])).toBe(0n);
  });
});

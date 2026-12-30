import fc from 'fast-check';
import { describe, expect, it } from 'vitest';

import {
  chainMarketCap,
  progressOf,
  realFundsOf,
  sumMarketCap,
  type ChainContributionRow,
  type FundraisingLegs,
} from '../../src/metrics/derive.ts';

const amount = fc.bigInt({ min: 0n, max: 10n ** 30n });

const legs = (normal: bigint, leverage: bigint, debt: bigint | null, preorder: bigint) =>
  ({ normal, leverage, leverageDebt: debt, preorder }) satisfies FundraisingLegs;

describe('derive properties', () => {
  it('progress uses real funds and is bounded when threshold >= real funds', () => {
    fc.assert(
      fc.property(amount, amount, amount, amount, (normal, credit, extra, threshold) => {
        const leverage = credit + extra;
        const real = realFundsOf(legs(normal, leverage, 0n, 0n), credit);
        expect(real).toBe(normal + extra);
        const value = progressOf(legs(normal, leverage, 0n, 0n), threshold, credit);
        if (threshold === 0n) {
          expect(value).toBeNull();
          return;
        }
        expect(value).not.toBeNull();
        expect(value).toMatch(/^\d+\.\d{6}$/);
        if (threshold >= real) {
          expect(Number(value)).toBeLessThanOrEqual(100);
        }
      }),
    );
  });

  it('negative real funds stay a legal signed decimal within the column bound', () => {
    fc.assert(
      fc.property(amount, amount, amount, amount, (normal, leverage, extra, threshold) => {
        // credit > leverage makes real funds negative.
        const credit = leverage + extra;
        const value = progressOf(legs(normal, leverage, 0n, 0n), threshold, credit);
        if (threshold === 0n) {
          expect(value).toBeNull();
          return;
        }
        expect(value).toMatch(/^-?\d+\.\d{6}$/);
        const match = /^(-?)(\d+)\.(\d{6})$/.exec(value ?? '');
        expect(match).not.toBeNull();
        const magnitude = BigInt(match![2]!) * 1_000_000n + BigInt(match![3]!);
        const scaled = match![1] === '-' ? -magnitude : magnitude;
        expect(scaled).toBeGreaterThanOrEqual(-999_999_999_999_999_999n);
        expect(scaled).toBeLessThanOrEqual(999_999_999_999_999_999n);
        // A negative real balance is negative unless truncation reaches zero.
        if (normal < extra) expect(value === '0.000000' || value?.startsWith('-')).toBe(true);
      }),
    );
  });

  it('increasing the credit slice never increases progress for fixed legs', () => {
    fc.assert(
      fc.property(amount, amount, amount, amount, (normal, credit, extra, threshold) => {
        const leverage = credit + extra;
        const mix = legs(normal, leverage, 0n, 0n);
        const lowCredit = progressOf(mix, threshold, credit);
        const highCredit = progressOf(mix, threshold, leverage);
        if (threshold === 0n) {
          expect(lowCredit).toBeNull();
          expect(highCredit).toBeNull();
          return;
        }
        expect(Number(highCredit)).toBeLessThanOrEqual(Number(lowCredit));
      }),
    );
  });

  it('sumMarketCap is order independent and equals the readable contributions', () => {
    const row = fc.record({
      stage: fc.constantFrom('genesis', 'locked', 'unlocked', 'refund' as const),
      legs: fc.record({
        normal: amount,
        leverage: amount,
        leverageDebt: fc.oneof(amount, fc.constant(null)),
        preorder: amount,
      }),
      valueOrNull: fc.oneof(amount, fc.constant(null)),
    }) satisfies fc.Arbitrary<ChainContributionRow>;

    fc.assert(
      fc.property(fc.array(row), (rows) => {
        const expected = rows.reduce((sum, item) => {
          const contribution = chainMarketCap(item.stage, item.legs, item.valueOrNull);
          return contribution === null ? sum : sum + contribution;
        }, 0n);
        expect(sumMarketCap(rows)).toBe(expected);
        expect(sumMarketCap([...rows].reverse())).toBe(expected);
      }),
    );
  });
});

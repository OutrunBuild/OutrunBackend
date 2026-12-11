import fc from 'fast-check';
import { describe, expect, it } from 'vitest';

import {
  chainMarketCap,
  progressOf,
  sumMarketCap,
  type ChainContributionRow,
  type FundraisingLegs,
} from '../../src/metrics/derive.ts';

const amount = fc.bigInt({ min: 0n, max: 10n ** 30n });

const legs = (normal: bigint, leverage: bigint, debt: bigint | null, preorder: bigint) =>
  ({ normal, leverage, leverageDebt: debt, preorder }) satisfies FundraisingLegs;

describe('derive properties', () => {
  it('progress is null for a non-positive threshold and bounded when threshold >= peak', () => {
    fc.assert(
      fc.property(amount, amount, amount, (normal, other, threshold) => {
        const leverage = other;
        const peak = normal >= leverage ? normal : leverage;
        const value = progressOf(legs(normal, leverage, 0n, 0n), threshold);
        if (threshold === 0n) {
          expect(value).toBeNull();
          return;
        }
        expect(value).not.toBeNull();
        expect(value).toMatch(/^\d+\.\d{6}$/);
        if (threshold >= peak) {
          expect(Number(value)).toBeLessThanOrEqual(100);
        }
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

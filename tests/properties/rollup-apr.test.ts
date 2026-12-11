import fc from 'fast-check';
import { describe, expect, it } from 'vitest';

import { computeVaultApr, type RollupVault } from '../../src/lanes/rollup.ts';

const DAY = 86_400n;

const vault = (deployedAt: bigint, lastRateAt: bigint, startRate7d: bigint, lastRate: bigint) =>
  ({
    id: 'property-vault',
    vault: 'property-vault',
    deployedAt,
    lastRateAt,
    startRate7d,
    lastRate,
  }) satisfies RollupVault;

describe('computeVaultApr properties', () => {
  it('is null for a young vault or a non-positive rate', () => {
    fc.assert(
      fc.property(
        fc.bigInt({ min: 0n, max: 10n ** 12n }),
        fc.bigInt({ min: 0n, max: 10n ** 12n }),
        (now, rate) => {
          expect(computeVaultApr(vault(now - 6n * DAY, now, rate, rate), now)).toBeNull();
          expect(computeVaultApr(vault(now - 8n * DAY, now, 0n, rate), now)).toBeNull();
        },
      ),
    );
  });

  it('renders a ratio with exactly six fractional digits', () => {
    fc.assert(
      fc.property(
        fc.bigInt({ min: 1n, max: 10n ** 12n }),
        fc.bigInt({ min: 1n, max: 10n ** 12n }),
        (startRate, lastRate) => {
          const now = 1_800_000_000n;
          const value = computeVaultApr(vault(now - 8n * DAY, now, startRate, lastRate), now);
          expect(value).not.toBeNull();
          expect(value).toMatch(/^-?\d+\.\d{6}$/);
        },
      ),
    );
  });
});

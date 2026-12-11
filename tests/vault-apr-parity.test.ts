// Pure parity check for the staking APR: the rollup lane must derive the
// same 7D realized-APR ratio the site derives from the same mapping-maintained `Vault` row, so
// the ranked card (verse_totals.staking_apr) and the search/detail card can never disagree at
// the same instant. The fixtures pin the numeric(20,6) decimal this lane stores, so a formula
// drift (window start, divisor, annualization) turns the test red.
//
// DB-free on purpose: this pins the formula contract itself; the lane's read/write/decay
// behavior around it is covered by tests/rollup/apr.test.ts.
import { describe, expect, it } from 'vitest';

import { computeVaultApr, type RollupVault } from '../src/lanes/rollup.ts';

const NOW = 1_760_000_000n;
const DAY = 86_400n;
const E18 = 10n ** 18n;

const VAULT = '0x00000000000000000000000000000000000000a1';

function vault(overrides?: Partial<RollupVault>): RollupVault {
  return {
    id: `421614-${VAULT}`,
    vault: VAULT,
    deployedAt: NOW - 30n * DAY,
    lastRate: 1_050n * 10n ** 15n,
    lastRateAt: NOW,
    startRate7d: E18,
    ...overrides,
  };
}

describe('computeVaultApr parity with the site', () => {
  it('stores +5% over 7 days as 2.607142 — the site 7D ratio truncated at the 6th decimal', () => {
    expect(computeVaultApr(vault(), NOW)).toBe('2.607142');
  });

  it('an unchanged rate inside the window is a real 0, not null', () => {
    expect(computeVaultApr(vault({ lastRate: E18, startRate7d: E18 }), NOW)).toBe('0.000000');
  });

  it('an accrual older than the whole window decays to a real 0', () => {
    expect(computeVaultApr(vault({ lastRateAt: NOW - 10n * DAY }), NOW)).toBe('0.000000');
  });

  it('a vault younger than the window has no value yet', () => {
    expect(
      computeVaultApr(vault({ deployedAt: NOW - 3n * DAY, lastRateAt: NOW - 3n * DAY }), NOW),
    ).toBeNull();
  });

  it('a malformed row (start price not positive) stays null — never a fabricated 0', () => {
    expect(computeVaultApr(vault({ startRate7d: 0n }), NOW)).toBeNull();
  });

  it('a stale malformed row also stays null instead of decaying to 0', () => {
    expect(
      computeVaultApr(vault({ startRate7d: 0n, lastRateAt: NOW - 10n * DAY }), NOW),
    ).toBeNull();
  });
});

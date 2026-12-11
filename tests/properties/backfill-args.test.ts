import fc from 'fast-check';
import { describe, expect, it } from 'vitest';

import { parseBackfillArgs } from '../../src/backfill.ts';

describe('parseBackfillArgs properties', () => {
  it('round-trips positive integers and keeps --limit at one Graph page or more', () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 100_000 }),
        fc.integer({ min: 1_000, max: 100_000 }),
        fc.integer({ min: 1, max: 100_000 }),
        (chain, limit, rate) => {
          expect(
            parseBackfillArgs([`--chain=${chain}`, `--limit=${limit}`, `--rate=${rate}`]),
          ).toEqual({ chain, limit, rate });
        },
      ),
    );
  });

  it('rejects a limit below one Graph page', () => {
    fc.assert(
      fc.property(fc.integer({ min: 1, max: 999 }), (limit) => {
        expect(() => parseBackfillArgs([`--limit=${limit}`])).toThrow(/at least 1000/);
      }),
    );
  });
});

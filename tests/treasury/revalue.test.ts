import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import type { Address } from 'viem';

import {
  buildWhitelist,
  createTreasuryPriceResolver,
  formatUsdMicros,
  treasuryUsdMicros,
  USD_SCALE,
  type TreasuryAssetEntry,
  type TreasuryFeedPrices,
  type TreasuryPriceSnapshot,
} from '../../src/metrics/treasury-assets.ts';
import { createTreasuryLane } from '../../src/lanes/treasury.ts';
import { TREASURY_PASS_SQL } from '../../src/lanes/treasury/valuation.ts';
import { TREASURY_LANE_ID } from '../../src/health/records.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
  UUSD,
  UBNB,
  GOVERNOR,
  UUSD_ENTRY,
  UETH_ENTRY,
  UBNB_ENTRY,
  USDC_ENTRY,
  silentLogger,
  databaseUrl,
  subsetWhitelist,
  setupWorld,
  seedRow,
  treasuryRow,
  rowUpdatedAt,
} from '../helpers/treasury-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('treasury lane: revaluation', () => {
  let pool: Pool;
  const getPool = useDbSuite([
    'verse_metrics',
    'verse_totals',
    'sync_state',
    'threshold_state',
    'dirty',
    'service_heartbeat',
  ]);
  beforeAll(() => {
    pool = getPool();
  });
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('recomputes treasury_usd from stored balances at current prices without any RPC', async () => {
    const priceTable: Record<number, TreasuryFeedPrices> = {
      [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: 600n * USD_SCALE }, // BNB feed injected (fake)
      [CHAIN_B]: { ETH: 2000n * USD_SCALE, BNB: null },
      [CHAIN_C]: { ETH: null, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      // Verse 7: three landed rows holding 100 UUSD + 50 USDC + a non-whitelisted
      // DOGE. The landed set includes A, which lists USDC, so it counts.
      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        await seedRow(pool, {
          verseId: 7n,
          chainId,
          landed: [CHAIN_A, CHAIN_B, CHAIN_C],
          assets: {
            UUSD: (100n * 10n ** 18n).toString(),
            USDC: '50000000',
            DOGE: '999999999',
          },
        });
      }
      // Verse 9: 2 ETH held, interpreted on B (2000). No A row.
      for (const chainId of [CHAIN_B, CHAIN_C]) {
        await seedRow(pool, {
          verseId: 9n,
          chainId,
          landed: [CHAIN_B, CHAIN_C],
          assets: { UETH: (2n * 10n ** 18n).toString() },
        });
      }
      // Verse 11: UETH on C, where the ETH feed has no price -> reported, not counted.
      await seedRow(pool, {
        verseId: 11n,
        chainId: CHAIN_C,
        landed: [CHAIN_C],
        assets: { UETH: (1n * 10n ** 18n).toString() },
      });
      // Verse 15: same USDC holding as verse 7, but C's subset has no USDC.
      await seedRow(pool, {
        verseId: 15n,
        chainId: CHAIN_C,
        landed: [CHAIN_C],
        assets: { UUSD: (10n * 10n ** 18n).toString(), USDC: '50000000' },
      });
      // Verse 17: UBNB on C, where there is no BNB feed -> balance stays, USD excludes it.
      await seedRow(pool, {
        verseId: 17n,
        chainId: CHAIN_C,
        landed: [CHAIN_C],
        assets: { UBNB: (1n * 10n ** 18n).toString() },
      });
      // Verse 19: UBNB on A, where the fake BNB feed is available -> priced at 600.
      await seedRow(pool, {
        verseId: 19n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UBNB: (1n * 10n ** 18n).toString() },
      });
      // Verse 13: no treasury snapshot at all -> not a candidate, column stays null.
      await seedRow(pool, { verseId: 13n, chainId: CHAIN_A, landed: [CHAIN_A] });

      const first = await world.lane.refreshValuation();
      // candidates counts distinct verses with a snapshot (6); written is the
      // pass statement's RETURNING count: 11/17 compute NULL and are already
      // NULL, so they are not rewritten.
      expect(first).toMatchObject({
        candidates: 6,
        written: 4,
        skippedStable: 2,
        skippedUnchangedPrices: false,
        unpricedAssets: { UETH: 1, UBNB: 1 },
      });

      const seven = await treasuryRow(pool, 7n);
      expect(seven?.treasury_usd).toBe('150.000000'); // 100 UUSD + 50 USDC, DOGE ignored
      expect(seven?.treasury_assets).toEqual({
        UUSD: (100n * 10n ** 18n).toString(),
        USDC: '50000000',
        DOGE: '999999999', // stored snapshot untouched
      });
      expect((await treasuryRow(pool, 9n))?.treasury_usd).toBe('4000.000000');
      // An unpriced held asset makes the whole verse NULL, never a partial sum.
      expect((await treasuryRow(pool, 11n))?.treasury_usd).toBeNull();
      // C's subset excludes USDC: only the 10 UUSD count here.
      expect((await treasuryRow(pool, 15n))?.treasury_usd).toBe('10.000000');
      // No BNB feed on C: the real balance is kept, the verse value is NULL.
      expect((await treasuryRow(pool, 17n))?.treasury_usd).toBeNull();
      expect((await treasuryRow(pool, 17n))?.treasury_assets).toEqual({
        UBNB: (1n * 10n ** 18n).toString(),
      });
      // A BNB feed (injected here) makes UBNB priceable without code changes.
      expect((await treasuryRow(pool, 19n))?.treasury_usd).toBe('600.000000');
      expect((await treasuryRow(pool, 13n))?.treasury_usd).toBeNull();

      // The 20-minute pass did not touch the RPC port or the governor reader.
      expect(world.ports.multicalls).toBe(0);
      expect(world.ports.governorLookups).toBe(0);

      // A new ETH price is the only input needed to move the USD scalar.
      priceTable[CHAIN_B] = { ETH: 3000n * USD_SCALE, BNB: null };
      const second = await world.lane.refreshValuation();
      // Only verse 9 moves >3%; 11/17 stay NULL and the rest keep their value.
      expect(second).toMatchObject({
        candidates: 6,
        written: 1,
        skippedStable: 5,
        skippedUnchangedPrices: false,
        unpricedAssets: { UETH: 1, UBNB: 1 },
      });
      expect((await treasuryRow(pool, 9n))?.treasury_usd).toBe('6000.000000');
      expect((await treasuryRow(pool, 7n))?.treasury_usd).toBe('150.000000');
      expect((await treasuryRow(pool, 19n))?.treasury_usd).toBe('600.000000');
      expect(world.ports.multicalls).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('does not let a revaluation overwrite a snapshot read after the pass started', async () => {
    // The pass values the assets it read in its statement snapshot. A balance
    // sync whose read started later (treasury_as_of in the future here, standing
    // in for a concurrent commit) is newer and must win even when its stored USD
    // is far from this pass's valuation.
    const world = setupWorld({});
    try {
      await seedRow(pool, {
        verseId: 70n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UUSD: (100n * 10n ** 18n).toString() },
      });
      await pool.query(
        `UPDATE verse_totals
         SET treasury_usd = 1,
             treasury_as_of = now() + interval '1 hour'
         WHERE verse_id = '70'::numeric`,
      );

      const result = await world.lane.refreshValuation();

      expect(result.written).toBe(0);
      expect((await treasuryRow(pool, 70n))?.treasury_usd).toBe('1.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('does not pair a concurrent newer asset snapshot with the pass older valuation', async () => {
    const world = setupWorld({});
    const writer = await pool.connect();
    try {
      await seedRow(pool, {
        verseId: 71n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UUSD: (100n * 10n ** 18n).toString() },
      });
      await pool.query(
        `UPDATE verse_totals SET treasury_usd = 1, treasury_as_of = NULL
         WHERE verse_id = '71'::numeric`,
      );

      // A balance read that started before the pass but commits while its
      // statement is running: the pass snapshot still sees the old assets.
      await writer.query('BEGIN');
      await writer.query(
        `UPDATE verse_totals
         SET treasury_assets = '{"UUSD":"200000000000000000000"}'::jsonb,
             treasury_usd = 1,
             treasury_as_of = now() - interval '1 hour'
         WHERE verse_id = '71'::numeric`,
      );
      const pending = world.lane.refreshValuation();
      let blocked = false;
      for (let attempt = 0; attempt < 100; attempt += 1) {
        const { rows } = await pool.query(
          `SELECT 1 FROM pg_stat_activity
           WHERE wait_event_type = 'Lock' AND query LIKE '%window_page%' LIMIT 1`,
        );
        if (rows.length > 0) {
          blocked = true;
          break;
        }
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      expect(blocked).toBe(true);
      await writer.query('COMMIT');

      const result = await pending;
      expect(result.written).toBe(0);
      const row = await treasuryRow(pool, 71n);
      expect(row?.treasury_assets).toEqual({ UUSD: (200n * 10n ** 18n).toString() });
      expect(row?.treasury_usd).toBe('1.000000');
    } finally {
      await writer.query('ROLLBACK').catch(() => {});
      writer.release();
      await world.pool.end();
    }
  });

  it('keeps a bnb-family balance while writing a NULL verse value without a BNB feed', async () => {
    const world = setupWorld({ [CHAIN_C]: { ETH: null, BNB: null } });
    try {
      world.ports.governor = { chainId: CHAIN_C, address: GOVERNOR };
      world.ports.balances.set(UBNB.toLowerCase(), 10n ** 18n);
      await seedRow(pool, { verseId: 51n, chainId: CHAIN_C, landed: [CHAIN_C] });

      const sync = await world.lane.syncBalances(51n);
      expect(sync.written).toBe(true);
      expect(world.ports.multicalls).toBe(1);
      const afterSync = await treasuryRow(pool, 51n);
      expect(afterSync?.treasury_assets).toEqual({ UBNB: (10n ** 18n).toString() });
      expect(afterSync?.treasury_usd).toBeNull();

      const refresh = await world.lane.refreshValuation();
      expect(refresh).toMatchObject({
        candidates: 1,
        written: 0,
        skippedStable: 1,
        unpricedAssets: { UBNB: 1 },
      });
      const afterRefresh = await treasuryRow(pool, 51n);
      // The balance is a real onchain reading; only its price is missing, so
      // the verse value is NULL rather than a partial (zero) sum.
      expect(afterRefresh?.treasury_assets).toEqual({ UBNB: (10n ** 18n).toString() });
      expect(afterRefresh?.treasury_usd).toBeNull();
      expect(world.ports.multicalls).toBe(1); // the refresh pass added no RPC
    } finally {
      await world.pool.end();
    }
  });

  it('writes NULL for a mixed priced/unpriced snapshot instead of a partial sum', async () => {
    const world = setupWorld({ [CHAIN_C]: { ETH: null, BNB: null } });
    try {
      world.ports.governor = { chainId: CHAIN_C, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 100n * 10n ** 18n);
      world.ports.balances.set(UBNB.toLowerCase(), 10n ** 18n);
      await seedRow(pool, { verseId: 52n, chainId: CHAIN_C, landed: [CHAIN_C] });

      const assets = {
        UUSD: (100n * 10n ** 18n).toString(),
        UBNB: (10n ** 18n).toString(),
      };

      const sync = await world.lane.syncBalances(52n);
      expect(sync.written).toBe(true);
      const afterSync = await treasuryRow(pool, 52n);
      expect(afterSync?.treasury_assets).toEqual(assets);
      expect(afterSync?.treasury_usd).toBeNull();

      const refresh = await world.lane.refreshValuation();
      expect(refresh).toMatchObject({
        candidates: 1,
        written: 0,
        skippedStable: 1,
        unpricedAssets: { UBNB: 1 },
      });
      const afterRefresh = await treasuryRow(pool, 52n);
      expect(afterRefresh?.treasury_assets).toEqual(assets);
      expect(afterRefresh?.treasury_usd).toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('writes the priced sum when an unpriced asset has a zero balance', async () => {
    const world = setupWorld({ [CHAIN_C]: { ETH: null, BNB: null } });
    try {
      world.ports.governor = { chainId: CHAIN_C, address: GOVERNOR };
      world.ports.balances.set(UUSD.toLowerCase(), 100n * 10n ** 18n);
      await seedRow(pool, { verseId: 53n, chainId: CHAIN_C, landed: [CHAIN_C] });

      const sync = await world.lane.syncBalances(53n);
      expect(sync.written).toBe(true);
      const row = await treasuryRow(pool, 53n);
      expect(row?.treasury_assets).toEqual({ UUSD: (100n * 10n ** 18n).toString() });
      expect(row?.treasury_usd).toBe('100.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('never counts assets outside the whitelist even when they sit in treasury_assets', async () => {
    const world = setupWorld({ [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null } });
    try {
      await seedRow(pool, {
        verseId: 41n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { DOGE: (1_000_000n * 10n ** 18n).toString() },
      });
      const result = await world.lane.refreshValuation();
      expect(result).toMatchObject({
        candidates: 1,
        written: 1,
        unpricedAssets: {},
      });
      expect((await treasuryRow(pool, 41n))?.treasury_usd).toBe('0.000000');
      expect(world.ports.multicalls).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('counts the whitelisted part and ignores a stored symbol outside the whitelist', async () => {
    const world = setupWorld({ [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null } });
    try {
      await seedRow(pool, {
        verseId: 42n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: {
          DOGE: (1_000_000n * 10n ** 18n).toString(),
          UUSD: (100n * 10n ** 18n).toString(),
        },
      });
      const result = await world.lane.refreshValuation();
      expect(result).toMatchObject({
        candidates: 1,
        written: 1,
        unpricedAssets: {},
      });
      const row = await treasuryRow(pool, 42n);
      expect(row?.treasury_assets).toEqual({
        DOGE: (1_000_000n * 10n ** 18n).toString(),
        UUSD: (100n * 10n ** 18n).toString(),
      });
      expect(row?.treasury_usd).toBe('100.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('revalues and thresholds in one UPDATE with no per-row SELECT', async () => {
    const recorded: Array<{ text: string; params: unknown[] }> = [];
    const fakePool = {
      async query(text: string, params: unknown[] = []) {
        recorded.push({ text, params });
        if (text.includes('service_heartbeat')) return { rows: [], rowCount: 0 };
        if (text.includes('to_char(now()')) {
          return { rows: [{ now: new Date().toISOString() }], rowCount: 1 };
        }
        if (text.includes('count(*)::text AS rows FROM verse_totals')) {
          return { rows: [{ rows: '3' }], rowCount: 1 };
        }
        if (text.includes('AS window_rows')) {
          // The stats and the write ride one statement, so `written` is that
          // statement's own RETURNING count — a top-level SELECT is one row.
          return {
            rows: [
              {
                window_rows: '3',
                last_verse_id: '3',
                has_more: false,
                candidates: '3',
                unpriced: {},
                written: '2',
              },
            ],
            rowCount: 1,
          };
        }
        return { rows: [], rowCount: 0 };
      },
      async connect() {
        return {
          query: (text: string, params?: unknown[]) => fakePool.query(text, params ?? []),
          release() {},
        };
      },
    };
    const lane = createTreasuryLane({
      pool: fakePool as unknown as Pool,
      whitelist: subsetWhitelist,
      balances: {
        async readBalances() {
          return new Map<string, bigint | null>();
        },
      },
      governors: {
        async resolveGovernor() {
          return null;
        },
        async resolveGovernors() {
          return { resolved: new Map<string, Address | null>(), failed: 0 };
        },
      },
      prices: () => ({ [CHAIN_A]: { ETH: 2_500n * USD_SCALE, BNB: null } }),
      logger: silentLogger,
    });

    const result = await lane.refreshValuation();
    expect(result).toMatchObject({ candidates: 3, written: 2, skippedStable: 1 });

    const passes = recorded.filter((entry) => /UPDATE\s+verse_totals/i.test(entry.text));
    expect(passes).toHaveLength(1);
    expect(passes[0]!.text).toMatch(/RETURNING 1/i);
    // Stats and write are one statement: the window aggregates and the count of
    // the write's RETURNING rows live in the same text.
    expect(passes[0]!.text).toMatch(/AS window_rows/i);
    expect(passes[0]!.text).toMatch(/count\(\*\)::text FROM upd/i);
    expect(passes[0]!.text).toMatch(
      /abs\(v\.usd - t\.treasury_usd\) \* 10000 > t\.treasury_usd \* \$5::numeric/,
    );
    // No per-verse SELECT: the pass is one count and one window statement
    // (each windowed by LIMIT, never one query per verse).
    expect(recorded.some((entry) => /WHERE\s+verse_id\s*=\s*\$1/i.test(entry.text))).toBe(false);
    expect(recorded.filter((entry) => /verse_totals/i.test(entry.text))).toHaveLength(2);
  });

  it('does not rewrite an unchanged UUSD-only value when the feed moves', async () => {
    const priceTable: Record<number, TreasuryFeedPrices> = {
      [CHAIN_A]: { ETH: 2_500n * USD_SCALE, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      await seedRow(pool, {
        verseId: 67n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UUSD: (100n * 10n ** 18n).toString() },
      });
      const first = await world.lane.refreshValuation();
      expect(first).toMatchObject({ candidates: 1, written: 1 });
      await pool.query(
        `UPDATE verse_totals SET updated_at = timestamptz '2020-01-01 00:00:00+00'
         WHERE verse_id = '67'::numeric`,
        [],
      );
      const before = await rowUpdatedAt(pool, 67n);

      // A different feed vector forces a real pass; the UUSD value is exactly
      // unchanged (par), so the row is not rewritten.
      priceTable[CHAIN_A] = { ETH: 2_600n * USD_SCALE, BNB: null };
      const second = await world.lane.refreshValuation();
      expect(second).toMatchObject({
        candidates: 1,
        written: 0,
        skippedStable: 1,
        skippedUnchangedPrices: false,
      });
      expect((await treasuryRow(pool, 67n))?.treasury_usd).toBe('100.000000');
      expect(await rowUpdatedAt(pool, 67n)).toBe(before);
    } finally {
      await world.pool.end();
    }
  });

  it('truncates fractional micros per asset exactly like treasuryUsdMicros', async () => {
    // A 6-decimal UETH entry; priced by the native feed at $1.50, 3 base units
    // are 4.5 micro-USD. BigInt division truncates to 4; numeric division in
    // SQL must do the same (rounding would write 5).
    const fractional = buildWhitelist(CHAIN_A, [{ ...UETH_ENTRY, decimals: 6 }]);
    const chainWhitelist = { [CHAIN_A]: fractional };
    const prices: TreasuryPriceSnapshot = {
      [CHAIN_A]: { ETH: 150_000_000n, BNB: null },
    };
    const world = setupWorld(prices, chainWhitelist);
    try {
      await seedRow(pool, {
        verseId: 69n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UETH: '3' },
      });
      const result = await world.lane.refreshValuation();
      expect(result).toMatchObject({ candidates: 1, written: 1 });

      const expected = formatUsdMicros(
        treasuryUsdMicros(
          fractional,
          new Map([['UETH', 3n]]),
          createTreasuryPriceResolver([CHAIN_A], chainWhitelist, prices),
        ).usdMicros,
      );
      expect(expected).toBe('0.000004');
      expect((await treasuryRow(pool, 69n))?.treasury_usd).toBe(expected);
    } finally {
      await world.pool.end();
    }
  });

  it('skips the whole pass when the price vector is unchanged, with zero SQL updates', async () => {
    const priceTable: Record<number, TreasuryFeedPrices> = {
      [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      await seedRow(pool, {
        verseId: 61n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UETH: (10n * 10n ** 18n).toString() },
      });
      const first = await world.lane.refreshValuation();
      expect(first).toMatchObject({ candidates: 1, written: 1, skippedUnchangedPrices: false });

      const spy = vi.spyOn(world.pool, 'query');
      const second = await world.lane.refreshValuation();
      expect(second).toMatchObject({
        candidates: 0,
        written: 0,
        skippedUnchangedPrices: true,
        skipped: true,
      });
      const updates = spy.mock.calls.filter((call) =>
        /UPDATE\s+verse_totals/i.test(String(call[0])),
      );
      expect(updates).toHaveLength(0);
      // The stored value survives untouched (the pass never read a row).
      expect((await treasuryRow(pool, 61n))?.treasury_usd).toBe('25000.000000');
    } finally {
      await world.pool.end();
    }
  });

  it('recomputes a stale below-floor budget in the skip branch instead of keeping 0', async () => {
    const world = setupWorld({ [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: null } });
    try {
      await seedRow(pool, {
        verseId: 68n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UUSD: (100n * 10n ** 18n).toString() },
      });
      const first = await world.lane.refreshValuation();
      expect(first).toMatchObject({ written: 1 });

      // Simulate a persisted note with a placeholder budget from before the
      // floor contract; the same price hash enters the skip branch next pass.
      const { rows } = await pool.query<{ note: string }>(
        'SELECT note FROM service_heartbeat WHERE id = $1',
        [TREASURY_LANE_ID],
      );
      const note = JSON.parse(rows[0]!.note) as Record<string, unknown>;
      await pool.query('UPDATE service_heartbeat SET note = $2 WHERE id = $1', [
        TREASURY_LANE_ID,
        JSON.stringify({ ...note, budgetPerSecond: 0 }),
      ]);

      const second = await world.lane.refreshValuation();
      expect(second).toMatchObject({
        skippedUnchangedPrices: true,
        skipped: true,
      });
      expect(second.budgetPerSecond).toBeGreaterThanOrEqual(10);
      const { rows: after } = await pool.query<{ note: string }>(
        'SELECT note FROM service_heartbeat WHERE id = $1',
        [TREASURY_LANE_ID],
      );
      expect((JSON.parse(after[0]!.note) as { budgetPerSecond: number }).budgetPerSecond).toBe(
        second.budgetPerSecond,
      );
    } finally {
      await world.pool.end();
    }
  });

  it('keeps the stored row when a revaluation moves less than the threshold', async () => {
    const priceTable: Record<number, TreasuryFeedPrices> = {
      [CHAIN_A]: { ETH: 10_000n * USD_SCALE, BNB: null },
    };
    const world = setupWorld(priceTable);
    try {
      await seedRow(pool, {
        verseId: 63n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UETH: (10n ** 18n).toString() },
      });
      const first = await world.lane.refreshValuation();
      expect(first).toMatchObject({ written: 1 });
      await pool.query(
        `UPDATE verse_totals SET updated_at = timestamptz '2020-01-01 00:00:00+00'
         WHERE verse_id = '63'::numeric`,
        [],
      );
      const before = await rowUpdatedAt(pool, 63n);

      // +2%: inside the default 3% (300 bps) band, so no row version is made.
      priceTable[CHAIN_A] = { ETH: 10_200n * USD_SCALE, BNB: null };
      const stable = await world.lane.refreshValuation();
      expect(stable).toMatchObject({
        candidates: 1,
        written: 0,
        skippedStable: 1,
        skippedUnchangedPrices: false,
      });
      const afterStable = await treasuryRow(pool, 63n);
      expect(afterStable?.treasury_usd).toBe('10000.000000');
      expect(await rowUpdatedAt(pool, 63n)).toBe(before);

      // +4%: outside the band, so the row is rewritten and updated_at advances.
      priceTable[CHAIN_A] = { ETH: 10_400n * USD_SCALE, BNB: null };
      const moved = await world.lane.refreshValuation();
      expect(moved).toMatchObject({ written: 1, skippedStable: 0 });
      expect((await treasuryRow(pool, 63n))?.treasury_usd).toBe('10400.000000');
      expect(await rowUpdatedAt(pool, 63n)).not.toBe(before);
    } finally {
      await world.pool.end();
    }
  });

  it('selects the lowest landed chain with a positive price, skips unlisted chains, and skips orphan totals rows', async () => {
    const customWhitelist = {
      [CHAIN_A]: buildWhitelist(CHAIN_A, [UUSD_ENTRY, UBNB_ENTRY]),
      [CHAIN_B]: buildWhitelist(CHAIN_B, [UUSD_ENTRY, UETH_ENTRY]),
      [CHAIN_C]: buildWhitelist(CHAIN_C, [UUSD_ENTRY, UETH_ENTRY, UBNB_ENTRY]),
    };
    const priceTable: Record<number, TreasuryFeedPrices> = {
      [CHAIN_A]: { ETH: 9999n * USD_SCALE, BNB: 0n },
      [CHAIN_B]: { ETH: 2100n * USD_SCALE, BNB: 500n * USD_SCALE },
      [CHAIN_C]: { ETH: 2900n * USD_SCALE, BNB: 650n * USD_SCALE },
    };
    const world = setupWorld(priceTable, customWhitelist);
    try {
      // Verse 80: UETH is not listed on CHAIN_A (9999), so CHAIN_B (2100) wins over CHAIN_C (2900);
      // UBNB is 0 on CHAIN_A and unlisted on CHAIN_B (500), so CHAIN_C (650) wins.
      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        await seedRow(pool, {
          verseId: 80n,
          chainId,
          landed: [CHAIN_A, CHAIN_B, CHAIN_C],
          assets: {
            UETH: (1n * 10n ** 18n).toString(),
            UBNB: (1n * 10n ** 18n).toString(),
          },
        });
      }
      // Verse 81: non-empty treasury_assets without any verse_metrics row must be skipped.
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, landed_chain_ids, treasury_assets)
         VALUES ('81'::numeric, 'UUSD', ARRAY[$1::int], '{"UUSD":"1000000000000000000"}'::jsonb)`,
        [CHAIN_A],
      );
      // Verse 82: CHAIN_B is only in verse_metrics (missing from landed_chain_ids), so its price (2100) beats CHAIN_C (2900).
      await seedRow(pool, {
        verseId: 82n,
        chainId: CHAIN_B,
        landed: [CHAIN_C],
        assets: { UETH: (1n * 10n ** 18n).toString() },
      });
      await seedRow(pool, {
        verseId: 82n,
        chainId: CHAIN_C,
        landed: [CHAIN_C],
      });
      // Verse 83: non-positive price on every listing chain resolves to NULL.
      await seedRow(pool, {
        verseId: 83n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        assets: { UBNB: (1n * 10n ** 18n).toString() },
      });

      const result = await world.lane.refreshValuation();
      expect(result).toMatchObject({
        candidates: 3,
        written: 2,
        unpricedAssets: { UBNB: 1 },
      });
      expect((await treasuryRow(pool, 80n))?.treasury_usd).toBe('2750.000000');
      expect((await treasuryRow(pool, 81n))?.treasury_usd).toBeNull();
      expect((await treasuryRow(pool, 82n))?.treasury_usd).toBe('2100.000000');
      expect((await treasuryRow(pool, 83n))?.treasury_usd).toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('matches original SQL semantics for null decimals and cross-chain symbol specs', async () => {
    await seedRow(pool, {
      verseId: 90n,
      chainId: CHAIN_A,
      landed: [CHAIN_A],
      assets: { UUSD: '100' },
    });
    await seedRow(pool, {
      verseId: 91n,
      chainId: CHAIN_A,
      landed: [CHAIN_A],
      assets: { UETH: '100' },
    });
    // Verse 92: CHAIN_A lists UETH with decimals 18 and null price, CHAIN_B lists UETH with
    // decimals 6 and a positive price; both verse_assets rows resolve CHAIN_B's price.
    await seedRow(pool, {
      verseId: 92n,
      chainId: CHAIN_A,
      landed: [CHAIN_A, CHAIN_B],
      assets: { UETH: '1000000000000000000' },
    });
    await seedRow(pool, {
      verseId: 92n,
      chainId: CHAIN_B,
      landed: [CHAIN_A, CHAIN_B],
    });
    // Pre-populate non-null USD to assert null-decimals transitions write NULL.
    await pool.query(
      `UPDATE verse_totals SET treasury_usd = 42 WHERE verse_id IN ('90'::numeric, '91'::numeric)`,
    );

    const now = (
      await pool.query<{ now: string }>(
        `SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS now`,
      )
    ).rows[0]!.now;

    const nullDecimalsResult = await pool.query<{
      candidates: string;
      unpriced: Record<string, number>;
      written: string;
    }>(TREASURY_PASS_SQL, [
      JSON.stringify({
        [CHAIN_A]: { ETH: '200000000000', BNB: null },
        [CHAIN_B]: { ETH: '250000000000', BNB: null },
      }),
      JSON.stringify({
        [CHAIN_A]: [
          { symbol: 'UUSD', decimals: null, family: 'uusd' },
          { symbol: 'UETH', decimals: null, family: 'native' },
        ],
        [CHAIN_B]: [],
      }),
      '0',
      '10',
      300,
      now,
    ]);
    expect(nullDecimalsResult.rows[0]).toMatchObject({
      candidates: '3',
      unpriced: { UUSD: 1, UETH: 2 },
      written: '2',
    });
    expect((await treasuryRow(pool, 90n))?.treasury_usd).toBeNull();
    expect((await treasuryRow(pool, 91n))?.treasury_usd).toBeNull();

    const divergentResult = await pool.query<{
      candidates: string;
      unpriced: Record<string, number>;
      written: string;
    }>(TREASURY_PASS_SQL, [
      JSON.stringify({
        [CHAIN_A]: { ETH: null, BNB: null },
        [CHAIN_B]: { ETH: '200000000000', BNB: null },
      }),
      JSON.stringify({
        [CHAIN_A]: [{ symbol: 'UETH', decimals: 18, family: 'native' }],
        [CHAIN_B]: [{ symbol: 'UETH', decimals: 6, family: 'native' }],
      }),
      '92',
      '10',
      300,
      now,
    ]);
    expect(divergentResult.rows[0]).toMatchObject({
      candidates: '1',
      unpriced: {},
      written: '1',
    });
    // 1e18 * 2000e8 / (1e18 * 100) = 2000e6 + 1e18 * 2000e8 / (1e6 * 100) = 2_000_000_000_000_000e6
    expect((await treasuryRow(pool, 92n))?.treasury_usd).toBe('2000000000002000.000000');
  });
});

describe('treasury asset valuation', () => {
  const prices: TreasuryPriceSnapshot = {
    [CHAIN_A]: { ETH: 2500n * USD_SCALE, BNB: 600n * USD_SCALE },
  };

  function value(entries: readonly TreasuryAssetEntry[], balances: Record<string, bigint>): string {
    const chainWhitelist = { [CHAIN_A]: buildWhitelist(CHAIN_A, entries) };
    const assets = chainWhitelist[CHAIN_A]!;
    const priceOf = createTreasuryPriceResolver([CHAIN_A], chainWhitelist, prices);
    const valuation = treasuryUsdMicros(assets, new Map(Object.entries(balances)), priceOf);
    expect(valuation.unpriced).toEqual([]);
    return formatUsdMicros(valuation.usdMicros);
  }

  it('prices the four families: uusd par, stable par, ETH feed, BNB feed', () => {
    expect(value([UUSD_ENTRY], { UUSD: 10n ** 18n })).toBe('1.000000');
    expect(value([USDC_ENTRY], { USDC: 2_000_000n })).toBe('2.000000');
    expect(value([UETH_ENTRY], { UETH: 500_000_000_000_000_000n })).toBe('1250.000000'); // 0.5 x 2500
    expect(value([UBNB_ENTRY], { UBNB: 10n ** 18n })).toBe('600.000000');
  });

  it('never prices a bnb-family asset with the ETH feed', () => {
    // ETH feed present, BNB feed absent: UBNB stays unpriced, balance untouched.
    const chainWhitelist = { [CHAIN_B]: buildWhitelist(CHAIN_B, [UBNB_ENTRY]) };
    const assets = chainWhitelist[CHAIN_B]!;
    const priceOf = createTreasuryPriceResolver([CHAIN_B], chainWhitelist, {
      [CHAIN_B]: { ETH: 2500n * USD_SCALE, BNB: null },
    });
    const valuation = treasuryUsdMicros(assets, new Map([['UBNB', 10n ** 18n]]), priceOf);
    expect(valuation.usdMicros).toBe(0n);
    expect(valuation.unpriced).toEqual(['UBNB']);
  });

  it('reports a native asset with no current price instead of counting it', () => {
    const chainWhitelist = { [CHAIN_C]: buildWhitelist(CHAIN_C, [UETH_ENTRY]) };
    const valuation = treasuryUsdMicros(
      chainWhitelist[CHAIN_C]!,
      new Map([['UETH', 10n ** 18n]]),
      createTreasuryPriceResolver([CHAIN_C], chainWhitelist, {}),
    );
    expect(valuation.usdMicros).toBe(0n);
    expect(valuation.unpriced).toEqual(['UETH']);
  });
});

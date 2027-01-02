import { pino } from 'pino';
import { describe, expect, it, vi } from 'vitest';

import { SORT_DEFINITIONS } from '../../src/metrics/api/contract.ts';
import { MetricsApiError } from '../../src/metrics/api/errors.ts';
import { GateNotReadyError, type MetricsGate } from '../../src/metrics/api/gate.ts';
import type { RankingPriceReader, RankingPrices } from '../../src/metrics/api/price.ts';
import {
  buildCrossAssetQuery,
  buildSingleKeyQuery,
  createRankedQueryService,
  type RankedQueryParams,
} from '../../src/metrics/api/query.ts';
import {
  QueryAbortedError,
  QueryDataError,
  QueryTimeoutError,
  type QueryExecutor,
} from '../../src/metrics/api/query-executor.ts';

const silent = pino({ level: 'silent' });

const READY_GATE: MetricsGate = {
  async assertReady() {},
  clear() {},
};

const NOT_READY_GATE: MetricsGate = {
  async assertReady() {
    throw new GateNotReadyError();
  },
  clear() {},
};

function prices(overrides: Partial<RankingPrices> = {}): RankingPrices {
  return {
    UUSD: '1.00000000',
    UETH: '2.00000000',
    UBNB: null,
    ...overrides,
  };
}

function priceReader(value: RankingPrices = prices()): RankingPriceReader {
  return {
    async read() {
      return value;
    },
    current() {
      return value;
    },
  };
}

type DbCall = { text: string; values: readonly unknown[] };

function fakeDb(
  responder: (
    call: DbCall,
  ) => Promise<readonly Record<string, unknown>[]> | readonly Record<string, unknown>[],
): {
  db: QueryExecutor;
  calls: DbCall[];
} {
  const calls: DbCall[] = [];
  return {
    calls,
    db: {
      async query(text, values, _deadlineAt, isAborted) {
        const call = { text, values };
        calls.push(call);
        if (isAborted()) throw new QueryTimeoutError();
        return { rows: await responder(call) };
      },
    },
  };
}

function params(overrides: Partial<RankedQueryParams> = {}): RankedQueryParams {
  return {
    chainId: 421614,
    stage: 'genesis',
    mode: 'all',
    sort: 'progress',
    order: 'desc',
    limit: 24,
    overfetch: 8,
    position: null,
    ...overrides,
  };
}

describe('metrics api SQL builders', () => {
  it('builds a single-key query with overfetch lookahead and position boundary', () => {
    const built = buildSingleKeyQuery(
      params({
        sort: 'progress',
        position: { seg: { '*': { v: '-5.000000', id: '42' } } },
      }),
      SORT_DEFINITIONS.progress,
      { seg: { '*': { v: '-5.000000', id: '42' } } },
    );
    expect(built.text).toContain('m.progress_sort::text AS sort_text');
    expect(built.text).toContain('(m.progress_sort, m.verse_id) <');
    expect(built.text).toContain('LIMIT 33');
    expect(built.values).toEqual([421614, 'genesis', '-5.000000', '42']);
  });

  it('builds timestamp-boundary casts and genesis mode filters', () => {
    const built = buildSingleKeyQuery(
      params({
        stage: 'genesis',
        mode: 'fast',
        sort: 'createtime',
        position: { seg: { '*': { v: '2026-01-01T00:00:00.123456Z', id: '7' } } },
      }),
      SORT_DEFINITIONS.createtime,
      { seg: { '*': { v: '2026-01-01T00:00:00.123456Z', id: '7' } } },
    );
    expect(built.text).toContain(
      `to_char(m.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS sort_text`,
    );
    expect(built.text).toContain('t.flash_genesis = $3::boolean');
    expect(built.values).toEqual([421614, 'genesis', true, '2026-01-01T00:00:00.123456Z', '7']);
  });

  it('merges priced cross-asset legs using exact price strings', () => {
    const built = buildCrossAssetQuery(
      params({ sort: 'marketcap' }),
      SORT_DEFINITIONS.marketcap,
      { seg: { UUSD: { v: '10', id: '1' }, UETH: null, UBNB: null } },
      { UUSD: '1.00000000', UETH: '2.50000000', UBNB: null },
      new Set(['UUSD', 'UETH']),
    );
    expect(built.text).toContain('UNION ALL');
    expect(built.text).toContain('(u.market_cap_uasset * u.usd) AS sort_value');
    expect(built.text).toContain('LIMIT 33');
    expect(built.values).toContain('1.00000000');
    expect(built.values).toContain('2.50000000');
    expect(built.values).not.toContain('UBNB');
    expect(built.values).not.toContain('3.00000000');
  });
});

describe('metrics api ranked query service', () => {
  it('returns rows for a single-key sort and attaches prices', async () => {
    const { db, calls } = fakeDb((call) =>
      call.text.includes('AS sort_text') ? [{ verse_id: '1', sort_text: '5.000000' }] : [],
    );
    const service = createRankedQueryService({
      db,
      gate: READY_GATE,
      priceReader: priceReader(),
      chainIds: [421614],
      probeTtlMs: 30_000,
      now: () => 1_000,
      logger: silent,
    });
    const outcome = await service.ranked(params(), { deadlineAt: 9_000, isAborted: () => false });
    expect(outcome).toEqual({
      kind: 'rows',
      sortApplied: 'progress',
      fallbackToDefault: false,
      rankedAssets: null,
      rows: [{ verse_id: '1', sort_text: '5.000000' }],
      prices: prices(),
    });
    expect(calls).toHaveLength(1);
  });

  it('serves default order for an empty first page when the stage has rows', async () => {
    const { db, calls } = fakeDb((call) => {
      if (call.text.includes('AS sort_text')) {
        return call.text.includes('ORDER BY m.progress_sort')
          ? []
          : [{ verse_id: '9', sort_text: '2026-01-01T00:00:00.000000Z' }];
      }
      return [{ '?column?': 1 }];
    });
    const service = createRankedQueryService({
      db,
      gate: READY_GATE,
      priceReader: priceReader(),
      chainIds: [421614],
      probeTtlMs: 30_000,
      now: () => 1_000,
      logger: silent,
    });
    const outcome = await service.ranked(params(), { deadlineAt: 9_000, isAborted: () => false });
    expect(outcome).toMatchObject({
      kind: 'rows',
      sortApplied: 'createtime',
      fallbackToDefault: true,
      rankedAssets: null,
    });
    expect(calls.length).toBeGreaterThanOrEqual(3);
  });

  it('keeps the empty page when the fallback probe or query fails', async () => {
    const { db } = fakeDb((call) => {
      if (call.text.includes('ORDER BY m.progress_sort')) return [];
      throw new QueryTimeoutError();
    });
    const service = createRankedQueryService({
      db,
      gate: READY_GATE,
      priceReader: priceReader(),
      chainIds: [421614],
      probeTtlMs: 30_000,
      now: () => 1_000,
      logger: silent,
    });
    const outcome = await service.ranked(params(), { deadlineAt: 9_000, isAborted: () => false });
    expect(outcome).toMatchObject({
      kind: 'rows',
      sortApplied: 'progress',
      fallbackToDefault: false,
      rankedAssets: null,
      rows: [],
      prices: prices(),
    });
  });

  it('runs the default-order fallback query before waiting on the price read', async () => {
    let resolvePrices!: (value: RankingPrices) => void;
    const pendingPrices = new Promise<RankingPrices>((resolve) => {
      resolvePrices = resolve;
    });
    const reader: RankingPriceReader = {
      read: () => pendingPrices,
      current: () => prices(),
    };
    const { db, calls } = fakeDb((call) => {
      if (call.text.includes('ORDER BY m.progress_sort')) return [];
      if (call.text.includes('ORDER BY m.created_at')) {
        return [{ verse_id: '9', sort_text: '2026-01-01T00:00:00.000000Z' }];
      }
      return [{ '?column?': 1 }];
    });
    const service = createRankedQueryService({
      db,
      gate: READY_GATE,
      priceReader: reader,
      chainIds: [421614],
      probeTtlMs: 30_000,
      now: () => 1_000,
      logger: silent,
    });
    const outcomePromise = service.ranked(params(), {
      deadlineAt: 9_000,
      isAborted: () => false,
    });
    try {
      await vi.waitFor(() => {
        expect(calls.some((call) => call.text.includes('ORDER BY m.created_at'))).toBe(true);
      });
    } finally {
      resolvePrices(prices());
    }
    const outcome = await outcomePromise;
    expect(outcome).toMatchObject({
      kind: 'rows',
      sortApplied: 'createtime',
      fallbackToDefault: true,
      prices: prices(),
    });
  });

  it('uses rankedAssets for priced genesis legs and omits unpriced empty legs', async () => {
    const { db, calls } = fakeDb((call) => {
      if (call.text.includes('UNION ALL')) {
        return [{ verse_id: '1', raise_asset: 'UUSD', sort_text: '10' }];
      }
      // genesis probe for the unpriced UBNB leg: no rows
      return [];
    });
    const service = createRankedQueryService({
      db,
      gate: READY_GATE,
      priceReader: priceReader(),
      chainIds: [421614],
      probeTtlMs: 30_000,
      now: () => 1_000,
      logger: silent,
    });
    const outcome = await service.ranked(params({ sort: 'marketcap' }), {
      deadlineAt: 9_000,
      isAborted: () => false,
    });
    expect(outcome).toMatchObject({
      kind: 'rows',
      sortApplied: 'marketcap',
      rankedAssets: ['UUSD', 'UETH'],
    });
    expect(calls[0]?.text).toContain('SELECT 1 FROM verse_totals t');
    expect(calls[1]?.text).toContain('UNION ALL');
  });

  it('returns the unpriced-asset fallback when an unpriced leg has rows', async () => {
    const { db, calls } = fakeDb(() => [{ ok: 1 }]);
    const service = createRankedQueryService({
      db,
      gate: READY_GATE,
      priceReader: priceReader(),
      chainIds: [421614],
      probeTtlMs: 30_000,
      now: () => 1_000,
      logger: silent,
    });
    const outcome = await service.ranked(params({ sort: 'marketcap' }), {
      deadlineAt: 9_000,
      isAborted: () => false,
    });
    expect(outcome).toEqual({ kind: 'fallback', reason: 'unpriced-asset' });
    expect(calls.some((call) => call.text.includes('UNION ALL'))).toBe(false);
  });

  it('probes all assets for non-genesis cross-asset sorts', async () => {
    const { db } = fakeDb((call) => {
      if (call.text.includes('UNION ALL')) return [{ verse_id: '1' }];
      const asset = call.values.find(
        (value) => typeof value === 'string' && ['UUSD', 'UETH', 'UBNB'].includes(value),
      );
      return asset === 'UBNB' ? [] : [{ ok: 1 }];
    });
    const service = createRankedQueryService({
      db,
      gate: READY_GATE,
      priceReader: priceReader(),
      chainIds: [421614],
      probeTtlMs: 30_000,
      now: () => 1_000,
      logger: silent,
    });
    const outcome = await service.ranked(params({ stage: 'locked', sort: 'size' }), {
      deadlineAt: 9_000,
      isAborted: () => false,
    });
    expect(outcome).toMatchObject({ kind: 'rows', rankedAssets: ['UUSD', 'UETH'] });
  });

  it('maps a gate miss to NOT_READY', async () => {
    const { db } = fakeDb(() => []);
    const service = createRankedQueryService({
      db,
      gate: NOT_READY_GATE,
      priceReader: priceReader(),
      chainIds: [421614],
      probeTtlMs: 30_000,
      now: () => 1_000,
      logger: silent,
    });
    await expect(
      service.ranked(params(), { deadlineAt: 9_000, isAborted: () => false }),
    ).rejects.toMatchObject({ code: 'NOT_READY' });
  });

  it('maps timeouts to TIMEOUT and data exceptions to INVALID_REQUEST', async () => {
    const timeoutDb: QueryExecutor = {
      async query() {
        throw new QueryTimeoutError();
      },
    };
    const timeoutService = createRankedQueryService({
      db: timeoutDb,
      gate: READY_GATE,
      priceReader: priceReader(),
      chainIds: [421614],
      probeTtlMs: 30_000,
      now: () => 1_000,
      logger: silent,
    });
    await expect(
      timeoutService.ranked(params({ position: { seg: { '*': { v: '5', id: '1' } } } }), {
        deadlineAt: 9_000,
        isAborted: () => false,
      }),
    ).rejects.toMatchObject({ code: 'TIMEOUT' });

    const dataDb: QueryExecutor = {
      async query() {
        throw new QueryDataError();
      },
    };
    const dataService = createRankedQueryService({
      db: dataDb,
      gate: READY_GATE,
      priceReader: priceReader(),
      chainIds: [421614],
      probeTtlMs: 30_000,
      now: () => 1_000,
      logger: silent,
    });
    await expect(
      dataService.ranked(params({ position: { seg: { '*': { v: '5', id: '1' } } } }), {
        deadlineAt: 9_000,
        isAborted: () => false,
      }),
    ).rejects.toMatchObject({ code: 'INVALID_REQUEST' });

    const abortedDb: QueryExecutor = {
      async query() {
        throw new QueryAbortedError();
      },
    };
    const abortedService = createRankedQueryService({
      db: abortedDb,
      gate: READY_GATE,
      priceReader: priceReader(),
      chainIds: [421614],
      probeTtlMs: 30_000,
      now: () => 1_000,
      logger: silent,
    });
    const aborted = await abortedService
      .ranked(params({ position: { seg: { '*': { v: '5', id: '1' } } } }), {
        deadlineAt: 9_000,
        isAborted: () => false,
      })
      .catch((error: unknown) => error);
    expect(aborted).toBeInstanceOf(MetricsApiError);
    expect((aborted as MetricsApiError).code).toBe('TIMEOUT');
  });

  it('returns the aggregate count for totals', async () => {
    const { db } = fakeDb(() => [{ deployed_verse_count: 1200 }]);
    const service = createRankedQueryService({
      db,
      gate: READY_GATE,
      priceReader: priceReader(),
      chainIds: [421614],
      probeTtlMs: 30_000,
      now: () => 1_000,
      logger: silent,
    });
    await expect(service.totals({ deadlineAt: 9_000, isAborted: () => false })).resolves.toEqual({
      deployedVerseCount: 1200,
    });
  });
});

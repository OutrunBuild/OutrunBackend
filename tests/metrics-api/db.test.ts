import { Pool } from 'pg';
import { pino } from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { createDatabasePool } from '../../src/db.ts';
import {
  createPoolQueryExecutor,
  createReadOnlyPoolOptions,
} from '../../src/metrics/api/query-executor.ts';
import { createMetricsGate } from '../../src/metrics/api/gate.ts';
import type { RankingPriceReader, RankingPrices } from '../../src/metrics/api/price.ts';
import { createRankedQueryService, type RankedQueryParams } from '../../src/metrics/api/query.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const silent = pino({ level: 'silent' });
const CHAIN = 421614;
const dbRuntimeUrl = process.env.DATABASE_URL_TEST ?? '';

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

function params(overrides: Partial<RankedQueryParams> = {}): RankedQueryParams {
  return {
    chainId: CHAIN,
    stage: 'genesis',
    mode: 'all',
    sort: 'progress',
    order: 'desc',
    limit: 2,
    overfetch: 0,
    position: null,
    ...overrides,
  };
}

describe.skipIf(!dbRuntimeUrl)('metrics api database integration', () => {
  const getPool = useDbSuite(['verse_metrics', 'verse_totals', 'sync_state', 'service_heartbeat']);
  let readPool: Pool;

  beforeAll(() => {
    readPool = new Pool({ connectionString: dbRuntimeUrl });
  });

  afterAll(async () => {
    await readPool.end();
  });

  function service(value: RankingPrices = prices()) {
    const db = createPoolQueryExecutor(readPool);
    const gate = createMetricsGate({
      db,
      chainIds: [CHAIN],
      staleMs: 3_600_000,
      ttlMs: 0,
      logger: silent,
    });
    return createRankedQueryService({
      db,
      gate,
      priceReader: priceReader(value),
      chainIds: [CHAIN],
      probeTtlMs: 0,
      logger: silent,
    });
  }

  async function seedGate(chainIds: readonly number[] = [CHAIN]): Promise<void> {
    const pool = getPool();
    for (const chainId of chainIds) {
      await pool.query(
        `INSERT INTO sync_state (chain_id, backfill_done, last_activity_ts, scanned_through_ts, scanned_through_block, updated_at)
         VALUES ($1, true, 0, 0, 0, now())`,
        [chainId],
      );
    }
    await pool.query(
      `INSERT INTO service_heartbeat (id, beat_at, note) VALUES ('worker', now(), $1)`,
      ['{"ok":true,"reason":null,"lanes":{}}'],
    );
  }

  async function seedVerse(
    id: string,
    options: {
      stage?: string;
      progress?: string | null;
      createdAt?: string | null;
      raiseAsset?: string;
      marketCap?: string | null;
      localHolders?: number | null;
      omniHolders?: number | null;
      omniRaised?: string | null;
      treasuryUsd?: string | null;
    } = {},
  ): Promise<void> {
    const pool = getPool();
    await pool.query(
      `INSERT INTO verse_metrics
         (verse_id, chain_id, stage, created_at, progress_sort, local_holders, genesis_raised, leverage_interest, preorder_raised)
       VALUES ($1, $2, $3, $4, $5, $6, 0, 0, 0)`,
      [
        id,
        CHAIN,
        options.stage ?? 'genesis',
        options.createdAt === undefined ? '2026-01-01T00:00:00Z' : options.createdAt,
        options.progress ?? null,
        options.localHolders ?? null,
      ],
    );
    await pool.query(
      `INSERT INTO verse_totals
         (verse_id, raise_asset, market_cap_uasset, size_uasset, omni_raised, omni_holders, volume_uasset_24h, staking_apr, treasury_usd)
       VALUES ($1, $2, $3, $3, $4, $5, 0, NULL, $6)`,
      [
        id,
        options.raiseAsset ?? 'UUSD',
        options.marketCap ?? null,
        options.omniRaised ?? null,
        options.omniHolders === undefined ? null : options.omniHolders,
        options.treasuryUsd ?? null,
      ],
    );
  }

  beforeEach(async () => {
    await seedGate();
  });

  it('paginates a single-key sort with keyset boundaries and no duplicates', async () => {
    for (let index = 1; index <= 5; index += 1) {
      await seedVerse(String(index), {
        progress: `${index * 10}.000000`,
        createdAt: `2026-01-0${index}T00:00:00Z`,
      });
    }
    const svc = service();
    const first = await svc.ranked(params(), {
      deadlineAt: Date.now() + 8_000,
      isAborted: () => false,
    });
    expect(first).toMatchObject({
      kind: 'rows',
      sortApplied: 'progress',
      fallbackToDefault: false,
    });
    if (first.kind !== 'rows') return;
    // Raw rows include the lookahead row (limit + overfetch + 1); Dapp selects the first limit.
    expect(first.rows.map((row) => row.verse_id)).toEqual(['5', '4', '3']);
    expect(first.rows[0]?.sort_text).toBe('50.000000');
    const last = first.rows[1]!;
    const second = await svc.ranked(
      params({
        position: {
          seg: { '*': { v: String(last.sort_text), id: String(last.verse_id) } },
        },
      }),
      { deadlineAt: Date.now() + 8_000, isAborted: () => false },
    );
    expect(second.kind).toBe('rows');
    if (second.kind !== 'rows') return;
    expect(second.rows.map((row) => row.verse_id)).toEqual(['3', '2', '1']);
  });

  it('exposes the sum of local_holders as partial_holders when omni_holders is null', async () => {
    await seedVerse('1', { progress: '10.000000', localHolders: 3, omniHolders: null });
    const svc = service();
    const outcome = await svc.ranked(params({ limit: 10 }), {
      deadlineAt: Date.now() + 8_000,
      isAborted: () => false,
    });
    expect(outcome.kind).toBe('rows');
    if (outcome.kind !== 'rows') return;
    expect(outcome.rows[0]?.partial_holders).toBe('3');
  });

  it('merges cross-asset legs by USD value and degrades when an unpriced asset has rows', async () => {
    await seedVerse('1', { raiseAsset: 'UUSD', marketCap: '300', progress: '10.000000' });
    await seedVerse('2', { raiseAsset: 'UETH', marketCap: '200', progress: '10.000000' });
    const svc = service(prices({ UUSD: '1.00000000', UETH: '2.00000000', UBNB: null }));
    const outcome = await svc.ranked(params({ sort: 'marketcap', limit: 10, overfetch: 0 }), {
      deadlineAt: Date.now() + 8_000,
      isAborted: () => false,
    });
    expect(outcome).toMatchObject({ kind: 'rows', rankedAssets: ['UUSD', 'UETH'] });
    if (outcome.kind !== 'rows') return;
    // 200 UETH * 2 = 400 beats 300 UUSD * 1
    expect(outcome.rows.map((row) => row.verse_id)).toEqual(['2', '1']);

    await seedVerse('3', { raiseAsset: 'UBNB', marketCap: '500', progress: '10.000000' });
    const degraded = await svc.ranked(params({ sort: 'marketcap', limit: 10, overfetch: 0 }), {
      deadlineAt: Date.now() + 8_000,
      isAborted: () => false,
    });
    expect(degraded).toEqual({ kind: 'fallback', reason: 'unpriced-asset' });
  });

  it('falls back to default order for an empty first page on a non-empty stage', async () => {
    await seedVerse('1', { progress: null, createdAt: '2026-01-01T00:00:00Z' });
    const svc = service();
    const outcome = await svc.ranked(params({ limit: 10 }), {
      deadlineAt: Date.now() + 8_000,
      isAborted: () => false,
    });
    expect(outcome).toMatchObject({
      kind: 'rows',
      sortApplied: 'createtime',
      fallbackToDefault: true,
      rankedAssets: null,
    });
    if (outcome.kind !== 'rows') return;
    expect(outcome.rows.map((row) => row.verse_id)).toEqual(['1']);
  });

  it('returns NOT_READY when backfill or heartbeat is not ready', async () => {
    const svc = service();
    await getPool().query("UPDATE service_heartbeat SET beat_at = now() - interval '2 hours'");
    await expect(
      svc.ranked(params(), { deadlineAt: Date.now() + 8_000, isAborted: () => false }),
    ).rejects.toMatchObject({ code: 'NOT_READY' });
  });

  it('counts locked and unlocked verses for totals', async () => {
    await seedVerse('1', { stage: 'locked' });
    await seedVerse('2', { stage: 'unlocked' });
    await seedVerse('3', { stage: 'genesis' });
    const svc = service();
    await expect(
      svc.totals({ deadlineAt: Date.now() + 8_000, isAborted: () => false }),
    ).resolves.toEqual({ deployedVerseCount: 2 });
  });

  it('rejects writes through a default-read-only pool', async () => {
    const readOnly = createDatabasePool(
      dbRuntimeUrl,
      2,
      () => {},
      createReadOnlyPoolOptions(3_000, 6_000),
    );
    try {
      await expect(
        readOnly.query(
          `INSERT INTO verse_metrics (verse_id, chain_id, stage) VALUES ('999', $1, 'genesis')`,
          [CHAIN],
        ),
      ).rejects.toMatchObject({ code: '25006' });
    } finally {
      await readOnly.end();
    }
  });
});

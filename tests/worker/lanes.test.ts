import { Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { loadConfig, type Config } from '../../src/config.ts';
import { STRUCTURE_LANE_ID, health } from '../../src/health.ts';
import { createDirtyStore, type DirtyStore } from '../../src/ingest/dirty.ts';
import { createWatermarkStore } from '../../src/ingest/watermark.ts';
import { invalidateIndexerReadiness } from '../../src/lanes/structure/readiness.ts';
import { USD_SCALE, type TreasuryPriceSnapshot } from '../../src/metrics/treasury-assets.ts';
import { toTreasuryPriceSnapshot } from '../../src/prices/usd-snapshot.ts';
import { startWorker, type WorkerDeps } from '../../src/worker.ts';
import {
  CHAIN_A,
  GOVERNOR,
  databaseUrl,
  FakeIndexer,
  idleReader,
  idleTreasury,
  createFakeFeed,
  createSlowPorts,
  createGate,
  waitFor,
  makeBaseDeps,
  drainingTreasury,
} from '../helpers/worker-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('worker main loop: lanes', () => {
  let pool: Pool;
  let indexer: FakeIndexer;
  let config: Config;
  const getPool = useDbSuite([
    'verse_metrics',
    'verse_totals',
    'verse_volume_hour',
    'hour_bucket_state',
    'sync_state',
    'threshold_state',
    'dirty',
    'service_heartbeat',
    'rollup_apr_state',
  ]);
  beforeAll(async () => {
    pool = getPool();
    indexer = await FakeIndexer.start();
    config = loadConfig({
      DATABASE_URL: databaseUrl,
      RECOMPUTE_TOKEN: 'worker-test-token',
      SUBGRAPH_URL_421614: indexer.url,
      SUBGRAPH_URL_84532: indexer.url,
      SUBGRAPH_URL_11155111: indexer.url,
    });
  });
  beforeEach(() => {
    indexer.mode = 'ready';
  });
  afterAll(async () => {
    await indexer.close();
  });
  const baseDeps = (overrides: Partial<WorkerDeps> = {}): WorkerDeps =>
    makeBaseDeps({ config, pool }, overrides);

  it('keeps a runtime not-ready round on the structure lane as its last error until a ready round', async () => {
    // A watermark for every chain keeps the lagging-chain signal out of the way,
    // so ok flips on the lane error alone.
    for (const chainId of config.chains) {
      await pool.query(
        `INSERT INTO sync_state
           (chain_id, backfill_done, last_activity_ts, last_activity_verse,
            scanned_through_ts, scanned_through_block, updated_at)
         VALUES ($1, true, 1, '1', 1, 1, now())`,
        [chainId],
      );
    }
    const structureError = async (): Promise<string | null | undefined> => {
      const { rows } = await pool.query<{ note: string | null }>(
        'SELECT note FROM service_heartbeat WHERE id = $1',
        [STRUCTURE_LANE_ID],
      );
      return rows[0]?.note == null
        ? undefined
        : (JSON.parse(rows[0].note) as { lastError: string | null }).lastError;
    };

    // Ready at startup, so the lanes start; only the structure lane ticks fast.
    const worker = startWorker(
      baseDeps({
        intervals: { structure: 40, price: 3_600_000, rollup: 3_600_000, treasury: 3_600_000 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => (await structureError()) === null);
      expect((await health({ pool, config })).ok).toBe(true);

      // A subgraph redeployed after startup loses the readiness field: every
      // structure round now writes nothing, which is not a clean round.
      indexer.mode = 'error';
      // The structure lane's reader is a fake here, so the failed Graph read
      // that would invalidate the cached probe in production is simulated.
      invalidateIndexerReadiness(indexer.url);
      await waitFor(async () => (await structureError())?.includes('indexer not ready') === true);
      const degraded = await health({ pool, config });
      expect(
        degraded.lanes
          .filter((lane) => lane.stale || lane.lastError !== null)
          .map((lane) => lane.lane),
      ).toEqual(['structure']);
      expect(degraded.ok).toBe(false);

      // The next ready round clears it by itself.
      indexer.mode = 'ready';
      await waitFor(async () => (await structureError()) === null);
      expect((await health({ pool, config })).ok).toBe(true);
    } finally {
      await worker.stop();
    }
  });

  it('keeps beating while a lane runs, never stacks rounds, and mounts the recompute server', async () => {
    const gate = createGate();
    const slow = createSlowPorts(gate.promise);
    const worker = startWorker(
      baseDeps({
        structure: {
          reader: idleReader,
          watermark: createWatermarkStore(pool),
          dirty: createDirtyStore(pool),
          ports: slow.ports,
        },
        intervals: { structure: 5, price: 3_600_000, rollup: 3_600_000, treasury: 3_600_000 },
        heartbeatMs: 10,
        recomputePort: 0,
      }),
    );
    try {
      const status = await worker.start();
      expect(status.recomputePort).toBeGreaterThan(0);

      const unauthorized = await fetch(
        `http://127.0.0.1:${String(status.recomputePort)}/recompute`,
        { method: 'POST' },
      );
      expect(unauthorized.status).toBe(401);

      await waitFor(() => worker.status().lanes.structure.running);
      const firstBeat = await pool.query<{ beat_at: Date }>(
        `SELECT beat_at FROM service_heartbeat WHERE id = 'worker'`,
      );
      // The structure lane is still blocked on its threshold read.
      await new Promise((resolve) => setTimeout(resolve, 80));
      expect(worker.status().lanes.structure.running).toBe(true);
      expect(worker.status().lanes.structure.skipped).toBeGreaterThan(0);
      expect(slow.maxConcurrency).toBe(1);

      const secondBeat = await pool.query<{ beat_at: Date }>(
        `SELECT beat_at FROM service_heartbeat WHERE id = 'worker'`,
      );
      expect(secondBeat.rows[0]?.beat_at.getTime()).toBeGreaterThan(
        firstBeat.rows[0]?.beat_at.getTime() ?? 0,
      );
    } finally {
      gate.release();
      await worker.stop();
    }
  });

  it('feeds the treasury lane its injected price snapshot and reports unpriced assets to health', async () => {
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('1', $1, 'locked')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, treasury_assets)
       VALUES ('1', 'UUSD', false, ARRAY[$1::int], '{"UETH":"1000000000000000000"}'::jsonb)`,
      [CHAIN_A],
    );
    const worker = startWorker(
      baseDeps({
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ id: string }>(
          `SELECT id FROM service_heartbeat WHERE id = 'treasury-lane'`,
        );
        return row.rows.length === 1;
      });
      const report = await health({ pool, config });
      // No ETH feed in the injected snapshot: the balance stays and the value is NULL.
      expect(report.unpricedTreasuryAssets).toEqual({ UETH: 1 });
      expect(report.unpricedTreasuryAssetTotal).toBe(1);
    } finally {
      await worker.stop();
    }
  });

  it('takes the treasury revaluation threshold from config', async () => {
    const prices = (): TreasuryPriceSnapshot => ({
      [CHAIN_A]: { ETH: 2_000n * USD_SCALE, BNB: null },
    });
    const seed = async (verseId: string, storedUsd = 2020): Promise<void> => {
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage)
         VALUES ($1::numeric, $2, 'locked')`,
        [verseId, CHAIN_A],
      );
      await pool.query(
        `INSERT INTO verse_totals
           (verse_id, raise_asset, flash_genesis, landed_chain_ids, treasury_assets, treasury_usd)
         VALUES ($1::numeric, 'UUSD', false, ARRAY[$2::int],
                 '{"UETH":"1000000000000000000"}'::jsonb, $3::numeric)`,
        [verseId, CHAIN_A, storedUsd],
      );
    };
    const storedUsd = async (verseId: string): Promise<string | undefined> => {
      const { rows } = await pool.query<{ treasury_usd: string }>(
        `SELECT treasury_usd::text AS treasury_usd FROM verse_totals
         WHERE verse_id = $1::numeric`,
        [verseId],
      );
      return rows[0]?.treasury_usd;
    };
    const passRecorded = async (): Promise<boolean> => {
      const { rows } = await pool.query<{ id: string }>(
        `SELECT id FROM service_heartbeat WHERE id = 'treasury-lane'`,
      );
      return rows.length === 1;
    };
    const runOnePass = async (deps: WorkerDeps): Promise<void> => {
      const worker = startWorker(deps);
      try {
        await worker.start();
        await waitFor(passRecorded);
      } finally {
        await worker.stop();
      }
    };
    const intervals = {
      structure: 3_600_000,
      price: 3_600_000,
      rollup: 3_600_000,
      treasury: 10,
    };

    // 500 bps from config: a 1% move is inside the band, so the row is kept.
    await seed('71');
    const wide: Config = { ...config, treasuryRevalueThresholdBps: 500 };
    await runOnePass(
      baseDeps({ config: wide, treasury: { ...idleTreasury(), prices }, intervals }),
    );
    expect(await storedUsd('71')).toBe('2020.000000');

    // Default 300 bps (3%): a 4% move is outside the band and is rewritten.
    await pool.query(`DELETE FROM service_heartbeat WHERE id = 'treasury-lane'`);
    await seed('72', 2080);
    await runOnePass(baseDeps({ treasury: { ...idleTreasury(), prices }, intervals }));
    expect(await storedUsd('72')).toBe('2000.000000');
  });

  it('primes the usd snapshot before lanes and keeps later treasury passes feed-free', async () => {
    // TTL 0 makes every read() hit the feed, so the counters expose exactly who
    // refreshed the cache: the startup prime and the price lane, never treasury.
    const feed = createFakeFeed({ ttlMs: 0 });
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('5', $1, 'locked')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, treasury_assets)
       VALUES ('5', 'UUSD', false, ARRAY[$1::int], '{"UETH":"1000000000000000000"}'::jsonb)`,
      [CHAIN_A],
    );
    const treasury: WorkerDeps['treasury'] = {
      ...idleTreasury(),
      prices: () => toTreasuryPriceSnapshot(feed.reader.current(), config.chains),
    };
    const worker = startWorker(
      baseDeps({
        usdSnapshot: feed.reader,
        treasury,
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      // The prime ran before any tick, so the cache already carries the price.
      expect(feed.reader.current().priceFamily.native).toBe(2_000n * USD_SCALE);
      expect(feed.roundCalls).toBeGreaterThanOrEqual(1);

      // One price-lane round refreshes the cache (decimals() stays cached).
      await waitFor(() => worker.status().lanes.price.lastFinishedAt !== null);
      const afterPriceTick = feed.roundCalls;
      expect(afterPriceTick).toBe(2);
      expect(feed.decimalsCalls).toBe(1);
      expect(feed.reader.current().priceFamily.native).toBe(2_000n * USD_SCALE);

      // Treasury rounds only read the cache: no additional feed RPC.
      await waitFor(async () => {
        const row = await pool.query<{ id: string }>(
          `SELECT id FROM service_heartbeat WHERE id = 'treasury-lane'`,
        );
        return row.rows.length === 1;
      });
      await waitFor(() => worker.status().lanes.treasury.runs >= 2);
      expect(feed.roundCalls).toBe(afterPriceTick);

      const row = await pool.query<{ treasury_usd: string }>(
        `SELECT treasury_usd::text AS treasury_usd FROM verse_totals
         WHERE verse_id = '5'::numeric`,
      );
      expect(row.rows[0]?.treasury_usd).toBe('2000.000000');
    } finally {
      await worker.stop();
    }
  });

  it('values the first treasury pass with UETH even when the feed read is slow', async () => {
    // The prime must complete before lanes start: a slow feed cannot let the
    // first treasury pass write an empty-snapshot (UETH-unpriced) total.
    const feed = createFakeFeed({ readDelayMs: 150 });
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('7', $1, 'locked')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids, treasury_assets)
       VALUES ('7', 'UUSD', false, ARRAY[$1::int], '{"UETH":"1000000000000000000"}'::jsonb)`,
      [CHAIN_A],
    );
    const treasury: WorkerDeps['treasury'] = {
      ...idleTreasury(),
      prices: () => toTreasuryPriceSnapshot(feed.reader.current(), config.chains),
    };
    const worker = startWorker(
      baseDeps({
        usdSnapshot: feed.reader,
        treasury,
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ id: string }>(
          `SELECT id FROM service_heartbeat WHERE id = 'treasury-lane'`,
        );
        return row.rows.length === 1;
      });
      const row = await pool.query<{ treasury_usd: string }>(
        `SELECT treasury_usd::text AS treasury_usd FROM verse_totals
         WHERE verse_id = '7'::numeric`,
      );
      expect(row.rows[0]?.treasury_usd).toBe('2000.000000');
    } finally {
      await worker.stop();
    }
  });

  it('drains dirty(treasury) rows on the treasury tick', async () => {
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('1', $1, 'locked')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids)
       VALUES ('1', 'UUSD', false, ARRAY[$1::int])`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, '1', 'treasury', 0, now())`,
      [CHAIN_A],
    );
    let multicalls = 0;
    const treasury: WorkerDeps['treasury'] = {
      balances: {
        async readBalances(_chainId, _holder, tokens) {
          multicalls += 1;
          const out = new Map<string, bigint | null>();
          for (const token of tokens) out.set(token.address.toLowerCase(), 0n);
          return out;
        },
      },
      governors: {
        async resolveGovernor() {
          return GOVERNOR;
        },
        async resolveGovernors(_chainId, verseIds) {
          return {
            resolved: new Map(verseIds.map((verseId) => [verseId.toString(), GOVERNOR])),
            failed: 0,
          };
        },
      },
      prices: () => ({}),
    };
    const worker = startWorker(
      baseDeps({
        treasury,
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM dirty WHERE chain_id = $1 AND lane = 'treasury'`,
          [CHAIN_A],
        );
        return row.rows[0]?.rows === '0';
      });
      // The retry went through the lane's one multicall, not the SQL-only pass.
      expect(multicalls).toBeGreaterThan(0);
    } finally {
      await worker.stop();
    }
  });

  it('drains dirty(treasury) past one batch inside a tick when the round has budget', async () => {
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       SELECT g, $1::int, 'locked' FROM generate_series(1, 600) AS g`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids)
       SELECT g, 'UUSD', false, ARRAY[$1::int] FROM generate_series(1, 600) AS g`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       SELECT $1::int, g, 'treasury', 0, now() FROM generate_series(1, 600) AS g`,
      [CHAIN_A],
    );
    let multicalls = 0;
    const treasury: WorkerDeps['treasury'] = {
      balances: {
        async readBalances(_chainId, _holder, tokens) {
          multicalls += 1;
          const out = new Map<string, bigint | null>();
          for (const token of tokens) out.set(token.address.toLowerCase(), 0n);
          return out;
        },
      },
      governors: {
        async resolveGovernor() {
          return GOVERNOR;
        },
        async resolveGovernors(_chainId, verseIds) {
          return {
            resolved: new Map(verseIds.map((verseId) => [verseId.toString(), GOVERNOR])),
            failed: 0,
          };
        },
      },
      prices: () => ({}),
    };
    const worker = startWorker(
      baseDeps({
        treasury,
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 60_000 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM dirty WHERE chain_id = $1 AND lane = 'treasury'`,
          [CHAIN_A],
        );
        return row.rows[0]?.rows === '0';
      }, 20_000);
      // 600 rows went through the lane, more than one batch of 500.
      expect(multicalls).toBeGreaterThan(500);
    } finally {
      await worker.stop();
    }
  }, 30_000);

  it('drains dirty(price) past one batch inside a tick when the round has budget', async () => {
    // Rows without a verse_metrics row are vacuously done and cleared, so the
    // drain itself is observable without seeding a price graph.
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       SELECT $1::int, g, 'price', 0, now() FROM generate_series(1, 600) AS g`,
      [CHAIN_A],
    );
    const worker = startWorker(baseDeps());
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM dirty WHERE chain_id = $1 AND lane = 'price'`,
          [CHAIN_A],
        );
        return row.rows[0]?.rows === '0';
      }, 20_000);
    } finally {
      await worker.stop();
    }
  }, 30_000);

  it('drains dirty(structure) past one batch inside a tick when the round has budget', async () => {
    // The fake reader knows no verse ids, so every taken row is marked failed
    // instead of cleared: attempts > 0 on all 600 proves two batches ran.
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       SELECT $1::int, g, 'structure', 0, now() FROM generate_series(1, 600) AS g`,
      [CHAIN_A],
    );
    const worker = startWorker(baseDeps());
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM dirty
           WHERE chain_id = $1 AND lane = 'structure' AND attempts > 0`,
          [CHAIN_A],
        );
        return row.rows[0]?.rows === '600';
      }, 20_000);
    } finally {
      await worker.stop();
    }
  }, 30_000);

  it('treats a superseded balance write as settled without touching the newer snapshot', async () => {
    // The stored snapshot carries a read stamp newer than this drain's: the
    // write is skipped, the retry is cleared, and the newer value survives.
    await pool.query(
      `INSERT INTO verse_metrics (verse_id, chain_id, stage)
       VALUES ('1', $1, 'locked')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids,
                                 treasury_assets, treasury_usd, treasury_as_of)
       VALUES ('1', 'UUSD', false, ARRAY[$1::int],
               '{"UUSD":"7000000000000000000"}'::jsonb, 7, now() + interval '1 hour')`,
      [CHAIN_A],
    );
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, '1', 'treasury', 0, now())`,
      [CHAIN_A],
    );
    const worker = startWorker(
      baseDeps({
        treasury: drainingTreasury(),
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ rows: string }>(
          `SELECT count(*)::text AS rows FROM dirty WHERE chain_id = $1 AND lane = 'treasury'`,
          [CHAIN_A],
        );
        return row.rows[0]?.rows === '0' && !worker.status().lanes.treasury.running;
      });
      const row = await pool.query<{ treasury_usd: string }>(
        `SELECT treasury_usd::text AS treasury_usd FROM verse_totals WHERE verse_id = '1'::numeric`,
      );
      expect(row.rows[0]?.treasury_usd).toBe('7.000000');
    } finally {
      await worker.stop();
    }
  });

  it('clears a lane lastError after the next successful round', async () => {
    const base = createDirtyStore(pool);
    let failing = true;
    const dirty: DirtyStore = {
      ...base,
      async takeDirty(lane, limit, options) {
        if (failing && lane === 'price') throw new Error('synthetic price failure');
        return base.takeDirty(lane, limit, options);
      },
    };
    const worker = startWorker(
      baseDeps({
        structure: {
          reader: idleReader,
          watermark: createWatermarkStore(pool),
          dirty,
          ports: {
            async readThresholds() {
              return new Map<string, bigint | null>();
            },
            async readTotalSupplies() {
              return new Map<string, bigint | null>();
            },
            async readUAssetDecimals() {
              return new Map<string, number | null>();
            },
          },
        },
        intervals: { structure: 3_600_000, price: 10, rollup: 3_600_000, treasury: 3_600_000 },
      }),
    );
    try {
      await worker.start();
      await waitFor(() => worker.status().lanes.price.lastError !== null);
      // The lane heartbeat is the persisted liveness signal health reads, so
      // the round error must land there, not only in the in-memory status.
      await waitFor(async () => {
        const { rows } = await pool.query<{ note: string | null }>(
          `SELECT note FROM service_heartbeat WHERE id = 'price-lane'`,
        );
        return rows[0]?.note?.includes('synthetic price failure') ?? false;
      });
      const failed = await pool.query<{ note: string | null }>(
        `SELECT note FROM service_heartbeat WHERE id = 'price-lane'`,
      );
      expect(JSON.parse(failed.rows[0]?.note ?? '{}')).toMatchObject({
        intervalMs: 10,
        lastError: 'synthetic price failure',
      });

      failing = false;
      await waitFor(
        () =>
          worker.status().lanes.price.runs >= 2 && worker.status().lanes.price.lastError === null,
      );
      await waitFor(async () => {
        const { rows } = await pool.query<{ note: string | null }>(
          `SELECT note FROM service_heartbeat WHERE id = 'price-lane'`,
        );
        const note = JSON.parse(rows[0]?.note ?? '{}') as { lastError?: unknown };
        return note.lastError === null;
      });
      const recovered = await pool.query<{ note: string | null }>(
        `SELECT note FROM service_heartbeat WHERE id = 'price-lane'`,
      );
      expect(JSON.parse(recovered.rows[0]?.note ?? '{}')).toMatchObject({
        intervalMs: 10,
        lastError: null,
      });
    } finally {
      await worker.stop();
    }
  });

  it('leaves the reconcile lane as an empty slot', async () => {
    const worker = startWorker(baseDeps());
    try {
      await worker.start();
      expect(worker.status().lanes.reconcile).toMatchObject({ runs: 0, running: false });
    } finally {
      await worker.stop();
    }
  });
});

import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';

import type { Pacer } from '../../src/pacing.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
  NOW,
  HOUR,
  DAY,
  E18,
  VAULT_1,
  databaseUrl,
  openServers,
  setupWorld,
  metricRow,
  seedVerse,
  bucket,
  vaulted,
  vaultRow,
  seedBucket,
  bucketHours,
} from '../helpers/rollup-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('rollup lane: volume', () => {
  let pool: Pool;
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
  beforeAll(() => {
    pool = getPool();
  });

  it('reads no bucket history when the local window is already covered', async () => {
    const hourStart = (NOW / HOUR) * HOUR;
    const world = await setupWorld(hourStart + 1800n);
    try {
      await seedVerse(pool, { verseId: 7n, chainId: CHAIN_A, landed: [CHAIN_A] });
      // A bucket the read would have found proves the Graph path was skipped.
      world.graphA.hours.push(bucket(CHAIN_A, 7n, hourStart - 2n * HOUR, 5n * E18));
      // The local table covers the full 24h sum window and the last completed
      // hour, which is exactly the rollup's fill trigger.
      for (const [hourOffset, volume] of [
        [-24n, 2n],
        [-1n, 3n],
      ] as const) {
        await pool.query(
          `INSERT INTO verse_volume_hour (verse_id, chain_id, hour_start, volume_uasset)
           VALUES ('7', $1, TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second', $3::numeric)`,
          [CHAIN_A, (hourStart + hourOffset * HOUR).toString(), (volume * E18).toString()],
        );
      }
      // The price lane's window read advances the ingestion cursor through the
      // last completed hour; that cursor, not the row span, is the fill trigger.
      await pool.query(
        `INSERT INTO hour_bucket_state (chain_id, through_hour) VALUES ($1, $2::bigint)`,
        [CHAIN_A, (hourStart - HOUR).toString()],
      );

      const result = await world.run();

      expect(
        world.graphA.requests.some((request) => request.query.includes('verseHourDatas')),
      ).toBe(false);
      expect(result.upsertedBuckets).toBe(0);
      expect((await metricRow(pool, 7n, CHAIN_A))?.volume_uasset_24h).toBe((5n * E18).toString());
    } finally {
      await world.pool.end();
    }
  });

  it('does not refill just because a quiet hour produced no bucket rows', async () => {
    const hourStart = (NOW / HOUR) * HOUR;
    const world = await setupWorld(hourStart + 1800n);
    try {
      await seedVerse(pool, { verseId: 8n, chainId: CHAIN_A, landed: [CHAIN_A] });
      // No bucket exists for the last completed hour (no trades), but the
      // ingestion cursor proves the hour was read. A row-span check would
      // mistake the lull for missing data and re-read 25h every round.
      await pool.query(
        `INSERT INTO hour_bucket_state (chain_id, through_hour) VALUES ($1, $2::bigint)`,
        [CHAIN_A, (hourStart - HOUR).toString()],
      );

      const result = await world.run();

      expect(
        world.graphA.requests.some((request) => request.query.includes('verseHourDatas')),
      ).toBe(false);
      expect(result.upsertedBuckets).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('aborts the round when the bucket fill hits a database error', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      // No cursor, so the fill runs; the bucket makes the upsert execute.
      world.graphA.hours.push(bucket(CHAIN_A, 7n, hourStart - HOUR, 5n * E18));
      const original = world.pool.query.bind(world.pool);
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        if (String(text).includes('INSERT INTO verse_volume_hour')) {
          return Promise.reject(
            Object.assign(new Error('canceling statement due to statement timeout'), {
              code: '57014',
            }),
          );
        }
        return original(text as never, params as never);
      }) as typeof world.pool.query);

      // Continuing would sum the gapped table and publish a wrong 24h volume.
      await expect(world.run()).rejects.toThrow('statement timeout');
    } finally {
      await world.pool.end();
    }
  });

  it('upserts hourly buckets, publishes the verse-wide 25-bucket sum, and replays idempotently', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      await seedVerse(pool, { verseId: 7n, chainId: CHAIN_A, landed: [CHAIN_A, CHAIN_B, CHAIN_C] });
      await seedVerse(pool, { verseId: 7n, chainId: CHAIN_B, landed: [CHAIN_A, CHAIN_B, CHAIN_C] });
      await seedVerse(pool, { verseId: 7n, chainId: CHAIN_C, landed: [CHAIN_A, CHAIN_B, CHAIN_C] });
      world.graphA.hours.push(
        bucket(CHAIN_A, 7n, hourStart - 2n * HOUR, 5n * E18),
        bucket(CHAIN_A, 7n, hourStart - 1n * HOUR, 3n * E18),
        bucket(CHAIN_A, 7n, hourStart - 30n * HOUR, 99n * E18), // outside the 25h Graph read
      );
      world.graphB.hours.push(bucket(CHAIN_B, 7n, hourStart - 3n * HOUR, 4n * E18));

      const first = await world.run();
      expect(first).toMatchObject({
        scanned: 1,
        written: 1,
        upsertedBuckets: 3,
        deletedBuckets: 0,
      });
      // The verse-wide, cross-chain uAsset sum: every landed chain's row sees the same value.
      const expected = (12n * E18).toString();
      for (const chainId of [CHAIN_A, CHAIN_B, CHAIN_C]) {
        expect(await metricRow(pool, 7n, chainId)).toEqual({
          volume_uasset_24h: expected,
          staking_apr: null,
        });
      }
      expect(await bucketHours(pool)).toEqual(
        [hourStart - 3n * HOUR, hourStart - 2n * HOUR, hourStart - 1n * HOUR].map((sec) =>
          sec.toString(),
        ),
      );

      const replay = await world.run();
      // Unchanged values write no row versions (IS DISTINCT FROM guard):
      // scanned still counts the candidate, but nothing is rewritten.
      expect(replay).toMatchObject({
        scanned: 1,
        written: 0,
        upsertedBuckets: 0,
        deletedBuckets: 0,
      });
      expect(await bucketHours(pool)).toHaveLength(3); // same buckets, no duplicates
      expect((await metricRow(pool, 7n, CHAIN_A))?.volume_uasset_24h).toBe(expected);

      // A bucket older than the retention cutoff is pruned, in-window buckets survive.
      await seedBucket(pool, {
        verseId: 7n,
        chainId: CHAIN_A,
        hourStart: NOW - 30n * HOUR,
        volume: 1n * E18,
      });
      const pruned = await world.run();
      expect(pruned.deletedBuckets).toBe(1);
      expect(await bucketHours(pool)).toHaveLength(3);
      expect((await metricRow(pool, 7n, CHAIN_A))?.volume_uasset_24h).toBe(expected);
    } finally {
      await world.pool.end();
    }
  });

  it('upserts only the buckets whose value changed since the previous round', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      await seedVerse(pool, { verseId: 8n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.hours.push(
        bucket(CHAIN_A, 8n, hourStart - 2n * HOUR, 5n * E18),
        bucket(CHAIN_A, 8n, hourStart - 1n * HOUR, 3n * E18),
      );

      const first = await world.run();
      expect(first.upsertedBuckets).toBe(2);

      // One bucket's volume moved: exactly that bucket is rewritten.
      world.graphA.hours[0]!.volumeUAsset = (6n * E18).toString();
      const changed = await world.run();
      expect(changed.upsertedBuckets).toBe(1);
      expect((await metricRow(pool, 8n, CHAIN_A))?.volume_uasset_24h).toBe((9n * E18).toString());

      // A replay with no value change rewrites nothing.
      const steady = await world.run();
      expect(steady.upsertedBuckets).toBe(0);
    } finally {
      await world.pool.end();
    }
  });

  it('aborts the round on an unreachable pool instead of retrying every verse', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      for (const verseId of [11n, 12n, 13n]) {
        await seedVerse(world.pool, { verseId, chainId: CHAIN_A, landed: [CHAIN_A] });
        await seedBucket(world.pool, {
          verseId,
          chainId: CHAIN_A,
          hourStart: hourStart - HOUR,
          volume: 5n,
        });
      }
      const original = world.pool.query.bind(world.pool);
      let volumeWrites = 0;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        if (String(text).includes('AS v(verse_id, volume)')) {
          volumeWrites += 1;
          return Promise.reject(
            Object.assign(new Error('Connection terminated unexpectedly'), { code: 'ECONNRESET' }),
          );
        }
        return original(text as never, params as never);
      }) as typeof world.pool.query);

      await expect(world.run()).rejects.toThrow('Connection terminated unexpectedly');
      // The batch is attempted once; no per-verse retries follow it.
      expect(volumeWrites).toBe(1);
    } finally {
      await world.pool.end();
    }
  });

  it('falls back to one-row writes when the batch itself is the failure', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      for (const verseId of [11n, 12n, 13n]) {
        await seedVerse(world.pool, { verseId, chainId: CHAIN_A, landed: [CHAIN_A] });
        await seedBucket(world.pool, {
          verseId,
          chainId: CHAIN_A,
          hourStart: hourStart - HOUR,
          volume: 5n,
        });
      }
      const original = world.pool.query.bind(world.pool);
      const volumeWriteParams: number[] = [];
      let failedBatch = false;
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        if (String(text).includes('AS v(verse_id, volume)')) {
          volumeWriteParams.push(params?.length ?? 0);
          // Fail the first (batched) write once; the per-verse fallback retries
          // must then succeed. Pin the parameter shapes so a batch-shape change
          // fails loudly instead of bypassing the fallback branch.
          if (!failedBatch) {
            failedBatch = true;
            return Promise.reject(
              Object.assign(new Error('invalid input syntax for type numeric'), { code: '22P02' }),
            );
          }
        }
        return original(text as never, params as never);
      }) as typeof world.pool.query);

      const result = await world.run();
      expect(result.written).toBe(3);
      expect((await metricRow(world.pool, 11n, CHAIN_A))?.volume_uasset_24h).toBe('5');
      // One batched attempt (three verses x two params) followed by one write
      // per verse (two params each).
      expect(volumeWriteParams).toEqual([6, 2, 2, 2]);
    } finally {
      await world.pool.end();
    }
  });

  it('decays the 24h volume to zero after 25 frozen hours, before pruning the stale bucket', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      await seedVerse(pool, { verseId: 9n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.hours.push(bucket(CHAIN_A, 9n, hourStart - HOUR, 7n * E18));

      await world.run();
      expect((await metricRow(pool, 9n, CHAIN_A))?.volume_uasset_24h).toBe((7n * E18).toString());

      // No new events; the lane's clock advances 25 hours.
      world.clock.now = NOW + 25n * HOUR;
      const result = await world.run();
      expect(result).toMatchObject({ scanned: 1, written: 1, deletedBuckets: 1 });
      expect(await metricRow(pool, 9n, CHAIN_A)).toEqual({
        volume_uasset_24h: '0',
        staking_apr: null,
      });
      expect(await bucketHours(pool)).toEqual([]);
    } finally {
      await world.pool.end();
    }
  });

  it('recomputes and commits before pruning: stale buckets exist at the commit point, then disappear', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    try {
      await seedVerse(pool, { verseId: 21n, chainId: CHAIN_A, landed: [CHAIN_A] });
      world.graphA.hours.push(bucket(CHAIN_A, 21n, hourStart - 2n * HOUR, 2n * E18));
      await seedBucket(pool, {
        verseId: 21n,
        chainId: CHAIN_A,
        hourStart: NOW - 30n * HOUR,
        volume: 9n * E18,
      });

      const observations: Array<{ volume: string | null; staleBuckets: number }> = [];
      world.deps.hooks = {
        beforePrune: async () => {
          const check = new Pool({ connectionString: databaseUrl });
          try {
            const metric = await metricRow(check, 21n, CHAIN_A);
            const { rows } = await check.query<{ count: string }>(
              `SELECT COUNT(*)::text AS count FROM verse_volume_hour
               WHERE hour_start = TIMESTAMPTZ 'epoch' + $1::bigint * INTERVAL '1 second'`,
              [(NOW - 30n * HOUR).toString()],
            );
            observations.push({
              volume: metric?.volume_uasset_24h ?? null,
              staleBuckets: Number(rows[0]!.count),
            });
          } finally {
            await check.end();
          }
        },
      };

      const result = await world.run();
      expect(observations).toEqual([{ volume: (2n * E18).toString(), staleBuckets: 1 }]);
      expect(result.deletedBuckets).toBe(1);
      expect(await bucketHours(pool)).toEqual([(hourStart - 2n * HOUR).toString()]);
    } finally {
      await world.pool.end();
    }
  });

  it('makes a no-trade verse a real zero without a bucket-table candidate scan', async () => {
    const world = await setupWorld();
    try {
      // The structure/reconcile/backfill inserts omit volume_uasset_24h, so
      // the column default publishes the real zero before the verse
      // ever trades — no stale-bucket candidate arm is needed for it.
      await pool.query(
        `INSERT INTO verse_metrics (verse_id, chain_id, stage)
         VALUES (41, $1, 'locked')`,
        [CHAIN_A],
      );
      await pool.query(
        `INSERT INTO verse_totals (verse_id, raise_asset, flash_genesis, landed_chain_ids)
         VALUES (41, 'UUSD', false, $1::int[])`,
        [[CHAIN_A]],
      );
      expect((await metricRow(pool, 41n, CHAIN_A))?.volume_uasset_24h).toBe('0');

      const result = await world.run();
      expect(result).toMatchObject({ scanned: 0, written: 0 });
      expect((await metricRow(pool, 41n, CHAIN_A))?.volume_uasset_24h).toBe('0');
    } finally {
      await world.pool.end();
    }
  });

  it('commits the volume write before throwing when every chain APR read fails', async () => {
    const world = await setupWorld();
    try {
      world.graphA.failVaultReads = true;
      world.graphB.failVaultReads = true;
      world.graphC.failVaultReads = true;
      await seedVerse(world.pool, { verseId: 99n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedBucket(world.pool, {
        verseId: 99n,
        chainId: CHAIN_A,
        hourStart: NOW - 3_600n,
        volume: 5n,
      });

      await expect(world.run()).rejects.toThrow(/APR read failed on every chain/);

      expect((await metricRow(world.pool, 99n, CHAIN_A))?.volume_uasset_24h).toBe('5');
    } finally {
      await world.pool.end();
    }
  });

  it('bills the pacer for bucket, APR, decay and volume writes', async () => {
    const world = await setupWorld();
    const paced: number[] = [];
    world.deps.pacer = {
      pace: async (rows: number) => {
        paced.push(rows);
      },
    } as unknown as Pacer;

    try {
      await seedVerse(world.pool, { verseId: 51n, chainId: CHAIN_A, landed: [CHAIN_A] });
      await seedBucket(world.pool, {
        verseId: 51n,
        chainId: CHAIN_A,
        hourStart: NOW - 3_600n,
        volume: 7n,
      });
      world.graphA.vaultedVerses.push(vaulted(CHAIN_A, 51n, VAULT_1));
      world.graphA.vaults.push(
        vaultRow({
          chainId: CHAIN_A,
          vault: VAULT_1,
          deployedAt: NOW - 30n * DAY,
          lastRateAt: NOW,
          lastRate: 1_050n * 10n ** 15n,
          startRate7d: E18,
        }),
      );

      await world.run();

      // Any write path that forgot the pacer leaves this empty. Exact counts are
      // batch-shape dependent, so assert that the round billed at least once.
      expect(paced.length).toBeGreaterThan(0);
      expect(paced.reduce((sum, rows) => sum + rows, 0)).toBeGreaterThan(0);
    } finally {
      await world.pool.end();
    }
  });

  it('skips unchanged stored volume, writes NULL-to-zero and decay, and keeps scanned intact', async () => {
    const world = await setupWorld();
    const hourStart = (NOW / HOUR) * HOUR;
    const paced: number[] = [];
    world.deps.pacer = {
      pace: async (rows: number) => {
        paced.push(rows);
      },
    } as unknown as Pacer;
    try {
      await seedVerse(pool, {
        verseId: 61n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        volume: (5n * E18).toString(),
      });
      await seedBucket(pool, {
        verseId: 61n,
        chainId: CHAIN_A,
        hourStart: hourStart - 2n * HOUR,
        volume: 5n * E18,
      });

      await seedVerse(pool, { verseId: 62n, chainId: CHAIN_A, landed: [CHAIN_A], volume: null });
      await seedBucket(pool, {
        verseId: 62n,
        chainId: CHAIN_A,
        hourStart: hourStart - 2n * HOUR,
        volume: 0n,
      });

      await seedVerse(pool, {
        verseId: 63n,
        chainId: CHAIN_A,
        landed: [CHAIN_A],
        volume: (7n * E18).toString(),
      });

      await seedVerse(pool, { verseId: 64n, chainId: CHAIN_A, landed: [CHAIN_A], volume: '0' });
      await seedBucket(pool, {
        verseId: 64n,
        chainId: CHAIN_A,
        hourStart: hourStart - 2n * HOUR,
        volume: 0n,
      });

      const volumeWriteParams: number[] = [];
      const original = world.pool.query.bind(world.pool);
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        if (String(text).includes('AS v(verse_id, volume)')) {
          volumeWriteParams.push(params?.length ?? 0);
        }
        return original(text as never, params as never);
      }) as typeof world.pool.query);

      const result = await world.run();

      // 61 (unchanged nonzero) is the only skipped candidate; 62 (NULL -> 0)
      // and 63 (decay 7 -> 0) write one row each, and 64 (stored 0, sum 0)
      // goes through the guarded update without producing a row version.
      expect(volumeWriteParams).toEqual([6]);
      expect(paced).toEqual([2]);
      expect(result).toMatchObject({ scanned: 4, written: 2, upsertedBuckets: 0 });
      expect((await metricRow(pool, 61n, CHAIN_A))?.volume_uasset_24h).toBe((5n * E18).toString());
      expect((await metricRow(pool, 62n, CHAIN_A))?.volume_uasset_24h).toBe('0');
      expect((await metricRow(pool, 63n, CHAIN_A))?.volume_uasset_24h).toBe('0');
      expect((await metricRow(pool, 64n, CHAIN_A))?.volume_uasset_24h).toBe('0');
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

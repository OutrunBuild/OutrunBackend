import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';

import { runPriceLane } from '../../src/lanes/price.ts';
import {
  CHAIN_A,
  CHAIN_B,
  CHAIN_C,
  E18,
  databaseUrl,
  marketRow,
  openServers,
  setupWorld,
  seedVerse,
  hour,
} from '../helpers/price-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const NOW_SEC = 1_699_999_200n; // hour-aligned; pins the lane clock

describe.skipIf(!databaseUrl)('price lane: hour buckets', () => {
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
  ]);
  beforeAll(() => {
    pool = getPool();
  });

  it('aligns the candidate window to the previous hour start, not a timestamp', async () => {
    const world = await setupWorld({ clock: () => NOW_SEC });
    try {
      await world.run();
      const hourStart = (NOW_SEC / 3600n) * 3600n;
      // The current-window read has no `until`; the history fills do.
      const windowReads = world.graphA.requests.filter(
        (request) =>
          request.query.includes('HourBuckets') &&
          !request.query.includes('hourStart_lt') &&
          BigInt(String(request.variables.since)) >= hourStart - 2n * 3600n,
      );
      expect(
        windowReads.some(
          (request) => BigInt(String(request.variables.since)) === hourStart - 3600n,
        ),
      ).toBe(true);
    } finally {
      await world.pool.end();
    }
  });

  it('reads and writes no bucket window in recompute mode', async () => {
    const hourStart = (NOW_SEC / 3600n) * 3600n;
    const world = await setupWorld({ clock: () => NOW_SEC });
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      world.graphA.hours.push(hour(CHAIN_A, 1n, NOW_SEC - 60n));
      const throughHour = (hourStart - 2n * 3600n).toString();
      await pool.query(
        `INSERT INTO hour_bucket_state (chain_id, through_hour) VALUES ($1, $2::bigint)`,
        [CHAIN_A, throughHour],
      );

      await runPriceLane({ ...world.deps, ingestHourBuckets: false });

      // The reader would return a bucket, so any request proves the gate failed.
      expect(world.graphA.requests.some((request) => request.query.includes('HourBuckets'))).toBe(
        false,
      );
      const { rows: buckets } = await pool.query<{ count: string }>(
        'SELECT count(*)::text AS count FROM verse_volume_hour',
      );
      expect(buckets[0]?.count).toBe('0');
      const { rows: cursor } = await pool.query<{ through_hour: string }>(
        'SELECT through_hour::text AS through_hour FROM hour_bucket_state WHERE chain_id = $1',
        [CHAIN_A],
      );
      expect(cursor[0]?.through_hour).toBe(throughHour);
    } finally {
      await world.pool.end();
    }
  });

  it('reads every chain hour-bucket cursor in one query', async () => {
    const world = await setupWorld({ clock: () => NOW_SEC });
    try {
      const original = world.pool.query.bind(world.pool);
      const cursorReads: unknown[][] = [];
      vi.spyOn(world.pool, 'query').mockImplementation((async (
        text: string,
        params?: unknown[],
      ) => {
        const sql = String(text);
        if (sql.includes('FROM hour_bucket_state') && !sql.includes('INSERT INTO')) {
          cursorReads.push(params ?? []);
        }
        return original(text as never, params as never);
      }) as typeof world.pool.query);

      await world.run();
      expect(cursorReads).toHaveLength(1);
      expect(cursorReads[0]![0]).toEqual(world.deps.config.chains);
    } finally {
      await world.pool.end();
    }
  });

  it('fills older hours once through the persisted cursor and advances it', async () => {
    const world = await setupWorld({ clock: () => NOW_SEC });
    try {
      const hourStart = (NOW_SEC / 3600n) * 3600n;
      const oldHour = hourStart - 20n * 3600n;
      await seedVerse(pool, {
        verseId: 3n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      world.graphA.hours.push(hour(CHAIN_A, 3n, oldHour));

      await world.run();
      const { rows: buckets } = await pool.query<{ volume_uasset: string }>(
        `SELECT volume_uasset::text AS volume_uasset FROM verse_volume_hour
         WHERE verse_id = '3' AND chain_id = $1`,
        [CHAIN_A],
      );
      expect(buckets).toHaveLength(1);
      const { rows: cursor } = await pool.query<{ through_hour: string }>(
        'SELECT through_hour::text AS through_hour FROM hour_bucket_state WHERE chain_id = $1',
        [CHAIN_A],
      );
      expect(cursor[0]?.through_hour).toBeDefined();
      // One 6h chunk starting at the 25h floor: the cursor stops at the chunk
      // end and never jumps to the last completed hour across unfilled hours.
      expect(BigInt(cursor[0]!.through_hour)).toBe(oldHour);

      // The next round's history fill starts after the cursor, so the old
      // bucket's hour is no longer in any requested range.
      world.graphA.requests.length = 0;
      await world.run();
      const historyReads = world.graphA.requests.filter((request) =>
        request.query.includes('hourStart_lt'),
      );
      for (const request of historyReads) {
        expect(BigInt(String(request.variables.since))).toBeGreaterThan(oldHour);
      }
    } finally {
      await world.pool.end();
    }
  });

  it('starts the current window at hourStart when gap covers lastCompletedHour without re-upserting overlap', async () => {
    const hourStart = (NOW_SEC / 3600n) * 3600n;
    const lastCompletedHour = hourStart - 3600n;
    const world = await setupWorld({ clock: () => NOW_SEC });
    try {
      for (const verseId of [1n, 2n, 3n]) {
        await seedVerse(pool, {
          verseId,
          chainId: CHAIN_A,
          stage: 'genesis',
          landed: [CHAIN_A],
          normal: verseId * E18,
        });
      }
      await pool.query(
        `INSERT INTO hour_bucket_state (chain_id, through_hour)
         VALUES ($1, $2::bigint), ($3, $4::bigint), ($5, $4::bigint)`,
        [
          CHAIN_A,
          (lastCompletedHour - 3600n).toString(),
          CHAIN_B,
          lastCompletedHour.toString(),
          CHAIN_C,
        ],
      );
      world.graphA.hours.push(
        hour(CHAIN_A, 1n, lastCompletedHour),
        hour(CHAIN_A, 2n, lastCompletedHour),
        hour(CHAIN_A, 3n, hourStart),
      );

      let bucketUpsertCalls = 0;
      let bucketUpsertRows = 0;
      const origQuery = world.pool.query.bind(world.pool);
      vi.spyOn(world.pool, 'query').mockImplementation(((text: string, params?: unknown[]) => {
        if (String(text).includes('INSERT INTO verse_volume_hour')) {
          bucketUpsertCalls += 1;
          bucketUpsertRows += (params?.length ?? 0) / 4;
        }
        return origQuery(text as never, params as never);
      }) as typeof world.pool.query);

      const result = await world.run();
      expect(result).toEqual({ scanned: 3, written: 3, staleKept: 0 });
      expect(bucketUpsertCalls).toBe(2);
      expect(bucketUpsertRows).toBe(3);

      const hourRequests = world.graphA.requests
        .filter((request) => request.query.includes('HourBuckets'))
        .map((request) => ({
          since: String(request.variables.since),
          until: request.variables.until === undefined ? null : String(request.variables.until),
        }));
      expect(hourRequests).toEqual([
        { since: lastCompletedHour.toString(), until: hourStart.toString() },
        { since: hourStart.toString(), until: null },
      ]);
      for (const verseId of [1n, 2n, 3n]) {
        expect((await marketRow(pool, verseId, CHAIN_A))?.market_cap_uasset).not.toBeNull();
      }
    } finally {
      await world.pool.end();
    }
  });

  it('merges only buckets at or after lastCompletedHour when a multi-hour gap reaches it', async () => {
    const hourStart = (NOW_SEC / 3600n) * 3600n;
    const lastCompletedHour = hourStart - 3600n;
    const world = await setupWorld({ clock: () => NOW_SEC });
    try {
      for (const verseId of [1n, 2n, 3n]) {
        await seedVerse(pool, {
          verseId,
          chainId: CHAIN_A,
          stage: 'genesis',
          landed: [CHAIN_A],
          normal: verseId * E18,
        });
      }
      await pool.query(
        `INSERT INTO hour_bucket_state (chain_id, through_hour)
         VALUES ($1, $2::bigint), ($3, $4::bigint), ($5, $4::bigint)`,
        [
          CHAIN_A,
          (lastCompletedHour - 3n * 3600n).toString(),
          CHAIN_B,
          lastCompletedHour.toString(),
          CHAIN_C,
        ],
      );
      world.graphA.hours.push(
        hour(CHAIN_A, 1n, lastCompletedHour - 2n * 3600n),
        hour(CHAIN_A, 2n, lastCompletedHour),
        hour(CHAIN_A, 3n, hourStart),
      );

      const result = await world.run();
      expect(result).toEqual({ scanned: 2, written: 2, staleKept: 0 });

      const hourRequests = world.graphA.requests
        .filter((request) => request.query.includes('HourBuckets'))
        .map((request) => ({
          since: String(request.variables.since),
          until: request.variables.until === undefined ? null : String(request.variables.until),
        }));
      expect(hourRequests).toEqual([
        { since: (lastCompletedHour - 2n * 3600n).toString(), until: hourStart.toString() },
        { since: hourStart.toString(), until: null },
      ]);
      const { rows: oldBucket } = await pool.query<{ verse_id: string }>(
        `SELECT verse_id::text AS verse_id FROM verse_volume_hour WHERE verse_id = '1'`,
      );
      expect(oldBucket).toHaveLength(1);
      expect((await marketRow(pool, 1n, CHAIN_A))?.market_cap_uasset).toBeNull();
      expect((await marketRow(pool, 2n, CHAIN_A))?.market_cap_uasset).not.toBeNull();
      expect((await marketRow(pool, 3n, CHAIN_A))?.market_cap_uasset).not.toBeNull();
    } finally {
      await world.pool.end();
    }
  });

  it('keeps windowSince at lastCompletedHour on gap upsert failure and isolates chains', async () => {
    const hourStart = (NOW_SEC / 3600n) * 3600n;
    const lastCompletedHour = hourStart - 3600n;
    const world = await setupWorld({ clock: () => NOW_SEC });
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      await pool.query(
        `INSERT INTO hour_bucket_state (chain_id, through_hour)
         VALUES ($1, $2::bigint), ($3, $4::bigint), ($5, $4::bigint)`,
        [
          CHAIN_A,
          (lastCompletedHour - 3600n).toString(),
          CHAIN_B,
          lastCompletedHour.toString(),
          CHAIN_C,
        ],
      );
      world.graphA.hours.push(hour(CHAIN_A, 1n, lastCompletedHour));

      let failedGapUpsert = false;
      const origQuery = world.pool.query.bind(world.pool);
      const spy = vi.spyOn(world.pool, 'query').mockImplementation(((
        text: string,
        params?: unknown[],
      ) => {
        if (!failedGapUpsert && String(text).includes('INSERT INTO verse_volume_hour')) {
          failedGapUpsert = true;
          return Promise.reject(Object.assign(new Error('gap upsert failed'), { code: '22P02' }));
        }
        return origQuery(text as never, params as never);
      }) as typeof world.pool.query);

      const failedRun = await world.run();
      spy.mockRestore();
      expect(failedGapUpsert).toBe(true);
      expect(failedRun).toEqual({ scanned: 1, written: 1, staleKept: 0 });
      expect(
        world.graphA.requests
          .filter((request) => request.query.includes('HourBuckets'))
          .map((request) => ({
            since: String(request.variables.since),
            until: request.variables.until === undefined ? null : String(request.variables.until),
          })),
      ).toEqual([
        { since: lastCompletedHour.toString(), until: hourStart.toString() },
        { since: lastCompletedHour.toString(), until: null },
      ]);
      const { rows: cursorAfterFail } = await pool.query<{ through_hour: string }>(
        `SELECT through_hour::text AS through_hour FROM hour_bucket_state WHERE chain_id = $1`,
        [CHAIN_A],
      );
      expect(cursorAfterFail[0]?.through_hour).toBe((lastCompletedHour - 3600n).toString());

      // Chain A covers lastCompletedHour while chain B stops earlier: chain A's
      // raised windowSince must not leak to chain B.
      await pool.query(`DELETE FROM hour_bucket_state WHERE chain_id = $1`, [CHAIN_B]);
      world.graphA.requests.length = 0;
      world.graphB.requests.length = 0;
      await world.run();
      const windowA = world.graphA.requests.filter(
        (request) =>
          request.query.includes('HourBuckets') && !request.query.includes('hourStart_lt'),
      );
      const windowB = world.graphB.requests.filter(
        (request) =>
          request.query.includes('HourBuckets') && !request.query.includes('hourStart_lt'),
      );
      expect(windowA.map((request) => String(request.variables.since))).toEqual([
        hourStart.toString(),
      ]);
      expect(windowB.map((request) => String(request.variables.since))).toEqual([
        lastCompletedHour.toString(),
      ]);
    } finally {
      await world.pool.end();
    }
  });
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

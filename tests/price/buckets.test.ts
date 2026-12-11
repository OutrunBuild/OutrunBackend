import { Pool } from 'pg';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';

import { runPriceLane } from '../../src/lanes/price.ts';
import {
  CHAIN_A,
  E18,
  databaseUrl,
  openServers,
  setupWorld,
  seedVerse,
  hour,
} from '../helpers/price-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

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
    const world = await setupWorld();
    try {
      await world.run();
      const now = BigInt(Math.floor(Date.now() / 1000));
      const hourStart = (now / 3600n) * 3600n;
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
    const now = BigInt(Math.floor(Date.now() / 1000));
    const hourStart = (now / 3600n) * 3600n;
    const world = await setupWorld();
    try {
      await seedVerse(pool, {
        verseId: 1n,
        chainId: CHAIN_A,
        stage: 'genesis',
        landed: [CHAIN_A],
        normal: 1n * E18,
      });
      world.graphA.hours.push(hour(CHAIN_A, 1n, now - 60n));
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

  it('fills older hours once through the persisted cursor and advances it', async () => {
    const world = await setupWorld();
    try {
      const now = BigInt(Math.floor(Date.now() / 1000));
      const hourStart = (now / 3600n) * 3600n;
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
});

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

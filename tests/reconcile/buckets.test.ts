import { Writable } from 'node:stream';

import { pino } from 'pino';
import { Pool } from 'pg';
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { CHAIN_A, E18, databaseUrl, dirtyRows, setupWorld } from '../helpers/reconcile-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

const FIXED_NOW = new Date('2026-01-01T12:00:00.000Z'); // hour-aligned

describe.skipIf(!databaseUrl)('reconcile lane: hour buckets', () => {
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
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(FIXED_NOW);
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it('repairs a changed hour bucket and queues the verse for price', async () => {
    const nowSec = BigInt(Math.floor(Date.now() / 1000));
    const hourStart = (nowSec / 3600n) * 3600n - 3600n;
    const world = await setupWorld([], {
      hourBuckets: [{ verseId: 11n, chainId: CHAIN_A, hourStart, volumeUAsset: 2n * E18 }],
      readRate: 1_000_000,
      writeRate: 1_000_000,
    });
    try {
      await pool.query(
        `INSERT INTO verse_volume_hour (verse_id, chain_id, hour_start, volume_uasset)
         VALUES ('11', $1, TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second', $3::numeric)`,
        [CHAIN_A, hourStart.toString(), (1n * E18).toString()],
      );

      await world.run();

      const { rows } = await pool.query<{ volume_uasset: string }>(
        `SELECT volume_uasset::text AS volume_uasset FROM verse_volume_hour
         WHERE verse_id = '11' AND chain_id = $1`,
        [CHAIN_A],
      );
      expect(rows[0]?.volume_uasset).toBe((2n * E18).toString());
      expect(await dirtyRows(pool)).toContainEqual({
        chain_id: CHAIN_A,
        verse_id: '11',
        lane: 'price',
      });
    } finally {
      await world.pool.end();
    }
  });

  it('logs the age histogram of repaired buckets', async () => {
    const nowSec = BigInt(Math.floor(Date.now() / 1000));
    const hourStart = (nowSec / 3600n) * 3600n;
    const logs: Array<Record<string, unknown>> = [];
    const logger = pino(
      { level: 'info' },
      new Writable({
        write(chunk, _encoding, callback) {
          logs.push(JSON.parse(chunk.toString()) as Record<string, unknown>);
          callback();
        },
      }),
    );
    const world = await setupWorld([], {
      logger,
      hourBuckets: [
        { verseId: 21n, chainId: CHAIN_A, hourStart: hourStart - 3600n, volumeUAsset: 2n * E18 },
        {
          verseId: 22n,
          chainId: CHAIN_A,
          hourStart: hourStart - 8n * 3600n,
          volumeUAsset: 3n * E18,
        },
      ],
      readRate: 1_000_000,
      writeRate: 1_000_000,
    });
    try {
      await world.run();
      const repair = logs.find((entry) => entry.msg === 'reconcile hour-bucket repair');
      expect(repair).toMatchObject({
        repaired: 2,
        bucketAge: { lt2h: 1, '6to12h': 1 },
      });
    } finally {
      await world.pool.end();
    }
  });

  it('revives a parked price row when the repair changes its bucket', async () => {
    const nowSec = BigInt(Math.floor(Date.now() / 1000));
    const hourStart = (nowSec / 3600n) * 3600n - 3600n;
    const world = await setupWorld([], {
      hourBuckets: [{ verseId: 11n, chainId: CHAIN_A, hourStart, volumeUAsset: 2n * E18 }],
      readRate: 1_000_000,
      writeRate: 1_000_000,
    });
    try {
      await pool.query(
        `INSERT INTO verse_volume_hour (verse_id, chain_id, hour_start, volume_uasset)
         VALUES ('11', $1, TIMESTAMPTZ 'epoch' + $2::bigint * INTERVAL '1 second', $3::numeric)`,
        [CHAIN_A, hourStart.toString(), (1n * E18).toString()],
      );
      // A row parked at the attempt cap must be revived by the same statement
      // that writes the repaired bucket.
      await pool.query(
        `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
         VALUES ($1, '11', 'price', 5, now() + INTERVAL '1 hour')`,
        [CHAIN_A],
      );

      await world.run();

      const { rows } = await pool.query<{ attempts: number; due: boolean }>(
        `SELECT attempts, next_attempt_at <= now() AS due
         FROM dirty WHERE chain_id = $1 AND verse_id = '11' AND lane = 'price'`,
        [CHAIN_A],
      );
      expect(rows[0]).toEqual({ attempts: 0, due: true });
    } finally {
      await world.pool.end();
    }
  });
});

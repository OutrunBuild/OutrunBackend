import { Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { loadConfig, type Config } from '../../src/config.ts';
import { startWorker, type WorkerDeps } from '../../src/worker.ts';
import {
  databaseUrl,
  FakeIndexer,
  waitFor,
  capturingLogger,
  poolRejectingHeartbeat,
  makeBaseDeps,
} from '../helpers/worker-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('worker main loop: heartbeat', () => {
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

  it('keeps a lane round running when its heartbeat write fails', async () => {
    const { logger, logs } = capturingLogger('error');
    const failingPool = poolRejectingHeartbeat(pool, 'structure-lane');
    const worker = startWorker(
      baseDeps({
        pool: failingPool,
        logger,
        intervals: { structure: 10, price: 3_600_000, rollup: 3_600_000, treasury: 3_600_000 },
      }),
    );
    try {
      await worker.start();
      // The data write already happened; only the heartbeat fails. The round
      // must finish, the lane must keep ticking, and the failure must stay off
      // the lane status.
      await waitFor(() => worker.status().lanes.structure.runs >= 2);
      expect(worker.status().started).toBe(true);
      expect(worker.status().lanes.structure.lastError).toBeNull();
      await waitFor(() => logs.some((entry) => entry.msg === 'lane heartbeat write failed'));
      expect(logs.find((entry) => entry.msg === 'lane heartbeat write failed')).toMatchObject({
        lane: 'structure',
      });
      const beat = await pool.query<{ id: string }>(
        `SELECT id FROM service_heartbeat WHERE id = 'structure-lane'`,
      );
      expect(beat.rows).toHaveLength(0);
    } finally {
      await worker.stop();
    }
  }, 15_000);

  it('records the in-memory readiness state when the readiness write fails', async () => {
    indexer.mode = 'error';
    const { logger, logs } = capturingLogger('error');
    const failingPool = poolRejectingHeartbeat(pool, 'indexer-readiness');
    const worker = startWorker(
      baseDeps({ pool: failingPool, logger, readinessRetryMs: 3_600_000 }),
    );
    try {
      const status = await worker.start();
      // The startup self-check still refuses to write metrics, and its result
      // is visible in memory even though the record write failed.
      expect(status.started).toBe(true);
      expect(status.indexerReady).toBe(false);
      expect(status.indexerNotReady?.reason).toContain('lastActivityAt');
      expect(logs.some((entry) => entry.msg === 'could not record indexer readiness')).toBe(true);
      const beats = await pool.query<{ id: string }>(
        'SELECT id FROM service_heartbeat ORDER BY id',
      );
      expect(beats.rows.map((row) => row.id)).toEqual(['worker-start']);
    } finally {
      await worker.stop();
    }
  }, 15_000);

  it('keeps the worker heartbeat timer running after a write failure', async () => {
    const { logger, logs } = capturingLogger('error');
    const failingPool = poolRejectingHeartbeat(pool, 'worker');
    const worker = startWorker(baseDeps({ pool: failingPool, logger, heartbeatMs: 10 }));
    try {
      await worker.start();
      // Two swallowed failures prove the timer fired again after the first.
      await waitFor(
        () => logs.filter((entry) => entry.msg === 'heartbeat write failed').length >= 2,
      );
      expect(worker.status().started).toBe(true);
      const beats = await pool.query<{ id: string }>(
        `SELECT id FROM service_heartbeat WHERE id = 'worker'`,
      );
      expect(beats.rows).toHaveLength(0);
    } finally {
      await worker.stop();
    }
  }, 15_000);
});

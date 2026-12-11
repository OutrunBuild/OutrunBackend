import { Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import { loadConfig, type Config } from '../../src/config.ts';
import { startWorker, type WorkerDeps } from '../../src/worker.ts';
import {
  CHAIN_A,
  databaseUrl,
  FakeIndexer,
  waitFor,
  makeBaseDeps,
  drainingTreasury,
  seedClosedGateRetryIn,
} from '../helpers/worker-fixtures.ts';
import { useDbSuite } from '../helpers/db-suite.ts';

describe.skipIf(!databaseUrl)('worker main loop: backfill gate', () => {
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
  const seedClosedGateRetry = (cursor: string): Promise<void> =>
    seedClosedGateRetryIn(pool, cursor);

  it('opens the backfill gate when the drain clears the last retryable treasury row', async () => {
    // A CLI run finished the walk but exited with the gate closed (pending
    // retries); the cursor carries that fact so the drain can re-derive it.
    await seedClosedGateRetry('{"lastActivityTs":"1000000","verseId":"1","finished":true}');
    const worker = startWorker(
      baseDeps({
        treasury: drainingTreasury(),
        intervals: { structure: 3_600_000, price: 3_600_000, rollup: 3_600_000, treasury: 10 },
      }),
    );
    try {
      await worker.start();
      await waitFor(async () => {
        const row = await pool.query<{ backfill_done: boolean }>(
          'SELECT backfill_done FROM sync_state WHERE chain_id = $1',
          [CHAIN_A],
        );
        return row.rows[0]?.backfill_done === true;
      });
    } finally {
      await worker.stop();
    }
  });

  it('keeps the gate closed when the cursor carries no completion marker', async () => {
    // A --limit run leaves a mid-walk cursor: draining its retries must not
    // open a gate whose backfill never completed.
    await seedClosedGateRetry('{"lastActivityTs":"1000000","verseId":"1"}');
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
      const gate = await pool.query<{ backfill_done: boolean }>(
        'SELECT backfill_done FROM sync_state WHERE chain_id = $1',
        [CHAIN_A],
      );
      expect(gate.rows[0]?.backfill_done).toBe(false);
    } finally {
      await worker.stop();
    }
  });

  it('opens the gate when the walk is finished and nothing is pending', async () => {
    // The CLI can persist completion and die before evaluating; with an empty
    // retry queue no drain can trigger the check, so every tick must re-derive
    // the flag from the cursor.
    await pool.query(
      `INSERT INTO sync_state
         (chain_id, backfill_done, last_activity_ts, last_activity_verse,
          scanned_through_ts, scanned_through_block, updated_at, backfill_cursor)
       VALUES ($1, false, 1000000, '1', 1000000, 900, now(),
               '{"lastActivityTs":"1000000","verseId":"1","finished":true}'::jsonb)`,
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
        const row = await pool.query<{ backfill_done: boolean }>(
          'SELECT backfill_done FROM sync_state WHERE chain_id = $1',
          [CHAIN_A],
        );
        return row.rows[0]?.backfill_done === true;
      });
    } finally {
      await worker.stop();
    }
  });
});

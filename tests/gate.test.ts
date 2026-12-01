// Backfill gate contract (spec §8.1 / §16): `backfill_done` is derived from two
// persisted facts — the walk's completion marker and the retryable dirty(treasury)
// depth — and opening it is a one-way transition. Postgres is real.
import { fileURLToPath } from 'node:url';

import { Pool } from 'pg';
import { runner } from 'node-pg-migrate';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import {
  countPendingTreasuryRetries,
  isBackfillWalkFinished,
  openBackfillGateIfReady,
} from '../src/ingest/gate.ts';

const CHAIN_A = 421614;
const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

describe.skipIf(!databaseUrl)('backfill gate', () => {
  let pool: Pool;

  beforeAll(async () => {
    pool = new Pool({ connectionString: databaseUrl });
    await runner({
      databaseUrl,
      dir: fileURLToPath(new URL('../migrations', import.meta.url)),
      direction: 'up',
      migrationsTable: 'pgmigrations',
      log: () => {},
    });
  });

  beforeEach(async () => {
    await pool.query('TRUNCATE dirty, sync_state');
  });

  afterAll(async () => {
    await pool.end();
  });

  async function seedCursor(finished: boolean | null): Promise<void> {
    const cursor =
      finished === null
        ? '{"lastActivityTs":"1000000","verseId":"1"}'
        : JSON.stringify({ lastActivityTs: '1000000', verseId: '1', finished });
    await pool.query(
      `INSERT INTO sync_state
         (chain_id, backfill_done, last_activity_ts, last_activity_verse,
          scanned_through_ts, scanned_through_block, updated_at, backfill_cursor)
       VALUES ($1, false, 1000000, '1', 1000000, 900, now(), $2::jsonb)`,
      [CHAIN_A, cursor],
    );
  }

  async function insertTreasuryRetry(attempts: number): Promise<void> {
    await pool.query(
      `INSERT INTO dirty (chain_id, verse_id, lane, attempts, next_attempt_at)
       VALUES ($1, '1', 'treasury', $2, now())`,
      [CHAIN_A, attempts],
    );
  }

  async function gateOpen(): Promise<boolean | undefined> {
    const row = await pool.query<{ backfill_done: boolean }>(
      'SELECT backfill_done FROM sync_state WHERE chain_id = $1',
      [CHAIN_A],
    );
    return row.rows[0]?.backfill_done;
  }

  it('opens once, reports the transition, and never rewrites an open gate', async () => {
    await seedCursor(true);

    await expect(openBackfillGateIfReady(pool, CHAIN_A)).resolves.toBe('opened');
    await expect(openBackfillGateIfReady(pool, CHAIN_A)).resolves.toBe('already-open');
    expect(await gateOpen()).toBe(true);
  });

  it('reports an open gate as already-open even while a retry is pending', async () => {
    // The flag is one-way: a later retry never re-closes it, so an open gate
    // must not be reported as blocked just because work is outstanding.
    await seedCursor(true);
    await insertTreasuryRetry(0);
    await pool.query('UPDATE sync_state SET backfill_done = true WHERE chain_id = $1', [CHAIN_A]);

    await expect(openBackfillGateIfReady(pool, CHAIN_A)).resolves.toBe('already-open');
    expect(await gateOpen()).toBe(true);
  });

  it('stays blocked without the walk-completion marker', async () => {
    await seedCursor(null);

    await expect(isBackfillWalkFinished(pool, CHAIN_A)).resolves.toBe(false);
    await expect(openBackfillGateIfReady(pool, CHAIN_A)).resolves.toBe('blocked');
    expect(await gateOpen()).toBe(false);
  });

  it('blocks on a retryable row and treats a parked row as terminal', async () => {
    await seedCursor(true);
    await insertTreasuryRetry(0);

    await expect(countPendingTreasuryRetries(pool, CHAIN_A)).resolves.toEqual({
      retryable: 1,
      exhausted: 0,
    });
    await expect(openBackfillGateIfReady(pool, CHAIN_A)).resolves.toBe('blocked');

    await pool.query(
      `UPDATE dirty SET attempts = 5 WHERE chain_id = $1 AND lane = 'treasury'`,
      [CHAIN_A],
    );
    await expect(countPendingTreasuryRetries(pool, CHAIN_A)).resolves.toEqual({
      retryable: 0,
      exhausted: 1,
    });
    await expect(openBackfillGateIfReady(pool, CHAIN_A)).resolves.toBe('opened');
  });
});

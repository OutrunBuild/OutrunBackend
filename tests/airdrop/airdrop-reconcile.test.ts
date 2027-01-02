import type { Logger } from 'pino';
import { Client, type Pool } from 'pg';
import { describe, expect, it, vi } from 'vitest';

import { runAirdropReconcile } from '../../src/airdrop-reconcile.ts';
import { useDbSuite } from '../helpers/db-suite.ts';
import {
  BASE_CREDIT,
  BASE_DISTRIBUTOR,
  CLAIM_TABLES,
  ETH_CREDIT,
  ETH_DISTRIBUTOR,
  createHarness,
} from '../helpers/airdrop-fixtures.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';
const reconcileLockId = 847392615204;

function noopLog(): Logger {
  return {
    info: () => {},
    warn: () => {},
    error: () => {},
    debug: () => {},
  } as unknown as Logger;
}

describe('claim reconcile advisory lock', () => {
  it('releases the client with the unlock error so a session lock cannot return to the pool', async () => {
    const unlockError = new Error('unlock statement timed out');
    const release = vi.fn();
    const client = {
      async query(sql: string) {
        if (sql.includes('pg_try_advisory_lock')) return { rows: [{ locked: true }], rowCount: 1 };
        if (sql.includes('pg_advisory_unlock')) throw unlockError;
        throw new Error(`unexpected client query: ${sql}`);
      },
      release,
    };
    const pool = {
      async connect() {
        return client;
      },
      async query() {
        return { rows: [], rowCount: 0 };
      },
      async end() {},
    } as unknown as Pool;
    const env = {
      AIRDROP_ENVIRONMENT: 'testnet',
      AIRDROP_APP_DOMAIN: 'airdrop-testnet.outrun.local',
      AIRDROP_ETHEREUM_START_BLOCK: '100',
      AIRDROP_BASE_START_BLOCK: '100',
      DATABASE_URL: 'postgres://unused',
    };
    await expect(
      runAirdropReconcile(['--once'], env, noopLog(), { pool, readers: new Map() }),
    ).rejects.toBe(unlockError);
    expect(release).toHaveBeenCalledOnce();
    expect(release).toHaveBeenCalledWith(unlockError);
  });
});

describe.skipIf(!databaseUrl)('claim reconcile process', () => {
  const getPool = useDbSuite(CLAIM_TABLES);

  it('uses the advisory lock and runs without Airdrop API or signer credentials', async () => {
    const pool = getPool();
    const harness = await createHarness(pool);
    const env = {
      AIRDROP_ENVIRONMENT: 'testnet',
      AIRDROP_APP_DOMAIN: harness.config.appDomain,
      AIRDROP_CAMPAIGN_ID: harness.config.campaignId.toString(),
      AIRDROP_POOL_ID: harness.config.poolId.toString(),
      AIRDROP_SIGNING_ENABLED: 'false',
      AIRDROP_ETHEREUM_DISTRIBUTOR: ETH_DISTRIBUTOR,
      AIRDROP_ETHEREUM_CREDIT: ETH_CREDIT,
      AIRDROP_ETHEREUM_RPC: 'http://unused-ethereum.invalid',
      AIRDROP_ETHEREUM_START_BLOCK: '100',
      AIRDROP_BASE_DISTRIBUTOR: BASE_DISTRIBUTOR,
      AIRDROP_BASE_CREDIT: BASE_CREDIT,
      AIRDROP_BASE_RPC: 'http://unused-base.invalid',
      AIRDROP_BASE_START_BLOCK: '100',
      DATABASE_URL: databaseUrl,
    };
    const readers = new Map([
      [11155111, harness.chains.ethereum],
      [84532, harness.chains.base],
    ]);
    const log = noopLog();
    const client = await pool.connect();
    try {
      const held = await client.query<{ locked: boolean }>(
        'SELECT pg_try_advisory_lock($1::bigint) AS locked',
        [reconcileLockId],
      );
      expect(held.rows[0]?.locked).toBe(true);

      await runAirdropReconcile(['--once'], env, log, { pool, readers });
      const skipped = await pool.query<{ count: number }>(
        'SELECT count(*)::int AS count FROM airdrop_sync_state',
      );
      expect(skipped.rows[0]?.count).toBe(0);
    } finally {
      // Unlock before returning the client to the shared pool: a session-level
      // advisory lock outlives the test otherwise.
      await client
        .query('SELECT pg_advisory_unlock($1::bigint)', [reconcileLockId])
        .catch(() => {});
      client.release();
    }

    await runAirdropReconcile(['--once'], env, log, { pool, readers });
    const synced = await pool.query<{ chain_id: number; finalized_block: string }>(
      'SELECT chain_id, finalized_block::text FROM airdrop_sync_state ORDER BY chain_id',
    );
    expect(synced.rows).toEqual([
      { chain_id: 84532, finalized_block: '100' },
      { chain_id: 11155111, finalized_block: '100' },
    ]);

    // A separate session proves the release: session advisory locks are
    // reentrant for the same connection, so a pooled client could mask a leak.
    const checkClient = new Client({ connectionString: databaseUrl });
    await checkClient.connect();
    try {
      const released = await checkClient.query<{ locked: boolean }>(
        'SELECT pg_try_advisory_lock($1::bigint) AS locked',
        [reconcileLockId],
      );
      expect(released.rows[0]?.locked).toBe(true);
      await checkClient.query('SELECT pg_advisory_unlock($1::bigint)', [reconcileLockId]);
    } finally {
      await checkClient.end();
    }
  });
});

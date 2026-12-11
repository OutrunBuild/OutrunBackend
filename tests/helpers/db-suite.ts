import { fileURLToPath } from 'node:url';

import { runner } from 'node-pg-migrate';
import { Pool } from 'pg';
import { afterAll, beforeAll, beforeEach } from 'vitest';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

export function useDbSuite(tables: readonly string[]): () => Pool {
  let pool: Pool | undefined;
  const getPool = (): Pool => {
    if (pool === undefined) throw new Error('database suite is not started');
    return pool;
  };

  beforeAll(async () => {
    pool = new Pool({ connectionString: databaseUrl });
    await runner({
      databaseUrl,
      dir: fileURLToPath(new URL('../../migrations', import.meta.url)),
      direction: 'up',
      migrationsTable: 'pgmigrations',
      advisoryLockMode: 'wait',
      log: () => {},
    });
  });

  beforeEach(async () => {
    await getPool().query(`TRUNCATE ${tables.join(', ')}`);
  });

  afterAll(async () => {
    await pool?.end();
  });

  return getPool;
}

// The site reads four public tables. contracts/schema.json pins the columns it
// depends on; the migration suite owns the full schema.
import { readFileSync } from 'node:fs';

import { describe, expect, it } from 'vitest';

import { useDbSuite } from '../helpers/db-suite.ts';

const databaseUrl = process.env.DATABASE_URL_TEST ?? '';

type SchemaContract = {
  tables: Record<string, Record<string, string>>;
};

describe.skipIf(!databaseUrl)('public schema contract', () => {
  const getPool = useDbSuite(['verse_metrics']);
  const contract = JSON.parse(
    readFileSync(new URL('../../contracts/schema.json', import.meta.url), 'utf8'),
  ) as SchemaContract;

  it('keeps every site-read column at its pinned type', async () => {
    const pool = getPool();
    for (const [table, columns] of Object.entries(contract.tables)) {
      const { rows } = await pool.query<{ column_name: string; data_type: string }>(
        `SELECT a.attname AS column_name, format_type(a.atttypid, a.atttypmod) AS data_type
         FROM pg_attribute a
         JOIN pg_class c ON c.oid = a.attrelid
         JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = 'public' AND c.relname = $1 AND a.attnum > 0 AND NOT a.attisdropped`,
        [table],
      );
      const actual = new Map(rows.map((row) => [row.column_name, row.data_type]));
      for (const [column, type] of Object.entries(columns)) {
        expect(actual.get(column), `${table}.${column}`).toBe(type);
      }
    }
  });
});

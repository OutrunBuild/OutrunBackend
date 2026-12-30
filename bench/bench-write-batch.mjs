// Batched write benchmark: one UPDATE over many verses, one multi-row upsert,
// optional concurrent workers. Each statement is its own transaction, matching
// the lane (no wrapping transaction). Workers take contiguous verse ranges so
// their row-lock order stays consistent.
//
// Usage: node bench/bench-write-batch.mjs <verses> <batchVerses> <rate> <workers> <readers>
import {
  Pool,
  DATABASE_URL,
  openReadPool,
  quantiles,
  requireDestructive,
  startReadProbe,
} from './common.mjs';
import { createPacer } from '../src/pacing.ts';

requireDestructive('bench-write-batch updates verse_metrics and upserts verse_totals');

function parseIntegerArg(name, raw, min) {
  if (!/^[0-9]+$/.test(raw)) {
    console.error(`${name} must be a safe integer >= ${min}, got ${raw}`);
    process.exit(1);
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < min) {
    console.error(`${name} must be a safe integer >= ${min}, got ${raw}`);
    process.exit(1);
  }
  return value;
}

const verses = parseIntegerArg('verses', process.argv[2] ?? '20000', 0);
const batchSize = parseIntegerArg('batchSize', process.argv[3] ?? '100', 1);
const rate = Number(process.argv[4] ?? 5000);
const workers = parseIntegerArg('workers', process.argv[5] ?? '1', 1);
const readers = parseIntegerArg('readers', process.argv[6] ?? '1', 0);
const chains = [421614, 84532, 11155111];

const pool = new Pool({
  connectionString: DATABASE_URL,
  max: 10,
  statement_timeout: 5000,
  connectionTimeoutMillis: 1000,
});
const readPool = openReadPool();
const pacer = rate > 0 ? createPacer(rate) : { pace: async () => {} };
const batchLatencies = [];
const readLatencies = [];
const readErrors = { count: 0 };
let done = false;
let written = 0;
let errors = 0;

const UPDATE_SQL = `UPDATE verse_metrics m
  SET local_market_value_uasset = v.lv,
      chain_market_cap_uasset = v.cc,
      updated_at = now()
  FROM (
    SELECT unnest($1::numeric[]) AS verse_id,
           unnest($2::bigint[])  AS chain_id,
           unnest($3::numeric[]) AS lv,
           unnest($4::numeric[]) AS cc
  ) v
  WHERE m.verse_id = v.verse_id AND m.chain_id = v.chain_id`;

const UPSERT_SQL = `INSERT INTO verse_totals (verse_id, raise_asset, market_cap_uasset, updated_at)
  SELECT unnest($1::numeric[]), 'UUSD', unnest($2::numeric[]), now()
  ON CONFLICT (verse_id) DO UPDATE
  SET market_cap_uasset = EXCLUDED.market_cap_uasset, updated_at = now()`;

async function writer(workerId) {
  const chunk = Math.ceil(verses / workers);
  const start = workerId * chunk + 1;
  const end = Math.min(start + chunk - 1, verses);
  for (let from = start; from <= end; from += batchSize) {
    const to = Math.min(from + batchSize - 1, end);
    const ids = [];
    const chainIds = [];
    const values = [];
    const caps = [];
    const verseIds = [];
    for (let v = from; v <= to; v++) {
      verseIds.push(String(v));
      caps.push(String(v));
      for (const chainId of chains) {
        ids.push(String(v));
        chainIds.push(String(chainId));
        values.push(String(v));
      }
    }
    await pacer.pace(ids.length + verseIds.length);
    const t0 = performance.now();
    try {
      await pool.query(UPDATE_SQL, [ids, chainIds, values, values]);
      await pool.query(UPSERT_SQL, [verseIds, caps]);
      written += to - from + 1;
    } catch (error) {
      errors += 1;
      if (errors < 3) console.error('batch error', error.message);
    }
    batchLatencies.push(performance.now() - t0);
  }
}

const probe = readers > 0 ? startReadProbe(readPool, readLatencies, readErrors, () => done) : null;
const startedAt = performance.now();
await Promise.all(Array.from({ length: workers }, (_, i) => writer(i)));
done = true;
if (probe !== null) await probe;
const elapsed = (performance.now() - startedAt) / 1000;

console.log(
  JSON.stringify({
    verses,
    batchSize,
    rate,
    workers,
    readers,
    elapsedSec: Number(elapsed.toFixed(2)),
    versesPerSec: Number((written / elapsed).toFixed(1)),
    rowVersionsPerSec: Number(((written * 4) / elapsed).toFixed(1)),
    errors,
    batch: quantiles(batchLatencies),
    read: quantiles(readLatencies),
    readErrors: readErrors.count,
  }),
);
await pool.end();
await readPool.end();

// End-to-end price-lane benchmark on seeded data. The Graph reader is faked:
// every seeded verse is returned as an active candidate, and the seed is all
// genesis-stage rows, so no pool read is needed. This isolates the database
// write path (the lane's own SQL and pacer) from Graph/RPC latency.
//
// Usage: node bench/bench-price-lane.mjs <verses> <rate> <batchVerses> <readers> <durationSec>
//   verses=0 runs only the read probe for durationSec (default 30).
//   durationSec=0 runs exactly one lane round.
import { Pool, DATABASE_URL, openReadPool, quantiles, startReadProbe } from './common.mjs';
import { loadConfig } from '../src/config.ts';
import { createDirtyStore } from '../src/ingest/dirty.ts';
import { runPriceLane } from '../src/lanes/price.ts';
import { createPacer } from '../src/pacing.ts';

const verses = Number(process.argv[2] ?? 5000);
const rate = Number(process.argv[3] ?? 5000);
const batchSize = Number(process.argv[4] ?? 100);
const readers = Number(process.argv[5] ?? 1);
const durationSec = Number(process.argv[6] ?? 0);

const pool = new Pool({
  connectionString: DATABASE_URL,
  max: 10,
  statement_timeout: 5000,
  connectionTimeoutMillis: 1000,
});
const readPool = openReadPool();
const config = loadConfig({
  DATABASE_URL,
  RECOMPUTE_TOKEN: 'bench',
  SUBGRAPH_URL_421614: 'http://127.0.0.1:1/graphql',
  SUBGRAPH_URL_84532: 'http://127.0.0.1:1/graphql',
  SUBGRAPH_URL_11155111: 'http://127.0.0.1:1/graphql',
});

const ids = Array.from({ length: verses }, (_, i) => BigInt(i + 1));
const reader = {
  async fetchActiveVerseIds(chainId) {
    return chainId === 421614 ? ids : [];
  },
  async fetchMainPools() {
    return new Map();
  },
};

const quiet = { warn() {}, error() {}, info() {}, debug() {} };
// Bill the lane's own pacer charges so the report counts the row versions it
// actually wrote; reuse one pacer across rounds so the rate holds steady.
const basePacer = rate > 0 ? createPacer(rate) : { pace: async () => {} };
let billedRows = 0;
const pacer = {
  async pace(rows, signal) {
    billedRows += rows;
    await basePacer.pace(rows, signal);
  },
};
const deps = {
  pool,
  config,
  reader,
  dirty: createDirtyStore(pool),
  logger: quiet,
  pacer,
  writeBatchSize: batchSize,
};

const readLatencies = [];
const readErrors = { count: 0 };
let done = false;
const probe = readers > 0 ? startReadProbe(readPool, readLatencies, readErrors, () => done) : null;

const startedAt = performance.now();
const result = { scanned: 0, written: 0, staleKept: 0 };
let runs = 0;

if (verses === 0) {
  await new Promise((resolve) => setTimeout(resolve, (durationSec === 0 ? 30 : durationSec) * 1000));
} else if (durationSec === 0) {
  const one = await runPriceLane(deps);
  result.scanned += one.scanned;
  result.written += one.written;
  result.staleKept += one.staleKept;
  runs = 1;
} else {
  while ((performance.now() - startedAt) / 1000 < durationSec) {
    const one = await runPriceLane(deps);
    result.scanned += one.scanned;
    result.written += one.written;
    result.staleKept += one.staleKept;
    runs += 1;
  }
}

done = true;
if (probe !== null) await probe;
const elapsed = (performance.now() - startedAt) / 1000;

console.log(
  JSON.stringify({
    verses,
    rate,
    batchSize,
    readers,
    durationSec,
    runs,
    elapsedSec: Number(elapsed.toFixed(2)),
    ...result,
    billedRows,
    rowVersionsPerSec: Number((billedRows / elapsed).toFixed(1)),
    ...(readers > 0 ? { read: quantiles(readLatencies), readErrors: readErrors.count } : {}),
  }),
);
await pool.end();
await readPool.end();
